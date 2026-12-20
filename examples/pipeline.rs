//! A branching pipeline with outputs, a follow-up event, retries and the
//! dead-letter queue, on the inline runner so the order is easy to follow.
//!
//! `cargo run --example pipeline`

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use events_io::{Engine, Pipeline, Policy, Retry, Step, StepError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::builder()
        .inline()
        .policy(Policy::new().retries(
            Retry::attempts(3).backoff(std::time::Duration::ZERO, std::time::Duration::ZERO),
        ))
        .build()?;

    engine.handler("media.thumbnails", |ctx| {
        let listing = String::from_utf8_lossy(ctx.input()).into_owned();
        ctx.set_output(format!("{listing}: 3 thumbnails").as_bytes())?;
        Ok(())
    })?;
    engine.handler("search.index", |ctx| {
        if ctx.attempt() == 1 {
            // A temporary failure: retried under the policy.
            return Err(StepError::retry("index node busy"));
        }
        ctx.set_output(b"indexed")?;
        Ok(())
    })?;
    engine.handler("notify.seller", |ctx| {
        let thumbs = ctx.output_of("thumbnails").unwrap_or_default();
        println!("tell seller: {}", String::from_utf8_lossy(thumbs));
        // Sent once, recorded with this step's completion.
        ctx.emit("listing.live", ctx.run_id().to_string().as_bytes())?;
        Ok(())
    })?;

    let v = engine.pipeline(
        Pipeline::new("listing_published")
            .on("listing.published")
            .step(Step::new("thumbnails").run("media.thumbnails"))
            .step(Step::new("index").run("search.index").after(["thumbnails"]))
            .step(
                Step::new("tell_seller")
                    .run("notify.seller")
                    .after(["thumbnails", "index"]),
            ),
    )?;
    println!("pipeline {} version {}", v.name, v.version);

    engine.on("listing.live", |ctx| {
        println!(
            "listing live, from run {}",
            String::from_utf8_lossy(ctx.input())
        );
        Ok(())
    })?;

    // A step that fails for good sends its run to the dead-letter queue.
    let fixed = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&fixed);
    engine.on("payment.cleared", move |_ctx| {
        if f.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err(StepError::permanent("unknown merchant"))
        }
    })?;

    engine.emit("listing.published", b"listing-42")?;
    engine.emit("payment.cleared", b"pay-7")?;
    println!("ran {} steps", engine.run_until_idle()?);

    for dead in engine.dead_letters().list()? {
        println!(
            "dead: {} at step {:?}: {}",
            dead.pipeline, dead.step, dead.reason
        );
        fixed.store(true, Ordering::Relaxed);
        engine.dead_letters().replay(dead.run)?;
    }
    println!("ran {} more after the replay", engine.run_until_idle()?);
    assert!(engine.dead_letters().list()?.is_empty());
    Ok(())
}
