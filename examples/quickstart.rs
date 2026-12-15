//! The smallest durable engine: one handler, one event, a clean shutdown.
//!
//! `cargo run --example quickstart` (writes to a temporary directory).

use std::time::Duration;

use events_io::Engine;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("events-io-quickstart-{}", std::process::id()));
    let engine = Engine::open(&dir)?;

    engine.on("user.signed_up", |ctx| {
        println!(
            "welcome mail for {} (key {})",
            String::from_utf8_lossy(ctx.input()),
            ctx.idempotency_key()
        );
        Ok(())
    })?;

    // Returns once the event and its run are on disk.
    let emitted = engine.emit("user.signed_up", br#"{"id":42}"#)?;
    println!(
        "event {} started {} run(s)",
        emitted.event,
        emitted.runs.len()
    );

    // Waits up to the deadline for running steps; anything unfinished
    // resumes at the next open.
    let report = engine.shutdown(Duration::from_secs(10))?;
    println!(
        "shut down with {} worker(s) still busy",
        report.busy_workers
    );
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
