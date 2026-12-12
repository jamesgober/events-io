//! First measurements of the 0.2 engine against the targets in dev/PLAN.md
//! section 10.1. Plain timing loops, no harness dependency: criterion and
//! the comparison harness arrive with the 0.7 baselines.
//!
//! Run with `cargo bench --bench engine`. Set `EVENTS_IO_BENCH_DIR` to put
//! the durable cases on a particular disk (default: the system temp dir).

use std::{
    error::Error,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use events_io::{Engine, Pipeline, Step};

type R<T = ()> = Result<T, Box<dyn Error>>;

fn bench_dir(tag: &str) -> PathBuf {
    let base =
        std::env::var_os("EVENTS_IO_BENCH_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
    let dir = base.join(format!("events-io-bench-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn pct(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

fn rate(n: usize, d: Duration) -> f64 {
    n as f64 / d.as_secs_f64()
}

/// Emits from `threads` threads at once, `per` each; returns events/s.
fn emit_throughput(engine: &Arc<Engine>, threads: usize, per: usize, topic: &str) -> R<f64> {
    let start = Instant::now();
    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let e = Arc::clone(engine);
            let topic = topic.to_owned();
            thread::spawn(move || -> Result<(), String> {
                for i in 0..per {
                    e.emit(&topic, &(i as u64).to_le_bytes())
                        .map_err(|x| x.to_string())?;
                }
                Ok(())
            })
        })
        .collect();
    for h in handles {
        h.join().map_err(|_| "emitter panicked")??;
    }
    Ok(rate(threads * per, start.elapsed()))
}

/// B-0: the device's own flush latency (std write plus `sync_data`), the
/// floor under every durable figure.
fn b0() -> R {
    use std::io::Write;
    let dir = bench_dir("flush");
    std::fs::create_dir_all(&dir)?;
    let mut f = std::fs::File::create(dir.join("probe"))?;
    let mut lat = Vec::with_capacity(500);
    for i in 0..500u64 {
        let t = Instant::now();
        f.write_all(&[i as u8; 64])?;
        f.sync_data()?;
        lat.push(t.elapsed());
    }
    lat.sort();
    println!(
        "B-0 device flush (64-byte append + sync_data): p50 {:?}, p99 {:?}",
        pct(&lat, 0.50),
        pct(&lat, 0.99)
    );
    drop(f);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// B-3: emit throughput, memory, no pipeline matched (the accept path alone).
fn b3() -> R {
    let engine = Arc::new(Engine::builder().workers(1).build()?);
    for threads in [1, 8] {
        let r = emit_throughput(&engine, threads, 200_000 / threads, "bench.none")?;
        println!("B-3 emit, memory, no pipeline, {threads} emitter(s): {r:>12.0} events/s");
    }
    Ok(())
}

/// B-1 and B-2: emit to durable acknowledgement, on disk.
fn b1_b2() -> R {
    let dir = bench_dir("emit");
    let engine = Arc::new(Engine::builder().dir(&dir).workers(1).build()?);
    let mut lat = Vec::with_capacity(2_000);
    for i in 0..2_000u64 {
        let t = Instant::now();
        engine.emit("bench.none", &i.to_le_bytes())?;
        lat.push(t.elapsed());
    }
    lat.sort();
    println!(
        "B-1 emit to durable ack, 1 emitter: p50 {:?}, p99 {:?}",
        pct(&lat, 0.50),
        pct(&lat, 0.99)
    );
    for threads in [8, 64] {
        let r = emit_throughput(&engine, threads, 64_000 / threads, "bench.none")?;
        println!("B-2 emit, durable, {threads} emitters: {r:>12.0} events/s");
    }
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// B-4: engine work per one-step run on an inline memory engine: the emit
/// that starts it and records its dispatch, then the step's completion (the
/// handler does nothing).
fn b4() -> R {
    let engine = Engine::builder().inline().build()?;
    engine.on("bench.step", |_ctx| Ok(()))?;
    let n = 100_000;
    let t = Instant::now();
    for i in 0..n as u64 {
        engine.emit("bench.step", &i.to_le_bytes())?;
    }
    let emitted = t.elapsed();
    let t = Instant::now();
    let ran = engine.run_until_idle()?;
    let done = t.elapsed();
    assert_eq!(ran, n);
    println!(
        "B-4 one-step run, memory, inline: emit + dispatch {:?}/run, completion {:?}/step, {:.0} runs/s",
        emitted / n as u32,
        done / n as u32,
        rate(n, emitted + done)
    );
    Ok(())
}

/// B-8: a three-step ordered pipeline, durable, end to end with workers.
fn b8() -> R {
    let dir = bench_dir("pipeline");
    let engine = Arc::new(Engine::builder().dir(&dir).workers(8).build()?);
    let finished = Arc::new(AtomicUsize::new(0));
    for name in ["one", "two"] {
        engine.handler(name, |_ctx| Ok(()))?;
    }
    let f = Arc::clone(&finished);
    engine.handler("three", move |_ctx| {
        f.fetch_add(1, Ordering::Relaxed);
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("bench")
            .on("bench.run")
            .step(Step::new("one").run("one"))
            .step(Step::new("two").run("two"))
            .step(Step::new("three").run("three")),
    )?;
    let n = 20_000;
    let start = Instant::now();
    emit_throughput(&engine, 16, n / 16, "bench.run")?;
    let deadline = Instant::now() + Duration::from_secs(120);
    while finished.load(Ordering::Relaxed) < n {
        if Instant::now() > deadline {
            return Err("pipeline benchmark timed out".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    let r = rate(n, start.elapsed());
    println!("B-8 3-step ordered pipeline, durable, 8 workers, 16 emitters: {r:>9.0} runs/s");
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// R-1: open and replay a ledger holding live runs.
fn r1() -> R {
    let dir = bench_dir("recover");
    let n = 100_000;
    {
        let engine = Arc::new(Engine::builder().dir(&dir).inline().build()?);
        engine.on("bench.live", |_ctx| Ok(()))?;
        emit_throughput(&engine, 16, n / 16, "bench.live")?;
        // Dropped with every run still waiting for its step.
    }
    let t = Instant::now();
    let engine = Engine::builder().dir(&dir).inline().build()?;
    let opened = t.elapsed();
    println!(
        "R-1 open and replay {n} live runs (about {} entries): {opened:?}",
        n * 3
    );
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

fn main() -> R {
    // `cargo test --benches` runs this with `--bench` absent: skip quietly.
    if !std::env::args().any(|a| a == "--bench") {
        return Ok(());
    }
    println!(
        "events-io {} on {} {} ({} threads)",
        events_io::VERSION,
        std::env::consts::OS,
        std::env::consts::ARCH,
        thread::available_parallelism().map_or(0, |n| n.get())
    );
    b0()?;
    b3()?;
    b4()?;
    b1_b2()?;
    b8()?;
    r1()?;
    Ok(())
}
