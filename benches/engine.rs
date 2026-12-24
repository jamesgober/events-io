//! Measurements of the engine and its monitor against the targets in dev/PLAN.md
//! section 10.1. Plain timing loops, no harness dependency.
//!
//! Run with `cargo bench --bench engine`. Set `EVENTS_IO_BENCH_DIR` to put
//! the durable cases on a particular disk (default: the system temp dir).
//! To compare two builds, use `benches/ab/ab.sh` (dev/PLAN-0.7.md section 3).
//!
//! B-1 to B-4 and B-8 run for a time, not a count: a warm-up whose figures
//! are dropped, then the counted part. `EVENTS_IO_BENCH_SECS` sets the
//! counted part (default 10 s) and `EVENTS_IO_BENCH_WARMUP_SECS` the
//! warm-up (default 2 s). A figure for publication runs 300 s.

use std::{
    error::Error,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use events_io::{Effect, Engine, MemoryDatabase, Pipeline, Step, StepError, Write};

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

/// Latencies, in 10 ns buckets up to 1 ms and kept as they are above: a
/// timed case may take millions of samples, and a list of them all would
/// hold gigabytes over a 300 s run.
struct Hist {
    buckets: Vec<u64>,
    over: Vec<Duration>,
    n: u64,
    sum: Duration,
}

impl Hist {
    const STEP_NS: u128 = 10;

    fn new() -> Self {
        Self {
            buckets: vec![0; 100_000],
            over: Vec::new(),
            n: 0,
            sum: Duration::ZERO,
        }
    }

    fn add(&mut self, d: Duration) {
        match usize::try_from(d.as_nanos() / Self::STEP_NS)
            .ok()
            .and_then(|b| self.buckets.get_mut(b))
        {
            Some(c) => *c += 1,
            None => self.over.push(d),
        }
        self.n += 1;
        self.sum += d;
    }

    /// As [`pct`] over the sorted samples, to the bucket below.
    fn pct(&mut self, p: f64) -> Duration {
        if self.n == 0 {
            return Duration::ZERO;
        }
        let want = ((self.n as f64 - 1.0) * p).round() as u64;
        let mut seen = 0u64;
        for (b, &c) in self.buckets.iter().enumerate() {
            seen += c;
            if seen > want {
                return Duration::from_nanos(b as u64 * Self::STEP_NS as u64);
            }
        }
        self.over.sort();
        let k = usize::try_from(want - seen).unwrap_or(usize::MAX);
        self.over
            .get(k)
            .or(self.over.last())
            .copied()
            .unwrap_or_default()
    }

    fn mean(&self) -> Duration {
        self.sum / u32::try_from(self.n.max(1)).unwrap_or(u32::MAX)
    }
}

fn rate(n: usize, d: Duration) -> f64 {
    n as f64 / d.as_secs_f64()
}

fn secs_from_env(name: &str, default: u64) -> Duration {
    Duration::from_secs(
        std::env::var(name)
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(default),
    )
}

/// The warm-up and the counted part of a timed case.
fn window() -> (Duration, Duration) {
    (
        secs_from_env("EVENTS_IO_BENCH_WARMUP_SECS", 2),
        secs_from_env("EVENTS_IO_BENCH_SECS", 10).max(Duration::from_secs(1)),
    )
}

/// Where a timed case is: warming up, counting, or stopping.
const WARM: u8 = 0;
const COUNT: u8 = 1;
const STOP: u8 = 2;

/// Sets the phase of a timed case from this thread: the warm-up, then the
/// counted part, then the stop. Returns how long the counted part lasted.
fn drive(phase: &std::sync::atomic::AtomicU8) -> Duration {
    let (warm, run) = window();
    thread::sleep(warm);
    phase.store(COUNT, Ordering::Release);
    let t = Instant::now();
    thread::sleep(run);
    phase.store(STOP, Ordering::Release);
    t.elapsed()
}

/// Emits from `threads` threads for the warm-up and the counted part of the
/// window; returns the counted part's events/s.
fn emit_throughput(engine: &Arc<Engine>, threads: usize, topic: &str) -> R<f64> {
    use std::sync::atomic::AtomicU8;
    let phase = Arc::new(AtomicU8::new(WARM));
    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let (e, phase) = (Arc::clone(engine), Arc::clone(&phase));
            let topic = topic.to_owned();
            thread::spawn(move || -> Result<usize, String> {
                let mut counted = 0usize;
                let mut i = 0u64;
                loop {
                    let p = phase.load(Ordering::Acquire);
                    if p == STOP {
                        return Ok(counted);
                    }
                    e.emit(&topic, &i.to_le_bytes())
                        .map_err(|x| x.to_string())?;
                    i += 1;
                    counted += usize::from(p == COUNT);
                }
            })
        })
        .collect();
    let took = drive(&phase);
    let mut n = 0;
    for h in handles {
        n += h.join().map_err(|_| "emitter panicked")??;
    }
    Ok(rate(n, took))
}

/// Emits from `threads` threads for `d`; returns how many events they sent.
fn emit_for(engine: &Arc<Engine>, threads: usize, topic: &str, d: Duration) -> R<usize> {
    use std::sync::atomic::AtomicBool;
    let stop = Arc::new(AtomicBool::new(false));
    let handles: Vec<_> = (0..threads)
        .map(|_| {
            let (e, stop) = (Arc::clone(engine), Arc::clone(&stop));
            let topic = topic.to_owned();
            thread::spawn(move || -> Result<usize, String> {
                let mut i = 0u64;
                while !stop.load(Ordering::Acquire) {
                    e.emit(&topic, &i.to_le_bytes())
                        .map_err(|x| x.to_string())?;
                    i += 1;
                }
                usize::try_from(i).map_err(|e| e.to_string())
            })
        })
        .collect();
    thread::sleep(d);
    stop.store(true, Ordering::Release);
    let mut n = 0;
    for h in handles {
        n += h.join().map_err(|_| "emitter panicked")??;
    }
    Ok(n)
}

/// Emits `per` events from each of `threads` threads at once; returns
/// events/s. For the cases that fill a queue or are not timed.
fn emit_n(engine: &Arc<Engine>, threads: usize, per: usize, topic: &str) -> R<f64> {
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

/// The device's flush latency in `dir`: 500 appends of 64 bytes, each
/// followed by `sync_data`, sorted.
fn flush_latencies(dir: &std::path::Path) -> R<Vec<Duration>> {
    flush_probe(dir, 500)
}

/// `n` appends of 64 bytes in `dir`, each followed by `sync_data`: their
/// latencies, sorted.
fn flush_probe(dir: &std::path::Path, n: u64) -> R<Vec<Duration>> {
    use std::io::Write;
    std::fs::create_dir_all(dir)?;
    let path = dir.join("flush-probe");
    let mut f = std::fs::File::create(&path)?;
    let mut lat = Vec::with_capacity(usize::try_from(n).unwrap_or(0));
    for i in 0..n {
        let t = Instant::now();
        f.write_all(&[i as u8; 64])?;
        f.sync_data()?;
        lat.push(t.elapsed());
    }
    drop(f);
    std::fs::remove_file(&path)?;
    lat.sort();
    Ok(lat)
}

/// B-0: the device's own flush latency (std write plus `sync_data`), the
/// floor under every durable figure.
fn b0() -> R {
    let dir = bench_dir("flush");
    let lat = flush_latencies(&dir)?;
    println!(
        "B-0 device flush (64-byte append + sync_data): p50 {:?}, p99 {:?}",
        pct(&lat, 0.50),
        pct(&lat, 0.99)
    );
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// B-3: the in-process cost of an emit, memory, no pipeline matched (the
/// accept path alone), at 1, 8 and 64 emitters. Nothing is delivered,
/// handled or made durable: it is never an event rate to set beside a
/// broker's, only the overhead of the call. Run it on as many cores as emitters, or a
/// second time on the whole machine: pinned to fewer, it measures the pin
/// set (dev/PLAN-0.7.md section 3).
fn b3() -> R {
    let engine = Arc::new(Engine::builder().workers(1).build()?);
    for threads in [1, 8, 64] {
        let r = emit_throughput(&engine, threads, "bench.none")?;
        println!(
            "B-3 in-process emit overhead, no subscriber, not durable, {threads} emitter(s): {r:>12.0} events/s"
        );
    }
    Ok(())
}

/// B-16: what standby mode costs (D-076): emit to durable acknowledgement
/// on a directory, then on one in standby mode, where every group commit
/// reads the owner file back before it acknowledges.
fn b16() -> R {
    for standby in [false, true] {
        let dir = bench_dir(if standby { "standby" } else { "plain" });
        let engine = Arc::new(
            Engine::builder()
                .dir(&dir)
                .standby(standby)
                .workers(1)
                .build()?,
        );
        let mode = if standby { "standby" } else { "plain  " };
        let mut lat = Vec::with_capacity(2_000);
        for i in 0..2_000u64 {
            let t = Instant::now();
            engine.emit("bench.none", &i.to_le_bytes())?;
            lat.push(t.elapsed());
        }
        lat.sort();
        println!(
            "B-16 {mode} emit to durable ack, 1 emitter: p50 {:?}, p99 {:?}",
            pct(&lat, 0.50),
            pct(&lat, 0.99)
        );
        let r = emit_n(&engine, 64, 1_000, "bench.none")?;
        println!("B-16 {mode} emit, durable, 64 emitters: {r:>12.0} events/s");
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }
    Ok(())
}

/// B-1 and B-2: emit to durable acknowledgement, on disk. B-1 measures the
/// device's flush in the same directory just before, so its target (p50 at
/// most the flush plus 20 us, PLAN 10.1) is judged against the flush of the
/// same disk at the same time.
fn b1_b2() -> R {
    let dir = bench_dir("emit");
    let flush = pct(&flush_latencies(&dir)?, 0.50);
    let engine = Arc::new(Engine::builder().dir(&dir).workers(1).build()?);
    let (warm, run) = window();
    let mut lat = Vec::new();
    let mut i = 0u64;
    let start = Instant::now();
    while start.elapsed() < warm + run {
        let counted = start.elapsed() >= warm;
        let t = Instant::now();
        engine.emit("bench.none", &i.to_le_bytes())?;
        if counted {
            lat.push(t.elapsed());
        }
        i += 1;
    }
    lat.sort();
    let p50 = pct(&lat, 0.50);
    println!(
        "B-1 emit to durable ack, 1 emitter: p50 {p50:?}, p99 {:?}, device flush p50 {flush:?}, above the flush {:?}",
        pct(&lat, 0.99),
        p50.saturating_sub(flush)
    );
    for threads in [8, 64] {
        let r = emit_throughput(&engine, threads, "bench.none")?;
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
    // Batches of 1,000 runs, emitted, then completed, for the window.
    let (warm, run) = window();
    let per: u32 = 1_000;
    let (mut emitted, mut done, mut n) = (Duration::ZERO, Duration::ZERO, 0usize);
    let mut i = 0u64;
    let start = Instant::now();
    while start.elapsed() < warm + run {
        let counted = start.elapsed() >= warm;
        let t = Instant::now();
        for _ in 0..per {
            engine.emit("bench.step", &i.to_le_bytes())?;
            i += 1;
        }
        let e = t.elapsed();
        let t = Instant::now();
        let ran = engine.run_until_idle()?;
        let d = t.elapsed();
        assert_eq!(ran, per as usize);
        if counted {
            emitted += e;
            done += d;
            n += per as usize;
        }
    }
    println!(
        "B-4 one-step run, memory, inline: emit + dispatch {:?}/run, completion {:?}/step, {:.0} runs/s",
        emitted / n as u32,
        done / n as u32,
        rate(n, emitted + done)
    );
    // One run at a time, each emit and each completion timed alone, for the
    // target's p99 (PLAN 10.1: p50 at most 2 us, p99 at most 20 us).
    let (mut emits, mut steps) = (Hist::new(), Hist::new());
    let start = Instant::now();
    while start.elapsed() < warm + run {
        let counted = start.elapsed() >= warm;
        let t = Instant::now();
        engine.emit("bench.step", &i.to_le_bytes())?;
        let e = t.elapsed();
        i += 1;
        let t = Instant::now();
        let ran = engine.run_until_idle()?;
        let d = t.elapsed();
        assert_eq!(ran, 1);
        if counted {
            emits.add(e);
            steps.add(d);
        }
    }
    // The means as well: a clock that counts in 0.1 us steps (Windows) moves
    // a p50 by a whole step for a shift of a few nanoseconds, and a mean of
    // many samples resolves below the step.
    println!(
        "B-4 one-step run, memory, inline, one at a time: emit + dispatch p50 {:?}, emit + dispatch p99 {:?}, emit + dispatch mean {:?}, completion p50 {:?}, completion p99 {:?}, completion mean {:?}",
        emits.pct(0.50),
        emits.pct(0.99),
        emits.mean(),
        steps.pct(0.50),
        steps.pct(0.99),
        steps.mean()
    );
    Ok(())
}

/// B-17: one-step runs on a remote worker over loopback, memory ledgers on
/// both sides (feature `remote`): what a link adds to a dispatch, from the
/// emit to the completion recorded. Batches of 200 runs, emitted and then
/// waited for, for the window; then one run at a time, each timed alone.
#[cfg(feature = "remote")]
fn b17() -> R {
    use events_io::{MonitorEvent, PeerKey, RemoteKey, Rights, SecurityLog};
    let secret = [7u8; 32];
    let owner = Engine::builder()
        .memory()
        .workers(1)
        .listen("127.0.0.1:0")
        .peer_key(PeerKey::new("bench", 1, &secret).rights(Rights::ALL))
        .security_sink(Arc::new(SecurityLog::new()))
        .build()?;
    owner.pipeline(
        Pipeline::new("remote")
            .on("bench.remote")
            .step(Step::new("h")),
    )?;
    let done = Arc::new(AtomicUsize::new(0));
    let d = Arc::clone(&done);
    let _watch = owner.monitor().watch(move |e: &MonitorEvent| {
        if matches!(e, MonitorEvent::StepCompleted { .. }) {
            d.fetch_add(1, Ordering::Release);
        }
    });
    let addr = owner.listening()[0].to_string();
    let worker = Engine::builder()
        .connect(&[&addr], RemoteKey::new(1, &secret))
        .workers(4)
        .build()?;
    worker.handler("h", |_ctx| Ok(()))?;
    let until = |n: usize| -> R {
        let start = Instant::now();
        while done.load(Ordering::Acquire) < n {
            if start.elapsed() > Duration::from_secs(30) {
                return Err("B-17: runs did not complete within 30 s".into());
            }
            thread::yield_now();
        }
        Ok(())
    };
    // The worker is serving once a first run completes.
    owner.emit("bench.remote", b"")?;
    until(1)?;
    let (warm, run) = window();
    let per = 200usize;
    let (mut spent, mut n) = (Duration::ZERO, 0usize);
    let mut target = 1usize;
    let start = Instant::now();
    while start.elapsed() < warm + run {
        let counted = start.elapsed() >= warm;
        let t = Instant::now();
        for i in 0..per {
            owner.emit("bench.remote", &i.to_le_bytes())?;
        }
        target += per;
        until(target)?;
        if counted {
            spent += t.elapsed();
            n += per;
        }
    }
    println!(
        "B-17 one-step run on a remote worker, loopback, memory: {:?}/run in batches of {per}, {:.0} runs/s",
        spent / n as u32,
        rate(n, spent)
    );
    let mut each = Hist::new();
    let start = Instant::now();
    while start.elapsed() < warm + run {
        let counted = start.elapsed() >= warm;
        let t = Instant::now();
        owner.emit("bench.remote", b"")?;
        target += 1;
        until(target)?;
        if counted {
            each.add(t.elapsed());
        }
    }
    println!(
        "B-17 one-step run on a remote worker, loopback, memory, one at a time: p50 {:?}, p99 {:?}, mean {:?}",
        each.pct(0.50),
        each.pct(0.99),
        each.mean()
    );
    worker.shutdown(Duration::from_secs(5))?;
    owner.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// B-5: durable step completions per second alone. Eight workers hold their
/// first step until every run is queued, so the timing starts with the
/// queue full and measures completions, not emits. A run leaves the live
/// count when its end is written, before it is durable, so the timing ends
/// with one more emit, whose durable acknowledgement covers everything the
/// ledger wrote before it.
fn b5() -> R {
    use std::sync::atomic::AtomicBool;
    let dir = bench_dir("complete");
    let engine = Arc::new(Engine::builder().dir(&dir).workers(8).build()?);
    let open = Arc::new(AtomicBool::new(false));
    let o = Arc::clone(&open);
    engine.on("bench.done", move |_ctx| {
        while !o.load(Ordering::Acquire) {
            thread::sleep(Duration::from_micros(100));
        }
        Ok(())
    })?;
    let n = 40_000;
    emit_n(&engine, 64, n / 64, "bench.done")?;
    let start = Instant::now();
    open.store(true, Ordering::Release);
    let deadline = start + Duration::from_secs(120);
    while engine.monitor().snapshot()?.live_runs > 0 {
        if Instant::now() > deadline {
            return Err("completion benchmark timed out".into());
        }
        thread::sleep(Duration::from_millis(2));
    }
    engine.emit("bench.none", b"durable")?;
    let r = rate(n, start.elapsed());
    println!("B-5 step completions, durable, 8 workers, queue full: {r:>10.0} completions/s");
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// B-9: a delay step of zero, then a one-step handler, memory, inline: the
/// timer step's cost (its deadline recorded, armed, fired, completed).
fn b9() -> R {
    let engine = Engine::builder().inline().build()?;
    engine.handler("after", |_ctx| Ok(()))?;
    engine.pipeline(
        Pipeline::new("bench")
            .on("bench.delay")
            .step(Step::delay("wait", Duration::ZERO))
            .step(Step::new("after").run("after")),
    )?;
    let n = 100_000;
    let t = Instant::now();
    for i in 0..n as u64 {
        engine.emit("bench.delay", &i.to_le_bytes())?;
    }
    let ran = engine.run_until_idle()?;
    let took = t.elapsed();
    assert_eq!(ran, n);
    println!(
        "B-9 delay(0) then one step, memory, inline: {:?}/run, {:.0} runs/s",
        took / n as u32,
        rate(n, took)
    );
    Ok(())
}

/// B-10: a one-step run at least once, then at most once, inline: the
/// at-most-once step records its start and waits for it to be durable
/// before its handler runs. In memory that is the entry; on disk, one more
/// flush per step.
fn b10() -> R {
    for durable in [false, true] {
        let dir = bench_dir("effect");
        let mut each = Vec::new();
        for effect in [Effect::AtLeastOnce, Effect::AtMostOnce] {
            let _ = std::fs::remove_dir_all(&dir);
            let engine = if durable {
                Engine::builder().inline().dir(&dir).build()?
            } else {
                Engine::builder().inline().build()?
            };
            engine.handler("h", |_ctx| Ok(()))?;
            engine.pipeline(
                Pipeline::new("bench")
                    .on("bench.effect")
                    .step(Step::new("h").effect(effect)),
            )?;
            let n: u32 = if durable { 2_000 } else { 100_000 };
            for i in 0..u64::from(n) {
                engine.emit("bench.effect", &i.to_le_bytes())?;
            }
            let t = Instant::now();
            assert_eq!(engine.run_until_idle()?, n as usize);
            each.push(t.elapsed() / n);
            drop(engine);
        }
        let _ = std::fs::remove_dir_all(&dir);
        println!(
            "B-10 one step, {}, inline: at least once {:?}/step, at most once {:?}/step",
            if durable { "durable" } else { "memory" },
            each[0],
            each[1]
        );
    }
    Ok(())
}

/// B-11: a handler that builds a write, then the write: through a plain
/// handler that decodes it, then through `Step::db_write` and a
/// `MemoryDatabase`, memory, inline. The difference is the built-in step's
/// own cost plus the map insert and the key kept.
fn b11() -> R {
    let mut each = Vec::new();
    for builtin in [false, true] {
        let db = Arc::new(MemoryDatabase::new());
        let engine = Engine::builder()
            .inline()
            .database(Arc::clone(&db))
            .build()?;
        engine.handler("build", |ctx| {
            ctx.set_output(&Write::upsert("rows", ctx.input(), b"row bytes").encode())?;
            Ok(())
        })?;
        engine.handler("plain", |ctx| {
            let w = Write::decode(ctx.input()).map_err(|e| StepError::permanent(e.to_string()))?;
            ctx.set_output(w.key())?;
            Ok(())
        })?;
        let save = if builtin {
            Step::db_write("save")
        } else {
            Step::new("save").run("plain")
        };
        engine.pipeline(
            Pipeline::new("bench")
                .on("bench.db")
                .step(Step::new("build"))
                .step(save.input("build")),
        )?;
        let n: u32 = 100_000;
        for i in 0..u64::from(n) {
            engine.emit("bench.db", &i.to_le_bytes())?;
        }
        let t = Instant::now();
        assert_eq!(engine.run_until_idle()?, 2 * n as usize);
        each.push(t.elapsed() / n);
        if builtin {
            assert_eq!(db.rows("rows"), n as usize);
        }
    }
    println!(
        "B-11 build a write then apply it, memory, inline: plain handler {:?}/run, db_write {:?}/run",
        each[0], each[1]
    );
    Ok(())
}

/// B-12: a handler that builds an email, then `Step::email` sending it to
/// smtp-net's test server on loopback (plaintext, one pooled connection),
/// memory, inline; against the same pipeline whose second step only
/// decodes the email. The difference is the SMTP transaction, the message
/// build and the keyed `Message-ID`.
#[cfg(feature = "email")]
fn b12() -> R {
    let server = smtp_net::testing::TestServer::builder()
        .record(false)
        .start()?;
    let mut each = Vec::new();
    for builtin in [false, true] {
        let engine = Engine::builder()
            .inline()
            .smtp(server.server(), "example.com")
            .wire_key(&[1; events_io::WIRE_KEY_LEN])
            .build()?;
        engine.handler("build", |ctx| {
            let e = events_io::Email::new("no-reply@example.com", "user@example.org", "Receipt")
                .with_text("Thank you for your order.");
            ctx.set_output(&e.encode())?;
            Ok(())
        })?;
        engine.handler("plain", |ctx| {
            let e = events_io::Email::decode(ctx.input())
                .map_err(|e| StepError::permanent(e.to_string()))?;
            ctx.set_output(e.subject().as_bytes())?;
            Ok(())
        })?;
        let send = if builtin {
            Step::email("send")
        } else {
            Step::new("send").run("plain")
        };
        engine.pipeline(
            Pipeline::new("bench")
                .on("bench.mail")
                .step(Step::new("build"))
                .step(send.input("build")),
        )?;
        let n: u32 = 2_000;
        for i in 0..u64::from(n) {
            engine.emit("bench.mail", &i.to_le_bytes())?;
        }
        let t = Instant::now();
        assert_eq!(engine.run_until_idle()?, 2 * n as usize);
        each.push(t.elapsed() / n);
    }
    println!(
        "B-12 build an email then send it, memory, inline, loopback SMTP: plain handler {:?}/run, email {:?}/run",
        each[0], each[1]
    );
    Ok(())
}

/// B-13: an HTTP step against a server on loopback that answers 200 at
/// once, over plain HTTP and over TLS (one connection and, for TLS, one
/// full handshake per request: D-059), against a handler that does nothing
/// with its input.
#[cfg(feature = "http")]
fn b13() -> R {
    use std::io::{Read, Write};
    use std::net::{IpAddr, Ipv4Addr, TcpListener};

    fn serve<S: Read + Write>(io: &mut S) -> std::io::Result<()> {
        let mut http = http_net::ServerConn::new();
        loop {
            match http.poll().map_err(std::io::Error::other)? {
                http_net::ServerEvent::RequestEnd => break,
                http_net::ServerEvent::NeedInput => {
                    let buf = http.read_buf();
                    let n = io.read(buf)?;
                    if n == 0 {
                        return Ok(());
                    }
                    http.commit(n);
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        http.respond(&http_net::Response::text(200, "ok"), &mut out)
            .map_err(std::io::Error::other)?;
        io.write_all(&out)?;
        io.flush()
    }

    let data =
        |name: &str| std::fs::read(format!("{}/tests/data/{name}", env!("CARGO_MANIFEST_DIR")));
    let tls = tls_net::server_from_pem(&data("http-site.pem")?, &data("http-site.key")?)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    let secure = TcpListener::bind("127.0.0.1:0")?;
    let secure_port = secure.local_addr()?.port();
    std::thread::spawn(move || {
        for mut conn in listener.incoming().flatten() {
            let _ = conn.set_nodelay(true);
            let _ = serve(&mut conn);
        }
    });
    std::thread::spawn(move || {
        for conn in secure.incoming().flatten() {
            let _ = conn.set_nodelay(true);
            let tls = tls.clone();
            std::thread::spawn(move || {
                if let Ok(mut t) = tls.accept_stream(conn) {
                    let _ = serve(&mut t);
                    let _ = t.close();
                }
            });
        }
    });
    let mut each = Vec::new();
    for (what, url) in [
        ("plain", String::new()),
        ("http", format!("http://127.0.0.1:{port}/v1/orders")),
        (
            "https",
            format!("https://localhost:{secure_port}/v1/orders"),
        ),
    ] {
        let egress = events_io::StandardEgress::new()
            .allow(IpAddr::V4(Ipv4Addr::LOCALHOST), 32)
            .with_ports(&[port, secure_port]);
        let engine = Engine::builder()
            .inline()
            .http(
                events_io::HttpConfig::new()
                    .egress(egress)
                    .trust_pem(&data("http-ca.pem")?),
            )
            .security_sink(std::sync::Arc::new(events_io::SecurityLog::new()))
            .wire_key(&[1; events_io::WIRE_KEY_LEN])
            .build()?;
        engine.handler("plain", |_ctx| Ok(()))?;
        let send = if url.is_empty() {
            Step::new("send").run("plain")
        } else {
            Step::http("send", events_io::Http::post(&url))
        };
        engine.pipeline(Pipeline::new("bench").on("bench.http").step(send))?;
        let n: u32 = if what == "https" { 500 } else { 2_000 };
        for i in 0..u64::from(n) {
            engine.emit("bench.http", &i.to_le_bytes())?;
        }
        let t = Instant::now();
        assert_eq!(engine.run_until_idle()?, n as usize);
        each.push((what, t.elapsed() / n));
    }
    println!(
        "B-13 one HTTP step, memory, inline, loopback: {}",
        each.iter()
            .map(|(w, d)| format!("{w} {d:?}/run"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    Ok(())
}

/// B-14: what sealing costs (D-062). One-step runs, memory ledger, inline,
/// with a 1 KiB payload and a 1 KiB output, then 16 KiB of each: plain and
/// sealed. Then the open and replay of 20,000 live runs on disk with 1 KiB
/// payloads, plain and sealed (the fastest of five opens, as R-1).
#[cfg(feature = "seal")]
fn b14() -> R {
    const KEY: [u8; events_io::SEAL_KEY_LEN] = [9; events_io::SEAL_KEY_LEN];
    let mut runs = Vec::new();
    for size in [1024usize, 16 * 1024] {
        for sealed in [false, true] {
            let engine = Engine::builder().inline().seal_key(1, &KEY).build()?;
            let out = vec![7u8; size];
            engine.handler("h", move |ctx| {
                ctx.set_output(&out)?;
                Ok(())
            })?;
            engine.pipeline(
                Pipeline::new("bench")
                    .on("bench.seal")
                    .sealed(sealed)
                    .step(Step::new("h").run("h")),
            )?;
            let payload = vec![3u8; size];
            let n: u32 = 5_000;
            let t = Instant::now();
            for _ in 0..n {
                engine.emit("bench.seal", &payload)?;
            }
            assert_eq!(engine.run_until_idle()?, n as usize);
            let what = if sealed { "sealed" } else { "plain" };
            runs.push(format!(
                "{} KiB {what} {:?}/run",
                size / 1024,
                t.elapsed() / n
            ));
        }
    }
    println!(
        "B-14 one step, payload and output each: {}",
        runs.join(", ")
    );
    let mut opens = Vec::new();
    for sealed in [false, true] {
        let dir = bench_dir("seal");
        let n = 20_000u32;
        let open = || {
            Engine::builder()
                .dir(&dir)
                .inline()
                .seal_key(1, &KEY)
                .build()
        };
        {
            let engine = open()?;
            engine.handler("h", |_ctx| Ok(()))?;
            engine.pipeline(
                Pipeline::new("bench")
                    .on("bench.seal")
                    .sealed(sealed)
                    .step(Step::new("h").run("h")),
            )?;
            let payload = vec![3u8; 1024];
            for _ in 0..n {
                engine.emit("bench.seal", &payload)?;
            }
        }
        let mut opened = Duration::MAX;
        for _ in 0..5 {
            let t = Instant::now();
            drop(open()?);
            opened = opened.min(t.elapsed());
        }
        let what = if sealed { "sealed" } else { "plain" };
        opens.push(format!("{what} {opened:?}"));
        let _ = std::fs::remove_dir_all(&dir);
    }
    println!(
        "B-14 open and replay 20000 live runs, 1 KiB payloads: {}",
        opens.join(", ")
    );
    Ok(())
}

/// B-15: what the tenant quota costs (D-065). Emits of one-step runs in
/// memory, inline, each with a `tenant` header (one of 64), timed through
/// `send` and then through running them: no quota, then a quota that never
/// refuses.
fn b15() -> R {
    let tenants: Vec<Vec<u8>> = (0..64u32)
        .map(|i| format!("tenant-{i}").into_bytes())
        .collect();
    let mut each = Vec::new();
    for quota in [false, true] {
        let mut b = Engine::builder().inline();
        if quota {
            b = b.tenant_quota(1_000_000);
        }
        let engine = b.build()?;
        engine.on("bench.quota", |_ctx| Ok(()))?;
        let n = 50_000usize;
        let t = Instant::now();
        for i in 0..n {
            engine
                .emit_with("bench.quota", b"")
                .header("tenant", &tenants[i % tenants.len()])
                .send()?;
        }
        let emitted = t.elapsed();
        let t = Instant::now();
        assert_eq!(engine.run_until_idle()?, n);
        let ran = t.elapsed();
        let what = if quota { "quota" } else { "none" };
        each.push(format!(
            "{what}: emit {:?}, run {:?}",
            emitted / u32::try_from(n)?,
            ran / u32::try_from(n)?
        ));
    }
    println!(
        "B-15 emit with a tenant header, memory, inline: {}",
        each.join("; ")
    );
    Ok(())
}

/// C-1: defining a cron pipeline, again and again: one whose expression
/// fires (12 March on a Sunday, ticks years apart), and the worst case, one
/// that never fires and is refused after a search of the whole 400-year
/// cycle.
fn c1() -> R {
    let engine = Engine::builder().inline().build()?;
    engine.handler("h", |_ctx| Ok(()))?;
    let n = 10_000u32;
    for (what, expr) in [("fires", "33 2 12 3 */7"), ("never fires", "0 0 30 2 *")] {
        let p = Pipeline::new("c").cron(expr).step(Step::new("h"));
        let t = Instant::now();
        for _ in 0..n {
            let _ = engine.pipeline(p.clone());
        }
        println!(
            "C-1 define a cron pipeline, {what} ({expr}): {:?}/define",
            t.elapsed() / n
        );
    }
    Ok(())
}

/// B-8: three-step pipeline runs, durable, end to end with workers.
/// Sixteen emitters each wait for their run's durable acknowledgement, so
/// the rate follows the device's flush: the flush is measured in the same
/// directory just before and just after, and printed with the rate, so a
/// run on a slowed disk shows as one (benches/ab: `FLUSH`). The emitters
/// run for the warm-up and every run it started finishes; then they run for
/// the counted part, and the clock stops when the last run's completion is
/// durable: once no run is live, one more emit, whose durable
/// acknowledgement covers everything the ledger wrote before it.
fn b8() -> R {
    let dir = bench_dir("pipeline");
    let mut flush = flush_probe(&dir, 250)?;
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
    let settle = |runs: usize| -> R {
        let deadline = Instant::now() + Duration::from_secs(120);
        while finished.load(Ordering::Relaxed) < runs || engine.monitor().snapshot()?.live_runs > 0
        {
            if Instant::now() > deadline {
                return Err("pipeline benchmark timed out".into());
            }
            thread::sleep(Duration::from_micros(200));
        }
        Ok(())
    };
    let (warm, run) = window();
    let warmed = emit_for(&engine, 16, "bench.run", warm)?;
    settle(warmed)?;
    let start = Instant::now();
    let n = emit_for(&engine, 16, "bench.run", run)?;
    settle(warmed + n)?;
    engine.emit("bench.none", b"durable")?;
    let r = rate(n, start.elapsed());
    drop(engine);
    flush.extend(flush_probe(&dir, 250)?);
    flush.sort();
    println!(
        "B-8 3-step pipeline runs, durable, 8 workers, 16 emitters: {r:>9.0} runs/s, device flush p50 {:?}, device flush p99 {:?}",
        pct(&flush, 0.50),
        pct(&flush, 0.99)
    );
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// R-1: open and replay a ledger holding live runs, at about 300,000 and
/// 1,000,000 entries (PLAN 10.1: at most 1 s per million), then the first
/// task's dispatch after the open (at most 50 ms).
fn r1() -> R {
    for n in [100_000, 333_334] {
        r1_at(n)?;
    }
    Ok(())
}

fn r1_at(n: usize) -> R {
    use std::sync::OnceLock;
    let dir = bench_dir("recover");
    {
        let engine = Arc::new(
            Engine::builder()
                .dir(&dir)
                .max_in_flight(n)
                .inline()
                .build()?,
        );
        engine.on("bench.live", |_ctx| Ok(()))?;
        emit_n(&engine, 16, n / 16, "bench.live")?;
        // Dropped with every run still waiting for its step.
    }
    // The fastest of five opens: the first reads the ledger from the disk,
    // the others from the page cache, so the replay itself is measured.
    let mut opened = Duration::MAX;
    for _ in 0..4 {
        let t = Instant::now();
        drop(
            Engine::builder()
                .dir(&dir)
                .max_in_flight(n)
                .inline()
                .build()?,
        );
        opened = opened.min(t.elapsed());
    }
    let t = Instant::now();
    let engine = Engine::builder()
        .dir(&dir)
        .max_in_flight(n)
        .inline()
        .build()?;
    let opened = opened.min(t.elapsed());
    println!(
        "R-1 open and replay {n} live runs (about {} entries): {opened:?}",
        n * 3
    );
    drop(engine);
    // With a worker: from the open's return to the first handler call. The
    // handler is registered right after the open, as an application does.
    let engine = Engine::builder()
        .dir(&dir)
        .max_in_flight(n)
        .workers(1)
        .build()?;
    let opened_at = Instant::now();
    let first: Arc<OnceLock<Instant>> = Arc::default();
    let f = Arc::clone(&first);
    engine.on("bench.live", move |_ctx| {
        let _ = f.set(Instant::now());
        Ok(())
    })?;
    let deadline = opened_at + Duration::from_secs(30);
    let first_at = loop {
        if let Some(t) = first.get() {
            break *t;
        }
        if Instant::now() > deadline {
            return Err("no task dispatched after the open".into());
        }
        thread::sleep(Duration::from_micros(200));
    };
    println!(
        "R-1 first task after the open, {n} live runs: {:?}",
        first_at.duration_since(opened_at)
    );
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// I-1: wake-ups of an idle engine, with no work and no timers (target 0 a
/// minute). Counts the context switches of every thread but this one, from
/// `/proc`, over 20 seconds, for a memory engine and a durable one.
/// Linux only: std has no other way to read them.
fn i1() -> R {
    #[cfg(target_os = "linux")]
    {
        /// Context switches of every thread but those in `skip`, and how
        /// many threads were read.
        fn switches(skip: &[String]) -> R<(u64, usize)> {
            let (mut total, mut threads) = (0, 0);
            for task in std::fs::read_dir("/proc/self/task")? {
                let task = task?;
                if skip.iter().any(|s| task.file_name() == s.as_str()) {
                    continue;
                }
                let status = std::fs::read_to_string(task.path().join("status"))?;
                threads += 1;
                for line in status.lines() {
                    if let Some(v) = line
                        .strip_prefix("voluntary_ctxt_switches:")
                        .or_else(|| line.strip_prefix("nonvoluntary_ctxt_switches:"))
                    {
                        total += v.trim().parse::<u64>()?;
                    }
                }
            }
            Ok((total, threads))
        }
        /// This thread's id under /proc/self/task.
        fn tid() -> R<String> {
            Ok(std::fs::read_link("/proc/thread-self")?
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default())
        }
        let me = tid()?;
        // The control: a thread that wakes every 100 ms, counted alone, must
        // read about 600 a minute, or the count is not working.
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let control = {
            let stop = Arc::clone(&stop);
            thread::spawn(move || -> Result<(), String> {
                tx.send(tid().map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(100));
                }
                Ok(())
            })
        };
        let control_tid = rx.recv()?;
        let only_control = |all: (u64, usize), others: (u64, usize)| all.0 - others.0;
        let all_before = switches(std::slice::from_ref(&me))?;
        let skip = [me.clone(), control_tid.clone()];
        let others_before = switches(&skip)?;
        thread::sleep(Duration::from_secs(5));
        let all_after = switches(std::slice::from_ref(&me))?;
        let others_after = switches(&skip)?;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        control.join().map_err(|_| "control thread panicked")??;
        let control_wakes =
            only_control(all_after, others_after) - only_control(all_before, others_before);
        println!(
            "I-1 control, a thread sleeping 100 ms at a time: {} wake-ups/min (about 600 expected)",
            control_wakes * 12
        );
        let dir = bench_dir("idle");
        for durable in [false, true] {
            let builder = Engine::builder();
            let engine = if durable {
                builder.dir(&dir).build()?
            } else {
                builder.build()?
            };
            engine.on("bench.idle", |_ctx| Ok(()))?;
            thread::sleep(Duration::from_secs(2));
            let skip = std::slice::from_ref(&me);
            let (before, threads) = switches(skip)?;
            thread::sleep(Duration::from_secs(20));
            let woke = switches(skip)?.0 - before;
            let kind = if durable { "durable" } else { "memory" };
            println!(
                "I-1 idle engine, {kind}, defaults: {} wake-ups/min over {threads} engine threads",
                woke * 3
            );
            drop(engine);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[cfg(not(target_os = "linux"))]
    println!("I-1 idle engine: not measured here; it reads /proc, so it needs Linux");
    Ok(())
}

/// B-6 and B-7: a heartbeat's cost inside a running handler, and a
/// checkpoint's latency on the durable engine (target: one flush share; B-0
/// is the flush).
fn b6_b7() -> R {
    let dir = bench_dir("checkpoint");
    let engine = Engine::builder().dir(&dir).workers(2).build()?;
    let beats = 10_000_000u32;
    let checkpoints = 500usize;
    // The heartbeat loop's time, and each checkpoint's.
    type Lease = Option<(Duration, Vec<Duration>)>;
    let out: Arc<Mutex<Lease>> = Arc::default();
    let o = Arc::clone(&out);
    engine.on("bench.lease", move |ctx| {
        let t = Instant::now();
        for _ in 0..beats {
            ctx.heartbeat()?;
        }
        let beat = t.elapsed();
        let mut lat = Vec::with_capacity(checkpoints);
        for i in 0..checkpoints as u64 {
            let t = Instant::now();
            ctx.checkpoint(&i.to_le_bytes())?;
            lat.push(t.elapsed());
        }
        *o.lock()
            .map_err(|_| events_io::StepError::permanent("poisoned"))? = Some((beat, lat));
        Ok(())
    })?;
    engine.emit("bench.lease", b"")?;
    let deadline = Instant::now() + Duration::from_secs(120);
    let (beat, mut lat) = loop {
        if let Some(r) = out.lock().map_err(|_| "poisoned")?.take() {
            break r;
        }
        if Instant::now() > deadline {
            return Err("lease benchmark timed out".into());
        }
        thread::sleep(Duration::from_millis(5));
    };
    lat.sort();
    println!(
        "B-6 heartbeat in a running handler: {:.1} ns each ({beats} calls)",
        beat.as_nanos() as f64 / f64::from(beats)
    );
    println!(
        "B-7 checkpoint (8 bytes), durable, one at a time: p50 {:?}, p99 {:?}",
        pct(&lat, 0.5),
        pct(&lat, 0.99)
    );
    engine.shutdown(Duration::from_secs(5))?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// One frozen attempt as R-2 sees it.
#[derive(Default, Clone, Copy)]
struct Freeze {
    /// The frozen attempt's last heartbeat.
    beat: Option<Instant>,
    /// When it saw its task fenced (it spins on `is_fenced`, so this is
    /// within microseconds of the verdict).
    fenced: Option<Instant>,
    /// When the replacement attempt started.
    resumed: Option<Instant>,
}

/// R-2 and R-3: a worker that freezes after a sub-task and a checkpoint.
/// R-2 is the verdict's lateness past the heartbeat timeout (target: within
/// the probe timeout, 2 s) and the time from the verdict to the step running
/// again (target: 10 ms). R-3 is how many recorded sub-tasks ran again
/// (target: 0).
fn r2_r3() -> R {
    let dir = bench_dir("monitor");
    let heartbeat = Duration::from_millis(100);
    let engine = Engine::builder().dir(&dir).workers(4).build()?;
    let n = 40;
    let seen: Arc<Mutex<Vec<Freeze>>> = Arc::new(Mutex::new(vec![Freeze::default(); n]));
    let subtasks = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let (s, sub, fin) = (
        Arc::clone(&seen),
        Arc::clone(&subtasks),
        Arc::clone(&finished),
    );
    engine.handler("freeze", move |ctx| {
        let i = usize::from(ctx.input()[0]);
        ctx.subtask("copy", |_| {
            sub.fetch_add(1, Ordering::Relaxed);
            Ok(vec![1])
        })?;
        let poisoned = |_| events_io::StepError::permanent("poisoned");
        if ctx.resume().is_some() {
            let now = Instant::now();
            s.lock().map_err(poisoned)?[i].resumed = Some(now);
            fin.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        ctx.checkpoint(b"copied")?;
        ctx.heartbeat()?;
        let beat = Instant::now();
        while !ctx.is_fenced() {
            thread::yield_now();
        }
        let fenced = Instant::now();
        let mut all = s.lock().map_err(poisoned)?;
        all[i].beat = Some(beat);
        all[i].fenced = Some(fenced);
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("freeze").on("bench.freeze").step(
            Step::new("freeze")
                .run("freeze")
                .heartbeat_timeout(heartbeat),
        ),
    )?;
    for i in 0..n {
        let want = i + 1;
        engine.emit("bench.freeze", &[i as u8])?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while finished.load(Ordering::Relaxed) < want {
            if Instant::now() > deadline {
                return Err("monitor benchmark timed out".into());
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
    // The frozen attempts record their figures after the replacement may
    // have started: wait for all of them.
    let deadline = Instant::now() + Duration::from_secs(30);
    let all = loop {
        let all = seen.lock().map_err(|_| "poisoned")?.clone();
        if all
            .iter()
            .all(|f| f.fenced.is_some() && f.resumed.is_some())
        {
            break all;
        }
        if Instant::now() > deadline {
            return Err("the frozen attempts never saw their fence".into());
        }
        thread::sleep(Duration::from_millis(1));
    };
    let mut late = Vec::with_capacity(n);
    let mut replace = Vec::with_capacity(n);
    for f in &all {
        let (Some(beat), Some(fenced), Some(resumed)) = (f.beat, f.fenced, f.resumed) else {
            continue;
        };
        late.push(fenced.saturating_duration_since(beat + heartbeat));
        replace.push(resumed.saturating_duration_since(fenced));
    }
    late.sort();
    replace.sort();
    println!(
        "R-2 verdict past the heartbeat timeout ({heartbeat:?}), {n} frozen workers: p50 {:?}, p99 {:?}, max {:?}",
        pct(&late, 0.5),
        pct(&late, 0.99),
        pct(&late, 1.0)
    );
    println!(
        "R-2 verdict to the step running again, durable: p50 {:?}, p99 {:?}, max {:?}",
        pct(&replace, 0.5),
        pct(&replace, 0.99),
        pct(&replace, 1.0)
    );
    println!(
        "R-3 sub-tasks run again after a replacement: {}",
        subtasks.load(Ordering::Relaxed) - n
    );
    engine.shutdown(Duration::from_secs(5))?;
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
    // `EVENTS_IO_BENCH_ONLY=r1,b4` runs only those cases.
    let only = std::env::var("EVENTS_IO_BENCH_ONLY").unwrap_or_default();
    type Case = (&'static str, fn() -> R);
    let mut cases: Vec<Case> = vec![
        ("b0", b0),
        ("b3", b3),
        ("b4", b4),
        ("b1", b1_b2),
        ("b5", b5),
        ("b8", b8),
        ("r1", r1),
        ("b6", b6_b7),
        ("r2", r2_r3),
        ("b9", b9),
        ("c1", c1),
        ("b10", b10),
        ("b11", b11),
        ("b15", b15),
        ("b16", b16),
        ("i1", i1),
    ];
    // The cases behind a feature.
    let featured: &[Case] = &[
        #[cfg(feature = "email")]
        ("b12", b12),
        #[cfg(feature = "http")]
        ("b13", b13),
        #[cfg(feature = "seal")]
        ("b14", b14),
        #[cfg(feature = "remote")]
        ("b17", b17),
    ];
    cases.extend_from_slice(featured);
    for (name, case) in cases {
        if only.is_empty() || only.split(',').any(|o| o == name) {
            case()?;
        }
    }
    Ok(())
}
