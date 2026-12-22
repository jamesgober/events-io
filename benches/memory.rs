//! Memory and allocation measurements against dev/PLAN.md 10.1 (M-1) and
//! 5.2 (no allocation on the dispatch, heartbeat and completion paths for
//! small payloads). A binary of its own because it counts every allocation
//! through a global allocator, which would slow the timing benchmarks in
//! `engine.rs`.
//!
//! Run with `cargo bench --bench memory`.
//!
//! The counting allocator is the one place in the repository with unsafe
//! code: implementing `GlobalAlloc` requires it. It only forwards to the
//! system allocator and adds to two counters. The library itself stays
//! `#![forbid(unsafe_code)]` (D-004); this is a benchmark, never shipped.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use events_io::Engine;

type R<T = ()> = Result<T, Box<dyn Error>>;

/// Counts the allocations made and the bytes held.
struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static HELD: AtomicU64 = AtomicU64::new(0);

// SAFETY: every call forwards to `System` with the caller's arguments
// unchanged; the counters do not touch the memory.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        HELD.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: as the caller promised for `layout`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: `ptr` came from `alloc` above with this `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        HELD.fetch_add(new_size as u64, Ordering::Relaxed);
        HELD.fetch_sub(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: as the caller promised for `ptr` and `layout`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn allocations() -> u64 {
    ALLOCATIONS.load(Ordering::Relaxed)
}

fn held() -> u64 {
    HELD.load(Ordering::Relaxed)
}

/// M-1: memory held per run in flight, memory engine, inline (the runs wait
/// for `run_until_idle`, so they stay in flight). Measured at two payload
/// sizes, and reported with the payload taken out (target: at most 1 KiB
/// plus payloads and outputs).
fn m1() -> R {
    for size in [8usize, 1024] {
        let engine = Engine::builder().inline().build()?;
        engine.on("bench.held", |_ctx| Ok(()))?;
        let payload = vec![7u8; size];
        // Warm up, so the first runs' table growth is not counted alone.
        for _ in 0..1_000 {
            engine.emit("bench.held", &payload)?;
        }
        engine.run_until_idle()?;
        let n = 100_000u64;
        let before = held();
        for _ in 0..n {
            engine.emit("bench.held", &payload)?;
        }
        let per_run = held().saturating_sub(before) / n;
        println!(
            "M-1 memory per run in flight, memory, inline, {size}-byte payload: {per_run} bytes/run, {} bytes/run besides the payload",
            per_run.saturating_sub(size as u64)
        );
        engine.run_until_idle()?;
    }
    Ok(())
}

/// A-1: allocations per operation on the paths PLAN 5.2 says allocate
/// nothing for small payloads (8 bytes here): an emit with no pipeline, an
/// emit that starts and dispatches a one-step run, its completion, and a
/// heartbeat in a running handler.
fn a1() -> R {
    let n = 10_000u64;

    let engine = Engine::builder().workers(1).build()?;
    for i in 0..1_000u64 {
        engine.emit("bench.none", &i.to_le_bytes())?;
    }
    let before = allocations();
    for i in 0..n {
        engine.emit("bench.none", &i.to_le_bytes())?;
    }
    let emit = (allocations() - before) as f64 / n as f64;
    drop(engine);

    let engine = Engine::builder().inline().build()?;
    engine.on("bench.step", |_ctx| Ok(()))?;
    for i in 0..1_000u64 {
        engine.emit("bench.step", &i.to_le_bytes())?;
    }
    engine.run_until_idle()?;
    let before = allocations();
    for i in 0..n {
        engine.emit("bench.step", &i.to_le_bytes())?;
    }
    let dispatch = (allocations() - before) as f64 / n as f64;
    let before = allocations();
    engine.run_until_idle()?;
    let complete = (allocations() - before) as f64 / n as f64;
    drop(engine);

    // Heartbeats: the handler counts its own loop, with the engine's
    // other threads quiet (one worker, no other work).
    let engine = Engine::builder().workers(1).build()?;
    let done = Arc::new(AtomicBool::new(false));
    let beat = Arc::new(AtomicU64::new(u64::MAX));
    let (d, b) = (Arc::clone(&done), Arc::clone(&beat));
    let beats = 100_000u64;
    engine.on("bench.beat", move |ctx| {
        for _ in 0..1_000 {
            ctx.heartbeat()?;
        }
        let before = allocations();
        for _ in 0..beats {
            ctx.heartbeat()?;
        }
        b.store(allocations() - before, Ordering::Relaxed);
        d.store(true, Ordering::Release);
        Ok(())
    })?;
    engine.emit("bench.beat", b"x")?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done.load(Ordering::Acquire) {
        if Instant::now() > deadline {
            return Err("heartbeat benchmark timed out".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
    let heartbeat = beat.load(Ordering::Relaxed) as f64 / beats as f64;

    println!(
        "A-1 allocations per operation, memory, 8-byte payload: emit with no pipeline {emit:.2} allocs, emit and dispatch of a one-step run {dispatch:.2} allocs, completion {complete:.2} allocs, heartbeat {heartbeat:.4} allocs"
    );
    Ok(())
}

fn main() -> R {
    // `cargo test --benches` runs this with `--bench` absent: skip quietly.
    if !std::env::args().any(|a| a == "--bench") {
        return Ok(());
    }
    println!(
        "events-io {} on {} {}",
        events_io::VERSION,
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    let only = std::env::var("EVENTS_IO_BENCH_ONLY").unwrap_or_default();
    type Case = (&'static str, fn() -> R);
    let cases: [Case; 2] = [("m1", m1), ("a1", a1)];
    for (name, case) in cases {
        if only.is_empty() || only.split(',').any(|o| o == name) {
            case()?;
        }
    }
    Ok(())
}
