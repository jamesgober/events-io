use crate::locks::Mutex;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use super::*;
use crate::{
    error::{CtxError, FileError},
    ledger::tests::{TempDir, reopened},
    pipeline::{CatchUp, Retry, Step, cron::Cron},
};

type R = Result<(), Box<dyn std::error::Error>>;

fn inline() -> Result<Engine, OpenError> {
    Engine::builder().inline().build()
}

/// An inline engine on `dir`, built again while another test's child
/// process still holds the lock a dropped engine let go of.
fn at_dir(dir: &TempDir) -> Result<Engine, OpenError> {
    reopened(|| Engine::builder().inline().dir(dir.path()).build())
}

fn now_retry() -> Retry {
    Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)
}

#[test]
fn test_on_runs_a_handler_with_the_event_in_its_context() -> R {
    let engine = inline()?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    engine.on("user.*", move |ctx| {
        let mut s = s.lock().map_err(|_| StepError::permanent("poisoned"))?;
        s.push((
            ctx.topic().to_owned(),
            ctx.input().to_vec(),
            ctx.header("tenant").map(<[u8]>::to_vec),
            ctx.step().to_owned(),
            ctx.attempt(),
            ctx.idempotency_key().step(),
            ctx.run_id(),
            ctx.event_id(),
        ));
        Ok(())
    })?;
    let e = engine
        .emit_with("user.signed_up", b"{\"id\":1}")
        .header("tenant", b"acme")
        .send()?;
    assert_eq!(e.runs.len(), 1);
    assert_eq!(engine.run_until_idle()?, 1);
    let s = seen.lock().map_err(|_| "poisoned")?;
    assert_eq!(s.len(), 1);
    let (topic, input, tenant, step, attempt, key_step, run, event) = s[0].clone();
    assert_eq!(topic, "user.signed_up");
    assert_eq!(input, b"{\"id\":1}");
    assert_eq!(tenant.as_deref(), Some(&b"acme"[..]));
    assert_eq!(step, "run");
    assert_eq!(attempt, 1);
    assert_eq!(key_step, 0);
    assert_eq!(run, e.runs[0]);
    assert_eq!(event, e.event);
    assert_eq!(engine.inner().counts(), (0, 0));
    // A topic no pipeline matches is recorded with no runs.
    assert!(engine.emit("other", b"")?.runs.is_empty());
    Ok(())
}

#[test]
fn test_a_dag_runs_each_step_once_in_dependency_order() -> R {
    let engine = inline()?;
    let order = Arc::new(Mutex::new(Vec::new()));
    for name in ["fetch", "thumbs", "index", "notify"] {
        let o = Arc::clone(&order);
        engine.handler(name, move |ctx| {
            o.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push(ctx.step().to_owned());
            match ctx.step() {
                "fetch" => ctx.set_output(b"listing-42")?,
                "thumbs" => {
                    // Its input is fetch's output.
                    let out = [ctx.input(), b"/thumbs"].concat();
                    ctx.set_output(&out)?;
                }
                "index" => ctx.set_output(b"indexed")?,
                _ => {
                    assert_eq!(ctx.output_of("thumbs"), Some(&b"listing-42/thumbs"[..]));
                    assert_eq!(ctx.output_of("index"), Some(&b"indexed"[..]));
                    assert_eq!(ctx.output_of("nope"), None);
                    assert_eq!(ctx.input(), b"payload");
                }
            }
            Ok(())
        })?;
    }
    engine.pipeline(
        Pipeline::new("listing")
            .on("listing.published")
            .step(Step::new("fetch").run("fetch"))
            .step(
                Step::new("thumbs")
                    .run("thumbs")
                    .after(["fetch"])
                    .input("fetch"),
            )
            .step(Step::new("index").run("index").after(["fetch"]))
            .step(Step::new("notify").run("notify").after(["thumbs", "index"])),
    )?;
    engine.emit("listing.published", b"payload")?;
    assert_eq!(engine.run_until_idle()?, 4);
    let o = order.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(o.first().map(String::as_str), Some("fetch"));
    assert_eq!(o.last().map(String::as_str), Some("notify"));
    assert_eq!(o.len(), 4);
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_temporary_failures_retry_then_succeed_and_panics_count_as_temporary() -> R {
    let engine = Engine::builder()
        .inline()
        .policy(Policy::new().retries(now_retry()))
        .build()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.on("flaky", move |ctx| {
        let n = c.fetch_add(1, Ordering::SeqCst) + 1;
        assert_eq!(ctx.attempt(), n);
        match n {
            1 => Err(StepError::retry("timeout")),
            2 => panic!("boom"),
            _ => Ok(()),
        }
    })?;
    engine.emit("flaky", b"")?;
    let ran = engine.run_until_idle()?;
    assert_eq!(ran, 3);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert!(engine.dead_letters().list()?.is_empty());
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_exhausted_retries_and_permanent_failures_dead_letter_then_replay_and_discard() -> R {
    let engine = Engine::builder()
        .inline()
        .policy(Policy::new().retries(now_retry()))
        .build()?;
    let fixed = Arc::new(AtomicU32::new(0));
    let f = Arc::clone(&fixed);
    engine.on("always", move |_ctx| {
        if f.load(Ordering::SeqCst) == 1 {
            Ok(())
        } else {
            Err(StepError::retry("down"))
        }
    })?;
    engine.on("bad", |_ctx| Err(StepError::permanent("bad input")))?;
    let a = engine.emit("always", b"")?.runs[0];
    let b = engine.emit("bad", b"")?.runs[0];
    assert_eq!(engine.run_until_idle()?, 4);
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead.len(), 2);
    let da = dead.iter().find(|d| d.run == a).ok_or("a not dead")?;
    assert_eq!(da.attempts, 3);
    assert_eq!(da.step, "run");
    assert_eq!(da.pipeline, "on:always");
    assert!(da.reason.contains("down") && da.reason.contains("3 attempts"));
    let db = dead.iter().find(|d| d.run == b).ok_or("b not dead")?;
    assert_eq!(db.attempts, 1);
    assert_eq!(engine.inner().counts(), (0, 2));

    fixed.store(1, Ordering::SeqCst);
    engine.dead_letters().replay(a)?;
    assert_eq!(engine.run_until_idle()?, 1);
    engine.dead_letters().discard(b)?;
    assert!(engine.dead_letters().list()?.is_empty());
    assert_eq!(engine.inner().counts(), (0, 0));
    assert!(matches!(
        engine.dead_letters().replay(b),
        Err(DeadLetterError::UnknownRun { .. })
    ));
    assert!(matches!(
        engine.dead_letters().discard(a),
        Err(DeadLetterError::UnknownRun { .. })
    ));
    Ok(())
}

#[test]
fn test_retry_after_waits_for_its_time() -> R {
    let engine = inline()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.on("later", move |_ctx| {
        c.fetch_add(1, Ordering::SeqCst);
        Err(StepError::retry_after(
            Duration::from_secs(3600),
            "rate limited",
        ))
    })?;
    engine.emit("later", b"")?;
    assert_eq!(engine.run_until_idle()?, 1);
    assert_eq!(engine.run_until_idle()?, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(engine.inner().counts(), (1, 0));
    Ok(())
}

#[test]
fn test_dedupe_key_starts_runs_once_and_survives_a_restart() -> R {
    let dir = TempDir::new("eng-dedupe");
    let first = {
        let engine = at_dir(&dir)?;
        engine.on("pay", |_ctx| Ok(()))?;
        let first = engine.emit_with("pay", b"1").key(b"k1").send()?;
        let again = engine.emit_with("pay", b"2").key(b"k1").send()?;
        assert!(!first.duplicate && again.duplicate);
        assert_eq!((again.event, &again.runs), (first.event, &first.runs));
        let other = engine.emit_with("pay", b"3").key(b"k2").send()?;
        assert_ne!(other.event, first.event);
        assert_eq!(engine.run_until_idle()?, 2);
        engine.shutdown(Duration::from_secs(1))?;
        first
    };
    let engine = at_dir(&dir)?;
    engine.on("pay", |_ctx| Ok(()))?;
    let again = engine.emit_with("pay", b"").key(b"k1").send()?;
    assert!(again.duplicate);
    assert_eq!((again.event, again.runs), (first.event, first.runs));
    assert_eq!(engine.run_until_idle()?, 0);
    Ok(())
}

#[test]
fn test_dedupe_window_expires() -> R {
    let engine = Engine::builder()
        .inline()
        .dedupe_window(Duration::ZERO)
        .build()?;
    let first = engine.emit_with("t", b"").key(b"k").send()?;
    std::thread::sleep(Duration::from_millis(5));
    let second = engine.emit_with("t", b"").key(b"k").send()?;
    assert!(!second.duplicate);
    assert_ne!(first.event, second.event);
    Ok(())
}

#[test]
fn test_follow_up_events_are_sent_once_and_keep_the_run_open_until_sent() -> R {
    let engine = inline()?;
    let got = Arc::new(AtomicUsize::new(0));
    let g = Arc::clone(&got);
    engine.on("order.placed", |ctx| {
        let body = ctx.input().to_vec();
        ctx.emit("order.ship", &body)?;
        ctx.emit("order.bill", b"x")?;
        Ok(())
    })?;
    engine.on("order.*", move |ctx| {
        if ctx.topic() != "order.placed" {
            g.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    })?;
    engine.emit("order.placed", b"o1")?;
    // order.placed matches both pipelines; the follow-ups match order.*.
    assert_eq!(engine.run_until_idle()?, 4);
    assert_eq!(got.load(Ordering::SeqCst), 2);
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_ctx_limits() -> R {
    let engine = inline()?;
    engine.on("lim", |ctx| {
        assert!(matches!(
            ctx.set_output(&vec![0; MAX_OUTPUT + 1]),
            Err(CtxError::TooLarge { .. })
        ));
        assert!(matches!(
            ctx.emit("Bad Topic", b""),
            Err(CtxError::InvalidTopic { .. })
        ));
        for _ in 0..MAX_EMITS {
            ctx.emit("sink", b"")?;
        }
        assert!(matches!(
            ctx.emit("sink", b""),
            Err(CtxError::TooManyEmits { .. })
        ));
        Err(StepError::permanent("discard the follow-ups"))
    })?;
    engine.emit("lim", b"")?;
    engine.run_until_idle()?;
    assert_eq!(engine.inner().counts(), (0, 1));
    Ok(())
}

#[test]
fn test_emit_refusals() -> R {
    let engine = Engine::builder().inline().max_in_flight(1).build()?;
    engine.on("x", |_ctx| Ok(()))?;
    assert!(matches!(
        engine.emit("Bad", b""),
        Err(EmitError::InvalidTopic { .. })
    ));
    assert!(matches!(
        engine.emit("x", &vec![0; MAX_PAYLOAD + 1]),
        Err(EmitError::TooLarge { .. })
    ));
    assert!(matches!(
        engine.emit_with("x", b"").key(&[0; MAX_KEY + 1]).send(),
        Err(EmitError::TooLarge { .. })
    ));
    assert!(matches!(
        engine.emit_with("x", b"").header("bad name", b"").send(),
        Err(EmitError::InvalidHeader { .. })
    ));
    assert!(matches!(
        engine
            .emit_with("x", b"")
            .header("h", &vec![0; MAX_HEADER_VALUE + 1])
            .send(),
        Err(EmitError::TooLarge { .. })
    ));
    let mut b = engine.emit_with("x", b"");
    for _ in 0..=MAX_HEADERS {
        b = b.header("h", b"");
    }
    assert!(matches!(b.send(), Err(EmitError::InvalidHeader { .. })));
    assert!(matches!(
        engine.emit_with("none", b"").strict().send(),
        Err(EmitError::NoPipeline { .. })
    ));
    engine.emit("x", b"")?;
    assert!(matches!(
        engine.emit("x", b""),
        Err(EmitError::Busy { limit: 1 })
    ));
    engine.run_until_idle()?;
    engine.emit("x", b"")?;
    assert!(matches!(
        Engine::memory()?.run_until_idle(),
        Err(RunError::NotInline)
    ));
    Ok(())
}

#[test]
fn test_define_errors_and_versions() -> R {
    let engine = inline()?;
    engine.handler("h", |_ctx| Ok(()))?;
    assert!(matches!(
        engine.handler("h", |_ctx| Ok(())),
        Err(DefineError::DuplicateHandler { .. })
    ));
    assert!(matches!(
        engine.handler("bad name", |_ctx| Ok(())),
        Err(DefineError::InvalidName { .. })
    ));
    assert!(matches!(
        engine.pipeline(
            Pipeline::new("p")
                .on("x")
                .step(Step::new("a").run("missing"))
        ),
        Err(DefineError::UnknownHandler { .. })
    ));
    let p1 = Pipeline::new("p").on("x").step(Step::new("a").run("h"));
    assert_eq!(engine.pipeline(p1.clone())?.version, 1);
    let same = engine.pipeline(p1)?;
    assert_eq!(
        (same.version, same.new, same.name.as_str()),
        (1, false, "p")
    );
    let p2 = Pipeline::new("p")
        .on("x")
        .step(Step::new("a").run("h"))
        .step(Step::new("b").run("h").after(["a"]));
    assert_eq!(engine.pipeline(p2)?.version, 2);
    assert!(matches!(
        engine
            .on("x", |_ctx| Ok(()))
            .and_then(|()| engine.on("x", |_ctx| Ok(()))),
        Err(DefineError::DuplicateHandler { .. })
    ));
    Ok(())
}

#[test]
fn test_a_restart_resumes_unfinished_runs_without_repeating_completed_steps() -> R {
    let dir = TempDir::new("eng-resume");
    let calls: Arc<Mutex<HashMap<String, u32>>> = Arc::default();
    let handler = |calls: &Arc<Mutex<HashMap<String, u32>>>| {
        let c = Arc::clone(calls);
        move |ctx: &mut Ctx<'_>| -> Result<(), StepError> {
            *c.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .entry(ctx.step().to_owned())
                .or_default() += 1;
            Ok(())
        }
    };
    let pipeline = || {
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a").run("h"))
            .step(Step::new("b").run("h"))
    };
    {
        let engine = at_dir(&dir)?;
        engine.handler("h", handler(&calls))?;
        engine.pipeline(pipeline())?;
        engine.emit("go", b"")?;
        // Run one step, then stop with the other dispatched but not run.
        let task = engine.inner().queue.try_pop().ok_or("no task")?;
        engine.inner().run_inline(&task);
        engine.shutdown(Duration::from_secs(1))?;
    }
    {
        // Reopened without the handler: the step waits for it.
        let engine = at_dir(&dir)?;
        assert_eq!(engine.inner().counts(), (1, 0));
        assert_eq!(engine.run_until_idle()?, 0);
        engine.handler("h", handler(&calls))?;
        assert!(!engine.pipeline(pipeline())?.new);
        assert_eq!(engine.run_until_idle()?, 1);
        assert_eq!(engine.inner().counts(), (0, 0));
    }
    let c = calls.lock().map_err(|_| "poisoned")?;
    assert_eq!(
        c.get("a").copied().unwrap_or(0) + c.get("b").copied().unwrap_or(0),
        2
    );
    Ok(())
}

#[test]
fn test_a_stale_attempt_is_fenced() -> R {
    let engine = inline()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.on("f", move |_ctx| {
        c.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    let run = engine.emit("f", b"")?.runs[0];
    let stale = engine.inner().queue.try_pop().ok_or("no task")?;
    // The step is handed out again (as after a worker is replaced).
    {
        let mut sh = engine.inner().shard(&run);
        if let Some(r) = sh.live.get_mut(&run) {
            r.steps[0].state = StepState::Ready;
        }
    }
    engine.inner().dispatch(run, &[0]);
    let fresh = engine.inner().queue.try_pop().ok_or("no task")?;
    assert_ne!(stale.token, fresh.token);
    engine.inner().run_inline(&stale);
    assert_eq!(
        engine.inner().counts(),
        (1, 0),
        "a fenced completion is not recorded"
    );
    engine.inner().run_inline(&fresh);
    assert_eq!(engine.inner().counts(), (0, 0));
    // A task that lost its step before it started never runs its handler.
    // (One that loses it while running has its result refused: see the
    // monitor's fault tests.)
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn test_a_memory_engine_frees_what_compaction_cuts() -> R {
    // A memory engine's log is cut by compaction like a directory's, so
    // finished runs do not hold memory for as long as the engine runs.
    let engine = Engine::builder()
        .inline()
        .compact_after(64 * 1024)
        .build()?;
    engine.on("mem.cut", |_ctx| Ok(()))?;
    for round in 0..20u64 {
        for i in 0..1_000u64 {
            engine.emit("mem.cut", &(round * 1_000 + i).to_le_bytes())?;
        }
        assert_eq!(engine.run_until_idle()?, 1_000);
    }
    engine.inner().compact()?;
    let stats = engine.inner().ledger.stats();
    let held = stats.end - stats.head;
    assert!(
        stats.head > 0 && held < stats.end / 4,
        "20,000 finished runs: the log holds {held} of the {} bytes written, from {}",
        stats.end,
        stats.head
    );
    // And it keeps working from the cut.
    let sent = engine.emit("mem.cut", b"after")?;
    assert_eq!(engine.run_until_idle()?, 1);
    let run = engine.monitor().run(sent.runs[0])?.ok_or("no run")?;
    assert_eq!(run.status, RunStatus::Completed);
    Ok(())
}

#[test]
fn test_the_ledger_stays_bounded_whether_or_not_emits_start_runs() -> R {
    // Compaction used to be considered only when a run finished, so emits
    // that matched no pipeline grew the ledger for as long as they came, in
    // memory and on disk. The committer now signals when the log outgrows
    // the compaction size, whatever wrote to it.
    const LIMIT: u64 = 64 * 1024;
    for durable in [false, true] {
        for matched in [false, true] {
            let dir = TempDir::new("bounded");
            let b = Engine::builder()
                .workers(2)
                .compact_after(LIMIT)
                .history(10);
            let engine = Arc::new(if durable {
                b.dir(dir.path()).build()?
            } else {
                b.build()?
            });
            engine.on("bounded.yes", |_ctx| Ok(()))?;
            let topic = if matched { "bounded.yes" } else { "bounded.no" };
            let per_thread: u64 = if durable { 5_000 } else { 25_000 };
            let threads: Vec<_> = (0..8u64)
                .map(|t| {
                    let engine = Arc::clone(&engine);
                    std::thread::spawn(move || -> Result<(), EmitError> {
                        for i in 0..per_thread {
                            loop {
                                match engine.emit(topic, &(t * per_thread + i).to_le_bytes()) {
                                    Ok(_) => break,
                                    Err(EmitError::Busy { .. }) => std::thread::yield_now(),
                                    Err(e) => return Err(e),
                                }
                            }
                        }
                        Ok(())
                    })
                })
                .collect();
            for t in threads {
                t.join().map_err(|_| "an emitter panicked")??;
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let stats = engine.inner().ledger.stats();
                let size = stats.end - stats.head;
                if stats.head > 0 && size <= stats.end / 4 {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "durable {durable}, matched {matched}: the log holds {size} of the {} bytes \
                     written, from {}, 30 s after the last emit",
                    stats.end,
                    stats.head
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
    Ok(())
}

/// A memory log whose head cut always fails, as on a full or broken disk.
struct CutFails(crate::ledger::mem::MemLog);

impl wal_db::WalStore for CutFails {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        self.0.write_at(offset, bytes)
    }
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        self.0.read_at(offset, buf)
    }
    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        self.0.truncate(len)
    }
    fn sync(&self) -> wal_db::Result<()> {
        self.0.sync()
    }
    fn len(&self) -> wal_db::Result<u64> {
        self.0.len()
    }
    fn head(&self) -> wal_db::Result<u64> {
        self.0.head()
    }
    fn truncate_before(&self, _offset: u64) -> wal_db::Result<u64> {
        Err(wal_db::WalError::Io {
            context: "cut the log's head",
            source: std::io::Error::other("no space left on the device"),
        })
    }
}

#[test]
fn test_a_compaction_that_ends_the_ledger_is_not_tried_again() -> R {
    // A failed head cut ends the ledger. The growth signal used to stay set,
    // so the timer thread considered a compaction, found the log still past
    // its size, poked itself and went round again at once, until shutdown,
    // locking every shard each time.
    let engine = Engine::builder()
        .workers(1)
        .compact_after(16 * 1024)
        .ledger_store(CutFails(crate::ledger::mem::MemLog::new()))
        .build()?;
    let started = std::time::Instant::now();
    let mut i = 0u64;
    while engine.inner().ledger.failure().is_none() {
        if started.elapsed() > Duration::from_secs(30) {
            return Err("the ledger never failed: no compaction reached the head cut".into());
        }
        if engine.emit("nobody.listens", &i.to_le_bytes()).is_err() {
            break;
        }
        i += 1;
    }
    // Let anything already in flight settle, then count.
    std::thread::sleep(Duration::from_millis(100));
    let before = engine.inner().compact_passes.load(Ordering::Relaxed);
    std::thread::sleep(Duration::from_millis(500));
    let passes = engine.inner().compact_passes.load(Ordering::Relaxed) - before;
    assert!(
        passes <= 2,
        "{passes} compaction passes in 500 ms after the ledger failed"
    );
    Ok(())
}

#[test]
fn test_a_compaction_that_fails_waits_for_the_log_to_double() -> R {
    // On a ledger that still works, a compaction that fails is tried again
    // only once the log has doubled, never at once. Here each compaction
    // stops at a live run too large to restate in one record: its input and
    // its first step's output fit one record each, not together.
    let mut b = Engine::builder().inline().compact_after(16 * 1024);
    b.ledger.max_record = 64 * 1024;
    let engine = b.build()?;
    engine.handler("grow", |ctx| {
        ctx.set_output(&[1u8; 40 * 1024])?;
        Ok(())
    })?;
    engine.handler("stall", |_ctx| Err(StepError::retry("later")))?;
    engine.pipeline(
        Pipeline::new("big")
            .on("big.input")
            .step(Step::new("grow").run("grow"))
            .step(Step::new("stall").run("stall").after(["grow"]).retries(
                Retry::attempts(10).backoff(Duration::from_secs(3_600), Duration::from_secs(3_600)),
            )),
    )?;
    engine.emit("big.input", &[7u8; 40 * 1024])?;
    let mut failures = 0usize;
    for i in 0..30_000u64 {
        engine.emit("nobody.listens", &i.to_le_bytes())?;
        if engine.run_until_idle().is_err() {
            failures += 1;
        }
    }
    let stats = engine.inner().ledger.stats();
    assert!(engine.inner().ledger.failure().is_none());
    assert!(
        failures > 0,
        "no compaction was tried in {} bytes",
        stats.end
    );
    // From 16 KiB to the end, one try for each doubling at most.
    let doublings = (stats.end / (16 * 1024)).max(1).ilog2() as usize + 1;
    assert!(
        failures <= doublings,
        "{failures} failed compactions while the log grew to {} bytes",
        stats.end
    );
    Ok(())
}

#[test]
fn test_a_reopened_directory_compacts_from_what_it_holds() -> R {
    // The ledger opened with its head at 0, while its end counts every byte
    // ever written, so a reopened directory's size read as its whole
    // lifetime and had to double before it compacted again. One restarted
    // more often than that never compacted again.
    const LIMIT: u64 = 64 * 1024;
    let dir = TempDir::new("eng-reopen-cut");
    let open = || {
        reopened(|| {
            let mut b = Engine::builder()
                .inline()
                .dir(dir.path())
                .compact_after(LIMIT)
                .history(10);
            // Small segments, so a cut frees whole ones.
            b.ledger.segment_size = 4 * LIMIT;
            b.build()
        })
    };
    let fill = |engine: &Engine, from: u64, bytes: u64| -> R {
        let start = engine.inner().ledger.stats().end;
        // A kilobyte an event, so the sizes are reached in few emits, each
        // of them flushed.
        let mut payload = [0u8; 1024];
        let mut i = from;
        while engine.inner().ledger.stats().end - start < bytes {
            for _ in 0..20 {
                payload[..8].copy_from_slice(&i.to_le_bytes());
                engine.emit("reopen.cut", &payload)?;
                i += 1;
            }
            engine.run_until_idle()?;
        }
        Ok(())
    };
    {
        let engine = open()?;
        engine.on("reopen.cut", |_ctx| Ok(()))?;
        // Many times the compaction size over its life.
        fill(&engine, 0, 80 * LIMIT)?;
        engine.inner().compact()?;
        let stats = engine.inner().ledger.stats();
        assert!(stats.head > 0, "the first open never cut its log");
        engine.shutdown(Duration::from_secs(1))?;
    }
    let engine = open()?;
    engine.on("reopen.cut", |_ctx| Ok(()))?;
    let opened = engine.inner().ledger.stats();
    assert!(
        opened.head > 0 && opened.end - opened.head < 16 * LIMIT,
        "reopened, the log reads {} bytes, from {}",
        opened.end - opened.head,
        opened.head
    );
    // Past the compaction size again, by much less than the lifetime.
    fill(&engine, 1 << 32, 24 * LIMIT)?;
    let after = engine.inner().ledger.stats();
    assert!(
        after.head > opened.head,
        "no cut after {} more bytes: head {} to {}, end {}",
        after.end - opened.end,
        opened.head,
        after.head,
        after.end
    );
    Ok(())
}

#[test]
fn test_compaction_keeps_live_dead_dedupe_and_pipelines_across_a_restart() -> R {
    let dir = TempDir::new("eng-compact");
    let open = || {
        reopened(|| {
            Engine::builder()
                .inline()
                .dir(dir.path())
                .policy(Policy::new().retries(Retry::attempts(5)))
                .build()
        })
    };
    let (dead_run, kept) = {
        let engine = open()?;
        engine.on("ok", |_ctx| Ok(()))?;
        engine.on("bad", |_ctx| Err(StepError::permanent("no")))?;
        engine.on("wait", |_ctx| {
            Err(StepError::retry_after(Duration::from_secs(3600), "later"))
        })?;
        for i in 0..200u32 {
            engine.emit("ok", &i.to_le_bytes())?;
        }
        let dead_run = engine.emit("bad", b"")?.runs[0];
        let kept = engine.emit_with("ok", b"").key(b"key").send()?;
        engine.emit_with("wait", b"").send()?;
        engine.run_until_idle()?;
        let before = engine.inner().ledger.stats();
        engine.inner().compact()?;
        let after = engine.inner().ledger.stats();
        assert!(after.head >= before.head);
        assert_eq!(engine.inner().counts(), (1, 1));
        engine.shutdown(Duration::from_secs(1))?;
        (dead_run, kept)
    };
    let engine = open()?;
    assert_eq!(engine.inner().counts(), (1, 1));
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].run, dead_run);
    assert!(dead[0].reason.contains("no"));
    let again = engine.emit_with("ok", b"").key(b"key").send()?;
    assert!(again.duplicate);
    assert_eq!(again.runs, kept.runs);
    // The pipelines were restated: defining them again records nothing.
    engine.on("ok", |_ctx| Ok(()))?;
    let v = engine.pipeline(
        Pipeline::new("on:bad")
            .on("bad")
            .step(Step::new("run").run("on:bad")),
    );
    assert!(matches!(v, Err(DefineError::UnknownHandler { .. })));
    Ok(())
}

#[test]
fn test_workers_run_every_event_once() -> R {
    let engine = Engine::builder().workers(4).build()?;
    let count = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(std::collections::HashSet::new()));
    let (c, s) = (Arc::clone(&count), Arc::clone(&seen));
    engine.on("w", move |ctx| {
        c.fetch_add(1, Ordering::SeqCst);
        let fresh = s
            .lock()
            .map_err(|_| StepError::permanent("poisoned"))?
            .insert(ctx.run_id());
        assert!(fresh);
        Ok(())
    })?;
    for i in 0..1000u32 {
        engine.emit("w", &i.to_le_bytes())?;
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while count.load(Ordering::SeqCst) < 1000 || engine.inner().counts().0 > 0 {
        assert!(std::time::Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
    let report = engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(report.busy_workers, 0);
    assert_eq!(count.load(Ordering::SeqCst), 1000);
    Ok(())
}

#[test]
fn test_workers_retry_on_the_timer_thread() -> R {
    let engine = Engine::builder()
        .workers(2)
        .policy(Policy::new().retries(
            Retry::attempts(3).backoff(Duration::from_millis(5), Duration::from_millis(20)),
        ))
        .build()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.on("t", move |_ctx| {
        if c.fetch_add(1, Ordering::SeqCst) < 2 {
            Err(StepError::retry("not yet"))
        } else {
            Ok(())
        }
    })?;
    engine.emit("t", b"")?;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while engine.inner().counts().0 > 0 {
        assert!(std::time::Instant::now() < deadline, "timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_second_engine_cannot_open_a_held_directory() -> R {
    let dir = TempDir::new("eng-lock");
    let _engine = at_dir(&dir)?;
    // A plain open: the first engine still holds the directory.
    let second = Engine::builder().inline().dir(dir.path()).build();
    assert!(matches!(second, Err(OpenError::Locked { .. })));
    Ok(())
}

#[test]
fn test_debug_output_names_the_types() -> R {
    let engine = inline()?;
    assert!(format!("{engine:?}").contains("Engine"));
    assert!(format!("{:?}", Engine::builder().workers(2)).contains("Builder"));
    assert!(format!("{:?}", engine.emit_with("t", b"")).contains("EmitBuilder"));
    assert!(format!("{:?}", engine.dead_letters()).contains("DeadLetters"));
    Ok(())
}

#[test]
fn test_workers_on_disk_run_pipelines_and_follow_ups_once_and_shut_down_clean() -> R {
    let dir = TempDir::new("eng-workers-disk");
    let steps = Arc::new(Mutex::new(HashMap::<(RunId, String), u32>::new()));
    let follow = Arc::new(AtomicUsize::new(0));
    let open = |steps: &Arc<Mutex<HashMap<(RunId, String), u32>>>,
                follow: &Arc<AtomicUsize>|
     -> Result<Engine, Box<dyn std::error::Error>> {
        let engine = reopened(|| Engine::builder().dir(dir.path()).workers(4).build())?;
        let s = Arc::clone(steps);
        engine.handler("h", move |ctx| {
            *s.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .entry((ctx.run_id(), ctx.step().to_owned()))
                .or_default() += 1;
            if ctx.step() == "c" {
                ctx.emit("done.c", ctx.run_id().to_string().as_bytes())?;
            }
            Ok(())
        })?;
        let f = Arc::clone(follow);
        engine.on("done.*", move |_ctx| {
            f.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })?;
        engine.pipeline(
            Pipeline::new("p")
                .on("go")
                .step(Step::new("a").run("h"))
                .step(Step::new("b").run("h").after(["a"]))
                .step(Step::new("c").run("h").after(["a", "b"])),
        )?;
        Ok(engine)
    };
    {
        let engine = open(&steps, &follow)?;
        for i in 0..200u32 {
            engine.emit("go", &i.to_le_bytes())?;
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while engine.inner().counts().0 > 0 || follow.load(Ordering::SeqCst) < 200 {
            assert!(std::time::Instant::now() < deadline, "timed out");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.shutdown(Duration::from_secs(5))?.busy_workers, 0);
    }
    {
        let s = steps.lock().map_err(|_| "poisoned")?;
        assert_eq!(s.len(), 600);
        assert!(s.values().all(|n| *n == 1), "a step ran twice");
    }
    assert_eq!(follow.load(Ordering::SeqCst), 200);
    // Reopened: nothing left to run, nothing runs again.
    let engine = open(&steps, &follow)?;
    assert_eq!(engine.inner().counts(), (0, 0));
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(follow.load(Ordering::SeqCst), 200);
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_loaded_file_runs_and_a_file_with_one_mistake_defines_nothing() -> R {
    let dir = TempDir::new("load-file");
    let engine = at_dir(&dir)?;
    let order = Arc::new(Mutex::new(Vec::new()));
    for name in ["a", "b"] {
        let o = Arc::clone(&order);
        engine.handler(name, move |ctx| {
            o.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push(ctx.step().to_owned());
            Ok(())
        })?;
    }
    let text = "[pipeline.p]\non = \"x.y\"\n[[pipeline.p.step]]\nname = \"a\"\n[[pipeline.p.step]]\nname = \"b\"\nafter = [\"a\"]\n";
    let path = dir.path().join("p.toml");
    std::fs::write(&path, text)?;
    let v = engine.load(&path)?;
    assert_eq!((v.len(), v[0].version, v[0].new), (1, 1, true));
    let again = engine.load_str(text)?;
    assert!(!again[0].new, "an identical file records nothing new");
    engine.emit("x.y", b"")?;
    engine.run_until_idle()?;
    assert_eq!(*order.lock().map_err(|_| "poisoned")?, ["a", "b"]);

    // The second pipeline names a handler that does not exist, so neither
    // pipeline is defined, not even the first one.
    let bad = "[pipeline.q]\non = \"q.q\"\n[[pipeline.q.step]]\nname = \"a\"\n[pipeline.r]\non = \"r.r\"\n[[pipeline.r.step]]\nname = \"nope\"\n";
    assert!(matches!(
        engine.load_str(bad),
        Err(DefineError::UnknownHandler { name }) if name == "nope"
    ));
    assert!(engine.emit("q.q", b"")?.runs.is_empty());
    let e = engine.load_str("[pipeline.q]\non = 1\n");
    assert!(matches!(
        e,
        Err(DefineError::File(FileError::Invalid { line: 2, .. }))
    ));
    Ok(())
}

/// The steps that ran, with the input each saw.
type Seen = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// Records the steps that ran, and the input each saw.
fn recorder(engine: &Engine, names: &[&str]) -> Result<Seen, DefineError> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    for name in names {
        let s = Arc::clone(&seen);
        engine.handler(name, move |ctx| {
            s.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push((ctx.step().to_owned(), ctx.input().to_vec()));
            let out = format!("out-{}", ctx.step());
            ctx.set_output(out.as_bytes())?;
            Ok(())
        })?;
    }
    Ok(seen)
}

fn ran(seen: &Mutex<Vec<(String, Vec<u8>)>>) -> Vec<String> {
    let mut v: Vec<String> = seen
        .lock()
        .map(|s| s.iter().map(|(n, _)| n.clone()).collect())
        .unwrap_or_default();
    v.sort();
    v
}

#[test]
fn test_header_and_output_conditions_skip_steps_and_a_skip_satisfies_what_comes_after() -> R {
    use crate::pipeline::Condition;
    let engine = inline()?;
    let seen = recorder(
        &engine,
        &[
            "a",
            "gold",
            "not_free",
            "has_a",
            "a_is_x",
            "after_skip",
            "reads_gold",
        ],
    )?;
    engine.pipeline(
        Pipeline::new("p")
            .on("u.*")
            .step(Step::new("a"))
            .step(
                Step::new("gold")
                    .after(["a"])
                    .when(Condition::header("tier").equals("gold")),
            )
            .step(
                Step::new("not_free")
                    .after(["a"])
                    .when(Condition::header("tier").not_equals("free")),
            )
            .step(
                Step::new("has_a")
                    .after(["a"])
                    .when(Condition::output("a").exists()),
            )
            .step(
                Step::new("a_is_x")
                    .after(["a"])
                    .when(Condition::output("a").equals("x")),
            )
            .step(Step::new("after_skip").after(["a_is_x"]))
            .step(Step::new("reads_gold").after(["gold"]).input("gold")),
    )?;
    engine
        .emit_with("u.free", b"")
        .header("tier", b"free")
        .send()?;
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["a", "after_skip", "has_a", "reads_gold"]);
    // A skipped step has no output, so a step reading it gets empty input.
    let input = seen
        .lock()
        .map_err(|_| "poisoned")?
        .iter()
        .find(|(n, _)| n == "reads_gold")
        .map(|(_, i)| i.clone());
    assert_eq!(input, Some(Vec::new()));
    let snap = engine.monitor().snapshot()?;
    assert_eq!(
        snap.live_runs, 0,
        "a run whose last steps were skipped completes"
    );

    seen.lock().map_err(|_| "poisoned")?.clear();
    engine
        .emit_with("u.gold", b"")
        .header("tier", b"gold")
        .send()?;
    engine.run_until_idle()?;
    assert_eq!(
        ran(&seen),
        ["a", "after_skip", "gold", "has_a", "not_free", "reads_gold"]
    );
    Ok(())
}

#[test]
fn test_a_named_condition_waits_for_its_predicate_and_a_panicking_one_retries() -> R {
    use crate::pipeline::Condition;
    let dir = TempDir::new("cond-named");
    {
        let engine = at_dir(&dir)?;
        engine.condition("big", |c| c.payload().len() > 3)?;
        let _ = recorder(&engine, &["a", "b"])?;
        engine.pipeline(
            Pipeline::new("p")
                .on("x.y")
                .step(
                    Step::new("a")
                        .when(Condition::named("big"))
                        .retries(now_retry()),
                )
                .step(Step::new("b")),
        )?;
        assert!(matches!(
            engine.pipeline(Pipeline::new("q").on("x.y").step(Step::new("a").when(Condition::named("nope")))),
            Err(DefineError::UnknownCondition { name }) if name == "nope"
        ));
        assert!(matches!(
            engine.condition("big", |_| true),
            Err(DefineError::DuplicateCondition { .. })
        ));
        engine.shutdown(Duration::from_secs(1))?;
    }
    // After a restart the pipeline is back, but the predicate is not: the
    // step waits for it, then runs once it is registered.
    let engine = at_dir(&dir)?;
    let seen = recorder(&engine, &["a", "b"])?;
    let e = engine.emit("x.y", b"long payload")?;
    engine.run_until_idle()?;
    assert!(ran(&seen).is_empty(), "no predicate yet, so nothing ran");
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.condition("big", move |check| {
        // The first call panics: a temporary failure, retried at once.
        assert!(c.fetch_add(1, Ordering::SeqCst) > 0, "first call");
        check.payload().len() > 3
    })?;
    engine.run_until_idle()?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(ran(&seen), ["a", "b"]);
    let detail = engine.monitor().run(e.runs[0])?.ok_or("no run")?;
    assert_eq!(detail.steps[0].attempts, 2);
    Ok(())
}

#[test]
fn test_a_skip_survives_a_restart_a_compaction_and_a_dead_letter_replay() -> R {
    use crate::pipeline::Condition;
    let dir = TempDir::new("cond-restart");
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let open = |fail: &Arc<std::sync::atomic::AtomicBool>| -> Result<(Engine, Seen), Box<dyn std::error::Error>> {
        let engine = at_dir(&dir)?;
        let seen = recorder(&engine, &["a", "skipped"])?;
        let f = Arc::clone(fail);
        engine.handler("last", move |_ctx| {
            if f.load(Ordering::SeqCst) {
                Err(StepError::permanent("not yet"))
            } else {
                Ok(())
            }
        })?;
        Ok((engine, seen))
    };
    let run = {
        let (engine, _) = open(&fail)?;
        engine.pipeline(
            Pipeline::new("p")
                .on("x.y")
                .step(Step::new("a"))
                .step(Step::new("skipped").when(Condition::header("h").exists()))
                .step(Step::new("last")),
        )?;
        let run = engine.emit("x.y", b"")?.runs[0];
        engine.run_until_idle()?;
        engine.shutdown(Duration::from_secs(1))?;
        run
    };
    let states = |engine: &Engine| -> Vec<StepStatus> {
        engine
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .map(|d| d.steps.iter().map(|s| s.state).collect())
            .unwrap_or_default()
    };
    let want = [StepStatus::Done, StepStatus::Skipped, StepStatus::Failed];
    {
        let (engine, _) = open(&fail)?;
        assert_eq!(states(&engine), want, "replayed from the log");
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
    }
    fail.store(false, Ordering::SeqCst);
    let (engine, seen) = open(&fail)?;
    assert_eq!(states(&engine), want, "restated by the snapshot");
    engine.dead_letters().replay(run)?;
    engine.run_until_idle()?;
    assert!(
        ran(&seen).is_empty(),
        "the replay runs only the failed step"
    );
    assert_eq!(
        engine.monitor().run(run)?.map(|d| d.steps[1].state),
        Some(StepStatus::Skipped)
    );
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

/// The compensation handlers named, recording (step, input, key step) and
/// whether a follow-up was refused; each fails while its flag in `fail` is
/// set.
type Undone = Arc<Mutex<Vec<(String, Vec<u8>, u16, bool)>>>;

fn undoers(
    engine: &Engine,
    names: &[&str],
    fail: &Arc<Mutex<Vec<String>>>,
) -> Result<Undone, DefineError> {
    let undone: Undone = Arc::new(Mutex::new(Vec::new()));
    for name in names {
        let u = Arc::clone(&undone);
        let f = Arc::clone(fail);
        let me = (*name).to_owned();
        engine.handler(name, move |ctx| {
            if f.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .contains(&me)
            {
                return Err(StepError::permanent("cannot undo now"));
            }
            let refused = matches!(ctx.emit("x.undone", b""), Err(CtxError::InCompensation));
            u.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push((
                    ctx.step().to_owned(),
                    ctx.input().to_vec(),
                    ctx.idempotency_key().step(),
                    refused,
                ));
            Ok(())
        })?;
    }
    Ok(undone)
}

fn undone_steps(u: &Undone) -> Vec<String> {
    u.lock()
        .map(|v| v.iter().map(|x| x.0.clone()).collect())
        .unwrap_or_default()
}

fn status(engine: &Engine, run: RunId) -> Option<RunStatus> {
    engine.monitor().run(run).ok().flatten().map(|d| d.status)
}

#[test]
fn test_a_failed_run_compensates_its_completed_steps_in_reverse_order() -> R {
    let engine = inline()?;
    let seen = recorder(&engine, &["a", "b", "c"])?;
    let fail = Arc::new(Mutex::new(Vec::new()));
    let undone = undoers(&engine, &["undo_a", "undo_c"], &fail)?;
    engine.handler("d", |_| Err(StepError::permanent("card declined")))?;
    engine.pipeline(
        Pipeline::new("order")
            .on("order.placed")
            .step(Step::new("a").compensate("undo_a"))
            .step(Step::new("b"))
            .step(Step::new("c").compensate("undo_c"))
            .step(Step::new("d")),
    )?;
    let run = engine.emit("order.placed", b"")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["a", "b", "c"]);
    let u = undone.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(
        u,
        [
            ("c".to_owned(), b"out-c".to_vec(), 2, true),
            ("a".to_owned(), b"out-a".to_vec(), 0, true),
        ],
        "the step completed last is undone first, with its output and key"
    );
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Compensated);
    let reason = d.reason.clone().unwrap_or_default();
    assert!(reason.contains("card declined"), "{reason}");
    let comps: Vec<(&str, StepStatus)> = d
        .steps
        .iter()
        .filter(|s| s.compensation)
        .map(|s| (s.name.as_str(), s.state))
        .collect();
    assert_eq!(comps, [("a", StepStatus::Done), ("c", StepStatus::Done)]);
    assert!(engine.dead_letters().list()?.is_empty());
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_a_failure_with_nothing_to_compensate_still_dead_letters() -> R {
    let engine = inline()?;
    let fail = Arc::new(Mutex::new(Vec::new()));
    let undone = undoers(&engine, &["undo_b"], &fail)?;
    engine.handler("a", |_| Err(StepError::permanent("no")))?;
    engine.handler("b", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("x.y")
            .step(Step::new("a"))
            .step(Step::new("b").compensate("undo_b")),
    )?;
    let run = engine.emit("x.y", b"")?.runs[0];
    engine.run_until_idle()?;
    assert!(undone_steps(&undone).is_empty());
    assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
    Ok(())
}

#[test]
fn test_a_failed_compensation_dead_letters_and_a_replay_after_a_restart_finishes_it() -> R {
    let dir = TempDir::new("compensation-restart");
    let fail = Arc::new(Mutex::new(vec!["undo_a".to_owned()]));
    let open = || -> Result<(Engine, Undone), Box<dyn std::error::Error>> {
        let engine = at_dir(&dir)?;
        recorder(&engine, &["a", "b"])?;
        engine.handler("c", |_| Err(StepError::permanent("no stock")))?;
        let undone = undoers(&engine, &["undo_a", "undo_b"], &fail)?;
        Ok((engine, undone))
    };
    let p = Pipeline::new("p")
        .on("x.y")
        .step(Step::new("a").compensate("undo_a").retries(Retry::none()))
        .step(Step::new("b").compensate("undo_b"))
        .step(Step::new("c"));
    let run = {
        let (engine, undone) = open()?;
        engine.pipeline(p)?;
        let run = engine.emit("x.y", b"")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(undone_steps(&undone), ["b"]);
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].step, "a", "the compensation that failed");
        assert!(
            dead[0].reason.contains("compensation of step \"a\""),
            "{}",
            dead[0].reason
        );
        engine.shutdown(Duration::from_secs(1))?;
        run
    };
    let comps = |engine: &Engine| -> Vec<StepStatus> {
        engine
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .map(|d| {
                d.steps
                    .iter()
                    .filter(|s| s.compensation)
                    .map(|s| s.state)
                    .collect()
            })
            .unwrap_or_default()
    };
    let want = [StepStatus::Failed, StepStatus::Done];
    {
        let (engine, _) = open()?;
        assert_eq!(comps(&engine), want, "replayed from the log");
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
    }
    fail.lock().map_err(|_| "poisoned")?.clear();
    let (engine, undone) = open()?;
    assert_eq!(comps(&engine), want, "restated by the snapshot");
    engine.dead_letters().replay(run)?;
    engine.run_until_idle()?;
    assert_eq!(undone_steps(&undone), ["a"], "only what was left");
    assert_eq!(status(&engine, run), Some(RunStatus::Compensated));
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_cancel_ends_a_run_and_compensates_only_when_its_pipeline_asks() -> R {
    for on_cancel in [false, true] {
        let engine = inline()?;
        recorder(&engine, &["a"])?;
        let fail = Arc::new(Mutex::new(Vec::new()));
        let undone = undoers(&engine, &["undo_a"], &fail)?;
        let tries = Arc::new(AtomicU32::new(0));
        let t = Arc::clone(&tries);
        engine.handler("b", move |_| {
            t.fetch_add(1, Ordering::SeqCst);
            Err(StepError::retry_after(Duration::from_secs(3600), "later"))
        })?;
        engine.pipeline(
            Pipeline::new("p")
                .on("x.y")
                .compensate_on_cancel(on_cancel)
                .step(Step::new("a").compensate("undo_a"))
                .step(Step::new("b")),
        )?;
        let run = engine.emit("x.y", b"")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Running));
        engine.cancel(run)?;
        engine.run_until_idle()?;
        let want: &[&str] = if on_cancel { &["a"] } else { &[] };
        assert_eq!(
            undone_steps(&undone),
            want,
            "compensate_on_cancel: {on_cancel}"
        );
        assert_eq!(status(&engine, run), Some(RunStatus::Cancelled));
        assert_eq!(tries.load(Ordering::SeqCst), 1, "b is not tried again");
        assert!(matches!(
            engine.cancel(run),
            Err(CancelError::Finished { run: r }) if r == run
        ));
        assert_eq!(engine.inner().counts(), (0, 0));
    }
    let engine = inline()?;
    let nobody = RunId::from_bytes([7; 16]);
    assert!(matches!(
        engine.cancel(nobody),
        Err(CancelError::UnknownRun { .. })
    ));
    Ok(())
}

/// Waits up to five seconds for `f` to hold.
fn eventually(f: impl Fn() -> bool) -> bool {
    for _ in 0..500 {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    f()
}

#[test]
fn test_cancel_refuses_the_result_of_a_step_in_flight() -> R {
    let engine = Engine::builder().memory().workers(2).build()?;
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    let started_tx = Mutex::new(started_tx);
    let checkpoint = Arc::new(Mutex::new(None));
    let cp = Arc::clone(&checkpoint);
    engine.handler("slow", move |ctx| {
        let _ = started_tx.lock().map(|t| t.send(()));
        let _ = go_rx.lock().map(|r| r.recv_timeout(Duration::from_secs(5)));
        let r = ctx.checkpoint(b"half");
        *cp.lock().map_err(|_| StepError::permanent("poisoned"))? = Some(r.is_err());
        Ok(())
    })?;
    let after = Arc::new(AtomicU32::new(0));
    let a = Arc::clone(&after);
    engine.handler("after", move |_| {
        a.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("x.y")
            .step(Step::new("slow"))
            .step(Step::new("after")),
    )?;
    let run = engine.emit("x.y", b"")?.runs[0];
    started_rx.recv_timeout(Duration::from_secs(5))?;
    engine.cancel(run)?;
    go_tx.send(())?;
    assert!(eventually(|| checkpoint.lock().is_ok_and(|c| c.is_some())));
    assert_eq!(*checkpoint.lock().map_err(|_| "poisoned")?, Some(true));
    std::thread::sleep(Duration::from_millis(50));
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Cancelled);
    assert_ne!(d.steps[0].state, StepStatus::Done, "its result was refused");
    assert_eq!(after.load(Ordering::SeqCst), 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_failure_waits_for_a_step_in_flight_and_compensates_it_first() -> R {
    let engine = Engine::builder().memory().workers(3).build()?;
    let fail = Arc::new(Mutex::new(Vec::new()));
    let undone = undoers(&engine, &["undo_b", "undo_c"], &fail)?;
    recorder(&engine, &["c"])?;
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    engine.handler("b", move |ctx| {
        let _ = go_rx.lock().map(|r| r.recv_timeout(Duration::from_secs(5)));
        ctx.set_output(b"out-b")?;
        Ok(())
    })?;
    engine.handler("a", |_| Err(StepError::permanent("refused")))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("x.y")
            .step(Step::new("c").compensate("undo_c"))
            .step(Step::new("a").after(["c"]))
            .step(Step::new("b").after(["c"]).compensate("undo_b")),
    )?;
    let run = engine.emit("x.y", b"")?.runs[0];
    assert!(eventually(
        || status(&engine, run) == Some(RunStatus::Compensating)
    ));
    assert!(undone_steps(&undone).is_empty(), "b is still running");
    go_tx.send(())?;
    assert!(eventually(
        || status(&engine, run) == Some(RunStatus::Compensated)
    ));
    assert_eq!(undone_steps(&undone), ["b", "c"]);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// ------------------------------------------------------------ timers and cron

fn inputs(seen: &Mutex<Vec<(String, Vec<u8>)>>) -> Vec<String> {
    seen.lock()
        .map(|s| {
            s.iter()
                .map(|(_, i)| String::from_utf8_lossy(i).into_owned())
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn test_a_delay_step_keeps_its_deadline_across_a_compaction_and_a_restart() -> R {
    let dir = TempDir::new("delay");
    let hour = 3_600_000;
    let (run, deadline) = {
        let engine = at_dir(&dir)?;
        let seen = recorder(&engine, &["send"])?;
        engine.pipeline(
            Pipeline::new("p")
                .on("x")
                .step(Step::delay("cool", Duration::from_secs(3600)))
                .step(Step::new("send").after(["cool"])),
        )?;
        let before = now_ms();
        let run = engine.emit("x", b"")?.runs[0];
        engine.run_until_idle()?;
        let after = now_ms();
        assert!(ran(&seen).is_empty());
        let deadline = engine.inner().timers.earliest().ok_or("no timer")?;
        assert!((before + hour..=after + hour).contains(&deadline));
        let d = engine.monitor().run(run)?.ok_or("no run")?;
        assert_eq!(d.steps[0].state, StepStatus::Running);
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
        (run, deadline)
    };
    let engine = at_dir(&dir)?;
    let seen = recorder(&engine, &["send"])?;
    // Re-armed for the recorded time, not an hour from the restart.
    assert_eq!(engine.inner().timers.earliest(), Some(deadline));
    // A stale wake does nothing; the deadline completes the step.
    engine.inner().wake(run, 0, deadline - 1);
    engine.run_until_idle()?;
    assert!(ran(&seen).is_empty());
    engine.inner().wake(run, 0, deadline);
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["send"]);
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_a_zero_delay_and_a_wait_for_cron_and_a_cancel_while_waiting() -> R {
    let engine = inline()?;
    let seen = recorder(&engine, &["a", "b"])?;
    engine.pipeline(
        Pipeline::new("now")
            .on("now")
            .step(Step::delay("d", Duration::ZERO))
            .step(Step::new("a").after(["d"])),
    )?;
    let run = engine.emit("now", b"")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["a"]);
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));

    engine.pipeline(
        Pipeline::new("yearly")
            .on("later")
            .step(Step::wait_cron("w", "0 0 1 1 *"))
            .step(Step::new("b").after(["w"])),
    )?;
    let yearly = Cron::parse("0 0 1 1 *")?;
    let before = now_ms();
    let run = engine.emit("later", b"")?.runs[0];
    engine.run_until_idle()?;
    let deadline = engine.inner().timers.earliest().ok_or("no timer")?;
    assert_eq!(Some(deadline), yearly.next_after(before));
    // Cancelling a run that only waits ends it at once.
    engine.cancel(run)?;
    assert_eq!(status(&engine, run), Some(RunStatus::Cancelled));
    engine.inner().wake(run, 0, deadline);
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["a"]);
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

#[test]
fn test_run_until_idle_returns_with_no_timer_due_after_timer_steps_in_a_row() -> R {
    // Each zero delay is armed when the one before it fires: one call runs
    // them all and the step after them.
    for n in [2usize, 3] {
        let engine = inline()?;
        let seen = recorder(&engine, &["a"])?;
        let mut p = Pipeline::new("chain").on("chain");
        for i in 0..n {
            let mut d = Step::delay(&format!("d{i}"), Duration::ZERO);
            if i > 0 {
                d = d.after([format!("d{}", i - 1).as_str()]);
            }
            p = p.step(d);
        }
        p = p.step(Step::new("a").after([format!("d{}", n - 1).as_str()]));
        engine.pipeline(p)?;
        let run = engine.emit("chain", b"")?.runs[0];
        assert_eq!(engine.run_until_idle()?, 1, "{n} delays in a row");
        assert_eq!(ran(&seen), ["a"], "{n} delays in a row");
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        assert_eq!(engine.inner().timers.earliest(), None);
    }
    Ok(())
}

#[test]
fn test_a_cron_trigger_starts_one_run_per_tick_and_never_twice_across_a_restart() -> R {
    let dir = TempDir::new("cron");
    let yearly = Cron::parse("0 0 1 1 *")?;
    let next = |t: u64| yearly.next_after(t).ok_or("no tick");
    let first = next(now_ms())?;
    let second = next(first)?;
    let third = next(second)?;
    {
        let engine = at_dir(&dir)?;
        let seen = recorder(&engine, &["tick"])?;
        engine.pipeline(
            Pipeline::new("yearly")
                .cron("0 0 1 1 *")
                .step(Step::new("tick")),
        )?;
        // Defining it armed the timer for the first tick.
        assert!(!engine.inner().timers.take_all_due(|| 0, || first - 1).1);
        assert!(engine.inner().timers.take_all_due(|| 0, || first).1);
        engine.run_until_idle()?;
        assert!(ran(&seen).is_empty(), "no tick before the definition");
        // As the timer thread would at the tick, then once more.
        engine.inner().cron_due(first + 5);
        engine.inner().cron_due(first + 10);
        engine.run_until_idle()?;
        assert_eq!(inputs(&seen), [first.to_string()]);
        // An emit on the topic `cron` starts nothing: the trigger is not a
        // subscription.
        assert!(engine.emit("cron", b"1")?.runs.is_empty());
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
    }
    {
        let engine = at_dir(&dir)?;
        let seen = recorder(&engine, &["tick"])?;
        engine.inner().cron_due(first + 20);
        engine.run_until_idle()?;
        assert!(
            ran(&seen).is_empty(),
            "the tick was recorded before the restart"
        );
        // Down across two ticks: one run, for the latest (CatchUp::One).
        engine.inner().cron_opened_at(third + 1);
        engine.inner().cron_due(third + 1);
        engine.run_until_idle()?;
        assert_eq!(inputs(&seen), [third.to_string()]);
        engine.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

#[test]
fn test_catch_up_none_skips_the_ticks_missed_while_down() -> R {
    let dir = TempDir::new("cron-none");
    let yearly = Cron::parse("0 0 1 1 *")?;
    let next = |t: u64| yearly.next_after(t).ok_or("no tick");
    let first = next(now_ms())?;
    let second = next(first)?;
    {
        let engine = at_dir(&dir)?;
        engine.handler("tick", |_| Ok(()))?;
        engine.pipeline(
            Pipeline::new("yearly")
                .cron("0 0 1 1 *")
                .catch_up(CatchUp::None)
                .step(Step::new("tick")),
        )?;
        engine.shutdown(Duration::from_secs(1))?;
    }
    let engine = at_dir(&dir)?;
    let seen = recorder(&engine, &["tick"])?;
    engine.inner().cron_opened_at(first + 1);
    engine.inner().cron_due(first + 1);
    engine.run_until_idle()?;
    assert!(ran(&seen).is_empty(), "the first tick passed while down");
    engine.inner().cron_due(second);
    engine.run_until_idle()?;
    assert_eq!(inputs(&seen), [second.to_string()]);
    Ok(())
}

#[test]
fn test_runs_in_flight_finish_on_their_version_across_a_restart_and_a_compaction() -> R {
    let dir = TempDir::new("versions");
    let define = |engine: &Engine, steps: &[&str]| -> Result<u32, DefineError> {
        let mut p = Pipeline::new("p").on("x");
        for s in steps {
            p = p.step(Step::new(s));
        }
        Ok(engine.pipeline(p)?.version)
    };
    let (old, new) = {
        let engine = at_dir(&dir)?;
        let seen = recorder(&engine, &["a", "b", "c"])?;
        assert_eq!(define(&engine, &["a", "b"])?, 1);
        let old = engine.emit("x", b"one")?.runs[0];
        // Step a of the first run completes; b is left in flight.
        let task = engine.inner().queue.try_pop().ok_or("no task")?;
        engine.inner().run_inline(&task);
        assert_eq!(ran(&seen), ["a"]);
        // Version 2 drops b and adds c.
        assert_eq!(define(&engine, &["a", "c"])?, 2);
        let new = engine.emit("x", b"two")?.runs[0];
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
        (old, new)
    };
    let engine = at_dir(&dir)?;
    let seen = recorder(&engine, &["a", "b", "c"])?;
    // Redefining version 2 after the restart is not a new version.
    assert_eq!(define(&engine, &["a", "c"])?, 2);
    engine.run_until_idle()?;
    let by_run = |run: RunId| -> Result<(u32, Vec<String>), Box<dyn std::error::Error>> {
        let d = engine.monitor().run(run)?.ok_or("no run")?;
        assert_eq!(d.status, RunStatus::Completed);
        Ok((d.version, d.steps.iter().map(|s| s.name.clone()).collect()))
    };
    assert_eq!(by_run(old)?, (1, vec!["a".to_owned(), "b".to_owned()]));
    assert_eq!(by_run(new)?, (2, vec!["a".to_owned(), "c".to_owned()]));
    let mut after: Vec<(String, Vec<u8>)> = seen.lock().map_err(|_| "poisoned")?.clone();
    after.sort();
    assert_eq!(
        after,
        [
            ("a".to_owned(), b"two".to_vec()),
            ("b".to_owned(), b"one".to_vec()),
            ("c".to_owned(), b"two".to_vec()),
        ],
        "the first run finishes on version 1, the second runs version 2"
    );
    Ok(())
}

#[test]
fn test_a_wait_that_ends_while_its_run_is_dead_lettered_is_done_on_replay() -> R {
    let engine = inline()?;
    let seen = recorder(&engine, &["after"])?;
    let fail = Arc::new(AtomicU32::new(1));
    let f = Arc::clone(&fail);
    engine.handler("bad", move |_| {
        if f.fetch_sub(1, Ordering::SeqCst) == 1 {
            return Err(StepError::permanent("not yet"));
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("x")
            .step(Step::delay("wait", Duration::from_secs(3600)))
            .step(Step::new("bad"))
            .step(Step::new("after").after(["wait", "bad"])),
    )?;
    let run = engine.emit("x", b"")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
    let deadline = engine.inner().timers.earliest().ok_or("no timer")?;
    engine.inner().wake(run, 0, deadline);
    engine.dead_letters().replay(run)?;
    engine.run_until_idle()?;
    assert_eq!(ran(&seen), ["after"]);
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!(engine.inner().counts(), (0, 0));
    Ok(())
}

/// A pipeline "send" on topic "send" with one step running handler "send"
/// under `effect`; the handler counts its calls and does what `act` says
/// for each call (0 succeed, 1 unknown, 2 panic, 3 retry).
fn effect_pipeline(
    engine: &Engine,
    effect: Effect,
    act: &[u8],
) -> Result<Arc<AtomicU32>, DefineError> {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let act = act.to_vec();
    engine.handler("send", move |_ctx| {
        let n = c.fetch_add(1, Ordering::SeqCst) as usize;
        match act.get(n).copied().unwrap_or(0) {
            1 => Err(StepError::unknown("timed out after sending")),
            2 => panic!("the mail server library panicked"),
            3 => Err(StepError::retry("not sent")),
            _ => Ok(()),
        }
    })?;
    engine.pipeline(
        Pipeline::new("send")
            .on("send")
            .policy(Policy::new().retries(now_retry()))
            .step(Step::new("send").effect(effect)),
    )?;
    Ok(calls)
}

#[test]
fn test_an_at_most_once_step_runs_and_retries_after_a_reported_failure() -> R {
    let engine = inline()?;
    // A reported failure is a result: the next attempt marks again.
    let calls = effect_pipeline(&engine, Effect::AtMostOnce, &[3, 0])?;
    let run = engine.emit("send", b"")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    Ok(())
}

#[test]
fn test_an_unknown_outcome_or_a_panic_dead_letters_an_at_most_once_step() -> R {
    for act in [1u8, 2] {
        let engine = inline()?;
        let calls = effect_pipeline(&engine, Effect::AtMostOnce, &[act, 0])?;
        let run = engine.emit("send", b"")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "never tried again");
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].kind, DeadLetterKind::EffectUnknown);
        assert!(
            dead[0].reason.contains("may have run")
                && dead[0]
                    .reason
                    .contains("replay to run it again, or discard"),
            "{}",
            dead[0].reason
        );
        assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
        // The operator settles it: a replay runs the step again.
        engine.dead_letters().replay(run)?;
        engine.run_until_idle()?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    }
    Ok(())
}

/// A retry with no backoff runs in the same `run_until_idle` though the
/// count its wait begins on is larger than the one it is checked by, as
/// on Linux when a suspend lies between the two slacks (D-084).
#[test]
fn test_a_retry_with_no_backoff_is_due_at_once_whatever_the_begin_count() -> R {
    let engine = inline()?;
    engine.inner().suspended.begin_ahead(22);
    let calls = effect_pipeline(&engine, Effect::AtLeastOnce, &[1, 0])?;
    let run = engine.emit("send", b"")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    Ok(())
}

#[test]
fn test_an_unknown_outcome_or_a_panic_retries_an_at_least_once_step() -> R {
    for act in [1u8, 2] {
        let engine = inline()?;
        let calls = effect_pipeline(&engine, Effect::AtLeastOnce, &[act, 0])?;
        let run = engine.emit("send", b"")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    }
    // A permanent failure is still a plain one.
    let engine = inline()?;
    engine.on("bad", |_ctx| Err(StepError::permanent("bad input")))?;
    engine.emit("bad", b"")?;
    engine.run_until_idle()?;
    assert_eq!(
        engine.dead_letters().list()?[0].kind,
        DeadLetterKind::StepFailed
    );
    Ok(())
}

/// A sub-task whose record failed to sync is not answered recorded when
/// its worker sends it again: the record is in memory but may not be on
/// disk. Nor is one sent for a step whose completion failed to sync.
#[test]
fn test_a_subtask_sent_again_after_its_sync_failed_is_not_answered_recorded() -> R {
    let store = crate::ledger::tests::SharedMem::default();
    let engine = Engine::builder()
        .inline()
        .ledger_store(store.clone())
        .build()?;
    engine.on("work", |_ctx| Ok(()))?;
    engine.emit("work", b"")?;
    let task = engine.inner().queue.try_pop().ok_or("no task")?;
    store.fail_syncs();
    assert!(
        engine
            .inner()
            .subtask_done(&task, "label", b"L".to_vec())
            .is_err(),
        "a sub-task whose sync failed was answered recorded"
    );
    assert!(
        engine
            .inner()
            .subtask_done(&task, "label", b"L".to_vec())
            .is_err(),
        "a sub-task sent again after its sync failed was answered recorded"
    );
    Ok(())
}

#[test]
fn test_an_effect_started_before_a_restart_is_never_run_again() -> R {
    // With and without a compaction between the mark and the restart.
    for compact in [false, true] {
        let dir = TempDir::new("effect-restart");
        let run = {
            let engine = at_dir(&dir)?;
            let calls = effect_pipeline(&engine, Effect::AtMostOnce, &[])?;
            let run = engine.emit("send", b"")?.runs[0];
            let task = engine.inner().queue.try_pop().ok_or("no task")?;
            // The effect starts, and the engine stops before its result.
            assert!(engine.inner().marks_effect(&task));
            if compact {
                engine.inner().compact()?;
            }
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            run
        };
        let engine = at_dir(&dir)?;
        let calls = effect_pipeline(&engine, Effect::AtMostOnce, &[])?;
        engine.run_until_idle()?;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "compact = {compact}");
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 1, "compact = {compact}");
        assert_eq!(dead[0].run, run);
        assert_eq!(dead[0].kind, DeadLetterKind::EffectUnknown);
        assert!(
            dead[0].reason.contains("engine stopped"),
            "{}",
            dead[0].reason
        );
        // An at-least-once step in the same place runs again.
        drop(engine);
        let dir = TempDir::new("effect-restart-least");
        {
            let engine = at_dir(&dir)?;
            effect_pipeline(&engine, Effect::AtLeastOnce, &[])?;
            engine.emit("send", b"")?;
            let _task = engine.inner().queue.try_pop().ok_or("no task")?;
        }
        let engine = at_dir(&dir)?;
        let calls = effect_pipeline(&engine, Effect::AtLeastOnce, &[])?;
        engine.run_until_idle()?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(engine.dead_letters().list()?.is_empty());
    }
    Ok(())
}

#[test]
fn test_an_effect_started_then_fenced_is_never_run_again() -> R {
    let engine = inline()?;
    let calls = effect_pipeline(&engine, Effect::AtMostOnce, &[])?;
    let run = engine.emit("send", b"")?.runs[0];
    let inner = engine.inner();
    let task = inner.queue.try_pop().ok_or("no task")?;
    assert!(inner.marks_effect(&task));
    // The worker is replaced before the result: the step is not dispatched
    // again, and the stale task changes nothing.
    let lease = inner.lease_of(&task);
    if let Some(t) = inner.fence(&lease, Verdict::Frozen, None) {
        inner.ledger.wait(t)?;
    }
    inner.run_inline(&task);
    assert!(inner.queue.try_pop().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        engine.dead_letters().list()?[0].kind,
        DeadLetterKind::EffectUnknown
    );
    assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
    // A stale task cannot mark a step it no longer holds.
    assert!(!inner.marks_effect(&task));
    Ok(())
}

#[test]
fn test_a_timer_step_takes_no_effect_policy() -> R {
    let engine = inline()?;
    let err = engine
        .pipeline(
            Pipeline::new("p")
                .on("t")
                .step(Step::delay("wait", Duration::ZERO).effect(Effect::AtMostOnce)),
        )
        .err()
        .ok_or("accepted")?;
    assert!(matches!(err, DefineError::InvalidTimer { .. }), "{err}");
    Ok(())
}

/// A database that fails as `plan` says, once per call in order (0 apply,
/// 1 temporary, 2 permanent, 3 unknown), over a `MemoryDatabase`; it
/// records every key it was asked with.
struct Flaky {
    db: crate::MemoryDatabase,
    plan: Vec<u8>,
    calls: Mutex<Vec<IdempotencyKey>>,
}

impl crate::Database for Flaky {
    fn apply(
        &self,
        write: &crate::Write,
        key: &IdempotencyKey,
    ) -> Result<crate::Applied, crate::DbError> {
        let n = {
            let mut c = self
                .calls
                .lock()
                .map_err(|_| crate::DbError::Temporary("poisoned".into()))?;
            c.push(key.clone());
            c.len() - 1
        };
        match self.plan.get(n).copied().unwrap_or(0) {
            1 => Err(crate::DbError::Temporary("pool exhausted".into())),
            2 => Err(crate::DbError::Permanent("no such table".into())),
            3 => Err(crate::DbError::Unknown(
                "connection lost after the write".into(),
            )),
            _ => self.db.apply(write, key),
        }
    }
}

fn db_engine(
    plan: &[u8],
    effect: Effect,
) -> Result<(Engine, Arc<Flaky>), Box<dyn std::error::Error>> {
    let db = Arc::new(Flaky {
        db: crate::MemoryDatabase::new(),
        plan: plan.to_vec(),
        calls: Mutex::default(),
    });
    let engine = Engine::builder()
        .inline()
        .policy(Policy::new().retries(now_retry()))
        .database(Arc::clone(&db))
        .build()?;
    engine.handler("build", |ctx| {
        let w = crate::Write::upsert("users", ctx.input(), b"row");
        ctx.set_output(&w.encode())?;
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("save")
            .on("user")
            .step(Step::new("build"))
            .step(Step::db_write("save").input("build").effect(effect))
            .step(
                Step::new("after")
                    .run("build")
                    .when(crate::Condition::output("save").equals("new")),
            ),
    )?;
    Ok((engine, db))
}

#[test]
fn test_a_db_write_step_applies_its_write_once_with_its_key() -> R {
    let (engine, db) = db_engine(&[1, 0], Effect::AtLeastOnce)?;
    let run = engine.emit("user", b"42")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!(db.db.get("users", b"42").as_deref(), Some(&b"row"[..]));
    // The temporary failure retried with the same key, the step's.
    let calls = db.calls.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(calls, vec![IdempotencyKey::new(run, 1); 2]);
    // Its output is "new", which the condition after it saw.
    let detail = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(detail.steps[2].state, StepStatus::Done);
    Ok(())
}

#[test]
fn test_a_db_write_step_fails_for_good_or_ends_unknown_as_its_error_says() -> R {
    let (engine, _db) = db_engine(&[2], Effect::AtLeastOnce)?;
    engine.emit("user", b"1")?;
    engine.run_until_idle()?;
    let dead = engine.dead_letters().list()?;
    assert_eq!(
        (dead[0].kind, dead[0].attempts),
        (DeadLetterKind::StepFailed, 1)
    );
    assert!(
        dead[0].reason.contains("no such table"),
        "{}",
        dead[0].reason
    );

    // Unknown: retried at least once, and the key makes it a no-op.
    let (engine, db) = db_engine(&[3, 0], Effect::AtLeastOnce)?;
    let run = engine.emit("user", b"2")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!(db.calls.lock().map_err(|_| "poisoned")?.len(), 2);

    // ...and the end of an at-most-once write.
    let (engine, db) = db_engine(&[3, 0], Effect::AtMostOnce)?;
    engine.emit("user", b"3")?;
    engine.run_until_idle()?;
    assert_eq!(
        engine.dead_letters().list()?[0].kind,
        DeadLetterKind::EffectUnknown
    );
    assert_eq!(db.calls.lock().map_err(|_| "poisoned")?.len(), 1);
    Ok(())
}

#[test]
fn test_a_db_write_step_refuses_an_input_that_is_not_a_write() -> R {
    let engine = Engine::builder()
        .inline()
        .database(crate::MemoryDatabase::new())
        .build()?;
    engine.pipeline(Pipeline::new("p").on("x").step(Step::db_write("save")))?;
    engine.emit("x", b"not a write")?;
    engine.run_until_idle()?;
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead[0].attempts, 1);
    assert!(dead[0].reason.contains("not a write"), "{}", dead[0].reason);
    Ok(())
}

#[test]
fn test_a_db_write_step_needs_a_database_and_its_name_is_reserved() -> R {
    let engine = inline()?;
    let err = engine
        .pipeline(Pipeline::new("p").on("x").step(Step::db_write("save")))
        .err()
        .ok_or("defined")?;
    assert!(
        matches!(&err, DefineError::NotConfigured { step, .. } if step == "save"),
        "{err}"
    );
    assert!(err.to_string().contains("Builder::database"));
    // No application can register the built-in's handler name.
    assert!(matches!(
        engine.handler(crate::steps::DB_WRITE, |_| Ok(())),
        Err(DefineError::InvalidName { .. })
    ));
    // Nor name a compensation with it.
    let engine = Engine::builder()
        .inline()
        .database(crate::MemoryDatabase::new())
        .build()?;
    engine.handler("a", |_| Ok(()))?;
    assert!(matches!(
        engine.pipeline(
            Pipeline::new("p")
                .on("x")
                .step(Step::new("a").compensate(crate::steps::DB_WRITE))
        ),
        Err(DefineError::InvalidName { .. })
    ));
    Ok(())
}

#[test]
fn test_a_db_write_pipeline_survives_a_restart_and_keeps_its_key() -> R {
    let dir = TempDir::new("db-restart");
    let db = Arc::new(crate::MemoryDatabase::new());
    let open = |db: &Arc<crate::MemoryDatabase>| -> Result<Engine, Box<dyn std::error::Error>> {
        let engine = reopened(|| {
            Engine::builder()
                .inline()
                .dir(dir.path())
                .database(Arc::clone(db))
                .build()
        })?;
        engine.pipeline(Pipeline::new("p").on("x").step(Step::db_write("save")))?;
        Ok(engine)
    };
    let run = {
        let engine = open(&db)?;
        let run = engine
            .emit("x", &crate::Write::insert("t", b"k", b"v").encode())?
            .runs[0];
        // The write is applied, and the engine stops before its completion
        // is recorded: the task ran outside the engine's bookkeeping.
        let task = engine.inner().queue.try_pop().ok_or("no task")?;
        let key = IdempotencyKey::new(run, task.step);
        crate::Database::apply(&*db, &crate::Write::insert("t", b"k", b"v"), &key)?;
        run
    };
    let engine = open(&db)?;
    engine.run_until_idle()?;
    // The step ran again with the same key, so the insert did not fail.
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!((db.rows("t"), db.applied()), (1, 1));
    Ok(())
}

/// A notifier that fails as `plan` says, once per call in order (0 take,
/// 1 temporary, 2 permanent, 3 unknown), and keeps what it took by key.
#[derive(Default)]
struct Inbox {
    plan: Vec<u8>,
    calls: Mutex<usize>,
    took: Mutex<HashMap<IdempotencyKey, crate::Notification>>,
}

impl crate::Notifier for Inbox {
    fn notify(
        &self,
        n: &crate::Notification,
        key: &IdempotencyKey,
    ) -> Result<(), crate::NotifyError> {
        let call = {
            let mut c = self
                .calls
                .lock()
                .map_err(|_| crate::NotifyError::Temporary("poisoned".into()))?;
            *c += 1;
            *c - 1
        };
        match self.plan.get(call).copied().unwrap_or(0) {
            1 => return Err(crate::NotifyError::Temporary("provider down".into())),
            2 => return Err(crate::NotifyError::Permanent("no such device".into())),
            3 => {
                return Err(crate::NotifyError::Unknown(
                    "timed out after sending".into(),
                ));
            }
            _ => {}
        }
        self.took
            .lock()
            .map_err(|_| crate::NotifyError::Temporary("poisoned".into()))?
            .entry(key.clone())
            .or_insert_with(|| n.clone());
        Ok(())
    }
}

fn compose(engine: &Engine) -> Result<(), DefineError> {
    engine.handler("compose", |ctx| {
        let to = String::from_utf8_lossy(ctx.input()).into_owned();
        let n = crate::Notification::new("push", &to, "Shipped").with_data(b"/orders/7");
        ctx.set_output(&n.encode())?;
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("tell")
            .on("order.shipped")
            .policy(Policy::new().retries(now_retry()))
            .step(Step::new("compose"))
            .step(Step::notify("tell").input("compose")),
    )?;
    Ok(())
}

#[test]
fn test_a_notify_step_hands_its_notification_over_with_its_key() -> R {
    let inbox = Arc::new(Inbox {
        plan: vec![1, 0],
        ..Inbox::default()
    });
    let engine = Engine::builder()
        .inline()
        .notifier(Arc::clone(&inbox))
        .build()?;
    compose(&engine)?;
    let run = engine.emit("order.shipped", b"user-42")?.runs[0];
    engine.run_until_idle()?;
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    let took = inbox.took.lock().map_err(|_| "poisoned")?;
    let n = took
        .get(&IdempotencyKey::new(run, 1))
        .ok_or("not notified")?;
    assert_eq!(
        (n.recipient(), n.title(), n.data()),
        ("user-42", "Shipped", &b"/orders/7"[..])
    );
    assert_eq!(*inbox.calls.lock().map_err(|_| "poisoned")?, 2);
    Ok(())
}

#[test]
fn test_a_notify_step_fails_for_good_or_ends_unknown_as_its_error_says() -> R {
    for (plan, effect, kind) in [
        (vec![2], Effect::AtLeastOnce, DeadLetterKind::StepFailed),
        (vec![3], Effect::AtMostOnce, DeadLetterKind::EffectUnknown),
    ] {
        let inbox = Arc::new(Inbox {
            plan,
            ..Inbox::default()
        });
        let engine = Engine::builder()
            .inline()
            .notifier(Arc::clone(&inbox))
            .build()?;
        engine.handler("compose", |ctx| {
            ctx.set_output(&crate::Notification::new("push", "u", "t").encode())?;
            Ok(())
        })?;
        engine.pipeline(
            Pipeline::new("tell")
                .on("x")
                .step(Step::new("compose"))
                .step(Step::notify("tell").input("compose").effect(effect)),
        )?;
        engine.emit("x", b"")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert_eq!((dead[0].kind, dead[0].attempts), (kind, 1));
    }
    // An input that is not a notification fails for good.
    let engine = Engine::builder().inline().notify_topic("out").build()?;
    engine.pipeline(Pipeline::new("p").on("x").step(Step::notify("tell")))?;
    engine.emit("x", b"not a notification")?;
    engine.run_until_idle()?;
    assert!(
        engine.dead_letters().list()?[0]
            .reason
            .contains("not a notification")
    );
    Ok(())
}

#[test]
fn test_a_notify_topic_sends_each_notification_once_through_the_outbox() -> R {
    let dir = TempDir::new("notify-topic");
    let got: Seen = Arc::default();
    let open = |got: &Seen| -> Result<Engine, Box<dyn std::error::Error>> {
        let engine = reopened(|| {
            Engine::builder()
                .inline()
                .dir(dir.path())
                .notify_topic("notify.out")
                .build()
        })?;
        compose(&engine)?;
        let g = Arc::clone(got);
        engine.on("notify.out", move |ctx| {
            let n = crate::Notification::decode(ctx.input())
                .map_err(|e| StepError::permanent(e.to_string()))?;
            g.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push((n.recipient().to_owned(), ctx.input().to_vec()));
            Ok(())
        })?;
        Ok(engine)
    };
    {
        let engine = open(&got)?;
        engine.emit("order.shipped", b"user-1")?;
        engine.emit("order.shipped", b"user-2")?;
        // One run's compose step, then stop with the rest in flight.
        let task = engine.inner().queue.try_pop().ok_or("no task")?;
        engine.inner().run_inline(&task);
    }
    let engine = open(&got)?;
    engine.run_until_idle()?;
    let mut to: Vec<String> = got
        .lock()
        .map_err(|_| "poisoned")?
        .iter()
        .map(|(r, _)| r.clone())
        .collect();
    to.sort();
    assert_eq!(to, ["user-1", "user-2"]);
    Ok(())
}

#[test]
fn test_a_notify_step_needs_a_target_and_a_bad_topic_is_refused_at_open() -> R {
    let engine = inline()?;
    let err = engine
        .pipeline(Pipeline::new("p").on("x").step(Step::notify("tell")))
        .err()
        .ok_or("defined")?;
    assert!(err.to_string().contains("Builder::notifier"), "{err}");
    let err = Engine::builder()
        .inline()
        .notify_topic("Bad Topic")
        .build()
        .err()
        .ok_or("opened")?;
    assert!(
        matches!(
            err,
            OpenError::InvalidConfig {
                what: "notify topic",
                ..
            }
        ),
        "{err}"
    );
    // The later setting wins.
    let engine = Engine::builder()
        .inline()
        .notify_topic("Bad Topic")
        .notifier(Inbox::default())
        .build()?;
    engine.pipeline(Pipeline::new("p").on("x").step(Step::notify("tell")))?;
    Ok(())
}

/// The email step against smtp-net's in-process test server (D-058).
#[cfg(feature = "email")]
mod email {
    use smtp_net::{
        Stage,
        testing::{Fault, TestServer},
    };

    use super::*;

    const KEY: [u8; crate::WIRE_KEY_LEN] = [42; crate::WIRE_KEY_LEN];

    type Kept = Arc<Mutex<Vec<Vec<u8>>>>;

    fn open(server: &TestServer) -> Result<Engine, OpenError> {
        Engine::builder()
            .inline()
            .smtp(server.server(), "example.com")
            .wire_key(&KEY)
            .build()
    }

    /// "compose" turns the payload into an email to that address; "send"
    /// sends it with `effect`; "keep" records the Message-ID it got.
    fn define(engine: &Engine, effect: Effect, kept: &Kept) -> Result<(), DefineError> {
        engine.handler("compose", |ctx| {
            let to = String::from_utf8_lossy(ctx.input()).into_owned();
            let e = crate::Email::new("Shop <no-reply@example.com>", &to, "Your receipt")
                .with_text("Thank you.");
            ctx.set_output(&e.encode())?;
            Ok(())
        })?;
        let kept = Arc::clone(kept);
        engine.handler("keep", move |ctx| {
            let id = ctx.output_of("send").unwrap_or_default().to_vec();
            kept.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push(id);
            Ok(())
        })?;
        engine.pipeline(
            Pipeline::new("receipt")
                .on("order.paid")
                .policy(Policy::new().retries(now_retry()))
                .step(Step::new("compose"))
                .step(
                    Step::email("send")
                        .input("compose")
                        .after(["compose"])
                        .effect(effect),
                )
                .step(Step::new("keep").after(["send"])),
        )?;
        Ok(())
    }

    fn message_id(data: &[u8]) -> Option<String> {
        let text = String::from_utf8_lossy(data);
        text.lines()
            .find_map(|l| l.strip_prefix("Message-ID: "))
            .map(|v| v.trim().trim_matches(['<', '>']).to_owned())
    }

    #[test]
    fn test_an_email_step_sends_with_a_message_id_derived_from_its_key() -> R {
        let server = TestServer::start()?;
        let engine = open(&server)?;
        let kept: Kept = Arc::default();
        define(&engine, Effect::AtLeastOnce, &kept)?;
        let run = engine.emit("order.paid", b"user@example.org")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        let got = server.received();
        assert_eq!(got.len(), 1);
        let id = message_id(&got[0].data).ok_or("no Message-ID")?;
        let key = IdempotencyKey::new(run, 1);
        let want = crate::steps::wire::WireKey::new(&KEY).id(&key, "example.com");
        assert_eq!(id, format!("{want}@example.com"));
        // The step's output is the Message-ID.
        let kept = kept.lock().map_err(|_| "poisoned")?;
        assert_eq!(kept.as_slice(), [id.clone().into_bytes()]);
        // The raw key, and the run id in any form, never go on the wire.
        let wire = String::from_utf8_lossy(&got[0].data).to_ascii_lowercase();
        let run_hex = run.to_string().to_ascii_lowercase();
        assert!(!wire.contains(&key.to_string().to_ascii_lowercase()));
        assert!(!wire.contains(&run_hex), "the run id went out");
        assert!(!wire.contains(&run_hex[..16]), "half the run id went out");
        assert_eq!(got[0].recipients, ["user@example.org"]);
        Ok(())
    }

    #[test]
    fn test_an_email_lost_after_data_is_resent_with_the_same_message_id_or_dead_lettered() -> R {
        // At least once: every try stores the message and loses the reply;
        // each resend carries the same Message-ID, so the receiver can drop
        // the copies.
        let server = TestServer::builder()
            .fault(Fault::CloseAfterDataEnd)
            .start()?;
        let engine = open(&server)?;
        define(&engine, Effect::AtLeastOnce, &Kept::default())?;
        engine.emit("order.paid", b"user@example.org")?;
        engine.run_until_idle()?;
        let got = server.received();
        assert!(got.len() >= 2, "{} sends", got.len());
        let first = message_id(&got[0].data).ok_or("no Message-ID")?;
        assert!(
            got.iter()
                .all(|m| message_id(&m.data).as_ref() == Some(&first))
        );
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead[0].kind, DeadLetterKind::StepFailed);
        assert_eq!(dead[0].attempts as usize, got.len());

        // At most once: one send, then the dead-letter queue.
        let server = TestServer::builder()
            .fault(Fault::CloseAfterDataEnd)
            .start()?;
        let engine = open(&server)?;
        define(&engine, Effect::AtMostOnce, &Kept::default())?;
        engine.emit("order.paid", b"user@example.org")?;
        engine.run_until_idle()?;
        assert_eq!(server.received().len(), 1);
        let dead = engine.dead_letters().list()?;
        assert_eq!(
            (dead[0].kind, dead[0].attempts),
            (DeadLetterKind::EffectUnknown, 1)
        );
        Ok(())
    }

    #[test]
    fn test_an_email_step_retries_a_busy_server_and_fails_a_refusal_for_good() -> R {
        // A connection lost before the message: temporary, nothing sent.
        let server = TestServer::builder()
            .fault(Fault::CloseAt(Stage::Mail))
            .start()?;
        let engine = open(&server)?;
        define(&engine, Effect::AtLeastOnce, &Kept::default())?;
        engine.emit("order.paid", b"user@example.org")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        let d = dead.first().ok_or("the run was not dead-lettered")?;
        assert!(d.attempts > 1, "a temporary failure was not retried: {d:?}");
        assert!(server.received().is_empty());

        let server = TestServer::builder()
            .fault(Fault::ReplyAt {
                stage: Stage::Rcpt,
                reply: "550 5.1.1 no such user",
            })
            .start()?;
        let engine = open(&server)?;
        define(&engine, Effect::AtLeastOnce, &Kept::default())?;
        engine.emit("order.paid", b"user@example.org")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        let d = dead.first().ok_or("the run was not dead-lettered")?;
        assert_eq!(
            (d.kind, d.attempts),
            (DeadLetterKind::StepFailed, 1),
            "a refusal was retried: {d:?}"
        );

        // An address that does not parse, and an input that is not an
        // email, fail for good without a connection.
        let server = TestServer::start()?;
        let engine = open(&server)?;
        define(&engine, Effect::AtLeastOnce, &Kept::default())?;
        engine.pipeline(Pipeline::new("raw").on("raw").step(Step::email("send")))?;
        engine.emit("order.paid", b"not an address")?;
        engine.emit("raw", b"not an email")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 2, "{dead:?}");
        assert!(dead.iter().all(|d| d.attempts == 1), "{dead:?}");
        assert!(
            dead.iter().any(|d| d.reason.contains("cannot be built")),
            "{dead:?}"
        );
        assert!(
            dead.iter().any(|d| d.reason.contains("not an email")),
            "{dead:?}"
        );
        assert_eq!(server.connections(), 0);
        Ok(())
    }

    #[test]
    fn test_an_email_step_needs_a_server_and_a_wire_key_and_a_domain() -> R {
        let server = TestServer::start()?;
        let p = || Pipeline::new("p").on("x").step(Step::email("send"));
        for builder in [
            Engine::builder().inline().wire_key(&KEY),
            Engine::builder()
                .inline()
                .smtp(server.server(), "example.com"),
        ] {
            let engine = builder.build()?;
            match engine.pipeline(p()) {
                Err(DefineError::NotConfigured { needs, .. }) => {
                    assert!(needs.contains("wire_key"), "{needs}");
                }
                other => return Err(format!("defined without its seam: {other:?}").into()),
            }
        }
        match Engine::builder()
            .inline()
            .smtp(server.server(), "not a domain")
            .wire_key(&KEY)
            .build()
        {
            Err(OpenError::InvalidConfig { what, .. }) => assert_eq!(what, "Message-ID domain"),
            other => return Err(format!("opened with a bad domain: {:?}", other.err()).into()),
        }
        // The builder's Debug never shows the key.
        let b = format!("{:?}", Engine::builder().wire_key(&KEY));
        assert!(!b.contains("42"), "{b}");
        Ok(())
    }
}

#[cfg(feature = "http")]
mod http {
    use std::{
        collections::VecDeque,
        io::{Read, Write},
        net::{IpAddr, Ipv4Addr},
        sync::mpsc,
        time::Instant,
    };

    use http_net::{Response, ServerConn, ServerEvent};

    use super::*;
    use crate::{Http, HttpConfig, SecurityLog, StandardEgress};

    const KEY: [u8; crate::WIRE_KEY_LEN] = [9; crate::WIRE_KEY_LEN];

    /// The test server's CA certificate, and its own certificate and key,
    /// from `tests/data`. The package ships only the CA certificate, so no
    /// private key ships; crypt-io makes no certificates, so the HTTPS test
    /// skips in a packaged crate and says so.
    fn data(name: &str) -> Result<Vec<u8>, String> {
        crate::test_files::read(&format!("tests/data/{name}"))
    }

    /// What the test server does with one request.
    #[derive(Clone)]
    enum Act {
        Reply(u16, Vec<(&'static str, &'static str)>, Vec<u8>),
        /// Reads the request, then closes without a reply.
        Drop,
        /// Waits, then replies 200.
        Slow(Duration),
        /// Applies the idempotency key once: 200 "new", or 200 "already".
        Honour,
        /// Applies the idempotency key, then closes without a reply.
        HonourThenDrop,
    }

    fn reply(status: u16) -> Act {
        Act::Reply(status, Vec::new(), Vec::new())
    }

    /// One request as the server read it.
    #[derive(Debug, Clone)]
    struct Got {
        method: String,
        path: String,
        headers: Vec<(String, Vec<u8>)>,
        body: Vec<u8>,
        /// Every byte that arrived, for checks on what went on the wire.
        raw: Vec<u8>,
    }

    impl Got {
        fn header(&self, name: &str) -> Option<&[u8]> {
            self.headers
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_slice())
        }
    }

    #[derive(Default)]
    struct Shared {
        got: Mutex<Vec<Got>>,
        script: Mutex<VecDeque<Act>>,
        applied: Mutex<Vec<Vec<u8>>>,
        connections: AtomicUsize,
    }

    /// An HTTP server on 127.0.0.1 that follows a script, one connection
    /// per request; with `tls`, it serves the test certificate for
    /// `localhost`.
    struct Server {
        port: u16,
        tls: bool,
        shared: Arc<Shared>,
    }

    impl Server {
        fn start(tls: bool, script: Vec<Act>) -> Result<Self, Box<dyn std::error::Error>> {
            let listener = crate::test_net::bind_loopback()?;
            let port = listener.local_addr()?.port();
            let shared = Arc::new(Shared {
                script: Mutex::new(script.into()),
                ..Shared::default()
            });
            let acceptor = if tls {
                Some(tls_net::server_from_pem(
                    &data("http-site.pem")?,
                    &data("http-site.key")?,
                )?)
            } else {
                None
            };
            let s = Arc::clone(&shared);
            std::thread::spawn(move || {
                for conn in listener.incoming().flatten() {
                    s.connections.fetch_add(1, Ordering::SeqCst);
                    let s = Arc::clone(&s);
                    let acceptor = acceptor.clone();
                    std::thread::spawn(move || {
                        let _ = conn.set_read_timeout(Some(Duration::from_secs(10)));
                        match acceptor {
                            Some(a) => {
                                if let Ok(mut t) = a.accept_stream(conn)
                                    && serve(&mut t, &s)
                                {
                                    let _ = t.close();
                                }
                            }
                            None => {
                                let mut c = conn;
                                let _ = serve(&mut c, &s);
                            }
                        }
                    });
                }
            });
            Ok(Self { port, tls, shared })
        }

        fn url(&self, path: &str) -> String {
            if self.tls {
                format!("https://localhost:{}{path}", self.port)
            } else {
                format!("http://127.0.0.1:{}{path}", self.port)
            }
        }

        fn got(&self) -> Vec<Got> {
            self.shared
                .got
                .lock()
                .map(|g| g.clone())
                .unwrap_or_default()
        }

        fn connections(&self) -> usize {
            self.shared.connections.load(Ordering::SeqCst)
        }

        fn applied(&self) -> usize {
            self.shared.applied.lock().map(|a| a.len()).unwrap_or(0)
        }

        /// Loopback and this server's port only.
        fn egress(&self) -> StandardEgress {
            StandardEgress::new()
                .allow(IpAddr::V4(Ipv4Addr::LOCALHOST), 32)
                .with_ports(&[self.port])
        }
    }

    /// Serves one request; whether a reply was written.
    fn serve<S: Read + Write>(io: &mut S, s: &Shared) -> bool {
        let mut conn = ServerConn::new();
        let mut got = Got {
            method: String::new(),
            path: String::new(),
            headers: Vec::new(),
            body: Vec::new(),
            raw: Vec::new(),
        };
        loop {
            let event = match conn.poll() {
                Ok(e) => e,
                Err(_) => return false,
            };
            match event {
                ServerEvent::Request(req) => {
                    got.method = req.method_str().to_owned();
                    got.path = req.path().to_owned();
                    got.headers = req
                        .headers()
                        .map(|(n, v)| (n.to_owned(), v.to_vec()))
                        .collect();
                }
                ServerEvent::Body(b) => got.body.extend_from_slice(b),
                ServerEvent::RequestEnd => break,
                ServerEvent::NeedInput => {
                    let buf = conn.read_buf();
                    match io.read(buf) {
                        Ok(0) | Err(_) => return false,
                        Ok(n) => {
                            got.raw.extend_from_slice(&buf[..n]);
                            conn.commit(n);
                        }
                    }
                }
                _ => return false,
            }
        }
        let key = got.header("idempotency-key").unwrap_or_default().to_vec();
        if let Ok(mut g) = s.got.lock() {
            g.push(got);
        }
        let act = s
            .script
            .lock()
            .ok()
            .and_then(|mut q| q.pop_front())
            .unwrap_or(Act::Reply(200, Vec::new(), b"ok".to_vec()));
        let apply = || {
            let mut a = s
                .applied
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if a.contains(&key) {
                false
            } else {
                a.push(key.clone());
                true
            }
        };
        let response = match act {
            Act::Reply(status, headers, body) => {
                let mut r = Response::new(status);
                for (n, v) in headers {
                    r = r.header(n, v);
                }
                r.body(body)
            }
            Act::Drop => return false,
            Act::Slow(d) => {
                std::thread::sleep(d);
                Response::text(200, "slow")
            }
            Act::Honour => {
                let fresh = apply();
                Response::text(200, if fresh { "new" } else { "already" })
            }
            Act::HonourThenDrop => {
                apply();
                return false;
            }
        };
        let mut out = Vec::new();
        if conn.respond(&response, &mut out).is_err() {
            return false;
        }
        io.write_all(&out).and_then(|()| io.flush()).is_ok()
    }

    type Kept = Arc<Mutex<Vec<Vec<u8>>>>;

    fn open(cfg: HttpConfig) -> Result<(Engine, Arc<SecurityLog>), OpenError> {
        let log = Arc::new(SecurityLog::new());
        let engine = Engine::builder()
            .inline()
            .http(cfg)
            .security_sink(log.clone())
            .wire_key(&KEY)
            .build()?;
        Ok((engine, log))
    }

    fn open_for(server: &Server) -> Result<(Engine, Arc<SecurityLog>), Box<dyn std::error::Error>> {
        let cfg = HttpConfig::new()
            .egress(server.egress())
            .trust_pem(&data("http-ca.pem")?);
        Ok(open(cfg)?)
    }

    /// "build" passes the payload on; "send" sends it with `effect`; "keep"
    /// records the response body it got.
    fn define(engine: &Engine, request: Http, effect: Effect) -> Result<Kept, DefineError> {
        define_with(engine, request, effect, now_retry())
    }

    /// As `define`, with the pipeline's retry policy given.
    fn define_with(
        engine: &Engine,
        request: Http,
        effect: Effect,
        retry: Retry,
    ) -> Result<Kept, DefineError> {
        engine.handler("build", |ctx| {
            let p = ctx.input().to_vec();
            ctx.set_output(&p)?;
            Ok(())
        })?;
        let kept: Kept = Arc::default();
        let k = Arc::clone(&kept);
        engine.handler("keep", move |ctx| {
            let out = ctx.output_of("send").unwrap_or_default().to_vec();
            k.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push(out);
            Ok(())
        })?;
        engine.pipeline(
            Pipeline::new("orders")
                .on("order.placed")
                .policy(Policy::new().retries(retry))
                .step(Step::new("build"))
                .step(
                    Step::http("send", request)
                        .input("build")
                        .after(["build"])
                        .effect(effect),
                )
                .step(Step::new("keep").after(["send"])),
        )?;
        Ok(kept)
    }

    fn wire_id(run: RunId, host: &str) -> String {
        crate::steps::wire::WireKey::new(&KEY).id(&IdempotencyKey::new(run, 1), host)
    }

    #[test]
    fn test_an_http_step_posts_its_input_with_a_derived_idempotency_key() -> R {
        let server = Server::start(false, Vec::new())?;
        let (engine, log) = open_for(&server)?;
        let request = Http::post(&server.url("/v1/orders?src=test"))
            .header("Content-Type", "application/json")
            .header("x-trace", "t1");
        let kept = define(&engine, request, Effect::AtLeastOnce)?;
        let run = engine.emit("order.placed", br#"{"id":7}"#)?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        let got = server.got();
        assert_eq!(got.len(), 1);
        let g = &got[0];
        assert_eq!((g.method.as_str(), g.path.as_str()), ("POST", "/v1/orders"));
        assert_eq!(g.body, br#"{"id":7}"#);
        assert_eq!(g.header("content-type"), Some(&b"application/json"[..]));
        assert_eq!(g.header("x-trace"), Some(&b"t1"[..]));
        let host = format!("127.0.0.1:{}", server.port);
        assert_eq!(g.header("host"), Some(host.as_bytes()));
        let key = wire_id(run, "127.0.0.1");
        assert_eq!(key.len(), 64);
        assert_eq!(g.header("idempotency-key"), Some(key.as_bytes()));
        // The step's output is the response body.
        assert_eq!(
            kept.lock().map_err(|_| "poisoned")?.as_slice(),
            [b"ok".to_vec()]
        );
        // The raw key, and the run id in any form, never go on the wire.
        let wire = String::from_utf8_lossy(&g.raw).to_ascii_lowercase();
        let run_hex = run.to_string().to_ascii_lowercase();
        let raw_key = IdempotencyKey::new(run, 1).to_string().to_ascii_lowercase();
        assert!(!wire.contains(&raw_key), "the raw key went out");
        assert!(!wire.contains(&run_hex), "the run id went out");
        assert!(!wire.contains(&run_hex[..16]), "half the run id went out");
        assert!(log.signals().is_empty());
        Ok(())
    }

    #[test]
    fn test_http_statuses_retry_fail_or_are_unknown() -> R {
        // Retried statuses, then a success: two requests, one key.
        for s in [408, 425, 429, 503] {
            let server = Server::start(
                false,
                vec![Act::Reply(s, vec![("retry-after", "0")], Vec::new())],
            )?;
            let (engine, _) = open_for(&server)?;
            define(&engine, Http::post(&server.url("/")), Effect::AtMostOnce)?;
            let run = engine.emit("order.placed", b"x")?.runs[0];
            engine.run_until_idle()?;
            assert_eq!(status(&engine, run), Some(RunStatus::Completed), "{s}");
            let got = server.got();
            assert_eq!(got.len(), 2, "{s}");
            assert_eq!(
                got[0].header("idempotency-key"),
                got[1].header("idempotency-key")
            );
        }
        // Permanent: one request, then the dead-letter queue.
        for (s, says) in [
            (404, "404"),
            (400, "400"),
            (301, "redirects are not followed"),
        ] {
            let server = Server::start(false, vec![reply(s)])?;
            let (engine, _) = open_for(&server)?;
            define(&engine, Http::post(&server.url("/")), Effect::AtLeastOnce)?;
            engine.emit("order.placed", b"x")?;
            engine.run_until_idle()?;
            let dead = engine.dead_letters().list()?;
            assert_eq!(dead.len(), 1, "{s}");
            assert_eq!(dead[0].kind, DeadLetterKind::StepFailed);
            assert!(dead[0].reason.contains(says), "{}", dead[0].reason);
            assert_eq!(server.got().len(), 1, "{s}");
        }
        // Another 5xx may have applied the request: at least once sends it
        // again with the same key; at most once ends the run as unknown.
        let server = Server::start(false, vec![reply(500), reply(502)])?;
        let (engine, _) = open_for(&server)?;
        define(&engine, Http::put(&server.url("/o/7")), Effect::AtLeastOnce)?;
        let run = engine.emit("order.placed", b"x")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        let got = server.got();
        assert_eq!(got.len(), 3);
        assert!(
            got.iter()
                .all(|g| g.header("idempotency-key") == got[0].header("idempotency-key"))
        );

        let server = Server::start(false, vec![reply(504)])?;
        let (engine, _) = open_for(&server)?;
        define(&engine, Http::put(&server.url("/o/7")), Effect::AtMostOnce)?;
        engine.emit("order.placed", b"x")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead[0].kind, DeadLetterKind::EffectUnknown);
        assert_eq!(server.got().len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_reply_lost_after_the_request_is_resent_with_the_same_key_or_dead_lettered() -> R {
        // The server drops the first two requests on purpose. A connection
        // the machine itself fails to open (Windows' WSAENOBUFS under load,
        // dev/PLAN.md 11.4) is an attempt too, retried as nothing was sent,
        // so the run gets room for a few of those besides the two drops.
        let server = Server::start(false, vec![Act::Drop, Act::Drop])?;
        let (engine, _) = open_for(&server)?;
        let retry = Retry::attempts(8).backoff(Duration::ZERO, Duration::ZERO);
        define_with(
            &engine,
            Http::post(&server.url("/")),
            Effect::AtLeastOnce,
            retry,
        )?;
        let run = engine.emit("order.placed", b"x")?.runs[0];
        engine.run_until_idle()?;
        let steps = engine.monitor().run(run)?.map(|d| d.steps);
        let why = format!("{steps:?}, the server got {} requests", server.got().len());
        assert_eq!(status(&engine, run), Some(RunStatus::Completed), "{why}");
        let send = steps
            .iter()
            .flatten()
            .find(|s| s.name == "send")
            .ok_or("no send step")?;
        let local = send
            .failures
            .iter()
            .filter(|f| f.reason.starts_with("cannot connect"))
            .count();
        // Every other failure is one of the server's drops, and there are two.
        assert_eq!(send.failures.len() - local, 2, "{why}");
        assert_eq!(send.attempts as usize, 3 + local, "{why}");
        let got = server.got();
        assert_eq!(got.len(), 3, "{why}");
        let key = wire_id(run, "127.0.0.1");
        assert!(
            got.iter()
                .all(|g| g.header("idempotency-key") == Some(key.as_bytes()))
        );

        let server = Server::start(false, vec![Act::Drop])?;
        let (engine, _) = open_for(&server)?;
        define(&engine, Http::post(&server.url("/")), Effect::AtMostOnce)?;
        engine.emit("order.placed", b"x")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead[0].kind, DeadLetterKind::EffectUnknown);
        assert_eq!(server.got().len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_key_honouring_target_applies_a_retried_request_once() -> R {
        // C-2: the first try is applied and its reply lost; the retry
        // carries the same key, and the target applies nothing twice.
        let server = Server::start(false, vec![Act::HonourThenDrop, Act::Honour])?;
        let (engine, _) = open_for(&server)?;
        let kept = define(&engine, Http::post(&server.url("/")), Effect::AtLeastOnce)?;
        let run = engine.emit("order.placed", b"x")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        assert_eq!(server.got().len(), 2);
        assert_eq!(server.applied(), 1);
        assert_eq!(
            kept.lock().map_err(|_| "poisoned")?.as_slice(),
            [b"already".to_vec()]
        );
        Ok(())
    }

    #[test]
    fn test_the_total_timeout_bounds_a_slow_server() -> R {
        let server = Server::start(false, vec![Act::Slow(Duration::from_secs(3))])?;
        let cfg = HttpConfig::new()
            .egress(server.egress())
            .timeout(Duration::from_millis(300));
        let (engine, _) = open(cfg)?;
        define(&engine, Http::post(&server.url("/")), Effect::AtMostOnce)?;
        engine.emit("order.placed", b"x")?;
        let t = Instant::now();
        engine.run_until_idle()?;
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead[0].kind, DeadLetterKind::EffectUnknown);
        Ok(())
    }

    #[test]
    fn test_a_success_with_a_body_over_the_cap_fails_for_good() -> R {
        let server = Server::start(false, vec![Act::Reply(200, Vec::new(), vec![b'x'; 100])])?;
        let cfg = HttpConfig::new().egress(server.egress()).max_response(16);
        let (engine, _) = open(cfg)?;
        define(&engine, Http::post(&server.url("/")), Effect::AtLeastOnce)?;
        engine.emit("order.placed", b"x")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead[0].kind, DeadLetterKind::StepFailed);
        assert!(dead[0].reason.contains("16-byte cap"), "{}", dead[0].reason);
        assert_eq!(server.got().len(), 1);

        // An error status with a large body is still decided by its status.
        let server = Server::start(false, vec![Act::Reply(503, Vec::new(), vec![b'x'; 100])])?;
        let cfg = HttpConfig::new().egress(server.egress()).max_response(16);
        let (engine, _) = open(cfg)?;
        define(&engine, Http::post(&server.url("/")), Effect::AtLeastOnce)?;
        let run = engine.emit("order.placed", b"x")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        Ok(())
    }

    /// The security event for the one refused run, from the sink and the
    /// monitor.
    fn refused_once(
        engine: &Engine,
        log: &SecurityLog,
        rx: &mpsc::Receiver<MonitorEvent>,
        run: RunId,
    ) -> Result<crate::SecuritySignal, Box<dyn std::error::Error>> {
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 1);
        assert_eq!(dead[0].kind, DeadLetterKind::StepFailed);
        assert_eq!(dead[0].attempts, 1, "a refusal is not retried");
        assert!(dead[0].reason.contains("is refused"), "{}", dead[0].reason);
        let signals = log.signals();
        assert_eq!(signals.len(), 1);
        let s = signals[0].clone();
        assert_eq!(
            (s.generator, s.id, s.category, s.path),
            (
                "events-io",
                crate::SIGNAL_EGRESS_REFUSED,
                "policy",
                "egress.destination.refused"
            )
        );
        assert_eq!(
            (s.run, s.pipeline.as_str(), s.step.as_str()),
            (Some(run), "orders", "send")
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match rx.recv_timeout(left)? {
                MonitorEvent::SecurityRefusal {
                    run: r,
                    host,
                    port,
                    addr,
                    reason,
                    ..
                } => {
                    assert_eq!(
                        (r, host.as_str(), port, addr),
                        (run, s.host.as_str(), s.port, s.addr)
                    );
                    assert_eq!(reason, s.reason);
                    return Ok(s);
                }
                _ => continue,
            }
        }
    }

    #[test]
    fn test_refused_destinations_are_reported_and_never_contacted() -> R {
        let server = Server::start(false, Vec::new())?;
        let port = server.port;
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        for (url, policy, host, addr, why) in [
            // A loopback literal, with the port allowed.
            (
                server.url("/"),
                StandardEgress::new().with_ports(&[port]),
                "127.0.0.1",
                Some(loopback),
                "loopback address",
            ),
            // A name that resolves only to loopback addresses.
            (
                format!("http://localhost:{port}/"),
                StandardEgress::new().with_ports(&[port]),
                "localhost",
                None,
                "loopback address",
            ),
            // The default ports.
            (
                server.url("/"),
                StandardEgress::new(),
                "127.0.0.1",
                None,
                "is not allowed",
            ),
        ] {
            let (engine, log) = open(HttpConfig::new().egress(policy))?;
            let (tx, rx) = mpsc::channel();
            let _watch = engine.monitor().watch(tx);
            define(&engine, Http::post(&url), Effect::AtLeastOnce)?;
            let run = engine.emit("order.placed", b"x")?.runs[0];
            engine.run_until_idle()?;
            let s = refused_once(&engine, &log, &rx, run)?;
            assert_eq!((s.host.as_str(), s.port), (host, port));
            if let Some(a) = addr {
                assert_eq!(s.addr, Some(a));
            }
            if host == "localhost" {
                assert!(s.addr.is_some_and(|a| a.is_loopback()), "{:?}", s.addr);
            }
            assert!(s.reason.contains(why), "{}", s.reason);
        }
        assert_eq!(server.connections(), 0);
        Ok(())
    }

    #[test]
    fn test_https_verifies_the_server_and_carries_credentials_only_there() -> R {
        if crate::test_files::left_out("tests/data/http-site.key") {
            return Ok(());
        }
        let server = Server::start(true, Vec::new())?;
        let cfg = HttpConfig::new()
            .egress(server.egress())
            .trust_pem(&data("http-ca.pem")?)
            .credential("localhost", "authorization", b"Bearer t0ken");
        let (engine, _) = open(cfg)?;
        define(
            &engine,
            Http::get(&server.url("/v1/me")),
            Effect::AtLeastOnce,
        )?;
        let run = engine.emit("order.placed", b"ignored by a GET")?.runs[0];
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        let got = server.got();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].method, "GET");
        assert!(got[0].body.is_empty(), "a GET sends no body");
        assert_eq!(got[0].header("authorization"), Some(&b"Bearer t0ken"[..]));
        let key = wire_id(run, "localhost");
        assert_eq!(got[0].header("idempotency-key"), Some(key.as_bytes()));

        // Without the private CA the handshake fails: nothing is sent, and
        // the retries run out.
        let cfg = HttpConfig::new().egress(server.egress());
        let (engine, _) = open(cfg)?;
        define(
            &engine,
            Http::get(&server.url("/v1/me")),
            Effect::AtLeastOnce,
        )?;
        engine.emit("order.placed", b"x")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert!(
            dead[0].reason.contains("TLS handshake"),
            "{}",
            dead[0].reason
        );
        assert_eq!(server.got().len(), 1);

        // A credential is never sent over plain http.
        let plain = Server::start(false, Vec::new())?;
        let cfg = HttpConfig::new().egress(plain.egress()).credential(
            "127.0.0.1",
            "authorization",
            b"Bearer t0ken",
        );
        let (engine, _) = open(cfg)?;
        define(&engine, Http::get(&plain.url("/")), Effect::AtLeastOnce)?;
        engine.emit("order.placed", b"x")?;
        engine.run_until_idle()?;
        let dead = engine.dead_letters().list()?;
        assert!(
            dead[0].reason.contains("only over https"),
            "{}",
            dead[0].reason
        );
        assert_eq!(dead[0].attempts, 1);
        assert_eq!(plain.connections(), 0);
        Ok(())
    }

    /// Proxy variables are never read: run as a child process with every
    /// one of them pointing at a listener that must see nothing.
    #[test]
    fn test_http_ignores_proxy_variables() -> R {
        if let Ok(port) = std::env::var("EVENTS_IO_PROXY_TARGET") {
            // The child: send one request and check it completed.
            let port: u16 = port.parse()?;
            let egress = StandardEgress::new()
                .allow(IpAddr::V4(Ipv4Addr::LOCALHOST), 32)
                .with_ports(&[port]);
            let (engine, _) = open(HttpConfig::new().egress(egress))?;
            define(
                &engine,
                Http::post(&format!("http://127.0.0.1:{port}/")),
                Effect::AtMostOnce,
            )?;
            let run = engine.emit("order.placed", b"x")?.runs[0];
            engine.run_until_idle()?;
            assert_eq!(status(&engine, run), Some(RunStatus::Completed));
            return Ok(());
        }
        let target = Server::start(false, Vec::new())?;
        let proxy = Server::start(false, Vec::new())?;
        let p = format!("http://127.0.0.1:{}", proxy.port);
        let mut child = std::process::Command::new(std::env::current_exe()?);
        child
            .args([
                "engine::tests::http::test_http_ignores_proxy_variables",
                "--exact",
                "--test-threads=1",
            ])
            .env("EVENTS_IO_PROXY_TARGET", target.port.to_string())
            .env_remove("NO_PROXY")
            .env_remove("no_proxy");
        for v in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ] {
            child.env(v, &p);
        }
        let out = child.output()?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("1 passed"));
        assert_eq!(target.got().len(), 1);
        assert_eq!(proxy.connections(), 0);
        Ok(())
    }

    #[test]
    fn test_http_steps_need_their_seams_and_a_valid_request() -> R {
        let step = || Step::http("send", Http::post("https://api.example.com/v1"));
        let needs = |e: DefineError| match e {
            DefineError::NotConfigured { needs, .. } => needs,
            other => panic!("{other}"),
        };
        // No HTTP configuration, or no security sink: refused, naming both.
        let engine = inline()?;
        let e = engine
            .pipeline(Pipeline::new("p").on("a").step(step()))
            .unwrap_err();
        assert!(needs(e).contains("security_sink"));
        let engine = Engine::builder()
            .inline()
            .http(HttpConfig::new())
            .wire_key(&KEY)
            .build()?;
        let e = engine
            .pipeline(Pipeline::new("p").on("a").step(step()))
            .unwrap_err();
        assert!(needs(e).contains("security_sink"));

        let (engine, _) = open(HttpConfig::new())?;
        engine.pipeline(Pipeline::new("ok").on("a").step(step()))?;
        let invalid = |s: Step| match engine.pipeline(Pipeline::new("p").on("a").step(s)) {
            Err(DefineError::InvalidHttp { reason, .. }) => reason,
            other => panic!("{other:?}"),
        };
        assert!(invalid(Step::http("s", Http::post("ftp://a.example/"))).contains("http or https"));
        assert!(
            invalid(Step::http(
                "s",
                Http::post("https://a.example/").header("authorization", "x")
            ))
            .contains("credentials")
        );
        assert!(invalid(Step::new("s").run(crate::steps::HTTP)).contains("Step::http"));
        assert!(invalid(step().run("h")).contains("drop run"));
        Ok(())
    }

    #[test]
    fn test_an_http_step_survives_a_restart_with_its_request() -> R {
        let dir = TempDir::new("http-restart");
        let server = Server::start(false, Vec::new())?;
        let build = |dir: &TempDir| -> Result<Engine, Box<dyn std::error::Error>> {
            Ok(reopened(|| {
                Engine::builder()
                    .inline()
                    .dir(dir.path())
                    .http(HttpConfig::new().egress(server.egress()))
                    .security_sink(Arc::new(SecurityLog::new()))
                    .wire_key(&KEY)
                    .build()
            })?)
        };
        let engine = build(&dir)?;
        define(
            &engine,
            Http::patch(&server.url("/o?x=1")).header("x-v", "2"),
            Effect::AtLeastOnce,
        )?;
        let run = engine.emit("order.placed", b"body")?.runs[0];
        engine.shutdown(Duration::from_secs(1))?;
        // The run resumes after the restart, from the stored definition.
        let engine = build(&dir)?;
        engine.handler("build", |ctx| {
            let p = ctx.input().to_vec();
            ctx.set_output(&p)?;
            Ok(())
        })?;
        engine.handler("keep", |_| Ok(()))?;
        engine.run_until_idle()?;
        assert_eq!(status(&engine, run), Some(RunStatus::Completed));
        let got = server.got();
        assert_eq!(got.len(), 1);
        assert_eq!(
            (got[0].method.as_str(), got[0].path.as_str()),
            ("PATCH", "/o")
        );
        assert_eq!(got[0].header("x-v"), Some(&b"2"[..]));
        assert_eq!(got[0].body, b"body");
        Ok(())
    }
}

/// Sealed pipelines (D-062): what the ledger files hold, and what opens.
#[cfg(feature = "seal")]
mod seal {
    use super::*;

    const K1: [u8; crate::seal::SEAL_KEY_LEN] = [0x11; 32];
    const K2: [u8; crate::seal::SEAL_KEY_LEN] = [0x22; 32];
    const PAYLOAD: &[u8] = b"MARK-PAYLOAD-7f3a";
    const KEY: &[u8] = b"MARK-KEY-7f3a";
    const HEADER: &[u8] = b"MARK-HEADER-7f3a";
    const OUTPUT: &[u8] = b"MARK-OUTPUT-7f3a";
    const EMITTED: &[u8] = b"MARK-EMIT-7f3a";
    const CHECKPOINT: &[u8] = b"MARK-CHECKPOINT-7f3a";
    const SUBTASK: &[u8] = b"MARK-SUBTASK-7f3a";
    const MARKS: [&[u8]; 7] = [PAYLOAD, KEY, HEADER, OUTPUT, EMITTED, CHECKPOINT, SUBTASK];

    /// Every byte of every file under `dir` but the lock file.
    fn files(dir: &std::path::Path, out: &mut Vec<u8>) -> std::io::Result<()> {
        for e in std::fs::read_dir(dir)? {
            let p = e?.path();
            if p.is_dir() {
                files(&p, out)?;
            } else if p.file_name().is_some_and(|n| n != "LOCK") {
                // The lock file holds nothing, and Windows refuses reads of
                // it while the engine holds the lock.
                out.extend(std::fs::read(&p)?);
            }
        }
        Ok(())
    }

    /// The marks found in the ledger files.
    fn marks_in(dir: &TempDir) -> Result<Vec<String>, std::io::Error> {
        let mut all = Vec::new();
        files(dir.path(), &mut all)?;
        Ok(MARKS
            .iter()
            .filter(|m| all.windows(m.len()).any(|w| w == **m))
            .map(|m| String::from_utf8_lossy(m).into_owned())
            .collect())
    }

    fn open(dir: &TempDir, keys: &[(u32, &[u8; 32])]) -> Result<Engine, OpenError> {
        reopened(|| {
            let mut b = Engine::builder().inline().dir(dir.path());
            for (id, k) in keys {
                b = b.seal_key(*id, k);
            }
            b.build()
        })
    }

    fn pay(sealed: bool) -> Pipeline {
        Pipeline::new("pay")
            .on("pay.made")
            .sealed(sealed)
            .step(Step::new("a").run("a"))
            .step(Step::new("b").run("b").after(["a"]))
    }

    /// Step `a` keeps an output and emits a follow-up; step `b` keeps a
    /// checkpoint and a sub-task output, then waits an hour.
    fn define(engine: &Engine, sealed: bool) -> R {
        engine.handler("a", |ctx| {
            ctx.set_output(OUTPUT)?;
            ctx.emit("pay.next", EMITTED)?;
            Ok(())
        })?;
        engine.handler("b", |ctx| {
            ctx.checkpoint(CHECKPOINT)?;
            ctx.subtask("s", |_| Ok(SUBTASK.to_vec()))?;
            Err(StepError::retry_after(Duration::from_secs(3600), "later"))
        })?;
        engine.pipeline(pay(sealed))?;
        Ok(())
    }

    fn start(engine: &Engine) -> Result<RunId, Box<dyn std::error::Error>> {
        let e = engine
            .emit_with("pay.made", PAYLOAD)
            .key(KEY)
            .header("tenant", HEADER)
            .send()?;
        engine.run_until_idle()?;
        Ok(e.runs[0])
    }

    /// The run's data as the engine holds it in memory.
    fn data(engine: &Engine, run: RunId) -> Vec<Vec<u8>> {
        let sh = engine.inner().shard(&run);
        let Some(r) = sh.run(&run) else {
            return Vec::new();
        };
        let mut out = vec![
            r.event.payload.to_vec(),
            r.event.header("tenant").unwrap_or_default().to_vec(),
        ];
        for s in r.steps.iter() {
            out.push(s.output.as_deref().unwrap_or_default().to_vec());
            out.push(
                s.checkpoint
                    .as_ref()
                    .map(|(_, c)| c.to_vec())
                    .unwrap_or_default(),
            );
            for (_, o) in &s.subtasks {
                out.push(o.to_vec());
            }
        }
        out
    }

    #[test]
    fn test_a_sealed_pipeline_keeps_its_data_out_of_the_ledger_across_compaction_and_restart() -> R
    {
        let dir = TempDir::new("seal-roundtrip");
        let (run, before) = {
            let engine = open(&dir, &[(1, &K1)])?;
            define(&engine, true)?;
            let run = start(&engine)?;
            let before = data(&engine, run);
            for m in [PAYLOAD, HEADER, OUTPUT, CHECKPOINT, SUBTASK] {
                assert!(before.iter().any(|d| d == m), "{m:?} is not held");
            }
            assert_eq!(marks_in(&dir)?, Vec::<String>::new());
            engine.inner().compact()?;
            assert_eq!(marks_in(&dir)?, Vec::<String>::new());
            engine.shutdown(Duration::from_secs(1))?;
            (run, before)
        };
        let engine = open(&dir, &[(1, &K1)])?;
        assert_eq!(data(&engine, run), before);
        let again = engine.emit_with("pay.made", b"").key(KEY).send()?;
        assert!(again.duplicate);
        assert_eq!(again.runs, vec![run]);
        // Compacting again restates what was opened, sealed again.
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(1))?;
        assert_eq!(marks_in(&dir)?, Vec::<String>::new());
        let engine = open(&dir, &[(1, &K1)])?;
        assert_eq!(data(&engine, run), before);
        Ok(())
    }

    #[test]
    fn test_an_entry_under_a_key_not_given_stops_the_open() -> R {
        let dir = TempDir::new("seal-unknown");
        {
            let engine = open(&dir, &[(1, &K1)])?;
            define(&engine, true)?;
            start(&engine)?;
            engine.shutdown(Duration::from_secs(1))?;
        }
        for keys in [&[][..], &[(2, &K2)][..]] {
            match open(&dir, keys) {
                Err(OpenError::UnknownSealKey { id: 1 }) => {}
                other => panic!("expected UnknownSealKey 1, got {:?}", other.map(|_| ())),
            }
        }
        // The right id with other key bytes: the envelopes do not open.
        match open(&dir, &[(1, &K2)]) {
            Err(OpenError::Corrupt { reason, .. }) => assert!(reason.contains("seal key 1")),
            other => panic!("expected Corrupt, got {:?}", other.map(|_| ())),
        }
        assert!(open(&dir, &[(1, &K1)]).is_ok());
        Ok(())
    }

    #[test]
    fn test_a_new_key_seals_and_the_old_one_can_go_after_a_compaction() -> R {
        let dir = TempDir::new("seal-rotate");
        let (run, before) = {
            let engine = open(&dir, &[(1, &K1)])?;
            define(&engine, true)?;
            let run = start(&engine)?;
            let before = data(&engine, run);
            engine.shutdown(Duration::from_secs(1))?;
            (run, before)
        };
        {
            let engine = open(&dir, &[(1, &K1), (2, &K2)])?;
            assert_eq!(data(&engine, run), before);
            engine.shutdown(Duration::from_secs(1))?;
        }
        // Not yet compacted: the old key is still needed.
        assert!(matches!(
            open(&dir, &[(2, &K2)]),
            Err(OpenError::UnknownSealKey { id: 1 })
        ));
        {
            let engine = open(&dir, &[(1, &K1), (2, &K2)])?;
            engine.inner().compact()?;
            engine.shutdown(Duration::from_secs(1))?;
        }
        let engine = open(&dir, &[(2, &K2)])?;
        assert_eq!(data(&engine, run), before);
        assert_eq!(marks_in(&dir)?, Vec::<String>::new());
        Ok(())
    }

    #[test]
    fn test_one_key_id_given_twice_is_refused() {
        let dir = TempDir::new("seal-twice");
        assert!(matches!(
            open(&dir, &[(1, &K1), (1, &K2)]),
            Err(OpenError::InvalidConfig { .. })
        ));
    }

    #[test]
    fn test_a_sealed_pipeline_needs_a_key() -> R {
        let engine = inline()?;
        engine.handler("a", |_| Ok(()))?;
        engine.handler("b", |_| Ok(()))?;
        let err = engine.pipeline(pay(true)).err();
        assert!(matches!(err, Some(DefineError::Sealing { .. })), "{err:?}");
        let file = "[pipeline.p]\non = \"x\"\nsealed = true\n\n[[pipeline.p.step]]\nname = \"a\"\nrun = \"a\"\n";
        assert!(matches!(
            engine.load_str(file),
            Err(DefineError::Sealing { .. })
        ));
        Ok(())
    }

    #[test]
    fn test_unsealing_takes_unseal_and_leaves_the_ledger_readable_without_a_key() -> R {
        let dir = TempDir::new("seal-unseal");
        let run = {
            let engine = open(&dir, &[(1, &K1)])?;
            define(&engine, true)?;
            let run = start(&engine)?;
            let refused = engine.pipeline(pay(false)).err();
            assert!(
                matches!(refused, Some(DefineError::Sealing { .. })),
                "{refused:?}"
            );
            let file = "[pipeline.pay]\non = \"pay.made\"\n\n[[pipeline.pay.step]]\nname = \"a\"\nrun = \"a\"\n\n[[pipeline.pay.step]]\nname = \"b\"\nrun = \"b\"\nafter = [\"a\"]\n";
            assert!(matches!(
                engine.load_str(file),
                Err(DefineError::Sealing { .. })
            ));
            assert!(matches!(
                engine.unseal(pay(true)),
                Err(DefineError::Sealing { .. })
            ));
            let v = engine.unseal(pay(false))?;
            assert!(v.new);
            engine.shutdown(Duration::from_secs(1))?;
            run
        };
        // unseal compacted: the run is restated in plaintext.
        assert!(marks_in(&dir)?.contains(&"MARK-OUTPUT-7f3a".to_owned()));
        let engine = at_dir(&dir)?;
        assert!(data(&engine, run).iter().any(|d| d == OUTPUT));
        Ok(())
    }

    #[test]
    fn test_a_pipeline_sealed_later_has_its_runs_sealed_by_the_next_compaction() -> R {
        let dir = TempDir::new("seal-later");
        let (run, before) = {
            let engine = open(&dir, &[(1, &K1)])?;
            define(&engine, false)?;
            let run = start(&engine)?;
            let before = data(&engine, run);
            assert!(!marks_in(&dir)?.is_empty());
            engine.pipeline(pay(true))?;
            engine.inner().compact()?;
            engine.shutdown(Duration::from_secs(1))?;
            (run, before)
        };
        // Everything from the snapshot on is sealed: no key, no open.
        assert!(matches!(
            at_dir(&dir),
            Err(OpenError::UnknownSealKey { id: 1 })
        ));
        let engine = open(&dir, &[(1, &K1)])?;
        assert_eq!(data(&engine, run), before);
        Ok(())
    }
}

/// Per-tenant quotas (D-065).
mod quota {
    use super::*;

    fn counts(engine: &Engine) -> Vec<(Vec<u8>, usize)> {
        engine
            .inner()
            .quotas
            .as_ref()
            .map(|q| {
                q.counts()
                    .into_iter()
                    .map(|(k, v)| (k.to_vec(), v))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn send(engine: &Engine, tenant: Option<&[u8]>) -> Result<Emitted, EmitError> {
        let e = engine.emit_with("job.queued", b"");
        match tenant {
            Some(t) => e.header("tenant", t).send(),
            None => e.send(),
        }
    }

    #[test]
    fn test_each_tenant_has_its_own_limit_and_a_finished_run_frees_its_place() -> R {
        let engine = Engine::builder()
            .inline()
            .tenant_quota(2)
            .tenant_quota_for("big", 3)
            .build()?;
        engine.on("job.queued", |_ctx| Ok(()))?;
        send(&engine, Some(b"acme"))?;
        send(&engine, Some(b"acme"))?;
        match send(&engine, Some(b"acme")) {
            Err(EmitError::TenantBusy { tenant, limit }) => {
                assert_eq!((tenant.as_str(), limit), ("acme", 2));
            }
            other => panic!("expected TenantBusy, got {:?}", other.map(|e| e.runs)),
        }
        // Other tenants are not held back by acme.
        for _ in 0..3 {
            send(&engine, Some(b"big"))?;
        }
        assert!(send(&engine, Some(b"big")).is_err());
        send(&engine, Some(b"small"))?;
        assert_eq!(
            counts(&engine),
            vec![
                (b"acme".to_vec(), 2),
                (b"big".to_vec(), 3),
                (b"small".to_vec(), 1)
            ]
        );
        engine.run_until_idle()?;
        // Every run finished: the map is empty again.
        assert!(counts(&engine).is_empty());
        send(&engine, Some(b"acme"))?;
        Ok(())
    }

    #[test]
    fn test_events_without_a_tenant_share_the_default_bucket() -> R {
        let engine = Engine::builder()
            .inline()
            .tenant_quota(5)
            .tenant_quota_for(NO_TENANT, 2)
            .build()?;
        engine.on("job.queued", |_ctx| Ok(()))?;
        send(&engine, None)?;
        // An empty tenant header is the same bucket.
        send(&engine, Some(b""))?;
        match send(&engine, None) {
            Err(EmitError::TenantBusy { tenant, limit }) => {
                assert_eq!((tenant.as_str(), limit), ("", 2));
            }
            other => panic!("expected TenantBusy, got {:?}", other.map(|e| e.runs)),
        }
        let err = send(&engine, None)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("without a tenant header"), "{err}");
        send(&engine, Some(b"acme"))?;
        assert_eq!(
            counts(&engine),
            vec![(Vec::new(), 2), (b"acme".to_vec(), 1)]
        );
        Ok(())
    }

    #[test]
    fn test_a_refused_emit_records_nothing_and_holds_no_place() -> R {
        let engine = Engine::builder().inline().tenant_quota(1).build()?;
        engine.on("job.queued", |_ctx| Ok(()))?;
        send(&engine, Some(b"a"))?;
        let keyed = || {
            engine
                .emit_with("job.queued", b"")
                .header("tenant", b"a")
                .key(b"k")
                .send()
        };
        assert!(matches!(keyed(), Err(EmitError::TenantBusy { .. })));
        assert_eq!(engine.inner().counts().0, 1);
        engine.run_until_idle()?;
        // Had the refused emit been recorded, its key would answer now.
        let again = keyed()?;
        assert!(!again.duplicate);
        assert_eq!(again.runs.len(), 1);
        // The in-flight limit is checked first and gives its place back
        // when the tenant's check fails.
        let tight = Engine::builder()
            .inline()
            .max_in_flight(1)
            .tenant_quota(5)
            .build()?;
        tight.on("job.queued", |_ctx| Ok(()))?;
        send(&tight, Some(b"a"))?;
        assert!(matches!(
            send(&tight, Some(b"b")),
            Err(EmitError::Busy { .. })
        ));
        assert_eq!(counts(&tight), vec![(b"a".to_vec(), 1)]);
        Ok(())
    }

    #[test]
    fn test_a_tenant_over_128_bytes_is_refused_when_quotas_are_on() -> R {
        let long = [b'x'; 129];
        let engine = Engine::builder().inline().tenant_quota(1).build()?;
        engine.on("job.queued", |_ctx| Ok(()))?;
        assert!(matches!(
            send(&engine, Some(&long)),
            Err(EmitError::InvalidHeader { .. })
        ));
        let free = inline()?;
        free.on("job.queued", |_ctx| Ok(()))?;
        send(&free, Some(&long))?;
        Ok(())
    }

    #[test]
    fn test_bad_quota_settings_are_refused() {
        let long = "x".repeat(129);
        for b in [
            Engine::builder().tenant_quota_for(&long, 1),
            Engine::builder()
                .tenant_quota_for("a", 1)
                .tenant_quota_for("a", 2),
        ] {
            assert!(matches!(
                b.inline().build(),
                Err(OpenError::InvalidConfig { .. })
            ));
        }
    }

    #[test]
    fn test_follow_ups_and_replays_are_counted_but_never_refused() -> R {
        let engine = Engine::builder().inline().tenant_quota(1).build()?;
        engine.handler("fan", |ctx| {
            ctx.emit("job.next", b"")?;
            ctx.emit("job.next", b"")?;
            Ok(())
        })?;
        engine.pipeline(Pipeline::new("fan").on("job.queued").step(Step::new("fan")))?;
        engine.handler("wait", |_ctx| {
            Err(StepError::retry_after(Duration::from_secs(3600), "later"))
        })?;
        engine.pipeline(Pipeline::new("next").on("job.next").step(Step::new("wait")))?;
        engine.on("job.bad", |_ctx| Err(StepError::permanent("no")))?;
        send(&engine, None)?;
        engine.run_until_idle()?;
        // Two follow-up runs in the no-tenant bucket, over its limit of 1.
        assert_eq!(counts(&engine), vec![(Vec::new(), 2)]);
        assert!(send(&engine, None).is_err());
        // A dead-lettered run holds no place; replaying it takes one back.
        let bad = engine
            .emit_with("job.bad", b"")
            .header("tenant", b"t")
            .send()?
            .runs[0];
        engine.run_until_idle()?;
        assert_eq!(counts(&engine), vec![(Vec::new(), 2)]);
        send(&engine, Some(b"t"))?;
        engine.dead_letters().replay(bad)?;
        assert_eq!(counts(&engine), vec![(Vec::new(), 2), (b"t".to_vec(), 2)]);
        Ok(())
    }

    #[test]
    fn test_counts_are_rebuilt_on_replay_and_after_compaction() -> R {
        let dir = TempDir::new("quota-replay");
        let open = || {
            reopened(|| {
                Engine::builder()
                    .inline()
                    .dir(dir.path())
                    .tenant_quota(2)
                    .build()
            })
        };
        {
            let engine = open()?;
            engine.handler("wait", |_ctx| {
                Err(StepError::retry_after(Duration::from_secs(3600), "later"))
            })?;
            engine.pipeline(Pipeline::new("q").on("job.queued").step(Step::new("wait")))?;
            send(&engine, Some(b"a"))?;
            send(&engine, Some(b"a"))?;
            send(&engine, None)?;
            engine.run_until_idle()?;
            engine.inner().compact()?;
            send(&engine, Some(b"b"))?;
            engine.shutdown(Duration::from_secs(1))?;
        }
        let engine = open()?;
        assert_eq!(
            counts(&engine),
            vec![(Vec::new(), 1), (b"a".to_vec(), 2), (b"b".to_vec(), 1)]
        );
        assert!(matches!(
            send(&engine, Some(b"a")),
            Err(EmitError::TenantBusy { .. })
        ));
        Ok(())
    }
}

#[test]
fn test_an_emit_from_a_thread_local_destructor_is_accepted() -> R {
    // What a per-thread telemetry buffer does when its thread ends: it
    // emits what it held. That runs while the thread's thread-locals are
    // destroyed, where the ledger's encode buffer is gone; reaching for it
    // panicked, and a panic in a thread-local destructor aborts the process.
    struct OnExit {
        engine: Arc<Engine>,
        sent: Arc<Mutex<Option<bool>>>,
    }
    impl Drop for OnExit {
        fn drop(&mut self) {
            let ok = self.engine.emit("tls.bye", b"left over").is_ok();
            if let Ok(mut s) = self.sent.lock() {
                *s = Some(ok);
            }
        }
    }
    std::thread_local! {
        static EXIT: std::cell::RefCell<Option<OnExit>> = const { std::cell::RefCell::new(None) };
    }
    let engine = Arc::new(Engine::builder().workers(1).build()?);
    let sent = Arc::new(Mutex::new(None));
    let (e, s) = (Arc::clone(&engine), Arc::clone(&sent));
    std::thread::spawn(move || -> Result<(), EmitError> {
        // This thread-local first and the engine's after it: they are
        // destroyed last first, so the engine's are gone when this one's
        // destructor emits.
        EXIT.with(|x| {
            *x.borrow_mut() = Some(OnExit {
                engine: Arc::clone(&e),
                sent: s,
            });
        });
        e.emit("tls.hello", b"x")?;
        Ok(())
    })
    .join()
    .map_err(|_| "the thread panicked")??;
    assert_eq!(*sent.lock().map_err(|_| "poisoned")?, Some(true));
    Ok(())
}

#[test]
fn test_a_lone_emitter_causes_no_wait_after_its_records_when_a_pipeline_matches() -> R {
    // The committer waits after a long write for the threads it released
    // to come back (D-082). One application thread emitting alone should
    // cost no such wait. The engine's acknowledger waits on every run's
    // records too, and while it was counted one emitter was two threads:
    // 497 waits in 504 records once a pipeline matched. A step's follow-ups
    // are sent by the acknowledger as well, and are not counted either.
    for topic in ["lone.no", "lone.yes", "lone.follow"] {
        let dir = TempDir::new("lone-linger");
        let engine = Engine::builder().workers(4).dir(dir.path()).build()?;
        engine.on("lone.yes", |_ctx| Ok(()))?;
        engine.on("lone.follow", |ctx| {
            ctx.emit("lone.followed", b"x")?;
            Ok(())
        })?;
        engine.on("lone.followed", |_ctx| Ok(()))?;
        let lingers = engine.inner().ledger.lingers();
        let records = engine.inner().ledger.stats().records;
        for i in 0..500u32 {
            engine.emit(topic, &i.to_le_bytes())?;
        }
        let n = engine.inner().ledger.lingers() - lingers;
        let r = engine.inner().ledger.stats().records - records;
        assert_eq!(n, 0, "{topic}: {n} waits after {r} records");
    }
    Ok(())
}

#[test]
fn test_a_relative_wait_never_ends_before_its_length() {
    // The monotonic clock in whole milliseconds, as `Inner::mono` reads
    // it, at true times in hundredths of a millisecond: a wait begun at
    // any point within a millisecond is due only once its full length has
    // passed. A wait of nothing is due at once (the inline loop runs a
    // retry with no backoff in the same call).
    let mono = |hundredths: u64| hundredths / 100 + 1;
    assert_eq!(super::due_after(7, 0), 0);
    for left in [0u64, 1, 200, 1_500] {
        for begun in 1_000..1_100u64 {
            let due = super::due_after(mono(begun), left);
            let ends = (begun..).find(|t| mono(*t) >= due).unwrap_or(u64::MAX);
            assert!(
                ends - begun >= left * 100,
                "a wait of {left} ms begun at {begun} ended {} early",
                left * 100 - (ends - begun)
            );
        }
    }
}

/// Whether, past the definitions an open applies first, the log names a
/// pipeline version in a run before it defines it: what an open before
/// 0.7.2 refuses. Replayed with the ledger alone, as those versions do.
fn runs_before_their_definitions(dir: &TempDir) -> Result<usize, OpenError> {
    let mut defined: std::collections::HashSet<(String, u32)> = Default::default();
    let mut first_pass = true;
    let mut early = 0;
    let (ledger, _) = crate::ledger::Ledger::open_dir(
        dir.path(),
        crate::ledger::LedgerConfig::default(),
        &mut |e| {
            match e {
                // The definitions the open applies before replaying.
                Entry::PipelineDefined { .. } | Entry::PipelineDefinedBy { .. } if first_pass => {}
                Entry::PipelineDefined { name, version, .. } => {
                    defined.insert(((*name).to_owned(), *version));
                }
                Entry::RunStarted {
                    pipeline, version, ..
                } => {
                    first_pass = false;
                    if !defined.contains(&((*pipeline).to_owned(), *version)) {
                        early += 1;
                    }
                }
                _ => first_pass = false,
            }
            Ok(())
        },
    )?;
    ledger.close().map_err(OpenError::Ledger)?;
    Ok(early)
}

/// Runs start on eight threads while the engine compacts: a run can start
/// just as a snapshot begins. Every life must open, every accepted run
/// must be found again, and no run may come before the definition of its
/// pipeline version in what is replayed, so an older version opens the
/// directory too.
#[test]
fn test_a_directory_compacted_under_emits_opens_again() -> R {
    use std::sync::atomic::{AtomicBool, AtomicU64};
    let dir = TempDir::new("compact-under-emits");
    let open = || {
        Engine::builder()
            .dir(dir.path())
            .workers(2)
            .history(1_000_000)
            .build()
    };
    let mut sent = 0;
    for life in 0..10 {
        let engine = open().map_err(|e| format!("life {life}: {e}"))?;
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
        let stop = AtomicBool::new(false);
        let n = AtomicU64::new(0);
        std::thread::scope(|s| -> R {
            for _ in 0..8 {
                s.spawn(|| {
                    while !stop.load(Ordering::Acquire) {
                        if engine.emit("go", b"x").is_ok() {
                            n.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                });
            }
            let mut out = Ok(());
            for _ in 0..5 {
                out = out.and(engine.inner().compact());
            }
            stop.store(true, Ordering::Release);
            Ok(out?)
        })?;
        sent += n.load(Ordering::Acquire);
        engine.shutdown(Duration::from_secs(10))?;
    }
    let engine = open()?;
    let runs: usize = engine
        .inner()
        .shards
        .iter()
        .map(|s| {
            let s = lock(s);
            s.live.len() + s.dead.len() + s.history.len()
        })
        .sum();
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(runs as u64, sent, "runs kept");
    assert_eq!(
        runs_before_their_definitions(&dir)?,
        0,
        "a run comes before its definition"
    );
    Ok(())
}

/// A run whose pipeline version the log defines nowhere is refused as
/// before, with the same message.
#[test]
fn test_a_run_of_a_version_defined_nowhere_is_still_refused() -> R {
    let dir = TempDir::new("undefined-version");
    let event = EventId::from_bytes([1; 16]);
    {
        let (ledger, _) = crate::ledger::Ledger::open_dir(
            dir.path(),
            crate::ledger::LedgerConfig::default(),
            &mut |_| Ok(()),
        )?;
        ledger.commit(&[
            Entry::EventAccepted {
                id: event,
                at_ms: 1,
                topic: "go",
                key: None,
                headers: Vec::new(),
                payload: b"x",
                sealed: false,
            },
            Entry::RunStarted {
                run: RunId::from_bytes([2; 16]),
                at_ms: 1,
                pipeline: "p",
                version: 3,
                event,
            },
        ])?;
        ledger.close()?;
    }
    let err = match at_dir(&dir) {
        Ok(_) => return Err("a run of an undefined version was accepted".into()),
        Err(e) => e,
    };
    assert_eq!(
        err.to_string(),
        "the ledger has a damaged record at byte 0 with intact records after it \
         (a run names a pipeline version the ledger does not define); it was not \
         opened and nothing was cut"
    );
    Ok(())
}

/// Pipeline definitions too large for one record, with the record limit
/// set low for the test: a compaction holds emits off from before its
/// `SnapshotBegin` until its last definition. Emits that come meanwhile
/// wait at the registry and then go through, after the definitions.
#[test]
fn test_definitions_over_one_record_hold_emits_off_and_they_go_on_after() -> R {
    use std::{
        sync::atomic::{AtomicBool, AtomicU64},
        time::Instant,
    };
    const PIPELINES: usize = 6;
    let dir = TempDir::new("definitions-over-one-record");
    let open = || {
        let mut b = Engine::builder()
            .dir(dir.path())
            .workers(2)
            .history(1_000_000);
        b.ledger.max_record = 2048;
        b.build()
    };
    let define = |engine: &Engine| -> R {
        engine.handler("h", |_| Ok(()))?;
        for p in 0..PIPELINES {
            let mut pipe = Pipeline::new(&format!("p{p}")).on("go");
            for s in 0..6 {
                // Long step names make each definition about 700 bytes.
                pipe = pipe.step(Step::new(&format!("s{s}{}", "x".repeat(100))).run("h"));
            }
            engine.pipeline(pipe)?;
        }
        Ok(())
    };
    let engine = open()?;
    define(&engine)?;
    let inner = Arc::clone(engine.inner());
    inner.held_off.1.store(300, Ordering::Relaxed);
    let stop = AtomicBool::new(false);
    let (sent, failed, longest) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|s| -> R {
        for _ in 0..8 {
            s.spawn(|| {
                while !stop.load(Ordering::Acquire) {
                    let t = Instant::now();
                    let r = engine.emit("go", b"x");
                    let ms = u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX);
                    longest.fetch_max(ms, Ordering::AcqRel);
                    match r {
                        Ok(_) => sent.fetch_add(1, Ordering::AcqRel),
                        Err(_) => failed.fetch_add(1, Ordering::AcqRel),
                    };
                }
            });
        }
        let mut out = Ok(());
        for _ in 0..3 {
            std::thread::sleep(Duration::from_millis(50));
            out = out.and(inner.compact());
        }
        stop.store(true, Ordering::Release);
        Ok(out?)
    })?;
    assert_eq!(
        inner.held_off.0.load(Ordering::Relaxed),
        3,
        "emits held off"
    );
    assert_eq!(failed.load(Ordering::Acquire), 0, "emits failed");
    assert!(
        longest.load(Ordering::Acquire) >= 200,
        "no emit waited for a compaction: longest {} ms",
        longest.load(Ordering::Acquire)
    );
    drop(inner);
    engine.shutdown(Duration::from_secs(10))?;
    let engine = open()?;
    let runs: usize = engine
        .inner()
        .shards
        .iter()
        .map(|s| {
            let s = lock(s);
            s.live.len() + s.dead.len() + s.history.len()
        })
        .sum();
    let versions = engine
        .inner()
        .registry
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .versions()
        .count();
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(versions, PIPELINES);
    assert_eq!(runs as u64, sent.load(Ordering::Acquire) * PIPELINES as u64);
    assert_eq!(
        runs_before_their_definitions(&dir)?,
        0,
        "a run comes before its definition"
    );
    Ok(())
}

/// An emit waits for a shard with the registry held, a define waits for the
/// registry, and a load waits behind the define. The load must not hold the
/// handlers there: the dispatch that has the shard needs them.
#[test]
fn test_a_load_waiting_for_the_registry_leaves_the_handlers_free() -> R {
    let engine = Arc::new(Engine::memory()?);
    engine.handler("work", |_| Ok(()))?;
    let text = "[pipeline.p]\non = \"t\"\n\n[[pipeline.p.step]]\nname = \"work\"\n";
    engine.load_str(text)?;
    let inner = engine.inner();
    let within = |what: &str, done: &dyn Fn() -> bool| {
        let start = std::time::Instant::now();
        while !done() {
            if start.elapsed() > Duration::from_secs(5) {
                return Err(what.to_owned());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    };

    // As a dispatch would, with any run's shard.
    let shards: Vec<_> = inner.shards.iter().map(lock).collect();
    let e = Arc::clone(&engine);
    let emit = std::thread::spawn(move || e.emit("t", b"").is_ok());
    let emitting = within("the emit never took the registry", &|| {
        inner.registry.try_write().is_err()
    });
    let e = Arc::clone(&engine);
    let t = text.to_owned();
    let define = std::thread::spawn(move || e.load_str(&t).is_ok());
    let defining = within("the define never waited for the registry", &|| {
        inner.registry.try_read().is_err()
    });
    let (started, starts) = std::sync::mpsc::channel();
    let e = Arc::clone(&engine);
    let t = text.to_owned();
    let load = std::thread::spawn(move || {
        let _ = started.send(());
        e.load_str(&t).is_ok()
    });
    starts.recv()?;
    // Long enough for the load to get as far as it can.
    std::thread::sleep(Duration::from_millis(200));
    let free = within(
        "a load waits for the registry with the handlers held",
        &|| inner.handlers.try_lock().is_ok(),
    );
    drop(shards);
    emitting?;
    defining?;
    if let Err(e) = free {
        // Those threads may wait for each other for good.
        std::mem::forget(engine);
        return Err(e.into());
    }
    assert!(emit.join().is_ok_and(|ok| ok));
    assert!(define.join().is_ok_and(|ok| ok));
    assert!(load.join().is_ok_and(|ok| ok));
    Ok(())
}
