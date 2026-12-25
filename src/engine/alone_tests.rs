//! Counting a step that kills the engine's own process (D-088), in one
//! process: a life ends as a dead process ends (nothing more reaches the
//! slot file, `stopped` is never written, the ledger closes), and the next
//! life opens the same directory. The quiet wait is passed by moving the
//! clock it runs on. The tests that end real processes are in
//! `process_tests`.

use std::{
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicU32, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use super::{slots, *};
use crate::{
    Ctx, StepError,
    ledger::tests::{TempDir, reopened},
    pipeline::{Retry, Step},
};

type R = Result<(), Box<dyn std::error::Error>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const MS: Duration = Duration::from_millis(1);
const LONG: Duration = Duration::from_secs(20);

/// Waits up to 20 seconds for `cond`.
fn wait_for(what: &str, mut cond: impl FnMut() -> Res<bool>) -> R {
    let until = Instant::now() + LONG;
    while !cond()? {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(5 * MS);
    }
    Ok(())
}

/// Where a life's handlers block. Released when the life dies: they return
/// then, into a closed ledger, as a dead process's handlers never return.
#[derive(Clone, Default)]
struct Hang(Arc<(Mutex<bool>, Condvar)>);

impl Hang {
    fn wait(&self) {
        let (m, c) = &*self.0;
        let mut g = m.lock().unwrap_or_else(PoisonError::into_inner);
        while !*g {
            g = c.wait(g).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Waits up to `d`; true once released.
    fn wait_a_while(&self, d: Duration) -> bool {
        let (m, c) = &*self.0;
        let g = m.lock().unwrap_or_else(PoisonError::into_inner);
        let (g, _) = c
            .wait_timeout_while(g, d, |released| !*released)
            .unwrap_or_else(PoisonError::into_inner);
        *g
    }

    fn release(&self) {
        let (m, c) = &*self.0;
        *m.lock().unwrap_or_else(PoisonError::into_inner) = true;
        c.notify_all();
    }
}

/// Ends a life as a dead process ends, and waits until its directory is
/// free.
fn kill(engine: Engine, hangs: &[&Hang]) -> R {
    let weak = Arc::downgrade(engine.inner());
    engine.inner().die();
    engine.shutdown(Duration::ZERO)?;
    for h in hangs {
        h.release();
    }
    wait_for("the dead life to let go of its directory", || {
        Ok(weak.upgrade().is_none())
    })
}

/// Passes the quiet wait at once: the clock it runs on jumps past its
/// longest.
fn past_quiet(engine: &Engine) {
    let inner = engine.inner();
    inner.jump(700_000);
    inner.mon.wake.poke();
}

/// An engine on `dir`. Health checks once a second: a busy machine can
/// hold a worker between taking a task and its lease for longer than two
/// checks 20 ms apart, and the check would judge the task lost, a verdict
/// these tests do not expect.
fn open(dir: &TempDir, f: impl Fn(Builder) -> Builder) -> Res<Engine> {
    Ok(reopened(|| {
        f(Engine::builder()
            .dir(dir.path())
            .workers(2)
            .health_every(Duration::from_secs(1)))
        .build()
    })?)
}

fn alone_part(engine: &Engine) -> Res<ComponentHealth> {
    engine
        .monitor()
        .snapshot()?
        .health
        .into_iter()
        .find(|h| h.component == "local alone")
        .ok_or_else(|| "no local alone part".into())
}

/// Waits until the `local alone` part's detail holds `text`.
fn shows(engine: &Engine, text: &str) -> R {
    wait_for(&format!("health to say {text:?}"), || {
        Ok(alone_part(engine)?.detail.contains(text))
    })
}

fn slot_file(dir: &TempDir) -> Res<slots::Found> {
    match slots::read(dir.path()) {
        slots::Read::Found(f) => Ok(f),
        other => Err(format!("no slot file: {other:?}").into()),
    }
}

/// The slots of `run` in the file, and whether each is marked `alone`.
fn marks(dir: &TempDir, run: RunId) -> Res<Vec<bool>> {
    Ok(slot_file(dir)?
        .slots
        .iter()
        .flatten()
        .filter(|(r, _)| r.run == run)
        .map(|(r, _)| r.alone)
        .collect())
}

fn detail(engine: &Engine, run: RunId) -> Res<RunDetail> {
    Ok(engine.monitor().run(run)?.ok_or("no such run")?)
}

fn verdicts(engine: &Engine, run: RunId) -> Res<Vec<Verdict>> {
    Ok(detail(engine, run)?.steps[0].verdicts.clone())
}

fn pipeline(step: Step) -> Pipeline {
    Pipeline::new("p").on("go").step(step)
}

/// Handlers by the payload's first byte: 1 blocks on `hang` until the life
/// dies, 2 returns at once, 3 blocks on `long`. Each says it started.
fn handlers(engine: &Engine, hang: &Hang, long: &Hang) -> Res<mpsc::Receiver<(u8, RunId)>> {
    let (tx, rx) = mpsc::channel();
    let (hang, long) = (hang.clone(), long.clone());
    let tx = Mutex::new(tx);
    engine.handler("h", move |ctx| {
        let tag = ctx.input().first().copied().unwrap_or(0);
        let _ = tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send((tag, ctx.run_id()));
        match tag {
            1 => hang.wait(),
            3 => long.wait(),
            _ => {}
        }
        Ok(())
    })?;
    Ok(rx)
}

fn started(rx: &mpsc::Receiver<(u8, RunId)>) -> Res<(u8, RunId)> {
    Ok(rx.recv_timeout(LONG)?)
}

/// Kills two lives inside the handler of a new run's step, which is then a
/// suspect with two suspicions.
fn make_suspect(dir: &TempDir, step: &impl Fn() -> Step) -> Res<RunId> {
    let mut run = None;
    for _ in 0..2 {
        let hang = Hang::default();
        let engine = open(dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(step()))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        assert_eq!(started(&rx)?, (1, k));
        kill(engine, &[&hang])?;
    }
    run.ok_or_else(|| "no run".into())
}

/// How a step that kills its process every time ended.
struct Poisoned {
    deaths: usize,
    verdicts: Vec<Verdict>,
    reason: Option<String>,
    stuck: Vec<Stuck>,
}

/// The deaths it takes to dead-letter a step that kills its process every
/// time, with `max` replacements, and its verdicts then.
fn deaths_to_poison(max: u32) -> Res<Poisoned> {
    let dir = TempDir::new(&format!("alone-rows-{max}"));
    let mut run = None;
    for deaths in 0..12 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h").max_replacements(max)))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        let d = detail(&engine, k)?;
        if d.status == RunStatus::DeadLettered {
            let stuck = engine.monitor().snapshot()?.stuck;
            engine.shutdown(Duration::from_secs(5))?;
            return Ok(Poisoned {
                deaths,
                verdicts: d.steps[0].verdicts.clone(),
                reason: d.reason,
                stuck,
            });
        }
        past_quiet(&engine);
        assert_eq!(started(&rx)?, (1, k));
        kill(engine, &[&hang])?;
    }
    Err("the step was never dead-lettered".into())
}

/// Section 7 of the design: with `max_replacements` 0, 1 and 3, a step that
/// kills its process every time it runs is dead-lettered after 3, 4 and 6
/// deaths, with that many `crashed` verdicts plus one.
#[test]
fn test_a_step_that_kills_its_process_is_dead_lettered_per_max_replacements() -> R {
    for (max, want) in [(0, 3), (1, 4), (3, 6)] {
        let Poisoned {
            deaths,
            verdicts,
            reason,
            stuck,
        } = deaths_to_poison(max)?;
        assert_eq!(deaths, want, "max_replacements {max}");
        assert_eq!(
            verdicts,
            vec![Verdict::Crashed; usize::try_from(max)? + 1],
            "max_replacements {max}"
        );
        let reason = reason.unwrap_or_default();
        assert!(reason.contains("poison task"), "{reason}");
        assert!(reason.contains("crashed"), "{reason}");
        assert!(
            stuck
                .iter()
                .any(|s| s.verdict == Verdict::Crashed && s.dead_lettered && s.worker.is_none()),
            "{stuck:?}"
        );
    }
    Ok(())
}

/// A suspect waits for the quiet time while other handlers run, then for
/// the handlers running to return, then runs alone, marked so in its slot:
/// no other local handler starts, while emits and timer steps go on, and
/// health names it. A death then is counted at the next open.
#[test]
fn test_a_suspect_runs_alone_and_a_death_then_is_counted() -> R {
    let dir = TempDir::new("alone-runs-alone");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine.pipeline(
        Pipeline::new("t")
            .on("tick")
            .step(Step::delay("d", 10 * MS)),
    )?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    shows(&engine, "p/h has waited ")?;
    shows(&engine, " s for the quiet time: ")?;
    assert_eq!(alone_part(&engine)?.health, Health::Slow);
    let q = engine.emit("go", &[2])?.runs[0];
    assert_eq!(started(&rx)?, (2, q));
    let l = engine.emit("go", &[3])?.runs[0];
    assert_eq!(started(&rx)?, (3, l));

    past_quiet(&engine);
    shows(
        &engine,
        "for the other local handlers: 1 running, 0 drains gave up",
    )?;
    let q2 = engine.emit("go", &[2])?.runs[0];
    assert!(rx.recv_timeout(300 * MS).is_err(), "a handler started");
    long.release();
    assert_eq!(started(&rx)?, (1, k));
    shows(&engine, "p/h runs alone")?;
    assert_eq!(marks(&dir, k)?, vec![true]);
    assert!(rx.recv_timeout(300 * MS).is_err(), "a handler started");
    assert!(engine.monitor().snapshot()?.queued >= 1);
    // Emits and timer steps go on.
    let t = engine.emit("tick", b"")?.runs[0];
    wait_for("the timer run", || {
        Ok(detail(&engine, t)?.status == RunStatus::Completed)
    })?;
    kill(engine, &[&hang, &long])?;

    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed]);
    assert_eq!(engine.inner().suspicions(k, 0), 3);
    // The run that waited behind the suspect runs now.
    let mut seen = Vec::new();
    while !seen.contains(&q2) {
        seen.push(started(&rx)?.1);
    }
    assert_eq!(detail(&engine, q)?.status, RunStatus::Completed);
    assert!(verdicts(&engine, q)?.is_empty());
    kill(engine, &[&hang, &long])
}

/// A suspect started while an abandoned handler still runs gets no alone
/// mark: the others start again at once, and a death counts nothing. The
/// next open, with no abandoned handler, runs it alone and counts it.
#[test]
fn test_a_suspect_beside_an_abandoned_handler_is_not_counted() -> R {
    let dir = TempDir::new("alone-abandoned");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let calls = Arc::new(AtomicU32::new(0));
    {
        let (calls, hang) = (Arc::clone(&calls), hang.clone());
        engine.handler("zh", move |_| {
            if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                hang.wait();
            }
            Ok(())
        })?;
    }
    engine.pipeline(
        Pipeline::new("z")
            .on("zz")
            .step(Step::new("zh").heartbeat_timeout(100 * MS)),
    )?;
    let z = engine.emit("zz", b"")?.runs[0];
    wait_for("an abandoned handler", || {
        Ok(engine.inner().zombies() == 1 && detail(&engine, z)?.status == RunStatus::Completed)
    })?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    shows(&engine, "started without the alone mark")?;
    assert_eq!(marks(&dir, k)?, vec![false]);
    let q = engine.emit("go", &[2])?.runs[0];
    assert_eq!(started(&rx)?, (2, q));
    kill(engine, &[&hang, &long])?;

    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    assert!(verdicts(&engine, k)?.is_empty());
    assert_eq!(engine.inner().suspicions(k, 0), 3);
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    kill(engine, &[&hang, &long])?;

    let engine = open(&dir, |b| b)?;
    assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed]);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// With `crash_window` 1 s and a suspect that runs longer, the others start
/// again after 1 s, its slot loses the mark, and a death then counts
/// nothing.
#[test]
fn test_the_hold_runs_out_and_a_death_after_counts_nothing() -> R {
    let dir = TempDir::new("alone-hold");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b.crash_window(Duration::from_secs(1)))?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    let since = Instant::now();
    assert_eq!(marks(&dir, k)?, vec![true]);
    let q = engine.emit("go", &[2])?.runs[0];
    assert!(rx.recv_timeout(500 * MS).is_err(), "a handler started");
    assert_eq!(started(&rx)?, (2, q));
    assert!(since.elapsed() >= 900 * MS, "{:?}", since.elapsed());
    assert_eq!(marks(&dir, k)?, vec![false]);
    shows(&engine, "its hold ran out")?;
    kill(engine, &[&hang, &long])?;

    let engine = open(&dir, |b| b)?;
    assert!(verdicts(&engine, k)?.is_empty());
    assert_eq!(engine.inner().suspicions(k, 0), 3);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A suspect whose handler returns while it runs alone is not the cause:
/// it loses its suspicions, its table entry goes, and its retry runs beside
/// the others.
#[test]
fn test_a_suspect_that_returns_alone_loses_its_suspicions() -> R {
    let dir = TempDir::new("alone-returns");
    let step = || Step::new("h").retries(Retry::attempts(5).backoff(10 * MS, 10 * MS));
    let k = make_suspect(&dir, &step)?;
    let (hang, long, first) = (Hang::default(), Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let (tx, rx) = mpsc::channel();
    {
        let (hang, long, first) = (hang.clone(), long.clone(), first.clone());
        let tx = Mutex::new(tx);
        let calls = AtomicU32::new(0);
        engine.handler("h", move |ctx| {
            let tag = ctx.input().first().copied().unwrap_or(0);
            let _ = tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send((tag, ctx.run_id()));
            match tag {
                1 if calls.fetch_add(1, Ordering::AcqRel) == 0 => {
                    first.wait();
                    return Err(StepError::retry("not this time"));
                }
                1 => hang.wait(),
                3 => long.wait(),
                _ => {}
            }
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(step()))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    // Alone: another run waits until it returns.
    let l = engine.emit("go", &[3])?.runs[0];
    assert!(rx.recv_timeout(300 * MS).is_err(), "a handler started");
    first.release();
    wait_for("the suspicions to go", || {
        Ok(engine.inner().suspicions(k, 0) == 0)
    })?;
    assert!(slot_file(&dir)?.table.iter().all(|(r, _, _)| *r != k));
    // The other run and the retry both start, and run side by side: each
    // blocks until the life ends.
    let mut both = [started(&rx)?, started(&rx)?];
    both.sort();
    assert_eq!(both, [(1, k), (3, l)]);
    assert_eq!(alone_part(&engine)?.health, Health::Ok);
    kill(engine, &[&hang, &long])?;

    let engine = open(&dir, |b| b)?;
    assert_eq!(engine.inner().suspicions(k, 0), 1);
    assert!(verdicts(&engine, k)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A slot whose token a verdict fenced (an abandoned handler still in it)
/// gives no suspicion: only the slot of the current token does.
#[test]
fn test_a_slot_of_a_fenced_token_gives_no_suspicion() -> R {
    let dir = TempDir::new("alone-fenced");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let calls = Arc::new(AtomicU32::new(0));
    let (tx, rx) = mpsc::channel();
    {
        let (calls, hang) = (Arc::clone(&calls), hang.clone());
        let tx = Mutex::new(tx);
        engine.handler("h", move |ctx| {
            let _ = tx.lock().unwrap_or_else(PoisonError::into_inner).send(());
            if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                // Silent: judged frozen, and left behind.
                hang.wait();
            } else {
                while !hang.wait_a_while(20 * MS) {
                    let _ = ctx.heartbeat();
                }
            }
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(
        Step::new("h")
            .heartbeat_timeout(150 * MS)
            .max_replacements(5),
    ))?;
    let r = engine.emit("go", b"")?.runs[0];
    rx.recv_timeout(LONG)?;
    rx.recv_timeout(LONG)?;
    wait_for("an abandoned handler", || Ok(engine.inner().zombies() == 1))?;
    kill(engine, &[&hang])?;
    // Both slots hold the step, under two tokens.
    let tokens: Vec<u64> = slot_file(&dir)?
        .slots
        .iter()
        .flatten()
        .filter(|(rec, _)| rec.run == r)
        .map(|(rec, _)| rec.token)
        .collect();
    assert_eq!(tokens.len(), 2);
    assert_ne!(tokens[0], tokens[1]);

    let engine = open(&dir, |b| b)?;
    assert_eq!(engine.inner().suspicions(r, 0), 1);
    assert_eq!(verdicts(&engine, r)?, vec![Verdict::Frozen]);
    engine.handler("h", |_| Ok(()))?;
    wait_for("the run", || {
        Ok(detail(&engine, r)?.status == RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// `shutdown` writes `stopped` even while a handler still runs past its
/// deadline, and so does dropping the engine: the next open counts nothing
/// and gives no suspicion.
#[test]
fn test_shutdown_and_drop_write_stopped() -> R {
    for drop_it in [false, true] {
        let dir = TempDir::new("alone-stopped");
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = engine.emit("go", &[1])?.runs[0];
        assert_eq!(started(&rx)?, (1, k));
        let weak = Arc::downgrade(engine.inner());
        if drop_it {
            drop(engine);
        } else {
            engine.shutdown(Duration::ZERO)?;
        }
        let f = slot_file(&dir)?;
        assert!(!f.header.running);
        // The handler was still running when `stopped` was written.
        assert!(f.slots.iter().flatten().any(|(r, _)| r.run == k));
        hang.release();
        wait_for("the engine to let go", || Ok(weak.upgrade().is_none()))?;

        let engine = open(&dir, |b| b)?;
        assert_eq!(engine.inner().suspicions(k, 0), 0);
        let part = alone_part(&engine)?;
        assert_eq!(part.health, Health::Ok);
        assert!(!part.detail.contains("ended"), "{}", part.detail);
        engine.shutdown(Duration::from_secs(5))?;
    }
    Ok(())
}

/// A file too short, with a wrong magic or garbage throughout is treated as
/// no file and rewritten; one that cannot be read turns counting off. None
/// fails the open, and health says what happened.
#[test]
fn test_a_damaged_or_unreadable_slot_file_never_fails_an_open() -> R {
    let garbage: [&[u8]; 3] = [b"slt", &[0xa5; 64 * 1024], &[0; 4096]];
    for bytes in garbage {
        let dir = TempDir::new("alone-damaged");
        std::fs::create_dir_all(dir.path())?;
        std::fs::write(dir.path().join(slots::FILE), bytes)?;
        let engine = open(&dir, |b| b)?;
        let part = alone_part(&engine)?;
        assert_eq!(part.health, Health::Ok);
        assert!(part.detail.contains("damaged"), "{}", part.detail);
        let f = slot_file(&dir)?;
        assert!(f.header.running);
        assert_eq!(f.header.open, 1);
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let r = engine.emit("go", b"")?.runs[0];
        wait_for("the run", || {
            Ok(detail(&engine, r)?.status == RunStatus::Completed)
        })?;
        engine.shutdown(Duration::from_secs(5))?;
    }
    // A directory where the file goes cannot be read.
    let dir = TempDir::new("alone-unreadable");
    std::fs::create_dir_all(dir.path().join(slots::FILE))?;
    let engine = open(&dir, |b| b)?;
    let part = alone_part(&engine)?;
    assert!(part.detail.contains("counting is off"), "{}", part.detail);
    engine.handler("h", |_| Ok(()))?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let r = engine.emit("go", b"")?.runs[0];
    wait_for("the run", || {
        Ok(detail(&engine, r)?.status == RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// An engine in standby mode writes no slot file, and a memory engine has
/// none: health says nothing is counted.
#[test]
fn test_standby_and_memory_engines_count_nothing() -> R {
    let dir = TempDir::new("alone-standby");
    let engine = Engine::builder()
        .inline()
        .dir(dir.path())
        .standby(true)
        .build()?;
    let part = alone_part(&engine)?;
    assert!(part.detail.contains("standby"), "{}", part.detail);
    engine.handler("h", |_| Ok(()))?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine.emit("go", b"")?;
    assert_eq!(engine.run_until_idle()?, 1);
    engine.shutdown(Duration::from_secs(5))?;
    assert!(!dir.path().join(slots::FILE).exists());

    let engine = Engine::builder().memory().workers(1).build()?;
    let part = alone_part(&engine)?;
    assert_eq!(part.health, Health::Ok);
    assert!(part.detail.contains("memory"), "{}", part.detail);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The inline runner notes its steps in slot 0 and runs a suspect alone
/// once the quiet wait is over; a death while it does is counted.
#[test]
fn test_the_inline_runner_counts_too() -> R {
    let dir = TempDir::new("alone-inline");
    let inline = |dir: &TempDir| Engine::builder().inline().dir(dir.path()).build();
    let mut run = None;
    for life in 0..4 {
        let engine = inline(&dir)?;
        let weak = Arc::downgrade(engine.inner());
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        };
        run = Some(k);
        if life == 3 {
            assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed]);
            break;
        }
        engine.inner().jump(700_000);
        let found = slot_file(&dir)?;
        assert_eq!(found.slots.len(), 1);
        // Stop the inline runner before it records the handler's result:
        // run the one task by hand, as `run_until_idle` would.
        let task = if life == 2 {
            assert_eq!(engine.inner().queue.try_pop().map(|t| t.run), None);
            let mut t = engine.inner().alone_inline().ok_or("no suspect")?;
            engine
                .inner()
                .alone_start(&mut t, &WorkerSlot::placed(0, 0));
            t
        } else {
            engine.inner().queue.try_pop().ok_or("no task")?
        };
        engine.inner().slot_set(&task, &WorkerSlot::placed(0, 0));
        engine.inner().die();
        let f = slot_file(&dir)?;
        assert_eq!(
            f.slots[0].map(|(r, _)| (r.run, r.alone)),
            Some((k, life == 2))
        );
        drop(task);
        drop(engine);
        wait_for("the engine to let go", || Ok(weak.upgrade().is_none()))?;
    }
    Ok(())
}

// ------------------------------------------------- section 12 of the design

/// An inline engine that a short job opens, runs to idle and shuts down:
/// after the first clean stop there is no quiet wait, and the suspect runs.
#[test]
fn test_a_short_lived_inline_engine_runs_a_suspect_after_a_clean_stop() -> R {
    let dir = TempDir::new("alone-inline-short");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    for life in 0..5 {
        let engine = Engine::builder().inline().dir(dir.path()).build()?;
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(pipeline(Step::new("h")))?;
        engine.run_until_idle()?;
        let st = detail(&engine, k)?.status;
        engine.shutdown(Duration::from_secs(5))?;
        if st == RunStatus::Completed {
            // The first life follows an unclean stop and waits; the second
            // follows a clean one.
            assert_eq!(life, 1);
            return Ok(());
        }
    }
    Err("the suspect never ran in five clean lives".into())
}

/// Two suspects longer than the hold, and an ordinary run beside them: the
/// drain for the second gives up, and local work goes on.
#[test]
fn test_a_second_suspect_does_not_stop_local_work_past_the_drain_limit() -> R {
    let dir = TempDir::new("alone-two-long");
    let mut ks: Vec<RunId> = Vec::new();
    for _ in 0..2 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        if ks.is_empty() {
            ks.push(engine.emit("go", &[1])?.runs[0]);
            ks.push(engine.emit("go", &[1])?.runs[0]);
        }
        started(&rx)?;
        started(&rx)?;
        kill(engine, &[&hang])?;
    }
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b.workers(4).crash_window(Duration::from_secs(1)))?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?.0, 1);
    shows(&engine, "its hold ran out")?;
    // The next suspect is due a second later; its drain waits for the
    // first, and gives up after 1 s.
    std::thread::sleep(Duration::from_millis(1_800));
    engine.emit("go", &[2])?;
    let got = rx.recv_timeout(Duration::from_secs(8));
    let said = alone_part(&engine)?.detail;
    kill(engine, &[&hang, &long])?;
    assert!(got.is_ok(), "no local handler started in 8 s: {said}");
    Ok(())
}

/// A handler that emits a run handled here and waits for it, as an
/// application that nests work does. Waits `before` first.
fn nested(
    engine: &Arc<Engine>,
    before: Duration,
) -> impl Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static {
    let weak = Arc::downgrade(engine);
    move |ctx| {
        let at = Instant::now();
        while at.elapsed() < before {
            ctx.heartbeat()?;
            std::thread::sleep(10 * MS);
        }
        let Some(me) = weak.upgrade() else {
            return Ok(());
        };
        let child = me.emit("child", b"").map_err(StepError::retry)?.runs[0];
        loop {
            ctx.heartbeat()?;
            let d = me.monitor().run(child).map_err(StepError::retry)?;
            if d.is_some_and(|d| d.status == RunStatus::Completed) {
                return Ok(());
            }
            std::thread::sleep(10 * MS);
        }
    }
}

fn child_run(engine: &Engine) -> R {
    engine.handler("c", |_| Ok(()))?;
    engine.pipeline(Pipeline::new("child").on("child").step(Step::new("c")))?;
    Ok(())
}

/// A healthy step that waits for another local run, killed twice from
/// outside: alone, what it waits for cannot run until its hold, half its
/// timeout, ends; its clock stood still meanwhile, so it completes.
#[test]
fn test_a_healthy_step_that_waits_for_local_work_is_not_dead_lettered() -> R {
    let dir = TempDir::new("alone-nested");
    let step = || {
        Step::new("h")
            .timeout(Duration::from_secs(2))
            .max_replacements(1)
    };
    let k = make_suspect(&dir, &step)?;
    let engine = Arc::new(open(&dir, |b| b)?);
    child_run(&engine)?;
    engine.handler("h", nested(&engine, Duration::ZERO))?;
    engine.pipeline(pipeline(step()))?;
    // Without a suspicion the same step completes.
    let plain = engine.emit("go", b"")?.runs[0];
    wait_for("the plain run", || {
        Ok(detail(&engine, plain)?.status == RunStatus::Completed)
    })?;
    past_quiet(&engine);
    wait_for("the run to end", || {
        Ok(detail(&engine, k)?.status != RunStatus::Running)
    })?;
    let d = detail(&engine, k)?;
    drop(engine);
    assert_eq!(d.status, RunStatus::Completed, "{:?}", d.steps[0].verdicts);
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    Ok(())
}

/// The same, for a step that was never suspected: it runs while the gate
/// drains for a suspect, and its clock stands still while the gate is
/// closed.
#[test]
fn test_a_step_running_while_the_gate_drains_gets_no_verdict() -> R {
    let dir = TempDir::new("alone-drain-nested");
    make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = Arc::new(open(&dir, |b| b)?);
    let _rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    child_run(&engine)?;
    engine.handler("n", nested(&engine, Duration::from_millis(500)))?;
    engine.pipeline(
        Pipeline::new("n").on("n").step(
            Step::new("n")
                .timeout(Duration::from_secs(3))
                .max_replacements(0),
        ),
    )?;
    let n = engine.emit("n", b"")?.runs[0];
    wait_for("the parent's slot", || Ok(!marks(&dir, n)?.is_empty()))?;
    past_quiet(&engine);
    wait_for("the parent to end", || {
        Ok(detail(&engine, n)?.status != RunStatus::Running)
    })?;
    let d = detail(&engine, n)?;
    hang.release();
    drop(engine);
    assert_eq!(d.status, RunStatus::Completed, "{:?}", d.steps[0].verdicts);
    Ok(())
}

/// What the file says while `shutdown` waits for a suspect that runs alone:
/// the mark is off, so a supervisor that kills the process now is an
/// outside kill, not a count.
#[test]
fn test_a_kill_during_shutdown_finds_no_mark() -> R {
    let dir = TempDir::new("alone-shutdown");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    // A deadline far longer than the test: shutdown is still waiting for
    // the handler, however slowly the machine runs, when the file is read.
    let t = std::thread::spawn(move || engine.shutdown(Duration::from_secs(60)).map(|_| ()));
    let cleared = wait_for("the mark to come off", || Ok(marks(&dir, k)? == [false]));
    let f = slot_file(&dir)?;
    hang.release();
    let _ = t.join();
    cleared?;
    assert!(f.header.running, "stopped before the handler returned");
    Ok(())
}

/// A cancelled suspect leaves the gate's queue at once: the other handlers
/// are not drained for it.
#[test]
fn test_a_cancelled_suspect_leaves_the_gate_at_once() -> R {
    let dir = TempDir::new("alone-cancel");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(engine.inner().queue.aside_len(), 1);
    engine.cancel(k)?;
    assert_eq!(engine.inner().queue.aside_len(), 0);
    engine.emit("go", &[3])?;
    assert_eq!(started(&rx)?.0, 3);
    past_quiet(&engine);
    std::thread::sleep(Duration::from_millis(500));
    engine.emit("go", &[2])?;
    let got = rx.recv_timeout(Duration::from_secs(4));
    kill(engine, &[&hang, &long])?;
    assert!(got.is_ok(), "the others wait for a cancelled suspect");
    Ok(())
}

/// The header after an idle time says how long the process has lived: it
/// is rewritten at once when work starts again.
#[test]
fn test_the_header_is_fresh_when_work_starts_after_an_idle_time() -> R {
    let dir = TempDir::new("alone-idle");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    std::thread::sleep(Duration::from_secs(4));
    engine.emit("go", &[1])?;
    started(&rx)?;
    std::thread::sleep(Duration::from_millis(200));
    let l = slot_file(&dir)?.header.lived_ms;
    kill(engine, &[&hang])?;
    assert!(l >= 3_900, "{l}");
    Ok(())
}

/// While work runs, the header's time lived is rewritten about once a
/// second.
#[test]
fn test_the_header_is_rewritten_about_once_a_second_while_work_runs() -> R {
    let dir = TempDir::new("alone-tick");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine.emit("go", &[1])?;
    started(&rx)?;
    std::thread::sleep(Duration::from_millis(300));
    let first = slot_file(&dir)?.header.lived_ms;
    std::thread::sleep(Duration::from_millis(2_500));
    let then = slot_file(&dir)?.header.lived_ms;
    kill(engine, &[&hang])?;
    assert!(then >= first + 1_500, "{first} then {then}");
    Ok(())
}

/// A condition is the application's code too: the step is in its slot
/// while its condition runs, so a process the condition ends makes it a
/// suspect.
#[test]
fn test_a_step_whose_condition_runs_is_in_its_slot() -> R {
    let dir = TempDir::new("alone-when");
    let (hang, inside) = (Hang::default(), Arc::new(AtomicU32::new(0)));
    let engine = open(&dir, |b| b)?;
    {
        let (hang, inside) = (hang.clone(), Arc::clone(&inside));
        engine.condition("c", move |_| {
            inside.store(1, Ordering::Release);
            hang.wait();
            true
        })?;
    }
    engine.handler("h", |_| Ok(()))?;
    engine.pipeline(pipeline(Step::new("h").when(crate::Condition::named("c"))))?;
    let k = engine.emit("go", b"")?.runs[0];
    wait_for("the condition", || Ok(inside.load(Ordering::Acquire) == 1))?;
    let m = marks(&dir, k)?;
    kill(engine, &[&hang])?;
    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(k, 0);
    engine.condition("c", |_| true)?;
    drop(engine);
    assert_eq!((m, n), (vec![false], 1));
    Ok(())
}

/// A suspect that its condition skips lets the others go on at once.
#[test]
fn test_a_suspect_that_its_condition_skips_ends_the_hold() -> R {
    let dir = TempDir::new("alone-skip");
    let skip = Arc::new(AtomicU32::new(0));
    let step = || Step::new("h").when(crate::Condition::named("c"));
    let mut k = None;
    for life in 0..3 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let s2 = Arc::clone(&skip);
        engine.condition("c", move |c| {
            s2.load(Ordering::Acquire) == 0 || c.header("x").is_some()
        })?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(step()))?;
        engine.on("free", |_| Ok(()))?;
        let r = match k {
            Some(r) => r,
            None => engine.emit("go", &[1])?.runs[0],
        };
        k = Some(r);
        if life < 2 {
            started(&rx)?;
            kill(engine, &[&hang])?;
            continue;
        }
        skip.store(1, Ordering::Release);
        past_quiet(&engine);
        wait_for("the skip", || {
            Ok(detail(&engine, r)?.status == RunStatus::Completed)
        })?;
        let f = engine.emit("free", b"")?.runs[0];
        let held = wait_for("the free run", || {
            Ok(detail(&engine, f)?.status == RunStatus::Completed)
        });
        let said = alone_part(&engine)?.detail;
        hang.release();
        engine.shutdown(Duration::from_secs(5))?;
        held.map_err(|e| format!("{e}: {said}"))?;
    }
    Ok(())
}

/// A verdict that fences the suspect running alone ends its hold: its
/// worker crashed outside the handler, and the others start at once, not
/// when the hold would run out.
#[test]
fn test_a_verdict_ends_the_hold() -> R {
    let dir = TempDir::new("alone-verdict");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine
        .inner()
        .mon
        .faults
        .crash
        .store(true, Ordering::Release);
    past_quiet(&engine);
    wait_for("the crash verdict", || {
        Ok(verdicts(&engine, k)?.contains(&Verdict::Crashed))
    })?;
    let q = engine.emit("go", &[2])?.runs[0];
    let got = rx.recv_timeout(Duration::from_secs(5));
    kill(engine, &[&hang, &long])?;
    assert_eq!(got?, (2, q));
    Ok(())
}

/// After an ordinary handler returns, its slot is empty.
#[test]
fn test_a_slot_is_cleared_after_an_ordinary_handler() -> R {
    let dir = TempDir::new("alone-cleared");
    let engine = open(&dir, |b| b)?;
    engine.handler("h", |_| Ok(()))?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let k = engine.emit("go", b"")?.runs[0];
    wait_for("the run", || {
        Ok(detail(&engine, k)?.status == RunStatus::Completed)
    })?;
    let f = slot_file(&dir)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert!(f.slots.iter().all(Option::is_none), "{:?}", f.slots);
    Ok(())
}

/// A second durable engine that opens in the process ends the first's
/// hold: its suspect loses the mark, and health says counting is held
/// back.
#[test]
fn test_a_second_engine_in_the_process_ends_the_hold() -> R {
    let dir = TempDir::new("alone-two-engines");
    let other = TempDir::new("alone-two-engines-other");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    let second = open(&other, |b| b)?;
    let m = marks(&dir, k)?;
    let said = alone_part(&engine)?.detail;
    second.shutdown(Duration::from_secs(5))?;
    kill(engine, &[&hang])?;
    assert_eq!(m, vec![false]);
    assert!(
        said.contains("p/h runs on without the alone mark"),
        "{said}"
    );
    assert!(
        said.contains("another engine in this process counts"),
        "{said}"
    );
    let engine = open(&dir, |b| b)?;
    assert!(verdicts(&engine, k)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The handler of `h` by payload, as [`handlers`], for a step with a short
/// timeout: 1 hangs, and is reported with when it started.
fn timed(engine: &Engine, hang: &Hang) -> Res<mpsc::Receiver<(u8, Instant)>> {
    let (tx, rx) = mpsc::channel();
    let hang = hang.clone();
    let tx = Mutex::new(tx);
    engine.handler("x", move |ctx| {
        let tag = ctx.input().first().copied().unwrap_or(0);
        let _ = tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send((tag, Instant::now()));
        if tag == 1 {
            hang.wait();
        }
        Ok(())
    })?;
    Ok(rx)
}

/// When `run`'s step got its first verdict, after `since`.
fn judged_after(engine: &Engine, run: RunId, since: Instant) -> Res<(Verdict, Duration)> {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(v) = verdicts(engine, run)?.first() {
            return Ok((*v, since.elapsed()));
        }
        if Instant::now() > until {
            return Err("no verdict in 30 s".into());
        }
        std::thread::sleep(5 * MS);
    }
}

/// A hung step beside a suspect whose drain never finishes, with drains
/// given up and tried again: the gate's closed time moves its deadline by
/// at most a fifth of its time plus one drain, so with a timeout T and a
/// drain of D it is judged by T 5/4 + D, never later.
#[test]
fn test_a_hung_step_beside_a_suspect_that_never_drains_is_judged_in_bound() -> R {
    let dir = TempDir::new("alone-bound");
    make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b.crash_window(Duration::from_secs(1)))?;
    let _rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let xs = timed(&engine, &hang)?;
    engine.pipeline(
        Pipeline::new("x")
            .on("x")
            .step(Step::new("x").timeout(Duration::from_secs(3))),
    )?;
    let x = engine.emit("x", &[1])?.runs[0];
    let (_, since) = xs.recv_timeout(LONG)?;
    past_quiet(&engine);
    shows(&engine, "1 drains gave up")?;
    let (v, after) = judged_after(&engine, x, since)?;
    kill(engine, &[&hang])?;
    assert_eq!(v, Verdict::TimedOut);
    assert!(after >= Duration::from_secs(3), "{after:?}");
    // T 5/4 + D = 4.75 s, and time for the monitor to run.
    assert!(after <= Duration::from_millis(4_750 + 1_500), "{after:?}");
    Ok(())
}

/// A hung suspect holds the others for half its timeout at most, and its
/// clock stands still only that long: with T of 4 s and the default hold
/// of a minute, it holds 2 s and is judged by 1.5 T, 6 s.
#[test]
fn test_a_hung_suspect_is_judged_by_one_and_a_half_timeouts() -> R {
    let dir = TempDir::new("alone-hung-suspect");
    let step = || Step::new("h").timeout(Duration::from_secs(4));
    let k = make_suspect(&dir, &step)?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    let since = Instant::now();
    shows(&engine, "runs alone: ")?;
    let said = alone_part(&engine)?.detail;
    let (v, after) = judged_after(&engine, k, since)?;
    kill(engine, &[&hang])?;
    assert!(said.contains("runs alone: 2 s left of its hold"), "{said}");
    assert_eq!(v, Verdict::TimedOut);
    assert!(after >= Duration::from_millis(3_900), "{after:?}");
    assert!(after <= Duration::from_millis(6_000 + 1_200), "{after:?}");
    Ok(())
}

/// A cancel takes effect at once while the gate drains and while a
/// suspect runs alone.
#[test]
fn test_a_cancel_during_a_drain_and_a_hold_takes_effect_at_once() -> R {
    let dir = TempDir::new("alone-cancel-closed");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let l = engine.emit("go", &[3])?.runs[0];
    assert_eq!(started(&rx)?, (3, l));
    past_quiet(&engine);
    wait_for("the drain", || Ok(engine.inner().queue.draining()))?;
    let at = Instant::now();
    engine.cancel(l)?;
    assert_eq!(detail(&engine, l)?.status, RunStatus::Cancelled);
    assert!(at.elapsed() < Duration::from_secs(1), "{:?}", at.elapsed());
    long.release();
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    let at = Instant::now();
    engine.cancel(k)?;
    assert_eq!(detail(&engine, k)?.status, RunStatus::Cancelled);
    assert!(at.elapsed() < Duration::from_secs(1), "{:?}", at.elapsed());
    kill(engine, &[&hang])?;
    Ok(())
}

/// `shutdown` keeps its deadline while the gate drains and while a suspect
/// runs alone.
#[test]
fn test_shutdown_keeps_its_deadline_during_a_drain_and_a_hold() -> R {
    for alone in [false, true] {
        let dir = TempDir::new("alone-shutdown-deadline");
        let k = make_suspect(&dir, &|| Step::new("h"))?;
        let (hang, long) = (Hang::default(), Hang::default());
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &long)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        if alone {
            past_quiet(&engine);
            assert_eq!(started(&rx)?, (1, k));
        } else {
            engine.emit("go", &[3])?;
            started(&rx)?;
            past_quiet(&engine);
            wait_for("the drain", || Ok(engine.inner().queue.draining()))?;
        }
        // The handlers never return on their own, so a shutdown that
        // returns kept its deadline; the slack is for the last flush on a
        // busy disk.
        let at = Instant::now();
        engine.shutdown(Duration::from_secs(1))?;
        let took = at.elapsed();
        hang.release();
        long.release();
        assert!(took >= Duration::from_secs(1), "{alone}: {took:?}");
        assert!(took < Duration::from_secs(8), "{alone}: {took:?}");
    }
    Ok(())
}

/// A step's handler by payload that checkpoints, then hangs: `same` writes
/// the checkpoint it resumed from again (or 7 the first time), else one
/// more than it.
fn checkpointing(engine: &Engine, hang: &Hang, same: bool) -> Res<mpsc::Receiver<RunId>> {
    let (tx, rx) = mpsc::channel();
    let hang = hang.clone();
    let tx = Mutex::new(tx);
    engine.handler("h", move |ctx| {
        let was = ctx.resume().and_then(|r| r.first().copied());
        let next = match (was, same) {
            (Some(n), true) => n,
            (Some(n), false) => n.wrapping_add(1),
            (None, _) => 7,
        };
        ctx.checkpoint(&[next])?;
        let _ = tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(ctx.run_id());
        hang.wait();
        Ok(())
    })?;
    Ok(rx)
}

/// The lives of a suspect that checkpoints: two to make it a suspect, then
/// one alone, each ended by a kill. Returns the run and its suspicions
/// and verdicts at the next open.
fn checkpoint_lives(tag: &str, same: bool) -> Res<(u16, u16, Vec<Verdict>)> {
    let dir = TempDir::new(tag);
    let mut run = None;
    let mut lowered = 0;
    for life in 0..3 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = checkpointing(&engine, &hang, same)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        };
        run = Some(k);
        if life == 2 {
            past_quiet(&engine);
        }
        assert_eq!(rx.recv_timeout(LONG)?, k);
        if life == 2 {
            assert_eq!(marks(&dir, k)?, vec![true]);
            std::thread::sleep(Duration::from_millis(100));
            lowered = engine.inner().suspicions(k, 0);
        }
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    let r = (
        lowered,
        engine.inner().suspicions(k, 0),
        verdicts(&engine, k)?,
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(r)
}

/// A suspect running alone that writes a new checkpoint made progress: its
/// suspicions go down to one, so a death then is not counted, and it is a
/// suspect again with two.
#[test]
fn test_new_progress_alone_lowers_the_suspicions_and_a_death_is_not_counted() -> R {
    let (lowered, after, verdicts) = checkpoint_lives("alone-progress", false)?;
    assert_eq!(lowered, 1);
    assert_eq!(after, 2);
    assert!(verdicts.is_empty(), "{verdicts:?}");
    Ok(())
}

/// The same checkpoint written again is not progress: the death is
/// counted.
#[test]
fn test_the_same_checkpoint_again_is_no_progress() -> R {
    let (lowered, after, verdicts) = checkpoint_lives("alone-no-progress", true)?;
    assert_eq!(lowered, 2);
    assert_eq!(after, 3);
    assert_eq!(verdicts, vec![Verdict::Crashed]);
    Ok(())
}

/// An application that dies at a fixed age and is sometimes stopped
/// cleanly, with a healthy step that checkpoints: after each clean start
/// the suspect runs alone at once and makes progress before the death, so
/// over seven lives it is never counted, even with `max_replacements(0)`.
#[test]
fn test_a_checkpointing_step_with_clean_starts_is_never_dead_lettered() -> R {
    let dir = TempDir::new("alone-clean-starts");
    let step = || Step::new("h").max_replacements(0);
    let mut run = None;
    // Killed, killed, stopped cleanly before the quiet wait, then alone at
    // once and killed, and so on.
    let lives = ["kill", "kill", "stop", "alone", "stop", "alone", "stop"];
    for how in lives {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = checkpointing(&engine, &hang, false)?;
        engine.pipeline(pipeline(step()))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        };
        run = Some(k);
        let d = detail(&engine, k)?;
        assert_ne!(
            d.status,
            RunStatus::DeadLettered,
            "{how}: {:?}",
            d.steps[0].verdicts
        );
        assert!(
            d.steps[0].verdicts.is_empty(),
            "{how}: {:?}",
            d.steps[0].verdicts
        );
        match how {
            "stop" => {
                hang.release();
                engine.shutdown(Duration::ZERO)?;
            }
            _ => {
                assert_eq!(rx.recv_timeout(LONG)?, k);
                if how == "alone" {
                    assert_eq!(marks(&dir, k)?, vec![true]);
                    wait_for("the progress", || Ok(engine.inner().suspicions(k, 0) == 1))?;
                }
                kill(engine, &[&hang])?;
            }
        }
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    let d = detail(&engine, k)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    Ok(())
}

/// Health names the first waiting suspect, how long it has waited and why:
/// the quiet time, abandoned handlers, another counting engine, counting
/// off.
#[test]
fn test_health_says_why_a_suspect_waits() -> R {
    let dir = TempDir::new("alone-why");
    let other = TempDir::new("alone-why-other");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let _rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    engine.inner().jump(4_000);
    shows(&engine, "p/h has waited 4 s for the quiet time: ")?;
    engine.inner().pretend_abandoned();
    shows(
        &engine,
        "it will start without the alone mark: abandoned handlers still run",
    )?;
    engine.inner().pretend_returned();
    let second = open(&other, |b| b)?;
    shows(
        &engine,
        "it will start without the alone mark: counting is held back while another engine in this process counts",
    )?;
    second.shutdown(Duration::from_secs(5))?;
    if let Some(f) = &engine.inner().alone.file {
        f.fail("a test".to_owned());
    }
    shows(
        &engine,
        "it will start without the alone mark: counting is off",
    )?;
    kill(engine, &[&hang])?;
    Ok(())
}

/// A remote worker's lease is judged on its own clock: while the gate
/// drains for a suspect, local leases move by the closed time, and a
/// remote step past its timeout is judged at that timeout all the same.
#[cfg(feature = "remote")]
#[test]
fn test_a_remote_lease_does_not_move_while_the_gate_is_closed() -> R {
    const SECRET: [u8; 32] = [9; 32];
    let dir = TempDir::new("alone-remote");
    make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = reopened(|| {
        crate::test_net::listening(|| {
            Engine::builder()
                .dir(dir.path())
                .workers(2)
                .health_every(Duration::from_millis(20))
                .listen("127.0.0.1:0")
                .peer_key(crate::PeerKey::new("w", 1, &SECRET).rights(crate::Rights::ALL))
                .security_sink(Arc::new(crate::SecurityLog::new()))
                .build()
        })
    })?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine.pipeline(
        Pipeline::new("x")
            .on("x")
            .step(Step::new("r").timeout(Duration::from_secs(2))),
    )?;
    let addr = engine.listening()[0].to_string();
    let worker = Engine::builder()
        .connect(&[&addr], crate::RemoteKey::new(1, &SECRET))
        .workers(1)
        .remote_timeout(Duration::from_secs(10))
        .build()?;
    let (tx, began) = mpsc::channel();
    let tx = Mutex::new(tx);
    worker.handler("r", move |ctx| {
        let _ = tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(Instant::now());
        for _ in 0..60 {
            std::thread::sleep(100 * MS);
            if ctx.heartbeat().is_err() {
                break;
            }
        }
        Ok(())
    })?;
    engine.emit("go", &[3])?;
    assert_eq!(started(&rx)?.0, 3);
    past_quiet(&engine);
    wait_for("the drain", || Ok(engine.inner().queue.draining()))?;
    let x = engine.emit("x", b"")?.runs[0];
    let since = began.recv_timeout(LONG)?;
    let (v, after) = judged_after(&engine, x, since)?;
    let closed = engine.inner().queue.draining();
    let _ = worker.shutdown(Duration::from_secs(1));
    kill(engine, &[&hang, &long])?;
    assert_eq!(v, Verdict::TimedOut);
    assert!(closed, "the gate opened before the verdict");
    assert!(after <= Duration::from_millis(2_000 + 1_500), "{after:?}");
    Ok(())
}

/// A slot is empty again after a condition skips its step, after a
/// condition panics, and after an at-most-once step is refused: here its
/// condition cancels the run, so the step no longer holds its place when
/// its effect would be recorded.
#[test]
fn test_a_slot_is_cleared_after_a_skip_a_condition_panic_and_a_refusal() -> R {
    let dir = TempDir::new("alone-cleared-paths");
    let once = || {
        Pipeline::new("m")
            .on("m")
            .step(Step::new("h").effect(crate::Effect::AtMostOnce))
    };
    // The process dies inside the at-most-once step: its next attempt is
    // refused.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(once())?;
    let m = engine.emit("m", &[1])?.runs[0];
    assert_eq!(started(&rx)?, (1, m));
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    engine.handler("h", |_| Ok(()))?;
    engine.condition("no", |_| false)?;
    engine.condition("boom", |_| -> bool { std::panic::panic_any("boom") })?;
    let weak = Arc::downgrade(engine.inner());
    engine.condition("cancel", move |c| {
        if let Some(inner) = weak.upgrade() {
            let _ = inner.cancel(c.run_id());
        }
        true
    })?;
    engine.pipeline(once())?;
    engine.pipeline(
        Pipeline::new("s")
            .on("s")
            .step(Step::new("h").when(crate::Condition::named("no"))),
    )?;
    engine.pipeline(
        Pipeline::new("b").on("b").step(
            Step::new("h")
                .when(crate::Condition::named("boom"))
                .retries(Retry::none()),
        ),
    )?;
    engine.pipeline(
        Pipeline::new("c").on("c").step(
            Step::new("h")
                .effect(crate::Effect::AtMostOnce)
                .when(crate::Condition::named("cancel")),
        ),
    )?;
    let s = engine.emit("s", b"")?.runs[0];
    let b = engine.emit("b", b"")?.runs[0];
    let c = engine.emit("c", b"")?.runs[0];
    for run in [m, s, b, c] {
        wait_for("the run to end", || {
            Ok(detail(&engine, run)?.status != RunStatus::Running)
        })?;
    }
    // The cancel ends the run inside the condition, before the worker
    // reaches the refusal: the slot is cleared a moment after.
    let cleared = wait_for("the slots to be empty", || {
        Ok(slot_file(&dir)?.slots.iter().all(Option::is_none))
    });
    let f = slot_file(&dir)?;
    let st: Vec<RunStatus> = [m, s, b, c]
        .iter()
        .map(|r| detail(&engine, *r).map(|d| d.status))
        .collect::<Res<_>>()?;
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(st[1], RunStatus::Completed, "{st:?}");
    assert_eq!(st[3], RunStatus::Cancelled, "{st:?}");
    cleared.map_err(|e| format!("{e}: {st:?}: {:?}", f.slots))?;
    Ok(())
}

/// The quiet wait comes from the lives in the file: a life of 14 s, ended
/// uncleanly, makes the next open wait 14 s plus a tenth plus 2 s, not the
/// 10 s minimum.
#[test]
fn test_the_quiet_wait_follows_the_last_lives() -> R {
    let dir = TempDir::new("alone-lives");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let other = engine.emit("go", &[1])?.runs[0];
    assert_eq!(started(&rx)?, (1, other));
    // The life is 14 s old when it dies, as the header says.
    engine.inner().jump(14_000);
    engine.inner().mon.wake.poke();
    wait_for("the header to say 14 s", || {
        Ok(slot_file(&dir)?.header.lived_ms >= 14_000)
    })?;
    kill(engine, &[&hang])?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let _rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    shows(&engine, "for the quiet time: ")?;
    let said = alone_part(&engine)?.detail;
    kill(engine, &[&hang])?;
    assert_eq!(slot_file(&dir)?.header.lives[0] / 1_000, 14);
    let left: u64 = said
        .split("for the quiet time: ")
        .nth(1)
        .and_then(|r| r.split(' ').next())
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| format!("no quiet time in {said:?}"))?;
    assert!((16..=18).contains(&left), "{k}: {said}");
    Ok(())
}
