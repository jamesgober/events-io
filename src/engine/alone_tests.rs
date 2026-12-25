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

/// With `alone_hold` 1 s and a suspect that runs longer, the others start
/// again after 1 s, its slot loses the mark, and a death then counts
/// nothing.
#[test]
fn test_the_hold_runs_out_and_a_death_after_counts_nothing() -> R {
    let dir = TempDir::new("alone-hold");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b.alone_hold(Duration::from_secs(1)))?;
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
