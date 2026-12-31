//! Counting a step that kills the engine's own process (D-088), in one
//! process: a life ends as a dead process ends (nothing more reaches the
//! slot file, `stopped` is never written, the ledger closes), and the next
//! life opens the same directory. The quiet wait is passed by moving the
//! clock it runs on. The tests that end real processes are in
//! `process_tests`.

use crate::locks::{Condvar, Mutex};
use std::{
    sync::{
        Arc, PoisonError,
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

pub(super) type R = Result<(), Box<dyn std::error::Error>>;
pub(super) type Res<T> = Result<T, Box<dyn std::error::Error>>;

const MS: Duration = Duration::from_millis(1);
const LONG: Duration = Duration::from_secs(20);

/// Waits up to 20 seconds for `cond`.
pub(super) fn wait_for(what: &str, mut cond: impl FnMut() -> Res<bool>) -> R {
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
pub(super) struct Hang(Arc<(Mutex<bool>, Condvar)>);

impl Hang {
    pub(super) fn wait(&self) {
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

    pub(super) fn release(&self) {
        let (m, c) = &*self.0;
        *m.lock().unwrap_or_else(PoisonError::into_inner) = true;
        c.notify_all();
    }
}

/// Ends a life as a dead process ends, and waits until its directory is
/// free.
pub(super) fn kill(engine: Engine, hangs: &[&Hang]) -> R {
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
/// longest. A step that runs meanwhile is 700 s into its run after it, and
/// a death then comes too late in it to count: call this before a step
/// whose death the test counts can start.
pub(super) fn past_quiet(engine: &Engine) {
    let inner = engine.inner();
    inner.jump(700_000);
    inner.mon.wake.poke();
}

/// An engine on `dir`. Health checks once a second: a busy machine can
/// hold a worker between taking a task and its lease for longer than two
/// checks 20 ms apart, and the check would judge the task lost, a verdict
/// these tests do not expect.
pub(super) fn open(dir: &TempDir, f: impl Fn(Builder) -> Builder) -> Res<Engine> {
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

/// Checks that health gives a late suspect's last death as `jumped` ms
/// into its run, by the clock the tests move. The header goes on being
/// written as real time passes, so on a loaded machine slow to end the
/// life the age it says may be some seconds more, up to the real time the
/// test took so far: waiting for exactly the jump timed out then.
fn says_late(detail: &str, jumped: u64, since: Instant) -> R {
    let secs: u64 = detail
        .split("came about ")
        .nth(1)
        .and_then(|rest| rest.split(" s into its run").next())
        .ok_or_else(|| format!("no age of a late death: {detail}"))?
        .parse()?;
    let real = u64::try_from(since.elapsed().as_millis())?;
    let (least, most) = ((jumped + 500) / 1_000, (jumped + real + 500) / 1_000);
    if !(least..=most).contains(&secs) {
        return Err(format!("{secs} s, not {least} to {most} s: {detail}").into());
    }
    Ok(())
}

fn slot_file(dir: &TempDir) -> Res<slots::Found> {
    // The engine writes the header in place while these tests read the
    // file, and a read that meets a write can see half of each: the header
    // then reads as damaged. Only the next open reads the file in use, once
    // the process that wrote it is gone, so the tests read it again.
    let mut tries = 0;
    loop {
        match slots::read(dir.path()) {
            slots::Read::Found(f) => return Ok(f),
            slots::Read::Damaged if tries < 100 => {
                tries += 1;
                std::thread::sleep(MS);
            }
            other => return Err(format!("no slot file: {other:?}").into()),
        }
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

pub(super) fn detail(engine: &Engine, run: RunId) -> Res<RunDetail> {
    Ok(engine.monitor().run(run)?.ok_or("no such run")?)
}

pub(super) fn verdicts(engine: &Engine, run: RunId) -> Res<Vec<Verdict>> {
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
        // Before the step starts, so its death comes at its start.
        past_quiet(&engine);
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
        assert_eq!(started(&rx)?, (1, k));
        kill(engine, &[&hang])?;
    }
    Err("the step was never dead-lettered".into())
}

/// With `max_replacements` 0, 1 and 3, a step that kills its process every
/// time it runs is dead-lettered after 3, 5 and 9 deaths, with that many
/// `crashed` verdicts plus one: two deaths make it a suspect, a death in a
/// marking life is counted, and each marking life that marked someone and
/// ended uncleanly is followed by a free one, where nothing is counted.
#[test]
fn test_a_step_that_kills_its_process_is_dead_lettered_per_max_replacements() -> R {
    for (max, want) in [(0, 3), (1, 5), (3, 9)] {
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

/// Opens a free life after a marking one: the suspect `k` starts at once,
/// without the quiet wait and without the mark, and the life is killed
/// inside its handler.
fn free_life(dir: &TempDir, k: RunId, step: &impl Fn() -> Step) -> R {
    let hang = Hang::default();
    let engine = open(dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(dir, k)?, vec![false]);
    assert!(!slot_file(dir)?.header.marking);
    kill(engine, &[&hang])
}

/// A suspect waits for the quiet time while other handlers run, then goes
/// to the front of the queue with the mark and runs beside them, marked
/// so in its slot; health names it. Other handlers keep starting. A death
/// then is counted at the next open, which is a free life.
#[test]
fn test_a_marked_suspect_runs_beside_the_others_and_a_death_then_is_counted() -> R {
    let dir = TempDir::new("alone-marked");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b.workers(3))?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    assert!(slot_file(&dir)?.header.marking);
    shows(&engine, "p/h has waited ")?;
    shows(&engine, " s for the quiet time: ")?;
    assert_eq!(alone_part(&engine)?.health, Health::Slow);
    let q = engine.emit("go", &[2])?.runs[0];
    assert_eq!(started(&rx)?, (2, q));
    let l = engine.emit("go", &[3])?.runs[0];
    assert_eq!(started(&rx)?, (3, l));

    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    shows(&engine, "p/h holds the alone mark: ")?;
    assert_eq!(marks(&dir, k)?, vec![true]);
    let f = slot_file(&dir)?;
    assert!(f.header.marked);
    assert_eq!(
        f.table
            .iter()
            .find(|(r, _, _)| *r == k)
            .map(|(_, _, s)| s.marked),
        Some(f.header.open)
    );
    // Others start beside it.
    let q2 = engine.emit("go", &[2])?.runs[0];
    assert_eq!(started(&rx)?, (2, q2));
    kill(engine, &[&hang, &long])?;

    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed]);
    assert_eq!(engine.inner().suspicions(k, 0), 3);
    assert!(verdicts(&engine, q)?.is_empty());
    assert!(verdicts(&engine, l)?.is_empty());
    // A free life: the suspect starts at once, unmarked.
    engine.pipeline(pipeline(Step::new("h")))?;
    while started(&rx)?.1 != k {}
    assert_eq!(marks(&dir, k)?, vec![false]);
    kill(engine, &[&hang, &long])
}

/// A suspect taken while an abandoned handler still runs cannot be marked:
/// it starts at once, without the quiet wait, and a death counts nothing.
/// Nobody got the mark, so two free lives follow; the life after them
/// marks it and counts its death.
#[test]
fn test_a_suspect_beside_an_abandoned_handler_starts_at_once_and_is_not_counted() -> R {
    let dir = TempDir::new("alone-abandoned");
    let step = || Step::new("h");
    let k = make_suspect(&dir, &step)?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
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
    engine.pipeline(pipeline(step()))?;
    // No quiet wait passed: the suspect does not wait for a mark it
    // cannot get.
    assert_eq!(started(&rx)?, (1, k));
    shows(
        &engine,
        "p/h started without the alone mark: abandoned handlers still run",
    )?;
    assert_eq!(marks(&dir, k)?, vec![false]);
    kill(engine, &[&hang, &long])?;

    for _ in 0..2 {
        free_life(&dir, k, &step)?;
    }
    let engine = open(&dir, |b| b)?;
    assert!(verdicts(&engine, k)?.is_empty());
    assert_eq!(engine.inner().suspicions(k, 0), 5);
    let hang = Hang::default();
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed]);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A suspect that runs longer than its window loses the mark when the
/// window ends, 10 s after its handler started (the clock is moved), not
/// before; health says its window ended, and a death then counts nothing.
#[test]
fn test_the_window_ends_and_a_death_after_counts_nothing() -> R {
    let dir = TempDir::new("alone-window");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    // Three seconds short of the end, for a machine that is slow to come
    // this far.
    engine.inner().jump(7_000);
    engine.inner().mon.wake.poke();
    std::thread::sleep(200 * MS);
    assert_eq!(marks(&dir, k)?, vec![true], "the window ended early");
    engine.inner().jump(3_100);
    engine.inner().mon.wake.poke();
    wait_for("the mark to come off", || Ok(marks(&dir, k)? == [false]))?;
    shows(
        &engine,
        "p/h runs on without the alone mark: its window ended",
    )?;
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    assert!(verdicts(&engine, k)?.is_empty());
    assert_eq!(engine.inner().suspicions(k, 0), 3);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A suspect whose handler returns while marked is not the cause: it loses
/// all its suspicions, its table entry goes, and its retry runs at once.
#[test]
fn test_a_suspect_that_returns_while_marked_loses_its_suspicions() -> R {
    let dir = TempDir::new("alone-returns");
    let step = || Step::new("h").retries(Retry::attempts(5).backoff(10 * MS, 10 * MS));
    let k = make_suspect(&dir, &step)?;
    let (hang, first) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let (tx, rx) = mpsc::channel();
    {
        let (hang, first) = (hang.clone(), first.clone());
        let tx = Mutex::new(tx);
        let calls = AtomicU32::new(0);
        engine.handler("h", move |ctx| {
            let tag = ctx.input().first().copied().unwrap_or(0);
            let _ = tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send((tag, ctx.run_id()));
            if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                first.wait();
                return Err(StepError::retry("not this time"));
            }
            hang.wait();
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(step()))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    first.release();
    wait_for("the suspicions to go", || {
        Ok(engine.inner().suspicions(k, 0) == 0)
    })?;
    assert!(slot_file(&dir)?.table.iter().all(|(r, _, _)| *r != k));
    // The retry starts, unmarked: it is no suspect.
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![false]);
    shows(&engine, "no suspect waits or holds the alone mark")?;
    assert_eq!(alone_part(&engine)?.health, Health::Ok);
    kill(engine, &[&hang])?;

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

/// The inline runner marks no one: it has no monitor, so no window would
/// end, and the header's age stands still while a step runs, so a death
/// would count at any age. A step that died twice in its slot is queued
/// at once in the next life, as on 0.7.1, health says why, and a third
/// death with it in its slot adds a suspicion and counts nothing.
#[test]
fn test_the_inline_runner_marks_no_one_and_counts_nothing() -> R {
    let dir = TempDir::new("alone-inline-none");
    let mut run = None;
    for life in 0..4 {
        let engine = reopened(|| Engine::builder().inline().dir(dir.path()).build())?;
        let weak = Arc::downgrade(engine.inner());
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        };
        run = Some(k);
        if life == 3 {
            assert!(verdicts(&engine, k)?.is_empty());
            assert_eq!(engine.inner().suspicions(k, 0), 3);
            assert!(!slot_file(&dir)?.header.marking);
            // Its header stands still while a step runs, so health gives
            // no age for the deaths.
            let part = alone_part(&engine)?;
            assert!(
                part.detail
                    .contains("times in a row, with no suspect marked"),
                "{}",
                part.detail
            );
            break;
        }
        engine.inner().jump(700_000);
        assert!(engine.inner().alone_inline().is_none());
        if life == 2 {
            assert!(!slot_file(&dir)?.header.marking);
            let part = alone_part(&engine)?;
            assert!(
                part.detail.contains("the inline runner marks no suspect"),
                "{}",
                part.detail
            );
        }
        let task = engine.inner().queue.try_pop().ok_or("no task")?;
        assert!(!task.alone);
        engine.inner().slot_set(&task, &WorkerSlot::placed(0, 0));
        engine.inner().die();
        drop(task);
        drop(engine);
        wait_for("the engine to let go", || Ok(weak.upgrade().is_none()))?;
    }
    Ok(())
}

/// With the test switch, the inline runner notes its steps in slot 0 and
/// marks a suspect once the quiet wait is over; a death while it holds
/// the mark is counted. The tests that drive the marks by hand rely on
/// this.
#[test]
fn test_the_inline_runner_counts_when_a_test_lets_it_mark() -> R {
    let dir = TempDir::new("alone-inline");
    let inline = |dir: &TempDir| {
        reopened(|| {
            Engine::builder()
                .inline()
                .inline_marks()
                .dir(dir.path())
                .build()
        })
    };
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
/// the inline runner marks no one, so the suspect runs in the first life.
/// With the test switch, which lets it mark as the workers do, a clean
/// life that does not outlast the last unclean ones by 2 s keeps the quiet
/// wait: the first two lives each leave the suspect waiting, and the
/// third, free after two such lives, runs it. The unclean lives here last
/// a few ms, so a clean life of a few ms more, as on a fast machine or
/// with the pause of 100 ms here, must keep the wait too.
#[test]
fn test_a_short_lived_inline_engine_runs_a_suspect_after_a_clean_stop() -> R {
    for (marks, pause) in [(false, 0), (true, 0), (true, 100)] {
        let dir = TempDir::new("alone-inline-short");
        let k = make_suspect(&dir, &|| Step::new("h"))?;
        let mut done = None;
        for life in 0..5 {
            let engine = reopened(|| {
                let b = Engine::builder().inline().dir(dir.path());
                if marks { b.inline_marks() } else { b }.build()
            })?;
            engine.handler("h", |_| Ok(()))?;
            engine.pipeline(pipeline(Step::new("h")))?;
            engine.run_until_idle()?;
            let st = detail(&engine, k)?.status;
            if life == 0 {
                std::thread::sleep(Duration::from_millis(pause));
            }
            engine.shutdown(Duration::from_secs(5))?;
            if st == RunStatus::Completed {
                done = Some(life);
                break;
            }
        }
        assert_eq!(
            done,
            Some(if marks { 2 } else { 0 }),
            "marks {marks}, pause {pause} ms"
        );
    }
    Ok(())
}

/// The life grows `ms` older, and the header says so.
fn lived(engine: &Engine, dir: &TempDir, ms: u64) -> R {
    let to = engine.inner().raw().saturating_add(ms);
    engine.inner().jump(ms);
    engine.inner().mon.wake.poke();
    wait_for("the header to say the age", || {
        Ok(slot_file(dir)?.header.lived_ms >= to)
    })
}

/// A check, a migration or an admin tool opens the directory and shuts
/// down before each start of an application that dies 5 s after every
/// start, for its own reasons; a healthy step that both first deaths
/// caught. A clean life shorter than the longest of the last unclean ones
/// keeps the quiet wait, so the step is never marked in a life of 5 s and
/// never counted. It runs in the free lives, and finishes in the first
/// life that lasts. Before, the check's clean stop waived the wait: the
/// step was marked at once in the next life, and each death 5 s in was
/// counted, until it was dead-lettered.
#[test]
fn test_a_check_before_each_start_keeps_the_quiet_wait() -> R {
    let dir = TempDir::new("alone-check");
    let mut run = None;
    for _ in 0..2 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        assert_eq!(started(&rx)?, (1, k));
        lived(&engine, &dir, 5_000)?;
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let mut ran = 0;
    for turn in 0..4 {
        // The check: no handler, a clean stop at once.
        let engine = open(&dir, |b| b)?;
        assert!(verdicts(&engine, k)?.is_empty(), "turn {turn}");
        assert_ne!(detail(&engine, k)?.status, RunStatus::DeadLettered);
        engine.shutdown(Duration::from_secs(1))?;
        // The application, 5 s.
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let free = !slot_file(&dir)?.header.marking;
        if free {
            assert_eq!(started(&rx)?, (1, k), "turn {turn}");
            ran += 1;
        }
        lived(&engine, &dir, 5_000)?;
        let h = slot_file(&dir)?.header;
        assert!(!h.marked, "turn {turn}: marked in a life of 5 s");
        if !free {
            assert!(rx.try_recv().is_err(), "turn {turn}: started in the wait");
        }
        kill(engine, &[&hang])?;
    }
    assert!(ran >= 1, "the step never ran in a free life");
    // A life that lasts.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    hang.release();
    wait_for("the step to finish", || {
        Ok(detail(&engine, k)?.status == RunStatus::Completed)
    })?;
    assert!(verdicts(&engine, k)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A step whose two deaths came 12 s into its run, too late for a window
/// of 10 s: no suspect could be marked in the marking life that follows,
/// so it has no quiet wait and the step starts at once, unmarked. Health
/// names it with that age and says a larger crash_window would count it,
/// while it runs in that marking life and in a free life; once it
/// returns, health no longer names it.
#[test]
fn test_health_names_a_suspect_too_late_for_the_window_while_it_runs() -> R {
    const LATE: &str = "p/h runs without the alone mark: its last death came about ";
    const LARGER: &str = "a larger crash_window would count them";
    let since = Instant::now();
    let dir = TempDir::new("alone-late-health");
    let mut run = None;
    for _ in 0..2 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        assert_eq!(started(&rx)?, (1, k));
        lived(&engine, &dir, 12_000)?;
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    // A marking life with no suspect it could mark: no quiet wait, and
    // the step starts at once, unmarked.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert!(slot_file(&dir)?.header.marking);
    // Well inside the shortest quiet wait, of 10 s.
    assert_eq!(rx.recv_timeout(2_000 * MS)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![false]);
    shows(&engine, LATE)?;
    let part = alone_part(&engine)?;
    says_late(&part.detail, 12_000, since)?;
    assert_eq!(part.health, Health::Slow);
    assert!(part.detail.contains(LARGER), "{}", part.detail);
    lived(&engine, &dir, 12_000)?;
    kill(engine, &[&hang])?;
    // Nobody was marked: a free life, where it runs at once.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert!(!slot_file(&dir)?.header.marking);
    assert_eq!(started(&rx)?, (1, k));
    shows(&engine, LATE)?;
    says_late(&alone_part(&engine)?.detail, 12_000, since)?;
    assert!(alone_part(&engine)?.detail.contains(LARGER));
    hang.release();
    wait_for("the step to finish", || {
        Ok(detail(&engine, k)?.status == RunStatus::Completed)
    })?;
    let part = alone_part(&engine)?;
    assert!(!part.detail.contains(LATE), "{}", part.detail);
    assert!(verdicts(&engine, k)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// At replay, an epoch begins the stretch in which a `crashed` fence of an
/// older epoch's token is an app crash, with the dead letters those cause;
/// a cron tick, a snapshot or any other entry ends it.
#[test]
fn test_at_replay_a_cron_tick_or_a_snapshot_ends_the_stretch_of_app_crashes() {
    use crate::ledger::entry::{Entry, RunEnd};
    let run = |n: u8| RunId::from_bytes([n; 16]);
    let fenced = |n: u8| Entry::TaskFenced {
        run: run(n),
        step: 0,
        token: crate::id::Token::from_u64((1 << 32) | 5),
        verdict: Verdict::Crashed,
    };
    let app = |f: &mut super::ReplayFences, e: &Entry<'_>| {
        let c = f.see(e);
        crate::engine::rules::app_crash(Verdict::Crashed, (1 << 32) | 5, c.epoch, c.fresh)
    };
    let epoch = Entry::Epoch { epoch: 2 };
    // Right after the epoch, one app crash after another, with the dead
    // letter of the first between them.
    let mut f = super::ReplayFences::default();
    f.see(&epoch);
    assert!(app(&mut f, &fenced(1)));
    f.see(&Entry::RunFinished {
        run: run(1),
        at_ms: 1,
        end: RunEnd::DeadLettered,
        reason: "poison",
    });
    assert!(app(&mut f, &fenced(2)));
    // A cron tick ends it.
    let mut f = super::ReplayFences::default();
    f.see(&epoch);
    f.see(&Entry::CronTick {
        pipeline: "c",
        tick_ms: 1,
    });
    assert!(!app(&mut f, &fenced(1)));
    // So does a snapshot, and the end of another run.
    let mut f = super::ReplayFences::default();
    f.see(&epoch);
    f.see(&Entry::SnapshotBegin { epoch: 2 });
    assert!(!app(&mut f, &fenced(1)));
    // The run of an app crash belongs to its epoch's stretch: its end
    // right after the next epoch ends the stretch, as any entry would.
    let mut f = super::ReplayFences::default();
    f.see(&epoch);
    assert!(app(&mut f, &fenced(1)));
    f.see(&Entry::Epoch { epoch: 3 });
    f.see(&Entry::RunFinished {
        run: run(1),
        at_ms: 1,
        end: RunEnd::Completed,
        reason: "",
    });
    assert!(!app(&mut f, &fenced(2)));
    let mut f = super::ReplayFences::default();
    f.see(&epoch);
    assert!(app(&mut f, &fenced(1)));
    f.see(&Entry::RunFinished {
        run: run(3),
        at_ms: 1,
        end: RunEnd::Completed,
        reason: "",
    });
    assert!(!app(&mut f, &fenced(2)));
}

/// A tool that lives 5 s and stops cleanly, and a crasher that ends the
/// process 1 s after it starts: a clean life of 5 s outlives the deaths at
/// 1 s, so it waives the quiet wait, the next life marks the crasher at
/// once, and its death is counted. With `max_replacements(1)` it is
/// dead-lettered within a dozen lives.
#[test]
fn test_a_tool_that_stops_cleanly_still_catches_an_early_crasher() -> R {
    let dir = TempDir::new("alone-tool");
    let mut run = None;
    let step = || Step::new("h").max_replacements(1);
    for life in 0..14 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(step()))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        if detail(&engine, k)?.status == RunStatus::DeadLettered {
            assert_eq!(verdicts(&engine, k)?, vec![Verdict::Crashed; 2]);
            engine.shutdown(Duration::from_secs(1))?;
            return Ok(());
        }
        if rx.recv_timeout(Duration::from_millis(1_500)).is_ok() {
            // It started: it ends the process 1 s in.
            lived(&engine, &dir, 1_000)?;
            kill(engine, &[&hang])?;
        } else {
            // It waits: the tool stops cleanly at 5 s.
            lived(&engine, &dir, 5_000)?;
            engine.shutdown(Duration::ZERO)?;
            hang.release();
        }
        let _ = life;
    }
    Err("the crasher was never dead-lettered".into())
}

/// Kills two lives with `n` runs of `h` (tag 1) in their handlers: each is
/// then a suspect, its last death at age 0.
fn make_suspects(dir: &TempDir, n: usize, workers: usize) -> Res<Vec<RunId>> {
    let mut ks: Vec<RunId> = Vec::new();
    for _ in 0..2 {
        let hang = Hang::default();
        let engine = open(dir, |b| b.workers(workers))?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        if ks.is_empty() {
            for _ in 0..n {
                ks.push(engine.emit("go", &[1])?.runs[0]);
            }
        }
        for _ in 0..n {
            started(&rx)?;
        }
        kill(engine, &[&hang])?;
    }
    Ok(ks)
}

/// Two suspects longer than the window are marked one after the other,
/// each for its window (ended by moving the clock), while an ordinary run
/// starts at once; after the last window none holds the mark.
#[test]
fn test_suspects_are_marked_one_at_a_time_each_for_its_window() -> R {
    let dir = TempDir::new("alone-two-long");
    let ks = make_suspects(&dir, 2, 2)?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b.workers(4))?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    let (_, first) = started(&rx)?;
    assert!(ks.contains(&first));
    let second = if first == ks[0] { ks[1] } else { ks[0] };
    assert_eq!(marks(&dir, first)?, vec![true]);
    // The second waits for the first's window.
    assert!(marks(&dir, second)?.is_empty());
    let q = engine.emit("go", &[2])?.runs[0];
    assert_eq!(started(&rx)?, (2, q));
    engine.inner().jump(10_001);
    engine.inner().mon.wake.poke();
    assert_eq!(started(&rx)?, (1, second));
    assert_eq!(marks(&dir, first)?, vec![false]);
    assert_eq!(marks(&dir, second)?, vec![true]);
    engine.inner().jump(10_001);
    engine.inner().mon.wake.poke();
    wait_for("the second window to end", || {
        Ok(marks(&dir, second)? == [false])
    })?;
    shows(&engine, "runs on without the alone mark: its window ended")?;
    assert_eq!(engine.inner().alone.hold.held().0, 0);
    assert_eq!(engine.inner().queue.aside_len(), 0);
    kill(engine, &[&hang, &long])?;
    let engine = open(&dir, |b| b)?;
    for k in &ks {
        assert!(verdicts(&engine, *k)?.is_empty());
    }
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A healthy step and a crasher are suspects; the healthy step's last death
/// came at its start and the crasher's 15 s into its run. The state is set
/// by hand, the healthy step's start written into its slot after the last
/// death: it is the state in which an order by suspicions alone marked the
/// healthy step during the crasher's death, and counted it. Here the
/// healthy step is marked first, as the only one whose death came inside
/// the window, and finishes in the first marking life with no verdict; the
/// crasher then starts unmarked.
#[test]
fn test_a_healthy_step_that_died_at_its_start_finishes_in_the_first_marking_life() -> R {
    let dir = TempDir::new("alone-by-age");
    let (mut crasher, mut healthy) = (None, None);
    for life in 0..2 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        if life == 0 {
            crasher = Some(engine.emit("go", &[1])?.runs[0]);
            healthy = Some(engine.emit("go", &[1])?.runs[0]);
        }
        started(&rx)?;
        started(&rx)?;
        // Both die 15 s into their runs.
        engine.inner().jump(15_000);
        engine.inner().mon.wake.poke();
        wait_for("the header to say 15 s", || {
            Ok(slot_file(&dir)?.header.lived_ms >= 15_000)
        })?;
        kill(engine, &[&hang])?;
    }
    let (c, s) = (crasher.ok_or("no run")?, healthy.ok_or("no run")?);
    // By hand: the healthy step started when the process died.
    slots::set_start(dir.path(), s, slot_file(&dir)?.header.lived_ms)?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let f = slot_file(&dir)?;
    let age = |run: RunId| {
        f.table
            .iter()
            .find(|(r, _, _)| *r == run)
            .map(|(_, _, e)| e.age_ms)
    };
    let (ca, sa) = (age(c).ok_or("no entry")?, age(s).ok_or("no entry")?);
    assert!(ca >= 15_000, "{ca}");
    assert_eq!(sa, 0);
    let (tx, rx) = mpsc::channel();
    {
        let (hang, tx) = (hang.clone(), Mutex::new(tx));
        engine.handler("h", move |ctx| {
            let _ = tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send(ctx.run_id());
            if ctx.run_id() == c {
                hang.wait();
            }
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(rx.recv_timeout(LONG)?, s);
    wait_for("the healthy step", || {
        Ok(detail(&engine, s)?.status == RunStatus::Completed)
    })?;
    // Then the crasher, unmarked: no other suspect is eligible.
    assert_eq!(rx.recv_timeout(LONG)?, c);
    assert_eq!(marks(&dir, c)?, vec![false]);
    assert!(verdicts(&engine, s)?.is_empty());
    kill(engine, &[&hang])?;
    let engine = open(&dir, |b| b)?;
    assert!(verdicts(&engine, s)?.is_empty());
    assert!(verdicts(&engine, c)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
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
/// outside: marked, what it waits for still runs beside it, so it
/// completes with no verdict.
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

/// What the file says while `shutdown` waits for a marked suspect: the mark
/// is off, so a supervisor that kills the process now is an outside kill,
/// not a count.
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

/// A cancelled suspect leaves the suspects held aside at once: it goes to
/// a worker, which finds its run over and records it as not run, and the
/// run is cancelled.
#[test]
fn test_a_cancelled_suspect_leaves_the_suspects_held_aside_at_once() -> R {
    let dir = TempDir::new("alone-cancel");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let (hang, long) = (Hang::default(), Hang::default());
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(engine.inner().queue.aside_len(), 1);
    engine.cancel(k)?;
    assert_eq!(engine.inner().queue.aside_len(), 0);
    assert_eq!(detail(&engine, k)?.status, RunStatus::Cancelled);
    engine.emit("go", &[3])?;
    assert_eq!(started(&rx)?.0, 3);
    past_quiet(&engine);
    engine.emit("go", &[2])?;
    let got = rx.recv_timeout(Duration::from_secs(4));
    kill(engine, &[&hang, &long])?;
    assert_eq!(got?.0, 2, "the cancelled suspect's handler ran");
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

/// A suspect that its condition skips leaves the mark at once: an ordinary
/// run completes.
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
        let hold = engine.inner().alone.hold.held().0;
        hang.release();
        engine.shutdown(Duration::from_secs(5))?;
        held.map_err(|e| format!("{e}: {said}"))?;
        assert_eq!(hold, 0, "{said}");
    }
    Ok(())
}

/// A verdict that fences the marked suspect ends its hold: its worker
/// crashed outside the handler, the mark comes off at once, and the
/// suspect, marked once in this life, is not marked again.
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
    // The retry starts unmarked, after the marks are over.
    assert_eq!(started(&rx)?, (1, k));
    let m = marks(&dir, k)?;
    let held = engine.inner().alone.hold.held().0;
    let q = engine.emit("go", &[2])?.runs[0];
    let got = rx.recv_timeout(Duration::from_secs(5));
    kill(engine, &[&hang, &long])?;
    assert_eq!(m, vec![false]);
    assert_eq!(held, 0);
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

/// A hung step with a heartbeat timeout of 0.5 s, beside a marked suspect
/// that hangs too: it is judged as on 0.7.1, half a second after its last
/// sign of life, with time for the monitor to run; the mark moves no
/// deadline.
#[test]
fn test_a_hung_step_beside_a_marked_suspect_is_judged_in_the_old_bound() -> R {
    let dir = TempDir::new("alone-bound");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b.workers(3))?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let xs = timed(&engine, &hang)?;
    engine.pipeline(
        Pipeline::new("x")
            .on("x")
            .step(Step::new("x").heartbeat_timeout(500 * MS)),
    )?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    let x = engine.emit("x", &[1])?.runs[0];
    let (_, since) = xs.recv_timeout(LONG)?;
    let (v, after) = judged_after(&engine, x, since)?;
    let still = marks(&dir, k)?;
    kill(engine, &[&hang])?;
    assert_eq!(v, Verdict::Frozen);
    assert!(after >= 450 * MS, "{after:?}");
    assert!(after <= Duration::from_millis(500 + 1_500), "{after:?}");
    assert_eq!(still, vec![true]);
    Ok(())
}

/// A hung suspect is judged at its timeout, as on 0.7.1: with T of 4 s and
/// the default window of 10 s, it is judged by 4 s and time for the
/// monitor to run, and health says how much of its window is left.
#[test]
fn test_a_hung_suspect_is_judged_at_its_timeout() -> R {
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
    shows(&engine, "p/h holds the alone mark: ")?;
    let said = alone_part(&engine)?.detail;
    let (v, after) = judged_after(&engine, k, since)?;
    kill(engine, &[&hang])?;
    assert!(said.contains(" s left of its window"), "{said}");
    assert_eq!(v, Verdict::TimedOut);
    assert!(after >= Duration::from_millis(3_900), "{after:?}");
    assert!(after <= Duration::from_millis(4_000 + 1_200), "{after:?}");
    Ok(())
}

/// A cancel takes effect at once while a suspect holds the mark.
#[test]
fn test_a_cancel_while_a_suspect_holds_the_mark_takes_effect_at_once() -> R {
    let dir = TempDir::new("alone-cancel-marked");
    let k = make_suspect(&dir, &|| Step::new("h"))?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    let at = Instant::now();
    engine.cancel(k)?;
    assert_eq!(detail(&engine, k)?.status, RunStatus::Cancelled);
    assert!(at.elapsed() < Duration::from_secs(1), "{:?}", at.elapsed());
    kill(engine, &[&hang])?;
    Ok(())
}

/// `shutdown` keeps its deadline while a suspect waits aside and while one
/// holds the mark.
#[test]
fn test_shutdown_keeps_its_deadline_while_a_suspect_waits_or_holds_the_mark() -> R {
    for marked in [false, true] {
        let dir = TempDir::new("alone-shutdown-deadline");
        let k = make_suspect(&dir, &|| Step::new("h"))?;
        let (hang, long) = (Hang::default(), Hang::default());
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &long)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        engine.emit("go", &[3])?;
        started(&rx)?;
        if marked {
            past_quiet(&engine);
            assert_eq!(started(&rx)?, (1, k));
        } else {
            assert_eq!(engine.inner().queue.aside_len(), 1);
        }
        // The handlers never return on their own, so a shutdown that
        // returns kept its deadline; the slack is for the last flush on a
        // busy disk.
        let at = Instant::now();
        engine.shutdown(Duration::from_secs(1))?;
        let took = at.elapsed();
        hang.release();
        long.release();
        assert!(took >= Duration::from_secs(1), "{marked}: {took:?}");
        assert!(took < Duration::from_secs(8), "{marked}: {took:?}");
        // A suspect still waited: the header says so.
        let f = slot_file(&dir)?;
        assert_eq!(f.header.waiting, !marked, "{marked}");
    }
    Ok(())
}

/// A step's handler that checkpoints, then hangs: it writes the checkpoint
/// it resumed from again (or 7 the first time), or one more than it while
/// `new` is set.
fn checkpointing(engine: &Engine, hang: &Hang, new: &Arc<AtomicU32>) -> Res<mpsc::Receiver<RunId>> {
    let (tx, rx) = mpsc::channel();
    let (hang, new) = (hang.clone(), Arc::clone(new));
    let tx = Mutex::new(tx);
    engine.handler("h", move |ctx| {
        let was = ctx.resume().and_then(|r| r.first().copied());
        let next = match was {
            Some(n) if new.load(Ordering::Acquire) == 1 => n.wrapping_add(1),
            Some(n) => n,
            None => 7,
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

/// The lives of a suspect that checkpoints the same data: two to make it a
/// suspect, then one marked, in which it writes new data if `progress`,
/// each ended by a kill. Returns its suspicions after the checkpoint, and
/// its suspicions and verdicts at the next open.
fn checkpoint_lives(tag: &str, progress: bool) -> Res<(u16, bool, u16, Vec<Verdict>)> {
    let dir = TempDir::new(tag);
    let new = Arc::new(AtomicU32::new(0));
    let mut run = None;
    let (mut lowered, mut marked) = (0, false);
    for life in 0..3 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = checkpointing(&engine, &hang, &new)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        };
        run = Some(k);
        if life == 2 {
            new.store(u32::from(progress), Ordering::Release);
            past_quiet(&engine);
        }
        assert_eq!(rx.recv_timeout(LONG)?, k);
        if life == 2 {
            marked = marks(&dir, k)? == [true];
            lowered = engine.inner().suspicions(k, 0);
        }
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    let r = (
        lowered,
        marked,
        engine.inner().suspicions(k, 0),
        verdicts(&engine, k)?,
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(r)
}

/// A marked suspect that writes a new checkpoint made progress: it loses
/// all its suspicions and the mark, so a death then is not counted, and it
/// has one suspicion after.
#[test]
fn test_new_progress_clears_the_suspicions_and_the_mark() -> R {
    let (lowered, marked, after, verdicts) = checkpoint_lives("alone-progress", true)?;
    assert_eq!(lowered, 0);
    assert!(!marked);
    assert_eq!(after, 1);
    assert!(verdicts.is_empty(), "{verdicts:?}");
    Ok(())
}

/// The same checkpoint written again is not progress: the death is
/// counted.
#[test]
fn test_the_same_checkpoint_again_is_no_progress() -> R {
    let (lowered, marked, after, verdicts) = checkpoint_lives("alone-no-progress", false)?;
    assert_eq!(lowered, 2);
    assert!(marked);
    assert_eq!(after, 3);
    assert_eq!(verdicts, vec![Verdict::Crashed]);
    Ok(())
}

/// A suspect that records a sub-task for the first time made progress:
/// it loses all its suspicions and the mark, so the death after is not
/// counted. A sub-task found recorded is no progress.
#[test]
fn test_a_first_sub_task_is_progress() -> R {
    let dir = TempDir::new("alone-sub-task");
    let mut run = None;
    let mut seen = Vec::new();
    for life in 0..3 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let (tx, rx) = mpsc::channel();
        let tx = Mutex::new(tx);
        let h = hang.clone();
        // Recorded in the first life and found in the second; the third
        // records a new one.
        let name = if life < 2 { "early" } else { "late" };
        engine.handler("h", move |ctx| {
            ctx.subtask(name, |_| Ok(b"x".to_vec()))?;
            let _ = tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send(ctx.run_id());
            h.wait();
            Ok(())
        })?;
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
        seen.push((engine.inner().suspicions(k, 0), marks(&dir, k)? == [true]));
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    // The second life found the sub-task and kept its suspicion; the
    // third, marked, recorded a new one and lost both.
    assert_eq!(seen[1], (1, false), "{seen:?}");
    assert_eq!(seen[2], (0, false), "{seen:?}");
    assert!(verdicts(&engine, k)?.is_empty());
    assert_eq!(engine.inner().suspicions(k, 0), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// An application that dies at a fixed age and is sometimes stopped
/// cleanly, with a healthy step that writes a new checkpoint each time it
/// starts: each is progress, in any life, so it is never a suspect and
/// never counted, even with `max_replacements(0)`.
#[test]
fn test_a_checkpointing_step_with_clean_starts_is_never_dead_lettered() -> R {
    let dir = TempDir::new("alone-clean-starts");
    let step = || Step::new("h").max_replacements(0);
    let new = Arc::new(AtomicU32::new(1));
    let mut run = None;
    let lives = ["kill", "kill", "stop", "kill", "stop", "kill", "stop"];
    for how in lives {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = checkpointing(&engine, &hang, &new)?;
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
        assert!(engine.inner().suspicions(k, 0) < 2, "{how}");
        assert_eq!(rx.recv_timeout(LONG)?, k);
        assert_eq!(engine.inner().suspicions(k, 0), 0, "{how}");
        match how {
            "stop" => {
                // Stopped before the handler returns, so the step runs
                // again in the next life.
                let weak = Arc::downgrade(engine.inner());
                engine.shutdown(Duration::ZERO)?;
                hang.release();
                wait_for("the engine to let go", || Ok(weak.upgrade().is_none()))?;
            }
            _ => kill(engine, &[&hang])?,
        }
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    let d = detail(&engine, k)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    Ok(())
}

/// Health names the waiting suspect, how long it has waited and why: the
/// quiet time. When no mark is possible (abandoned handlers, another
/// counting engine, counting off) it starts at once, and health says why
/// it has no mark.
#[test]
fn test_health_says_why_a_suspect_waits_or_has_no_mark() -> R {
    for why in ["abandoned", "shared", "off"] {
        let dir = TempDir::new("alone-why");
        let other = TempDir::new("alone-why-other");
        let k = make_suspect(&dir, &|| Step::new("h"))?;
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        assert_eq!(engine.inner().suspicions(k, 0), 2);
        engine.inner().jump(4_000);
        shows(&engine, "p/h has waited 4 s for the quiet time: ")?;
        let mut second = None;
        let text = match why {
            "abandoned" => {
                engine.inner().pretend_abandoned();
                "abandoned handlers still run"
            }
            "shared" => {
                second = Some(open(&other, |b| b)?);
                "counting is held back while another engine in this process counts"
            }
            _ => {
                if let Some(f) = &engine.inner().alone.file {
                    f.fail("a test".to_owned());
                }
                "counting is off"
            }
        };
        engine.inner().mon.wake.poke();
        assert_eq!(started(&rx)?, (1, k));
        shows(
            &engine,
            &format!("p/h started without the alone mark: {text}"),
        )?;
        if why == "abandoned" {
            engine.inner().pretend_returned();
        }
        if let Some(s) = second {
            s.shutdown(Duration::from_secs(5))?;
        }
        kill(engine, &[&hang])?;
    }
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
    // One case at a time, so no later task on the same worker writes over
    // a slot left set: each slot is empty once its run ended. The cancel
    // ends the run inside the condition, before the worker reaches the
    // refusal, so the slot is cleared a moment after.
    let mut runs = vec![m];
    let mut st = Vec::new();
    for topic in ["", "s", "b", "c"] {
        let run = if topic.is_empty() {
            m
        } else {
            engine.emit(topic, b"")?.runs[0]
        };
        if !topic.is_empty() {
            runs.push(run);
        }
        wait_for("the run to end", || {
            Ok(detail(&engine, run)?.status != RunStatus::Running)
        })?;
        let cleared = wait_for("the slots to be empty", || {
            Ok(slot_file(&dir)?.slots.iter().all(Option::is_none))
        });
        let status = detail(&engine, run)?.status;
        if let Err(e) = cleared {
            let f = slot_file(&dir)?;
            engine.shutdown(Duration::from_secs(5))?;
            return Err(format!("{e}: {topic:?} {status:?}: {:?}", f.slots).into());
        }
        st.push(status);
    }
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(runs.len(), 4);
    assert_eq!(st[1], RunStatus::Completed, "{st:?}");
    assert_eq!(st[3], RunStatus::Cancelled, "{st:?}");
    Ok(())
}

/// The quiet wait comes from the lives in the file: the second death that
/// makes a suspect comes in a life of 14 s, so the marking life after it
/// waits 14 s plus a tenth plus 2 s, not the 10 s minimum.
#[test]
fn test_the_quiet_wait_follows_the_last_lives() -> R {
    let dir = TempDir::new("alone-lives");
    let mut run = None;
    for life in 0..2 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        assert_eq!(started(&rx)?, (1, k));
        if life == 1 {
            // The life is 14 s old when it dies, as the header says.
            engine.inner().jump(14_000);
            engine.inner().mon.wake.poke();
            wait_for("the header to say 14 s", || {
                Ok(slot_file(&dir)?.header.lived_ms >= 14_000)
            })?;
            // By hand: the step started when the process died, so it can
            // be marked, and the life after waits for it.
            slots::set_start(dir.path(), k, slot_file(&dir)?.header.lived_ms)?;
        }
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let _rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    shows(&engine, "for the quiet time: ")?;
    let said = alone_part(&engine)?.detail;
    // The header says a suspect waits in a life that marks, after the
    // monitor's next look too.
    let _ = engine.inner().alone_tick(engine.inner().mono());
    let h = slot_file(&dir)?.header;
    assert!(h.marking && h.waiting && !h.marked, "{h:?}");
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

/// A worker that crashes outside the handler is a `crashed` verdict that
/// progress does not forgive, as on 0.7.1: with `max_replacements(1)`, a
/// worker crash, a new checkpoint, then a hang judged frozen dead-letter
/// the step.
#[test]
fn test_progress_does_not_forgive_a_worker_crash() -> R {
    let dir = TempDir::new("alone-worker-crash");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let new = Arc::new(AtomicU32::new(1));
    let rx = checkpointing(&engine, &hang, &new)?;
    engine
        .inner()
        .mon
        .faults
        .crash
        .store(true, Ordering::Release);
    engine.pipeline(pipeline(
        Step::new("h")
            .heartbeat_timeout(300 * MS)
            .max_replacements(1),
    ))?;
    let k = engine.emit("go", b"")?.runs[0];
    // The worker crashed before the handler; the retry checkpoints.
    assert_eq!(rx.recv_timeout(LONG)?, k);
    wait_for("the dead letter", || {
        Ok(detail(&engine, k)?.status == RunStatus::DeadLettered)
    })?;
    let d = detail(&engine, k)?;
    hang.release();
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(d.steps[0].verdicts, vec![Verdict::Crashed, Verdict::Frozen]);
    Ok(())
}

/// The fences of `run`'s step: which are app crashes, and what the poison
/// check counts.
fn fence_kinds(engine: &Engine, run: RunId) -> (Vec<bool>, u32) {
    let sh = engine.inner().shard(&run);
    sh.find(&run)
        .and_then(|r| r.steps.first())
        .map_or((Vec::new(), 0), |s| (s.fence_app.clone(), s.counted()))
}

/// Replay tells an app crash, counted from the slot file at an open, from
/// a worker crash, by the epoch of the fenced token, with no new field in
/// the ledger: an app crash, then a worker crash before and one after an
/// epoch change in the middle of a life (the token counter set near its
/// end), with new checkpoints between. The app crash came before progress
/// and is not counted; the worker crashes are, live, after a replay, and
/// after a compaction.
#[test]
fn test_replay_tells_app_crashes_from_worker_crashes_across_an_epoch_change() -> R {
    let dir = TempDir::new("alone-epochs");
    let step = || {
        Step::new("h")
            .max_replacements(9)
            .retries(Retry::attempts(5).backoff(10 * MS, 10 * MS))
    };
    let same = Arc::new(AtomicU32::new(0));
    let mut run = None;
    for life in 0..3 {
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = checkpointing(&engine, &hang, &same)?;
        engine.pipeline(pipeline(step()))?;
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
        }
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    // A free life, its token counter near its end before the step starts.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    assert_eq!(fence_kinds(&engine, k), (vec![true], 1));
    let epoch = engine.inner().ledger.epoch();
    engine
        .inner()
        .ledger
        .set_token((u64::from(epoch) << 32) | 0xffff_fffe);
    // The run kept its pipeline, so its step can start as soon as its
    // handler is defined: the first worker crashes before that.
    engine
        .inner()
        .mon
        .faults
        .crash
        .store(true, Ordering::Release);
    let (tx, rx) = mpsc::channel();
    {
        let weak = Arc::downgrade(engine.inner());
        let (hang, tx) = (hang.clone(), Mutex::new(tx));
        let calls = AtomicU32::new(0);
        engine.handler("h", move |ctx| {
            let n = ctx.resume().and_then(|r| r.first().copied()).unwrap_or(7);
            ctx.checkpoint(&[n.wrapping_add(1)])?;
            let _ = tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send(ctx.run_id());
            if calls.fetch_add(1, Ordering::AcqRel) == 0 {
                // The retry's worker crashes too.
                if let Some(inner) = weak.upgrade() {
                    inner.mon.faults.crash.store(true, Ordering::Release);
                }
                return Err(StepError::retry("again"));
            }
            hang.wait();
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(step()))?;
    // The first token is the counter's last, and its worker crashes; the
    // retry's token is the first of a new epoch.
    assert_eq!(rx.recv_timeout(LONG)?, k);
    assert_eq!(engine.inner().ledger.epoch(), epoch + 1);
    assert_eq!(rx.recv_timeout(LONG)?, k);
    let live = fence_kinds(&engine, k);
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let replayed = fence_kinds(&engine, k);
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(5))?;
    let engine = open(&dir, |b| b)?;
    let compacted = fence_kinds(&engine, k);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(live, (vec![true, false, false], 2));
    assert_eq!(replayed, live);
    assert_eq!(compacted, live);
    Ok(())
}

/// Only the stretch right after an epoch holds app crashes at replay: a
/// worker crash of the older epoch's token, recorded after other entries
/// followed an epoch change in the middle of a life, stays a worker crash.
#[test]
fn test_a_worker_crash_after_an_epoch_change_and_other_entries_stays_one() -> R {
    let dir = TempDir::new("alone-epoch-later");
    let engine = open(&dir, |b| b)?;
    let (hang, long) = (Hang::default(), Hang::default());
    let rx = handlers(&engine, &hang, &long)?;
    engine.pipeline(pipeline(Step::new("h").max_replacements(9)))?;
    // Both workers busy.
    engine.emit("go", &[1])?;
    engine.emit("go", &[3])?;
    started(&rx)?;
    started(&rx)?;
    // The first run queued behind them takes the counter's last token,
    // the second the first of a new epoch.
    let epoch = engine.inner().ledger.epoch();
    engine
        .inner()
        .ledger
        .set_token((u64::from(epoch) << 32) | 0xffff_fffe);
    let a = engine.emit("go", &[2])?.runs[0];
    engine.emit("go", &[2])?;
    assert_eq!(engine.inner().ledger.epoch(), epoch + 1);
    // A worker that returns records its result, then crashes as it takes
    // the first.
    engine
        .inner()
        .mon
        .faults
        .crash
        .store(true, Ordering::Release);
    long.release();
    wait_for("the worker crash", || {
        Ok(!fence_kinds(&engine, a).0.is_empty())
    })?;
    let live = fence_kinds(&engine, a);
    kill(engine, &[&hang])?;
    let engine = open(&dir, |b| b)?;
    let replayed = fence_kinds(&engine, a);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(live, (vec![false], 1));
    assert_eq!(replayed, live);
    Ok(())
}

/// Two suspects: `late`, whose last death came 12 s into its run, too late
/// for the window, on pipeline `p`; and `early`, whose last death came at
/// its start, on pipeline `q` (topic `go2`). Both die twice, together.
fn late_and_early(dir: &TempDir) -> Res<(RunId, RunId)> {
    let mut runs = None;
    for life in 0..2 {
        let hang = Hang::default();
        let engine = open(dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        engine.pipeline(Pipeline::new("q").on("go2").step(Step::new("h")))?;
        let (late, early) = match runs {
            Some(r) => r,
            None => (
                engine.emit("go", &[1])?.runs[0],
                engine.emit("go2", &[1])?.runs[0],
            ),
        };
        runs = Some((late, early));
        started(&rx)?;
        started(&rx)?;
        lived(&engine, dir, 12_000)?;
        if life == 1 {
            // By hand: the early one started when the process died.
            slots::set_start(dir.path(), early, slot_file(dir)?.header.lived_ms)?;
        }
        kill(engine, &[&hang])?;
    }
    runs.ok_or_else(|| "no runs".into())
}

/// A suspect too late for the window beside one that can be marked: the
/// quiet wait stays, and both wait in it; health names the late one with
/// the age of its last death while it waits. Then the early one gets the
/// mark, and the late one waits until the marks are over.
#[test]
fn test_a_late_suspect_beside_an_eligible_one_keeps_the_quiet_wait() -> R {
    let since = Instant::now();
    let dir = TempDir::new("alone-late-beside");
    let (late, early) = late_and_early(&dir)?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    engine.pipeline(Pipeline::new("q").on("go2").step(Step::new("h")))?;
    assert!(slot_file(&dir)?.header.marking);
    shows(&engine, "for the quiet time: ")?;
    let said = alone_part(&engine)?.detail;
    says_late(&said, 12_000, since)?;
    assert!(
        rx.recv_timeout(200 * MS).is_err(),
        "a suspect ran in the wait"
    );
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, early));
    assert_eq!(marks(&dir, early)?, vec![true]);
    assert!(marks(&dir, late)?.is_empty());
    kill(engine, &[&hang])?;
    Ok(())
}

/// The open looks at every suspect in the table, not only those whose
/// step is due: here only the late one is due at the open, and the early
/// one comes due 3 s into the quiet wait, when its pipeline is defined.
/// The wait stays for it, and it gets the mark when the wait ends.
#[test]
fn test_an_eligible_suspect_that_comes_due_in_the_quiet_wait_is_marked() -> R {
    let dir = TempDir::new("alone-due-later");
    let (late, early) = late_and_early(&dir)?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    shows(&engine, "for the quiet time: ")?;
    assert!(
        rx.recv_timeout(200 * MS).is_err(),
        "the late one ran in the wait"
    );
    engine.inner().jump(3_000);
    engine.pipeline(Pipeline::new("q").on("go2").step(Step::new("h")))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, early));
    assert_eq!(marks(&dir, early)?, vec![true]);
    assert!(marks(&dir, late)?.is_empty());
    kill(engine, &[&hang])?;
    Ok(())
}

/// A suspect whose step never comes due, here a run whose pipeline is no
/// longer defined, keeps the quiet wait in a life that marks, and a late
/// suspect waits in it beside it, in the next marking life too. Cancelling
/// that run leaves the wait already begun, but from the next open the late
/// suspect starts at once, without the mark.
#[test]
fn test_cancelling_a_suspect_that_never_comes_due_starts_a_late_one_at_the_next_open() -> R {
    for cancel in [false, true] {
        let dir = TempDir::new("alone-late-cancel");
        let (late, early) = late_and_early(&dir)?;
        // Pipeline q is gone: only the late one is due, and it waits.
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        shows(&engine, "for the quiet time: ")?;
        if cancel {
            engine.cancel(early)?;
        }
        assert!(
            rx.recv_timeout(2_000 * MS).is_err(),
            "the late one ran in the wait"
        );
        shows(&engine, "for the quiet time: ")?;
        hang.release();
        engine.shutdown(Duration::from_secs(5))?;

        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        assert!(slot_file(&dir)?.header.marking);
        if cancel {
            // At once: the quiet wait would last at least 10 s.
            assert_eq!(rx.recv_timeout(5_000 * MS)?, (1, late));
            assert_eq!(marks(&dir, late)?, vec![false]);
            shows(&engine, "runs without the alone mark")?;
        } else {
            shows(&engine, "for the quiet time: ")?;
            assert!(
                rx.recv_timeout(2_000 * MS).is_err(),
                "the late one ran in the wait"
            );
        }
        kill(engine, &[&hang])?;
    }
    Ok(())
}

/// A power cut can leave the header half written: part of it from the
/// last write, part from the one before. Its check then fails, and
/// the open treats the whole file as damaged: health says so, the file is
/// written new, and nothing is counted from it. What it held is lost: the
/// step's suspicions and the age of its last death, the lives behind the
/// quiet wait, the free lives owed, and the slots of the steps that ran
/// when the process died. A death already counted is a verdict in the
/// ledger, and stays.
#[test]
fn test_a_torn_header_loses_the_slot_file_but_no_counted_death() -> R {
    let dir = TempDir::new("alone-torn");
    let path = dir.path().join(slots::FILE);
    let mut run = None;
    let mut earlier = Vec::new();
    // Two deaths make a suspect; the third, marked, counts; the fourth
    // comes in the free life after it.
    for life in 0..4 {
        if life == 3 {
            earlier = std::fs::read(&path)?;
        }
        let hang = Hang::default();
        let engine = open(&dir, |b| b)?;
        let rx = handlers(&engine, &hang, &hang)?;
        engine.pipeline(pipeline(Step::new("h")))?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[1])?.runs[0],
        };
        run = Some(k);
        if life == 2 {
            past_quiet(&engine);
        }
        assert_eq!(started(&rx)?, (1, k));
        if life == 2 {
            assert_eq!(marks(&dir, k)?, vec![true]);
        }
        kill(engine, &[&hang])?;
    }
    let k = run.ok_or("no run")?;
    let last = std::fs::read(&path)?;
    let f = slot_file(&dir)?;
    assert_eq!(f.header.open, 4);
    assert!(f.table.iter().any(|(r, _, e)| *r == k && e.suspicions >= 1));
    // Half of the last header write over the header before it.
    let mut torn = last.clone();
    torn[..32].copy_from_slice(&earlier[..32]);
    assert_ne!(torn[..64], last[..64]);
    std::fs::write(&path, &torn)?;
    assert!(matches!(slots::read(dir.path()), slots::Read::Damaged));

    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let part = alone_part(&engine)?;
    assert!(part.detail.contains("damaged"), "{}", part.detail);
    assert_eq!(engine.inner().suspicions(k, 0), 0);
    assert_eq!(fence_kinds(&engine, k), (vec![true], 1));
    let f = slot_file(&dir)?;
    assert_eq!(f.header.open, 1);
    assert_eq!(f.header.lives, [0; slots::LIVES]);
    assert!(f.table.is_empty(), "{:?}", f.table);
    // Nothing waits: the step starts at once, unmarked.
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![false]);
    hang.release();
    wait_for("the run", || {
        Ok(detail(&engine, k)?.status == RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// ------------------------------------------------- deaths the ledger missed

/// Ends a life whose committer is held before a write, as a process ends
/// that dies before that write: the caller has called `die()` and killed
/// the hold, so nothing more reaches the slot file and the held batch never
/// reaches the ledger. Waits until the directory is free.
pub(super) fn gone(engine: Engine, hangs: &[&Hang]) -> R {
    let weak = Arc::downgrade(engine.inner());
    // The ledger failed at the kill, so the shutdown may say so.
    let _ = engine.shutdown(Duration::ZERO);
    for h in hangs {
        h.release();
    }
    wait_for("the dead life to let go of its directory", || {
        Ok(weak.upgrade().is_none())
    })
}

/// Everything the engine submitted so far is on the disk, so the batch
/// held next is the next submission's.
fn settled(engine: &Engine) -> R {
    Ok(engine.inner().ledger.commit(&[])?)
}

/// The tokens of `run`'s slots in the file.
fn slot_tokens(dir: &TempDir, run: RunId) -> Res<Vec<u64>> {
    Ok(slot_file(dir)?
        .slots
        .iter()
        .flatten()
        .filter(|(r, _)| r.run == run)
        .map(|(r, _)| r.token)
        .collect())
}

/// A batch that starts a task: the hold stops there and not before.
fn starts(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::TaskStarted { .. })
}

/// A step whose handler ends the process before its `TaskStarted` is
/// written: the hold lets the emit's record through and stops at the
/// step's start. The slot shows the attempt ran, and the open gives it a
/// suspicion.
#[test]
fn test_a_death_before_the_steps_start_is_written_gives_a_suspicion() -> R {
    let dir = TempDir::new("unseen-start");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    settled(&engine)?;
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, starts);
    let k = engine.emit("go", &[1])?.runs[0];
    assert_eq!(started(&rx)?, (1, k));
    hold.wait_held();
    let tokens = slot_tokens(&dir, k)?;
    engine.inner().die();
    drop(held);
    gone(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(k, 0);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(tokens.len(), 1, "the slot did not name the step");
    assert_eq!(n, 1, "the death before the start was written left no trace");
    Ok(())
}

/// The same for a run's second step, dispatched once the first step's
/// result is on the disk: the first step is done, the second has a
/// suspicion.
#[test]
fn test_a_death_before_a_later_steps_start_is_written_gives_a_suspicion() -> R {
    let dir = TempDir::new("unseen-later");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    engine.handler("a", move |_| {
        let _ = go_rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv_timeout(LONG);
        Ok(())
    })?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a"))
            .step(Step::new("h")),
    )?;
    let k = engine.emit("go", &[1])?.runs[0];
    wait_for("the first step to run", || {
        Ok(detail(&engine, k)?.steps[0].state == crate::StepStatus::Running)
    })?;
    settled(&engine)?;
    // Past the first step's start: the next start held is the second's.
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, starts);
    go_tx.send(())?;
    assert_eq!(started(&rx)?, (1, k));
    hold.wait_held();
    engine.inner().die();
    drop(held);
    gone(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let first = detail(&engine, k)?.steps[0].state;
    let n = (
        engine.inner().suspicions(k, 0),
        engine.inner().suspicions(k, 1),
    );
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(first, crate::StepStatus::Done);
    assert_eq!(n, (0, 1), "the second step's death left no trace");
    Ok(())
}

/// A compaction restates no `TaskStarted`: a step running when the
/// snapshot was taken is replayed as not running. Its slot still shows it
/// ran, and the open gives it a suspicion.
#[test]
fn test_a_running_step_restated_by_a_snapshot_gets_its_suspicion() -> R {
    let dir = TempDir::new("unseen-snapshot");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let k = engine.emit("go", &[1])?.runs[0];
    assert_eq!(started(&rx)?, (1, k));
    engine.inner().compact()?;
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(k, 0);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(
        n, 1,
        "the running step restated by the snapshot left no trace"
    );
    Ok(())
}

/// A step judged frozen and left running is dispatched again at once,
/// before its fence is written. The fence and the new attempt's start
/// never reach the disk. Two slots name the step, under two tokens; the
/// open gives it one suspicion, not two.
#[test]
fn test_a_fence_that_never_lands_gives_one_suspicion() -> R {
    let dir = TempDir::new("unseen-fence");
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
    settled(&engine)?;
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill(crate::ledger::hold::Point::BeforeWrite);
    rx.recv_timeout(LONG)?;
    hold.wait_held();
    let tokens = slot_tokens(&dir, r)?;
    engine.inner().die();
    drop(held);
    gone(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(r, 0);
    let v = verdicts(&engine, r)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(tokens.len(), 2, "both attempts are in a slot: {tokens:?}");
    assert!(v.is_empty(), "the fence reached the disk: {v:?}");
    assert_eq!(n, 1);
    Ok(())
}

/// An emit whose record never reaches the disk starts nothing: no handler
/// runs and no slot names its run, so after the death there is no run and
/// nothing to count.
#[test]
fn test_a_run_whose_start_never_lands_runs_nothing() -> R {
    let dir = TempDir::new("unseen-run");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    settled(&engine)?;
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill(crate::ledger::hold::Point::BeforeWrite);
    let (ran, slots) = std::thread::scope(|s| -> Res<(bool, bool)> {
        let emit = s.spawn(|| engine.emit("go", &[1]));
        hold.wait_held();
        let ran = rx.recv_timeout(300 * MS).is_ok();
        let slots = slot_file(&dir)?.slots.iter().all(Option::is_none);
        engine.inner().die();
        drop(held);
        let emitted = emit.join().map_err(|_| "the emit panicked")?;
        assert!(emitted.is_err(), "the emit was acknowledged: {emitted:?}");
        Ok((ran, slots))
    })?;
    gone(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let live = engine.monitor().snapshot()?.live_runs;
    engine.shutdown(Duration::from_secs(5))?;
    let table = slot_file(&dir)?.table;
    assert!(!ran, "a handler ran before its run's start was written");
    assert!(slots, "a slot named a run whose start was not written");
    assert_eq!(live, 0);
    assert!(table.is_empty(), "{table:?}");
    Ok(())
}

/// A marked suspect whose process dies before its `TaskStarted` is
/// written is counted: its slot shows it ran, marked. With
/// `max_replacements(0)` its run goes to the dead letters, the verdict is
/// an app crash, and the ledger holds no start under that token, before
/// the verdict or after it.
#[test]
fn test_a_marked_death_before_its_start_is_written_is_counted() -> R {
    let dir = TempDir::new("unseen-marked");
    let step = || Step::new("h").max_replacements(0);
    let k = make_suspect(&dir, &step)?;
    // The suspect waits for its handler, registered once the hold is
    // armed: its start is the batch held.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    settled(&engine)?;
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, starts);
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    hold.wait_held();
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    shows(&engine, "p/h holds the alone mark: ")?;
    let in_slot: Vec<(u64, bool)> = slot_file(&dir)?
        .slots
        .iter()
        .flatten()
        .filter(|(r, _)| r.run == k)
        .map(|(r, _)| (r.token, r.alone))
        .collect();
    engine.inner().die();
    drop(held);
    gone(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let v = verdicts(&engine, k)?;
    let d = detail(&engine, k)?;
    let app = {
        let sh = engine.inner().shard(&k);
        sh.run(&k)
            .and_then(|r| r.steps.first())
            .map(|s| s.fence_app.clone())
    };
    engine.shutdown(Duration::from_secs(5))?;
    let [(token, alone)] = in_slot[..] else {
        return Err(format!("the slots of the run: {in_slot:?}").into());
    };
    assert!(alone, "the suspect was not marked in its slot");
    assert_eq!(
        v,
        vec![Verdict::Crashed],
        "the marked death was not counted"
    );
    assert_eq!(d.status, RunStatus::DeadLettered);
    let reason = d.reason.unwrap_or_default();
    assert!(reason.contains("poison task"), "{reason}");
    assert_eq!(app, Some(vec![true]), "the count is not an app crash");
    let mut started_under = 0;
    let _ = reopened(|| {
        crate::ledger::Ledger::open_dir(
            dir.path(),
            crate::ledger::LedgerConfig::default(),
            &mut |e| {
                if let crate::ledger::entry::Entry::TaskStarted { token: t, .. } = e
                    && t.get() == token
                {
                    started_under += 1;
                }
                Ok(())
            },
        )
    })?;
    assert_eq!(started_under, 0, "a start under the counted token");
    Ok(())
}

/// Slots that are not this ledger's last life's give nothing: a slot file
/// kept while the ledger was restored from a backup of an earlier life,
/// and a slot file moved into another directory.
#[test]
fn test_slots_of_another_ledger_or_a_restored_one_give_nothing() -> R {
    fn copy(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
        std::fs::create_dir_all(to)?;
        for e in std::fs::read_dir(from)? {
            let e = e?;
            let target = to.join(e.file_name());
            if e.file_type()?.is_dir() {
                copy(&e.path(), &target)?;
            } else {
                std::fs::copy(e.path(), target)?;
            }
        }
        Ok(())
    }
    let dir = TempDir::new("unseen-restored");
    let backup = TempDir::new("unseen-restored-log");
    std::fs::create_dir_all(backup.path())?;
    // Life 1 dies inside the step; its log is kept as a backup.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    let k = engine.emit("go", &[1])?.runs[0];
    assert_eq!(started(&rx)?, (1, k));
    kill(engine, &[&hang])?;
    copy(&dir.path().join("log"), &backup.path().join("log"))?;
    // Life 2 dies inside it again, under a token of a later epoch.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(Step::new("h")))?;
    assert_eq!(started(&rx)?, (1, k));
    kill(engine, &[&hang])?;
    assert_eq!(slot_tokens(&dir, k)?.len(), 1);
    // The slot file moved into a fresh directory names a run it never had.
    let other = TempDir::new("unseen-moved");
    std::fs::create_dir_all(other.path())?;
    std::fs::copy(dir.path().join(slots::FILE), other.path().join(slots::FILE))?;
    let engine = open(&other, |b| b)?;
    let moved = slot_file(&other)?.table.len();
    engine.shutdown(Duration::from_secs(5))?;
    // The log restored from the backup, the slot file kept.
    std::fs::remove_dir_all(dir.path().join("log"))?;
    copy(&backup.path().join("log"), &dir.path().join("log"))?;
    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(k, 0);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(moved, 0, "a moved slot file kept a suspect");
    assert_eq!(
        n, 1,
        "the restored ledger was charged the later life's death"
    );
    Ok(())
}

/// Sends `name` when handler `name` starts, then does `f`.
fn says(
    engine: &Engine,
    name: &'static str,
    tx: &mpsc::Sender<&'static str>,
    f: impl Fn() -> Result<(), StepError> + Send + Sync + 'static,
) -> R {
    let tx = Mutex::new(tx.clone());
    engine.handler(name, move |_| {
        let _ = tx.lock().unwrap_or_else(PoisonError::into_inner).send(name);
        f()
    })?;
    Ok(())
}

/// Records one run of `p`, whose step is `h`, without starting it.
fn recorded(dir: &TempDir, p: Pipeline) -> Res<RunId> {
    let engine = reopened(|| Engine::builder().dir(dir.path()).inline().build())?;
    engine.handler("h", |_| Ok(()))?;
    engine.pipeline(p)?;
    let k = engine.emit("go", &[1])?.runs[0];
    engine.shutdown(Duration::ZERO)?;
    Ok(k)
}

/// Lives of a step whose `TaskStarted` never lands, each ended by the step's
/// death, until an open finds its run in the dead letters; a replay then
/// runs it to the end. With `gap`, the open after that many deaths dies
/// once after its epoch is written and before the slot file is rewritten.
/// Returns the deaths and the verdicts.
fn unseen_lives(name: &str, gap: Option<usize>) -> Res<(usize, Vec<Verdict>)> {
    let dir = TempDir::new(name);
    let k = recorded(&dir, pipeline(Step::new("h").max_replacements(0)))?;
    let mut deaths = 0;
    loop {
        let hang = Hang::default();
        if gap == Some(deaths) && deaths > 0 {
            let died = Engine::builder()
                .dir(dir.path())
                .dies_before_slots()
                .build();
            assert!(died.is_err(), "the open went on past its epoch");
        }
        let engine = open(&dir, |b| b)?;
        if detail(&engine, k)?.status == RunStatus::DeadLettered {
            let v = verdicts(&engine, k)?;
            let (tx, rx) = mpsc::channel();
            says(&engine, "h", &tx, || Ok(()))?;
            engine.dead_letters().replay(k)?;
            assert_eq!(rx.recv_timeout(LONG)?, "h");
            wait_for("the replay to finish", || {
                Ok(detail(&engine, k)?.status == RunStatus::Completed)
            })?;
            engine.shutdown(Duration::from_secs(5))?;
            return Ok((deaths, v));
        }
        assert!(
            deaths < 6,
            "never counted: {} suspicions",
            engine.inner().suspicions(k, 0)
        );
        settled(&engine)?;
        let hold = engine.inner().ledger.hold();
        let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, starts);
        // Before the step starts, so its death comes at its start.
        past_quiet(&engine);
        let rx = handlers(&engine, &hang, &hang)?;
        assert_eq!(started(&rx)?, (1, k));
        hold.wait_held();
        engine.inner().die();
        drop(held);
        gone(engine, &[&hang])?;
        deaths += 1;
    }
}

/// A step whose `TaskStarted` never lands, in any life, is dead-lettered
/// after the same three deaths as one whose start lands: two give it its
/// suspicions, the third comes while it holds the mark, and the fourth
/// open finds it in the dead letters.
#[test]
fn test_a_step_whose_start_never_lands_is_dead_lettered_after_three_deaths() -> R {
    assert_eq!(
        unseen_lives("unseen-three", None)?,
        (3, vec![Verdict::Crashed])
    );
    Ok(())
}

/// An open that dies after writing its epoch and before rewriting the
/// slot file leaves the last life's slot two epochs back: the next open
/// does not count a death whose start never landed, as it cannot tell it
/// from a slot kept from an older life. The count is one lower, never
/// higher. After a death that gave a suspicion the step is dead-lettered
/// one life later; after the marked death, two, as a marking life that
/// ends with no count is followed by a free one.
#[test]
fn test_an_open_that_dies_before_the_slot_file_loses_one_death_at_most() -> R {
    for (gap, deaths) in [(1, 4), (2, 4), (3, 5)] {
        let got = unseen_lives(&format!("unseen-gap-{gap}"), Some(gap))?;
        assert_eq!(got, (deaths, vec![Verdict::Crashed]), "after death {gap}");
    }
    Ok(())
}

/// Three lives of a run whose marked step `h` runs beside `q`, which is
/// tried again and again; in the third, the run ends while `h` holds the
/// mark (cancelled, or `q` fails for good), with or without a compaction,
/// and the process dies. `h` can never run again, so the death counts
/// nothing: the run is not dead-lettered, and its compensation runs.
fn ended(compact: bool, fails: bool) -> Res<(RunStatus, Vec<Verdict>)> {
    let dir = TempDir::new(&format!("unseen-end-{compact}-{fails}"));
    let p = || {
        Pipeline::new("p")
            .on("go")
            .compensate_on_cancel(true)
            .step(
                Step::new("pay")
                    .compensate("refund")
                    .retries(Retry::attempts(9).backoff(600_000 * MS, 600_000 * MS)),
            )
            .step(Step::new("h").after(["pay"]).max_replacements(0))
            .step(
                Step::new("q")
                    .after(["pay"])
                    .retries(Retry::attempts(100).backoff(300 * MS, 300 * MS)),
            )
    };
    let mut run = None;
    for life in 0..3 {
        let (hang, gate) = (Hang::default(), Hang::default());
        let engine = open(&dir, |b| b.workers(4))?;
        let (tx, rx) = mpsc::channel();
        says(&engine, "pay", &tx, || Ok(()))?;
        // Its service is down: tried again in ten minutes.
        says(&engine, "refund", &tx, || Err(StepError::retry("down")))?;
        let pay = life == 0;
        let h = hang.clone();
        says(&engine, "h", &tx, move || {
            h.wait();
            Ok(())
        })?;
        // `q` is tried again and again, and fails for good once let go in
        // the third life. It is never a suspect.
        let (g, etx) = (gate.clone(), Mutex::new(tx.clone()));
        engine.handler("q", move |_| {
            if pay || life == 1 {
                return Err(StepError::retry("not yet"));
            }
            g.wait();
            let _ = etx.lock().unwrap_or_else(PoisonError::into_inner).send("q");
            Err(StepError::permanent("no"))
        })?;
        engine.pipeline(p())?;
        let k = match run {
            Some(k) => k,
            None => engine.emit("go", &[])?.runs[0],
        };
        run = Some(k);
        if pay {
            assert_eq!(rx.recv_timeout(LONG)?, "pay");
        }
        if life == 2 {
            past_quiet(&engine);
        }
        let mut got = rx.recv_timeout(LONG)?;
        while got != "h" {
            got = rx.recv_timeout(LONG)?;
        }
        if life == 2 {
            assert!(marks(&dir, k)?.contains(&true));
            if fails {
                gate.release();
                wait_for("the run to compensate", || {
                    Ok(detail(&engine, k)?.status == RunStatus::Compensating)
                })?;
                settled(&engine)?;
            } else {
                engine.cancel(k)?;
            }
            if compact {
                engine.inner().compact()?;
            }
        }
        kill(engine, &[&hang, &gate])?;
    }
    let k = run.ok_or("no run")?;
    let engine = open(&dir, |b| b)?;
    let d = detail(&engine, k)?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok((d.status, d.steps[1].verdicts.clone()))
}

#[test]
fn test_a_death_in_a_cancelled_run_counts_nothing() -> R {
    let plain = ended(false, false)?;
    let compacted = ended(true, false)?;
    assert_eq!(plain, (RunStatus::Compensating, vec![]));
    assert_eq!(compacted, plain);
    Ok(())
}

#[test]
fn test_a_death_in_a_run_a_failure_is_ending_counts_nothing() -> R {
    let got = ended(false, true)?;
    assert_eq!(got, (RunStatus::Compensating, vec![]));
    Ok(())
}

/// Renames `from` to a name whose file was deleted just before. Windows
/// denies that for as long as another program, a virus scanner say, still
/// has the deleted file open, which is some milliseconds; the denial counts
/// once it has lasted 5 s.
fn rename_onto_deleted(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match std::fs::rename(from, to) {
            Err(e)
                if cfg!(windows)
                    && e.kind() == std::io::ErrorKind::PermissionDenied
                    && Instant::now() < until =>
            {
                std::thread::sleep(5 * MS);
            }
            done => return done,
        }
    }
}

/// The slot file outlives a stretch in which a version that keeps none
/// (0.7.1) ran the directory: a rollback and a second upgrade, played by
/// putting the file aside for that life. The step made progress there, and
/// a snapshot forgot its tokens. The old slot is not the last life's, and
/// counts nothing.
#[test]
fn test_a_slot_older_than_the_last_life_counts_nothing() -> R {
    let dir = TempDir::new("unseen-between");
    let step = || Step::new("h").max_replacements(0);
    let k = make_suspect(&dir, &step)?;
    // The marked life, which dies outside the handler's fault.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    past_quiet(&engine);
    assert_eq!(started(&rx)?, (1, k));
    assert_eq!(marks(&dir, k)?, vec![true]);
    kill(engine, &[&hang])?;
    // A life without the slot file: the step checkpoints, and a snapshot
    // is taken.
    let (file, aside) = (dir.path().join(slots::FILE), dir.path().join("aside"));
    std::fs::rename(&file, &aside)?;
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let (tx, rx) = mpsc::channel();
    let (h, tx) = (hang.clone(), Mutex::new(tx));
    engine.handler("h", move |ctx| {
        let done = ctx.checkpoint(b"half");
        let _ = tx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(done.is_ok());
        h.wait();
        Ok(())
    })?;
    engine.pipeline(pipeline(step()))?;
    assert!(rx.recv_timeout(LONG)?);
    engine.inner().compact()?;
    kill(engine, &[&hang])?;
    std::fs::remove_file(&file)?;
    rename_onto_deleted(&aside, &file)?;
    let engine = open(&dir, |b| b)?;
    let d = detail(&engine, k)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(d.status, RunStatus::Running);
    assert_eq!(d.steps[0].verdicts, vec![]);
    Ok(())
}

/// A marked at-most-once suspect whose process dies while its effect
/// record is flushed, after its condition and before its handler, is not
/// counted: only the time in the condition and the handler is watched. Its
/// slot is empty in that wait, and the death gives it no `crashed` verdict
/// and no suspicion. Its handler never ran.
#[test]
fn test_a_death_while_the_effect_record_is_flushed_is_not_counted() -> R {
    let dir = TempDir::new("alone-effect-flush");
    let step = || {
        Step::new("h")
            .effect(crate::Effect::AtMostOnce)
            .when(crate::Condition::named("c"))
    };
    // Two lives die inside its condition, before any effect record: it is
    // a suspect, and may run again.
    let mut k = None;
    for _ in 0..2 {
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
        engine.pipeline(pipeline(step()))?;
        let r = match k {
            Some(r) => r,
            None => engine.emit("go", &[1])?.runs[0],
        };
        k = Some(r);
        wait_for("the condition", || Ok(inside.load(Ordering::Acquire) == 1))?;
        kill(engine, &[&hang])?;
    }
    let k = k.ok_or("no run")?;

    // A marking life: the suspect gets the mark, its condition passes,
    // and the ledger holds its effect record before the write.
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    engine.condition("c", |_| true)?;
    let rx = handlers(&engine, &hang, &hang)?;
    engine.pipeline(pipeline(step()))?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    shows(&engine, "p/h has waited ")?;
    // Everything this life wrote so far is on the disk, so the write held
    // next is the effect record's.
    engine.inner().ledger.commit(&[])?;
    let ledger_hold = engine.inner().ledger.hold();
    let armed = ledger_hold.armed(crate::ledger::hold::Point::BeforeWrite);
    past_quiet(&engine);
    ledger_hold.wait_held();
    let effect_waits = || {
        Ok(engine
            .inner()
            .shard(&k)
            .run(&k)
            .and_then(|r| r.steps.first())
            .is_some_and(crate::core::StepRun::effect_started))
    };
    wait_for("the effect record", effect_waits)?;
    let held = engine.inner().alone.hold.held().0;
    let in_slot = marks(&dir, k)?;
    let ran = rx.try_recv().is_ok();
    // The process dies in the wait: nothing more reaches the slot file.
    // The committer then goes on, so the dead life can close; its handler
    // blocks until the life is gone, as a dead process's never returns.
    let weak = Arc::downgrade(engine.inner());
    engine.inner().die();
    drop(armed);
    engine.shutdown(Duration::ZERO)?;
    hang.release();
    wait_for("the dead life to let go of its directory", || {
        Ok(weak.upgrade().is_none())
    })?;

    let engine = open(&dir, |b| b)?;
    engine.condition("c", |_| true)?;
    engine.handler("h", |_| Ok(()))?;
    let v = verdicts(&engine, k)?;
    let n = engine.inner().suspicions(k, 0);
    engine.shutdown(Duration::from_secs(5))?;
    assert!(
        v.is_empty(),
        "a death before the handler was counted: {v:?}"
    );
    assert_eq!(n, 2, "the death gave a suspicion");
    assert_ne!(held, 0, "the suspect lost its mark in the wait");
    assert!(
        in_slot.is_empty(),
        "its slot was set in the wait: {in_slot:?}"
    );
    assert!(!ran, "its handler ran before its effect record was durable");
    Ok(())
}

/// A marked at-most-once suspect whose process dies after its handler did
/// its effect and before its result is recorded is counted: a `crashed`
/// verdict, as for any step that ends the process while it holds the
/// mark. Its effect record was on the disk before its handler started, so
/// it never runs again: its run goes to the dead letters, and the effect
/// was done once.
#[test]
fn test_a_death_after_an_at_most_once_effect_is_counted_and_never_repeats_it() -> R {
    let dir = TempDir::new("alone-effect-done");
    let step = || {
        Step::new("h")
            .effect(crate::Effect::AtMostOnce)
            .when(crate::Condition::named("c"))
    };
    let effects = Arc::new(AtomicU32::new(0));
    // The handler does its effect, then waits on `after` before it returns.
    let on = |engine: &Engine, after: &Hang| -> R {
        let (effects, after) = (Arc::clone(&effects), after.clone());
        engine.handler("h", move |_| {
            effects.fetch_add(1, Ordering::AcqRel);
            after.wait();
            Ok(())
        })?;
        Ok(())
    };
    // Two lives die inside its condition, before any effect record: it is
    // a suspect, and may run again.
    let mut k = None;
    for _ in 0..2 {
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
        on(&engine, &hang)?;
        engine.pipeline(pipeline(step()))?;
        let r = match k {
            Some(r) => r,
            None => engine.emit("go", &[1])?.runs[0],
        };
        k = Some(r);
        wait_for("the condition", || Ok(inside.load(Ordering::Acquire) == 1))?;
        kill(engine, &[&hang])?;
    }
    let k = k.ok_or("no run")?;
    assert_eq!(effects.load(Ordering::Acquire), 0);

    // A marking life: the suspect gets the mark, its effect record reaches
    // the disk, its handler does the effect, and the process dies before
    // the result is written.
    let after = Hang::default();
    let engine = open(&dir, |b| b)?;
    engine.condition("c", |_| true)?;
    on(&engine, &after)?;
    engine.pipeline(pipeline(step()))?;
    assert_eq!(engine.inner().suspicions(k, 0), 2);
    past_quiet(&engine);
    wait_for("the effect", || Ok(effects.load(Ordering::Acquire) == 1))?;
    let marked = engine.inner().alone.hold.held().0;
    // The process dies: nothing more reaches the slot file, and the result
    // the handler then returns never reaches the ledger.
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, |e| {
        matches!(e, crate::ledger::entry::Entry::StepCompleted { .. })
    });
    engine.inner().die();
    after.release();
    hold.wait_held();
    drop(held);
    gone(engine, &[])?;
    assert_eq!(effects.load(Ordering::Acquire), 1);
    assert_ne!(marked, 0, "the suspect did not hold the mark");

    let engine = open(&dir, |b| b)?;
    engine.condition("c", |_| true)?;
    on(&engine, &Hang::default())?;
    engine.pipeline(pipeline(step()))?;
    wait_for("the run to be dead-lettered", || {
        Ok(detail(&engine, k)?.status == RunStatus::DeadLettered)
    })?;
    let v = verdicts(&engine, k)?;
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(v, vec![Verdict::Crashed], "the death was not counted");
    assert_eq!(
        effects.load(Ordering::Acquire),
        1,
        "the effect ran again after the death"
    );
    Ok(())
}

/// A step runs, a snapshot is taken, the step writes a checkpoint, and the
/// process dies. The snapshot restates no start, and the checkpoint carries
/// the attempt's token: the death gives a suspicion all the same.
#[test]
fn test_a_checkpoint_after_a_snapshot_does_not_hide_the_death() -> R {
    let dir = TempDir::new("snapshot-checkpoint");
    let hang = Hang::default();
    let engine = open(&dir, |b| b)?;
    let (tx, rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    {
        let (tx, go_rx, hang) = (Mutex::new(tx), Mutex::new(go_rx), hang.clone());
        engine.handler("h", move |ctx| {
            let say = |n: u8| {
                let _ = tx.lock().unwrap_or_else(PoisonError::into_inner).send(n);
            };
            say(1);
            let _ = go_rx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(LONG);
            ctx.checkpoint(b"x")?;
            say(2);
            hang.wait();
            Ok(())
        })?;
    }
    engine.pipeline(pipeline(Step::new("h")))?;
    let k = engine.emit("go", b"")?.runs[0];
    assert_eq!(rx.recv_timeout(LONG)?, 1);
    settled(&engine)?;
    engine.inner().compact()?;
    go_tx.send(())?;
    assert_eq!(rx.recv_timeout(LONG)?, 2);
    kill(engine, &[&hang])?;

    let engine = open(&dir, |b| b)?;
    let n = engine.inner().suspicions(k, 0);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(n, 1, "the death after the checkpoint left no trace");
    Ok(())
}
