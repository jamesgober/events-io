//! A verdict on a task whose run is not live: dead-lettered, its letter
//! discarded, or cancelled. The attempt ends in the ledger where it is
//! recorded as running, and the worker is taken back in every case.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use super::{
    alone_tests::{Hang, R, Res, wait_for},
    link::{execute, tests::Recorder},
    monitor::WorkerSlot,
    *,
};
use crate::{
    DeadLetterError, WorkerState,
    ledger::tests::{TempDir, reopened},
    pipeline::{Pipeline, Step},
};

/// How long a step may take where a test waits for its verdict. Long enough
/// for its thread to reach the handler, and for the run to end, on a busy
/// machine: a step that runs at most once and is judged before that never
/// gets to its handler.
const TIMEOUT: Duration = Duration::from_secs(2);

/// How the run of the hanging handler stops being live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    /// Another step of it failed for good.
    Dead,
    /// The same, and its letter was discarded.
    Discarded,
    Cancelled,
    /// Cancelled, with a compensation to run.
    Undone,
}

const ALL: [How; 4] = [How::Dead, How::Discarded, How::Cancelled, How::Undone];

/// A handler that counts its calls; the first one holds until let go.
#[derive(Clone, Default)]
struct First {
    hang: Hang,
    calls: Arc<AtomicU32>,
    returned: Arc<AtomicU32>,
}

/// A test that fails lets its handlers go, so the engine can stop.
impl Drop for First {
    fn drop(&mut self) {
        self.hang.release();
    }
}

/// A gate the test holds, open once the test is over.
struct Gate(Hang);

impl std::ops::Deref for Gate {
    type Target = Hang;
    fn deref(&self) -> &Hang {
        &self.0
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.0.release();
    }
}

impl First {
    fn on(engine: &Engine, name: &str, panics: bool) -> Res<Self> {
        let f = Self::default();
        let h = f.clone();
        engine.handler(name, move |_| {
            if h.calls.fetch_add(1, SeqCst) == 0 {
                h.hang.wait();
                h.returned.fetch_add(1, SeqCst);
                assert!(!panics, "the handler fell over");
            }
            Ok(())
        })?;
        Ok(f)
    }

    fn calls(&self) -> u32 {
        self.calls.load(SeqCst)
    }

    fn inside(&self) -> R {
        wait_for("the handler", || Ok(self.calls() >= 1))
    }
}

fn step(once: bool, timeout: Duration) -> Step {
    let s = Step::new("h").after(["z"]).timeout(timeout);
    if once {
        s.effect(Effect::AtMostOnce)
    } else {
        s
    }
}

/// Runs `f` for each of `cases`, all at once: most of the time each waits
/// for a timeout.
fn each<T: Copy + Send>(cases: &[T], f: impl Fn(T) -> R + Sync) -> R {
    let f = &f;
    std::thread::scope(|s| {
        let all: Vec<_> = cases
            .iter()
            .map(|c| {
                let c = *c;
                s.spawn(move || f(c).map_err(|e| e.to_string()))
            })
            .collect();
        for t in all {
            t.join().unwrap_or_else(|e| std::panic::resume_unwind(e))?;
        }
        Ok(())
    })
}

/// The pipelines `p`, whose step `h` hangs beside `b`, which fails its
/// first call once told to, and `q`, of one quick step.
fn define(engine: &Engine, once: bool, panics: bool) -> Res<(First, Gate)> {
    define_with(engine, once, panics, TIMEOUT)
}

fn define_with(engine: &Engine, once: bool, panics: bool, timeout: Duration) -> Res<(First, Gate)> {
    let h = First::on(engine, "h", panics)?;
    let bad = Hang::default();
    let (b, first) = (bad.clone(), AtomicU32::new(0));
    engine.handler("z", |_| Ok(()))?;
    engine.handler("undo", |_| Ok(()))?;
    engine.handler("quick", |_| Ok(()))?;
    engine.handler("b", move |_| {
        b.wait();
        if first.fetch_add(1, SeqCst) == 0 {
            Err(StepError::permanent("broken"))
        } else {
            Ok(())
        }
    })?;
    engine.pipeline(
        Pipeline::new("dead")
            .on("dead")
            .step(Step::new("z"))
            .step(step(once, timeout))
            .step(Step::new("b").after(["z"])),
    )?;
    engine.pipeline(
        Pipeline::new("cancelled")
            .on("cancelled")
            .step(Step::new("z"))
            .step(step(once, timeout)),
    )?;
    engine.pipeline(
        Pipeline::new("undone")
            .on("undone")
            .step(Step::new("z").compensate("undo"))
            .step(step(once, timeout))
            .compensate_on_cancel(true),
    )?;
    engine.pipeline(Pipeline::new("q").on("quick").step(Step::new("quick")))?;
    Ok((h, Gate(bad)))
}

fn memory(workers: usize) -> Builder {
    Engine::builder()
        .memory()
        .workers(workers)
        .health_every(Duration::from_millis(30))
}

/// Starts the run, waits until its handler hangs, and ends its being live.
fn hangs(engine: &Engine, how: How, h: &First, bad: &Hang) -> Res<RunId> {
    let topic = match how {
        How::Dead | How::Discarded => "dead",
        How::Cancelled => "cancelled",
        How::Undone => "undone",
    };
    let run = engine.emit(topic, b"")?.runs[0];
    h.inside()?;
    match how {
        How::Dead | How::Discarded => {
            bad.release();
            wait_for("the death", || {
                Ok(status(engine, run)? == Some(RunStatus::DeadLettered))
            })?;
            if how == How::Discarded {
                engine.dead_letters().discard(run)?;
            }
        }
        How::Cancelled | How::Undone => engine.cancel(run)?,
    }
    Ok(run)
}

fn status(engine: &Engine, run: RunId) -> Res<Option<RunStatus>> {
    Ok(engine.monitor().run(run)?.map(|d| d.status))
}

/// How many workers take tasks, and how many are abandoned. The two are
/// counted one after the other: wait for a pair, do not read it once.
fn pool(engine: &Engine) -> Res<(usize, usize)> {
    let s = engine.monitor().snapshot()?;
    let left = s
        .workers
        .iter()
        .filter(|w| w.state == WorkerState::Abandoned)
        .count();
    Ok((s.workers.len() - left, s.zombies))
}

fn quick_runs(engine: &Engine, n: usize) -> R {
    let mut runs = Vec::new();
    for _ in 0..n {
        runs.push(engine.emit("quick", b"")?.runs[0]);
    }
    wait_for("the next runs", || {
        for r in &runs {
            if status(engine, *r)? != Some(RunStatus::Completed) {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

// ------------------------------------------------------------ the worker

/// However its run stopped being live, a handler that hangs past its
/// timeout gives its worker back: the pool is whole at once, the verdict is
/// shown and told, and the thread leaves when the handler returns.
#[test]
fn test_a_handler_that_hangs_outside_a_live_run_gives_its_worker_back() -> R {
    let cases: Vec<_> = ALL.iter().flat_map(|h| [(*h, false), (*h, true)]).collect();
    each(&cases, |(how, once)| {
        let what = format!("{how:?}, at most once {once}");
        let engine = memory(2).build()?;
        let (h, bad) = define(&engine, once, false)?;
        let (tx, told) = std::sync::mpsc::channel();
        let _watch = engine.monitor().watch(tx);
        let run = hangs(&engine, how, &h, &bad)?;
        wait_for(&format!("the worker: {what}"), || {
            Ok(pool(&engine)? == (2, 1))
        })?;
        let s = engine.monitor().snapshot()?;
        let stuck: Vec<_> = s.stuck.iter().filter(|s| s.run == run).collect();
        assert_eq!(stuck.len(), 1, "{what}: {stuck:?}");
        assert_eq!(
            (stuck[0].verdict, &*stuck[0].step),
            (Verdict::TimedOut, "h")
        );
        assert_eq!(stuck[0].dead_lettered, how == How::Dead, "{what}");
        loop {
            let e = told.recv_timeout(Duration::from_secs(20))?;
            if let MonitorEvent::TaskFenced { run: r, step, .. } = e {
                assert_eq!((r, &*step), (run, "h"), "{what}");
                break;
            }
        }
        quick_runs(&engine, 4)?;
        if how == How::Undone {
            wait_for("the end of the compensations", || {
                Ok(status(&engine, run)? == Some(RunStatus::Cancelled))
            })?;
        }
        h.hang.release();
        wait_for("the abandoned thread to leave", || {
            Ok(pool(&engine)? == (2, 0))
        })?;
        assert_eq!(h.calls(), 1, "{what}");
        engine.shutdown(Duration::from_secs(5))?;
        Ok(())
    })
}

/// A cancelled run is not in the dead letters, so the verdict on its step
/// says so, though the step's effect is on record. It is in them once a
/// compensation of it has failed for good, and then the verdict says that.
#[test]
fn test_a_verdict_says_dead_lettered_of_a_cancelled_run_only_if_it_is() -> R {
    for (undo_fails, once) in [(false, true), (true, true), (true, false)] {
        let what = format!("undo fails {undo_fails}, at most once {once}");
        let engine = memory(3).build()?;
        let h = First::on(&engine, "h", false)?;
        engine.handler("z", |_| Ok(()))?;
        engine.handler("undo", move |_| {
            if undo_fails {
                Err(StepError::permanent("broken"))
            } else {
                Ok(())
            }
        })?;
        engine.pipeline(
            Pipeline::new("p")
                .on("go")
                .step(Step::new("z").compensate("undo"))
                .step(step(once, Duration::from_secs(1)))
                .compensate_on_cancel(true),
        )?;
        let run = engine.emit("go", b"")?.runs[0];
        h.inside()?;
        engine.cancel(run)?;
        let end = if undo_fails {
            RunStatus::DeadLettered
        } else {
            RunStatus::Cancelled
        };
        wait_for("the end of the run", || {
            Ok(status(&engine, run)? == Some(end))
        })?;
        assert_eq!(pool(&engine)?, (3, 0), "{what}: the verdict came first");
        wait_for("the verdict", || Ok(pool(&engine)? == (3, 1)))?;
        let s = engine.monitor().snapshot()?;
        let stuck = s.stuck.iter().find(|s| s.run == run).ok_or("no verdict")?;
        assert_eq!(stuck.dead_lettered, undo_fails, "{what}: {stuck:?}");
        h.hang.release();
        engine.shutdown(Duration::from_secs(5))?;
    }
    Ok(())
}

/// The same for a handler that panics once it was taken away: its thread
/// ends, and nothing is recorded.
#[test]
fn test_a_handler_taken_away_outside_a_live_run_may_panic_later() -> R {
    each(&ALL, |how| {
        let engine = memory(2).build()?;
        let (h, bad) = define(&engine, false, true)?;
        let run = hangs(&engine, how, &h, &bad)?;
        wait_for("the worker", || Ok(pool(&engine)? == (2, 1)))?;
        let before = engine.monitor().run(run)?;
        h.hang.release();
        wait_for("the thread to leave", || Ok(pool(&engine)? == (2, 0)))?;
        assert_eq!(engine.monitor().run(run)?, before, "{how:?}");
        quick_runs(&engine, 4)?;
        engine.shutdown(Duration::from_secs(5))?;
        Ok(())
    })
}

/// Past the zombie cap no worker is started for one taken away, and health
/// says so. Once the handlers return the pool is whole again, with no
/// event to wake the engine.
#[test]
fn test_at_the_zombie_cap_no_worker_is_started_until_a_handler_returns() -> R {
    const POOL: usize = 2;
    const CAP: usize = 1;
    // Rare health checks: a pool made whole again only by one is too late.
    let engine = Engine::builder()
        .memory()
        .workers(POOL)
        .zombie_cap(CAP)
        .health_every(Duration::from_secs(3600))
        .build()?;
    let (gate, calls) = (Hang::default(), Arc::new(AtomicU32::new(0)));
    let (g, c) = (gate.clone(), Arc::clone(&calls));
    engine.handler("h", move |_| {
        c.fetch_add(1, SeqCst);
        g.wait();
        Ok(())
    })?;
    engine.handler("quick", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("h").timeout(TIMEOUT)),
    )?;
    engine.pipeline(Pipeline::new("q").on("quick").step(Step::new("quick")))?;
    // Never more threads than the pool and the cap: the last one here takes
    // the last worker.
    for n in 1..=POOL + CAP {
        let run = engine.emit("go", b"")?.runs[0];
        wait_for("the handler", || Ok(calls.load(SeqCst) as usize == n))?;
        engine.cancel(run)?;
        let left = POOL.min(POOL + CAP - n);
        wait_for("the verdict", || Ok(pool(&engine)? == (left, n)))?;
    }
    let s = engine.monitor().snapshot()?;
    assert_eq!(s.workers.len(), POOL + CAP);
    let health = s.health.iter().find(|h| h.component == "workers");
    let health = health.ok_or("no health of the workers")?;
    assert_eq!(health.health, Health::Down, "{health:?}");
    assert!(
        health.detail.contains("0 of 2 workers, 3 abandoned"),
        "{health:?}"
    );
    let waits = engine.emit("quick", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(status(&engine, waits)?, Some(RunStatus::Running));
    assert_eq!(pool(&engine)?, (0, POOL + CAP));
    gate.release();
    wait_for("the pool to be whole again", || {
        Ok(pool(&engine)? == (POOL, 0))
    })?;
    wait_for("the run that waited", || {
        Ok(status(&engine, waits)? == Some(RunStatus::Completed))
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// Two handlers that hang in runs already in the dead letters, one more than
/// the zombie cap allows for: the second worker is not replaced. As soon as
/// one of the two returns the pool is whole again by itself, though the
/// other still hangs.
#[test]
fn test_past_the_zombie_cap_one_return_in_a_dead_run_makes_the_pool_whole() -> R {
    // Rare health checks: a pool made whole again only by one is too late.
    let engine = Engine::builder()
        .memory()
        .workers(2)
        .zombie_cap(1)
        .health_every(Duration::from_secs(3600))
        .build()?;
    let gates = [Gate(Hang::default()), Gate(Hang::default())];
    let inside = Arc::new(AtomicU32::new(0));
    let g = [gates[0].clone(), gates[1].clone()];
    let i = Arc::clone(&inside);
    engine.handler("z", |_| Ok(()))?;
    engine.handler("h", move |_| {
        g[i.fetch_add(1, SeqCst) as usize].wait();
        Ok(())
    })?;
    // Fails its run once the other step's handler is inside.
    let failed = AtomicU32::new(0);
    engine.handler("b", move |_| {
        let n = failed.fetch_add(1, SeqCst);
        while inside.load(SeqCst) <= n {
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(StepError::permanent("broken"))
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("z"))
            .step(step(false, Duration::from_secs(1)))
            .step(Step::new("b").after(["z"])),
    )?;
    for pool_then in [(2, 1), (1, 2)] {
        let run = engine.emit("go", b"")?.runs[0];
        wait_for("the verdict", || Ok(pool(&engine)? == pool_then))?;
        assert_eq!(status(&engine, run)?, Some(RunStatus::DeadLettered));
        let s = engine.monitor().snapshot()?;
        let stuck = s.stuck.iter().find(|s| s.run == run).ok_or("no verdict")?;
        assert!(stuck.dead_lettered, "{stuck:?}");
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(pool(&engine)?, (1, 2), "replaced past the cap");
    gates[1].release();
    wait_for(
        "the pool to be whole again",
        || Ok(pool(&engine)? == (2, 1)),
    )?;
    gates[0].release();
    wait_for("the last thread to leave", || Ok(pool(&engine)? == (2, 0)))?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A shutdown waits for a handler still in its worker's hands, and not for
/// one taken away.
#[test]
fn test_a_shutdown_does_not_wait_for_a_handler_taken_away() -> R {
    each(&ALL, |how| {
        let engine = memory(2).build()?;
        let (h, bad) = define(&engine, false, false)?;
        hangs(&engine, how, &h, &bad)?;
        wait_for("the worker", || Ok(pool(&engine)? == (2, 1)))?;
        let start = std::time::Instant::now();
        let report = engine.shutdown(Duration::from_secs(30))?;
        assert!(start.elapsed() < Duration::from_secs(20), "{how:?}");
        assert_eq!((report.busy_workers, report.abandoned_workers), (0, 1));
        h.hang.release();
        Ok(())
    })
}

/// A task judged silent is taken away only if it still is, looked at again
/// under its shard's lock: here its worker beats between the two looks.
#[test]
fn test_a_heartbeat_after_the_scan_keeps_the_worker_outside_a_live_run_too() -> R {
    for how in ALL {
        for once in [false, true] {
            let engine = memory(2).build()?;
            // Judged by hand, long before its timeout.
            let (h, bad) = define_with(&engine, once, false, Duration::from_secs(600))?;
            let run = hangs(&engine, how, &h, &bad)?;
            let (slot, lease) = engine.inner().slot_of(run, "h").ok_or("no slot")?;
            // As if the scan had judged it a moment ago.
            assert!(slot.heartbeat(lease.token, engine.inner().mono()));
            engine.inner().fence(&lease, Verdict::Frozen, Some(&slot));
            assert!(slot.holds(lease.token), "{how:?}, at most once {once}");
            assert_eq!(pool(&engine)?.1, 0, "{how:?}, at most once {once}");
            h.hang.release();
            engine.shutdown(Duration::from_secs(5))?;
        }
    }
    Ok(())
}

// ------------------------------------------------------------ the step

fn letter(engine: &Engine) -> Res<DeadLetter> {
    let mut l = engine.dead_letters().list()?;
    assert_eq!(l.len(), 1, "{l:?}");
    l.pop().ok_or_else(|| "no letter".into())
}

/// The step `h` as recorded.
fn recorded(engine: &Engine, run: RunId) -> Res<StepDetail> {
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    Ok(d.steps
        .into_iter()
        .find(|s| s.name == "h")
        .ok_or("no step h")?)
}

/// A verdict in a dead run takes the attempt away and changes neither the
/// run's end nor its letter's kind. The late result is refused, and a
/// replay runs the step again.
#[test]
fn test_a_step_taken_away_in_a_dead_run_runs_again_on_a_replay() -> R {
    let engine = memory(3).build()?;
    let (h, bad) = define(&engine, false, false)?;
    let run = hangs(&engine, How::Dead, &h, &bad)?;
    let before = letter(&engine)?;
    wait_for("the verdict", || Ok(pool(&engine)?.1 == 1))?;
    assert_eq!(letter(&engine)?, before);
    let s = recorded(&engine, run)?;
    assert_eq!(s.verdicts, [Verdict::TimedOut]);
    assert_eq!(s.failures, []);
    engine.dead_letters().replay(run)?;
    wait_for("the replayed run", || {
        Ok(status(&engine, run)? == Some(RunStatus::Completed))
    })?;
    assert_eq!(h.calls(), 2);
    h.hang.release();
    wait_for("the first attempt to leave", || Ok(pool(&engine)?.1 == 0))?;
    assert_eq!(status(&engine, run)?, Some(RunStatus::Completed));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The letter of a dead run says at once that an at-most-once step taken
/// away may have run. A replay gives it a letter of its own, which is not
/// replayed while the first attempt is still inside.
#[test]
fn test_the_letter_says_an_at_most_once_step_taken_away_may_have_run() -> R {
    let engine = memory(3).build()?;
    let (h, bad) = define(&engine, true, false)?;
    let run = hangs(&engine, How::Dead, &h, &bad)?;
    assert!(
        letter(&engine)?
            .reason
            .contains("\"h\" runs at most once and is still running"),
        "{:?}",
        letter(&engine)?
    );
    wait_for("the verdict", || Ok(pool(&engine)?.1 == 1))?;
    let l = letter(&engine)?;
    assert_eq!((l.kind, &*l.step), (DeadLetterKind::StepFailed, "b"));
    assert!(
        l.reason
            .contains("\"h\" runs at most once and may have run")
            && !l.reason.contains("still running"),
        "{l:?}"
    );
    engine.dead_letters().replay(run)?;
    wait_for("its own letter", || {
        let l = engine.dead_letters().list()?;
        Ok(l.first()
            .is_some_and(|l| l.kind == DeadLetterKind::EffectUnknown))
    })?;
    assert!(matches!(
        engine.dead_letters().replay(run),
        Err(DeadLetterError::StillRunning { .. })
    ));
    assert_eq!(h.calls(), 1);
    h.hang.release();
    wait_for("the first attempt to leave", || Ok(pool(&engine)?.1 == 0))?;
    engine.dead_letters().replay(run)?;
    wait_for("the replayed run", || {
        Ok(status(&engine, run)? == Some(RunStatus::Completed))
    })?;
    assert_eq!(h.calls(), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// What the engine says of the run: its detail and the letters.
fn picture(engine: &Engine, run: RunId) -> Res<(Option<RunDetail>, Vec<DeadLetter>)> {
    Ok((engine.monitor().run(run)?, engine.dead_letters().list()?))
}

/// After the verdict in a dead run, a compaction, a restart, a standby
/// taking over and any cut of the log all say what the engine said, the
/// late result changes none of it, and a replay there goes on as it would
/// have here.
#[test]
fn test_a_verdict_in_a_dead_run_is_the_same_after_a_compaction_and_a_restart() -> R {
    let cases: Vec<_> = (0..8u8)
        .map(|n| (n & 1 != 0, n & 2 != 0, n & 4 != 0))
        .collect();
    each(&cases, |(once, compact, standby)| {
        let what = format!("at most once {once}, compact {compact}, standby {standby}");
        let dir = TempDir::new("verdict");
        let path = dir.path().to_path_buf();
        let open = move || {
            reopened(|| {
                Engine::builder()
                    .dir(&path)
                    .standby(standby)
                    .workers(3)
                    .health_every(Duration::from_millis(30))
                    .build()
            })
        };
        let engine = open()?;
        let (h, bad) = define(&engine, once, false)?;
        let run = hangs(&engine, How::Dead, &h, &bad)?;
        wait_for("the verdict", || Ok(pool(&engine)?.1 == 1))?;
        let said = picture(&engine, run)?;
        if compact {
            engine.inner().compact()?;
        }
        h.hang.release();
        wait_for("the attempt to leave", || Ok(pool(&engine)?.1 == 0))?;
        assert_eq!(picture(&engine, run)?, said, "{what}");
        engine.inner().settle()?;
        if !standby {
            let records = crate::ledger::records_of_dir(dir.path())?;
            let records = super::compaction_check::opened(records, None)?;
            super::compaction_check::same_compacted(&records, usize::MAX)?;
        }
        // The standby waits for the directory while the first engine
        // still has it, and takes over from it.
        let next = std::thread::spawn({
            let open = open.clone();
            move || open().map_err(|e| e.to_string())
        });
        engine.shutdown(Duration::from_secs(5))?;

        let engine = next.join().map_err(|_| "the next engine")??;
        assert_eq!(picture(&engine, run)?, said, "{what}");
        let (h, bad) = define(&engine, once, false)?;
        h.hang.release();
        engine.dead_letters().replay(run)?;
        if once {
            wait_for("its own letter", || {
                let l = engine.dead_letters().list()?;
                Ok(l.first()
                    .is_some_and(|l| l.kind == DeadLetterKind::EffectUnknown))
            })?;
            assert_eq!(h.calls(), 0, "{what}");
        } else {
            // Before `b` fails, which ends the run again.
            wait_for("the step on the replay", || Ok(h.calls() == 1))?;
        }
        bad.release();
        engine.shutdown(Duration::from_secs(5))?;
        Ok(())
    })
}

// ------------------------------------------------------------ the result

/// A slot of worker 1 that holds `task`, as the monitor sees it.
fn held(engine: &Engine, task: &Task) -> (Arc<WorkerSlot>, monitor::Lease) {
    let inner = engine.inner();
    let slot = Arc::new(WorkerSlot::new(1));
    let lease = inner.lease_of(task);
    slot.take(lease.token, lease.clone(), inner.mono(), 0);
    (slot, lease)
}

/// The handler returned in time, and the record of its result waits past
/// the step's timeout. In a run that is gone the worker keeps its place:
/// it is about to be free. In a dead run, as in a live one, the step still
/// runs until the result is recorded, so the verdict that comes first wins
/// and the result is refused.
#[test]
fn test_a_worker_whose_handler_returned_is_not_taken_back_for_a_run_that_is_gone() -> R {
    for how in ALL {
        let engine = Engine::builder().inline().build()?;
        let (h, bad) = define(&engine, false, false)?;
        h.hang.release();
        bad.release();
        let topic = match how {
            How::Dead | How::Discarded => "dead",
            How::Cancelled => "cancelled",
            How::Undone => "undone",
        };
        let run = engine.emit(topic, b"")?.runs[0];
        let inner = engine.inner();
        let z = inner.queue.try_pop().ok_or("no task z")?;
        inner.run_inline(&z);
        let task = inner.queue.try_pop().ok_or("no task h")?;
        let b = inner.queue.try_pop();
        let (slot, lease) = held(&engine, &task);
        let rec = Recorder::new(inner);
        rec.before("complete", || {
            match how {
                How::Dead | How::Discarded => {
                    if let Some(b) = &b {
                        inner.run_inline(b);
                    }
                    if how == How::Discarded {
                        assert!(engine.dead_letters().discard(run).is_ok());
                    }
                }
                How::Cancelled | How::Undone => assert!(engine.cancel(run).is_ok()),
            }
            let recorded = inner
                .fence(&lease, Verdict::TimedOut, Some(&slot))
                .is_some();
            assert_eq!(recorded, how == How::Dead, "{how:?}");
        });
        execute(&rec, &task, &slot);
        assert!(
            rec.said().contains(&"complete"),
            "{how:?}: {:?}",
            rec.said()
        );
        assert_eq!(h.calls(), 1);
        let taken = how == How::Dead;
        assert_eq!(slot.abandoned.load(SeqCst), taken, "{how:?}");
        assert_eq!(slot.holds(lease.token), !taken, "{how:?}");
        if taken {
            assert_eq!(recorded(&engine, run)?.verdicts, [Verdict::TimedOut]);
        }
        assert_ne!(status(&engine, run)?, Some(RunStatus::Completed));
    }
    Ok(())
}

/// A ledger that takes nothing more refuses the fence of a dead run as it
/// refuses a live run's: the attempt loses its token, no worker is started,
/// and the step stays as it is until the next open.
#[test]
fn test_a_verdict_the_ledger_refuses_is_the_same_in_a_dead_run() -> R {
    for dead in [false, true] {
        let engine = memory(2).build()?;
        let (h, bad) = define_with(&engine, false, false, Duration::from_secs(600))?;
        let run = if dead {
            hangs(&engine, How::Dead, &h, &bad)?
        } else {
            let run = engine.emit("cancelled", b"")?.runs[0];
            h.inside()?;
            run
        };
        let inner = engine.inner();
        let (slot, lease) = inner.slot_of(run, "h").ok_or("no slot")?;
        let before = engine.monitor().run(run)?;
        inner.ledger.close()?;
        assert!(
            inner
                .fence(&lease, Verdict::TimedOut, Some(&slot))
                .is_none()
        );
        assert!(!slot.holds(lease.token), "dead {dead}");
        assert!(!slot.abandoned.load(SeqCst), "dead {dead}");
        assert_eq!(pool(&engine)?, (2, 0), "dead {dead}");
        assert_eq!(engine.monitor().run(run)?, before, "dead {dead}");
        h.hang.release();
        let _ = engine.shutdown(Duration::from_secs(5));
    }
    Ok(())
}

// ------------------------------------------------------------ the race

/// Many runs, each dead with a step in its handler. At one moment the
/// monitor takes the step away, the handler returns, and an operator
/// replays the run or discards its letter. Whatever comes first, a
/// replayed run completes, a discarded one stays gone, and every worker
/// comes back.
#[test]
fn test_a_verdict_races_a_result_a_replay_and_a_discard() -> R {
    const RUNS: u32 = 1_500;
    let engine = memory(3).max_replacements(5).build()?;
    // The run whose first attempt may return, and the one whose `b` fails.
    let (entered, go) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let (en, g) = (Arc::clone(&entered), Arc::clone(&go));
    let n = |p: &[u8]| {
        p.try_into()
            .map(u32::from_le_bytes)
            .map_err(|_| StepError::permanent("no number"))
    };
    // A test that fails lets the handlers go, so the engine can stop.
    struct LetGo(Arc<AtomicU32>);
    impl Drop for LetGo {
        fn drop(&mut self) {
            self.0.store(u32::MAX, SeqCst);
        }
    }
    let _go = LetGo(Arc::clone(&go));
    engine.handler("z", |_| Ok(()))?;
    engine.handler("h", move |ctx| {
        let i = n(ctx.input())?;
        if en.fetch_max(i, SeqCst) < i {
            while g.load(SeqCst) < i {
                std::hint::spin_loop();
            }
        }
        Ok(())
    })?;
    let (en, failed) = (Arc::clone(&entered), AtomicU32::new(0));
    engine.handler("b", move |ctx| {
        let i = n(ctx.input())?;
        while en.load(SeqCst) < i {
            std::thread::yield_now();
        }
        if failed.fetch_max(i, SeqCst) < i {
            Err(StepError::permanent("broken"))
        } else {
            Ok(())
        }
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("z"))
            .step(Step::new("h").after(["z"]))
            .step(Step::new("b").after(["z"])),
    )?;
    let inner = engine.inner();
    let mut taken = 0;
    for i in 1..=RUNS {
        let run = engine.emit("go", &i.to_le_bytes())?.runs[0];
        wait_quick("the death", || {
            Ok(status(&engine, run)? == Some(RunStatus::DeadLettered))
        })?;
        let (slot, lease) = inner.slot_of(run, "h").ok_or("no slot")?;
        let discard = i % 3 == 0;
        std::thread::scope(|s| -> R {
            let judge = s.spawn(|| {
                // The result has further to go.
                for _ in 0..(i * 7 % 3_000) {
                    std::hint::spin_loop();
                }
                inner.fence(&lease, Verdict::TimedOut, Some(&slot));
            });
            let result = s.spawn(|| {
                for _ in 0..(i % 170) {
                    std::hint::spin_loop();
                }
                go.store(i, SeqCst);
            });
            for _ in 0..(i % 230) {
                std::hint::spin_loop();
            }
            if discard {
                engine.dead_letters().discard(run)?;
            } else {
                engine.dead_letters().replay(run)?;
            }
            judge.join().map_err(|_| "the judge")?;
            result.join().map_err(|_| "the result")?;
            Ok(())
        })?;
        taken += u32::from(slot.abandoned.load(SeqCst));
        if discard {
            assert_eq!(status(&engine, run)?, None);
        } else {
            wait_quick("the replayed run", || {
                Ok(status(&engine, run)? == Some(RunStatus::Completed))
            })?;
        }
    }
    wait_for("every worker", || Ok(pool(&engine)? == (3, 0)))?;
    println!("{taken} of {RUNS} taken away");
    assert!(taken > 0 && taken < RUNS, "{taken}");
    assert_eq!(engine.dead_letters().list()?.len(), 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// [`wait_for`] for a wait of microseconds.
fn wait_quick(what: &str, mut cond: impl FnMut() -> Res<bool>) -> R {
    let start = std::time::Instant::now();
    while !cond()? {
        if start.elapsed() > Duration::from_secs(20) {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::yield_now();
    }
    Ok(())
}

/// A dead run replayed while its at-most-once step still hangs, and then
/// cancelled: the verdict comes in the same life, and with it the letter
/// that says the step may have run.
#[test]
fn test_a_run_replayed_and_cancelled_gets_its_letter_in_the_same_life() -> R {
    let engine = memory(3).build()?;
    let (h, bad) = define_with(&engine, true, false, Duration::from_secs(2))?;
    let run = hangs(&engine, How::Dead, &h, &bad)?;
    engine.dead_letters().replay(run)?;
    engine.cancel(run)?;
    assert_eq!(status(&engine, run)?, Some(RunStatus::Cancelled));
    wait_for("the verdict", || Ok(pool(&engine)?.1 == 1))?;
    let l = letter(&engine)?;
    assert_eq!(l.kind, DeadLetterKind::EffectUnsettled, "{l:?}");
    assert!(l.reason.contains("may have run"), "{l:?}");
    h.hang.release();
    wait_for("the thread to leave", || Ok(pool(&engine)? == (3, 0)))?;
    assert_eq!(h.calls(), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The run is cancelled while the worker waits for the effect record, past
/// the step's timeout. Its thread is in no handler: it is about to be free.
#[test]
fn test_a_worker_at_its_effect_record_is_not_taken_back_for_a_run_that_is_gone() -> R {
    let engine = Engine::builder().inline().build()?;
    let (h, _bad) = define(&engine, true, false)?;
    h.hang.release();
    let run = engine.emit("cancelled", b"")?.runs[0];
    let inner = engine.inner();
    let z = inner.queue.try_pop().ok_or("no task z")?;
    inner.run_inline(&z);
    let task = inner.queue.try_pop().ok_or("no task h")?;
    let (slot, lease) = held(&engine, &task);
    let rec = Recorder::new(inner);
    rec.before("effect_started", || {
        assert!(engine.cancel(run).is_ok());
        let _ = inner.fence(&lease, Verdict::TimedOut, Some(&slot));
    });
    execute(&rec, &task, &slot);
    assert!(rec.said().contains(&"effect_started"));
    assert_eq!(h.calls(), 0);
    assert!(!slot.abandoned.load(SeqCst), "a worker about to be free");
    Ok(())
}
