//! A step that waits in the queue, or is about to start, when its run goes
//! to the dead-letter queue: it is recorded as not run, or as skipped, in
//! one hold of the shard lock with the look that finds the run dead. A
//! replay of the run then finds the step settled, wherever it comes, and is
//! never ended by a step that did not run, nor waits for one nobody has.

use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicU32, Ordering::SeqCst},
    mpsc,
};

use super::{
    link::{execute, tests::Recorder},
    *,
};
use crate::{
    Condition,
    ledger::tests::{TempDir, reopened},
    pipeline::{Pipeline, Step},
};

type R = Result<(), Box<dyn std::error::Error>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const NOT_RUN: &str = "not run: the run went to the dead-letter queue while this step waited";

/// What the step `h` is, beside `b`, which ends the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Plain,
    AtMostOnce,
    /// Its condition is false.
    Skipped,
}

/// An inline engine, the queue its only worker: `z`, then `b` and `h`
/// beside each other. `b` fails at its first call and succeeds after.
struct Two {
    engine: Engine,
    run: RunId,
    /// How often `h` ran, and the compensation of `z`.
    ran: Arc<AtomicU32>,
    undone: Arc<AtomicU32>,
}

fn define(engine: &Engine, kind: Kind, unknown: bool, broken: bool) -> Res<[Arc<AtomicU32>; 2]> {
    let ran = Arc::new(AtomicU32::new(0));
    let undone = Arc::new(AtomicU32::new(0));
    let (r, u) = (Arc::clone(&ran), Arc::clone(&undone));
    engine.handler("z", |_| Ok(()))?;
    engine.handler("undo", move |_| {
        u.fetch_add(1, SeqCst);
        Ok(())
    })?;
    engine.handler("h", move |_| {
        r.fetch_add(1, SeqCst);
        Ok(())
    })?;
    let first = Mutex::new(broken);
    engine.handler("b", move |_| {
        if !std::mem::take(&mut *first.lock().unwrap_or_else(PoisonError::into_inner)) {
            Ok(())
        } else if unknown {
            Err(StepError::unknown("no answer"))
        } else {
            Err(StepError::permanent("broken"))
        }
    })?;
    let h = Step::new("h").after(["z"]).max_replacements(0);
    let mut z = Step::new("z");
    let mut b = Step::new("b").after(["z"]);
    if unknown {
        z = z.compensate("undo");
        b = b.effect(Effect::AtMostOnce);
    }
    engine.pipeline(
        Pipeline::new("two")
            .on("two")
            .step(z)
            .step(b)
            .step(match kind {
                Kind::Plain => h,
                Kind::AtMostOnce => h.effect(Effect::AtMostOnce),
                Kind::Skipped => h.when(Condition::header("tier").exists()),
            }),
    )?;
    Ok([ran, undone])
}

impl Two {
    fn new(engine: Engine, kind: Kind, unknown: bool) -> Res<Self> {
        let [ran, undone] = define(&engine, kind, unknown, true)?;
        let run = engine.emit("two", b"")?.runs[0];
        Ok(Self {
            engine,
            run,
            ran,
            undone,
        })
    }

    fn inline(kind: Kind) -> Res<Self> {
        Self::new(Engine::builder().inline().build()?, kind, false)
    }

    /// The next task of the queue, which must be of step `name`.
    fn next(&self, name: &str) -> Res<Task> {
        let task = self.engine.inner().queue.try_pop().ok_or("no task")?;
        assert_eq!(&*task.spec.steps[usize::from(task.step)].name, name);
        Ok(task)
    }

    /// Runs `z`; the tasks of `b` and `h`.
    fn both(&self) -> Res<(Task, Task)> {
        self.engine.inner().run_inline(&self.next("z")?);
        Ok((self.next("b")?, self.next("h")?))
    }

    fn die(&self, b: &Task) {
        self.engine.inner().run_inline(b);
        assert!(matches!(self.status(), Ok(RunStatus::DeadLettered)));
    }

    fn replay(&self) {
        let r = self.engine.dead_letters().replay(self.run);
        assert!(r.is_ok(), "{r:?}");
    }

    fn detail(&self) -> Res<RunDetail> {
        detail(&self.engine, self.run)
    }

    fn status(&self) -> Res<RunStatus> {
        Ok(self.detail()?.status)
    }

    /// The failures of `h`, as recorded. It has no verdict, ever.
    fn failures(&self) -> Res<Vec<String>> {
        let d = self.detail()?;
        let h = d.steps.iter().find(|s| s.name == "h").ok_or("no step h")?;
        assert_eq!(h.verdicts, []);
        Ok(h.failures.iter().map(|f| f.reason.clone()).collect())
    }

    /// Runs what is left; the run must complete, with `h` run `times`.
    fn completes(&self, times: u32) -> R {
        self.engine.run_until_idle()?;
        let d = self.detail()?;
        assert_eq!(d.status, RunStatus::Completed, "{d:?}");
        assert_eq!(self.ran.load(SeqCst), times);
        assert_eq!(self.undone.load(SeqCst), 0);
        Ok(())
    }
}

fn detail(engine: &Engine, run: RunId) -> Res<RunDetail> {
    engine
        .monitor()
        .run(run)?
        .ok_or_else(|| format!("run {run} not found").into())
}

/// A worker's slot that holds `task`.
fn slot(two: &Two, task: &Task) -> WorkerSlot {
    let slot = WorkerSlot::new(0);
    slot.take_bare(task.token.get(), two.engine.inner().mono(), 0);
    slot
}

/// The run dies while `h` is queued. The replay comes as early as it can
/// after the look that found it dead: were the failure a request of its
/// own, before that one.
fn queued(two: &Two) -> R {
    let (tx, events) = mpsc::channel();
    let _watch = two.engine.monitor().watch(tx);
    let (b, h) = two.both()?;
    two.die(&b);
    let slot = slot(two, &h);
    let replayed = AtomicU32::new(0);
    let rec = Recorder::new(two.engine.inner());
    rec.before("fail", || {
        replayed.fetch_add(1, SeqCst);
        two.replay();
    });
    execute(&rec, &h, &slot);
    assert_eq!(rec.said(), ["hold"]);
    drop(rec);
    if replayed.load(SeqCst) == 0 {
        // Recorded with the look, once: counted and told once too.
        assert_eq!(two.failures()?, [NOT_RUN]);
        assert_eq!(slot.failed.load(SeqCst), 1);
        two.replay();
    }
    two.completes(1)?;
    assert_eq!(two.failures()?, [NOT_RUN]);
    let told = events
        .try_iter()
        .filter(|e| matches!(e, MonitorEvent::StepFailed { step, .. } if step == "h"))
        .count();
    assert_eq!(told, 1);
    Ok(())
}

#[test]
fn test_a_replay_is_not_ended_by_a_step_that_was_queued_when_the_run_died() -> R {
    queued(&Two::inline(Kind::Plain)?)?;
    queued(&Two::inline(Kind::AtMostOnce)?)
}

/// The same in a run with a completed step to compensate, which only an
/// outcome nobody knows sends to the dead letters: the replay does not
/// start the compensation either.
#[test]
fn test_a_replay_is_not_compensated_for_a_step_that_was_queued_when_the_run_died() -> R {
    queued(&Two::new(
        Engine::builder().inline().build()?,
        Kind::Plain,
        true,
    )?)
}

/// The replay just before the look: the step still holds its token, in a
/// live run again, and runs. Nothing is recorded as not run.
#[test]
fn test_a_replay_just_before_the_look_lets_the_queued_step_run() -> R {
    for (kind, at) in [
        (Kind::Plain, "hold"),
        (Kind::AtMostOnce, "hold"),
        (Kind::AtMostOnce, "effect_started"),
        (Kind::Skipped, "skip"),
    ] {
        let two = Two::inline(kind)?;
        let (b, h) = two.both()?;
        let rec = Recorder::new(two.engine.inner());
        rec.before(at, || {
            two.die(&b);
            two.replay();
        });
        execute(&rec, &h, &slot(&two, &h));
        drop(rec);
        assert_eq!(two.failures()?, [""; 0], "{kind:?} at {at}");
        two.completes(u32::from(kind != Kind::Skipped))?;
    }
    Ok(())
}

/// The run dies once `h`, an at-most-once step, was told it may go on, and
/// before its effect is marked: the handler does not run, and that is
/// recorded, so a replay runs the step at once. Left started with nobody
/// running it, the step would keep the replayed run waiting until the
/// monitor took it for lost, and an inline engine has no monitor.
#[test]
fn test_a_run_that_dies_before_the_effect_is_marked_records_the_step_as_not_run() -> R {
    let two = Two::inline(Kind::AtMostOnce)?;
    let (b, h) = two.both()?;
    let rec = Recorder::new(two.engine.inner());
    rec.before("effect_started", || two.die(&b));
    execute(&rec, &h, &slot(&two, &h));
    assert_eq!(rec.said(), ["hold", "effect_started"]);
    drop(rec);
    assert_eq!(two.ran.load(SeqCst), 0);
    assert_eq!(two.failures()?, [NOT_RUN]);
    // The effect never started, so nothing is unsettled.
    assert_eq!(
        two.engine.dead_letters().list()?[0].kind,
        DeadLetterKind::StepFailed
    );
    two.replay();
    two.completes(1)
}

/// The run dies while the condition of `h` is looked at, and it is false:
/// the skip is recorded, as a completion is, and a replay goes on past it.
#[test]
fn test_a_step_skipped_once_its_run_died_is_settled_for_the_replay() -> R {
    let two = Two::inline(Kind::Skipped)?;
    let (b, h) = two.both()?;
    let rec = Recorder::new(two.engine.inner());
    rec.before("skip", || two.die(&b));
    execute(&rec, &h, &slot(&two, &h));
    assert_eq!(rec.said(), ["hold", "skip"]);
    drop(rec);
    assert_eq!(two.status()?, RunStatus::DeadLettered);
    let state = |d: &RunDetail| d.steps.iter().find(|s| s.name == "h").map(|s| s.state);
    assert_eq!(state(&two.detail()?), Some(crate::StepStatus::Skipped));
    two.replay();
    two.completes(0)?;
    assert_eq!(two.failures()?, [""; 0]);
    Ok(())
}

/// Asking again records nothing more, before the replay and after it.
#[test]
fn test_a_task_that_asks_twice_is_recorded_as_not_run_once() -> R {
    let two = Two::inline(Kind::AtMostOnce)?;
    let (b, h) = two.both()?;
    two.die(&b);
    let (inner, slot) = (two.engine.inner(), WorkerSlot::new(0));
    assert_eq!(inner.holds(&h, &slot), Holds::NotRun);
    assert_eq!(inner.holds(&h, &slot), Holds::No);
    assert_eq!(inner.mark_effect(&h, &slot), Holds::No);
    assert_eq!(two.failures()?, [NOT_RUN]);
    two.replay();
    assert_eq!(inner.holds(&h, &slot), Holds::No);
    assert_eq!(inner.mark_effect(&h, &slot), Holds::No);
    assert_eq!(two.failures()?, [NOT_RUN]);
    two.completes(1)
}

/// A ledger that takes no more records: nothing is recorded, and the
/// handler does not run.
#[test]
fn test_a_queued_step_of_a_dead_run_never_runs_when_the_ledger_is_closed() -> R {
    let two = Two::inline(Kind::Plain)?;
    let (b, h) = two.both()?;
    two.die(&b);
    let inner = two.engine.inner();
    inner.ledger.close()?;
    let rec = Recorder::new(inner);
    let slot = slot(&two, &h);
    execute(&rec, &h, &slot);
    assert_eq!(rec.said(), ["hold"]);
    assert_eq!(two.ran.load(SeqCst), 0);
    assert_eq!(slot.failed.load(SeqCst), 0);
    assert_eq!(two.failures()?, [""; 0]);
    Ok(())
}

/// The engine is opened again after the record, compacted or not, and the
/// run is replayed then.
#[test]
fn test_a_step_recorded_as_not_run_is_replayed_after_a_restart() -> R {
    for (kind, at) in [
        (Kind::Plain, "hold"),
        (Kind::AtMostOnce, "hold"),
        (Kind::AtMostOnce, "effect_started"),
        (Kind::Skipped, "skip"),
    ] {
        for compact in [false, true] {
            let what = format!("{kind:?} at {at}, compact {compact}");
            let dir = TempDir::new("dead-run-restart");
            let open = || reopened(|| Engine::builder().inline().dir(dir.path()).build());
            let before = {
                let two = Two::new(open()?, kind, false)?;
                let (b, h) = two.both()?;
                let rec = Recorder::new(two.engine.inner());
                rec.before(at, || two.die(&b));
                execute(&rec, &h, &slot(&two, &h));
                drop(rec);
                if compact {
                    two.engine.inner().compact()?;
                }
                let d = two.detail()?;
                two.engine.shutdown(Duration::from_secs(1))?;
                d
            };
            let engine = open()?;
            let [ran, undone] = define(&engine, kind, false, false)?;
            let two = Two {
                engine,
                run: before.run,
                ran,
                undone,
            };
            let after = two.detail()?;
            assert_eq!(after.status, RunStatus::DeadLettered, "{what}");
            let states = |d: &RunDetail| d.steps.iter().map(|s| s.state).collect::<Vec<_>>();
            assert_eq!(states(&after), states(&before), "{what}");
            two.replay();
            two.completes(u32::from(kind != Kind::Skipped))?;
        }
    }
    Ok(())
}
