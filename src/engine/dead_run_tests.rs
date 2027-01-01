//! A step that waits in the queue, or is about to start, when its run goes
//! to the dead-letter queue: it is recorded as not run, or as skipped, in
//! one hold of the shard lock with the look that finds the run dead. A
//! replay of the run then finds the step settled, wherever it comes, and is
//! never ended by a step that did not run, nor waits for one nobody has.

use crate::locks::Mutex;
use std::sync::{
    Arc, PoisonError,
    atomic::{AtomicU32, Ordering::SeqCst},
    mpsc,
};

use super::{
    link::{execute, tests::Recorder},
    *,
};
use crate::{
    Condition,
    ledger::{
        hold::Point,
        tests::{TempDir, reopened},
    },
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

    /// Waits until the run is dead or cancelled in memory.
    fn not_live(&self) -> R {
        let start = std::time::Instant::now();
        while self
            .engine
            .inner()
            .shard(&self.run)
            .live
            .contains_key(&self.run)
        {
            if start.elapsed() > Duration::from_secs(60) {
                return Err("the run is still live".into());
            }
            std::thread::yield_now();
        }
        Ok(())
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
    // Told on another thread, in order: all of it is there once the run's
    // completion is.
    let mut seen = Vec::new();
    loop {
        let e = events.recv_timeout(Duration::from_secs(60))?;
        let last = matches!(&e, MonitorEvent::RunFinished { status, .. } if *status == RunStatus::Completed);
        seen.push(e);
        if last {
            break;
        }
    }
    let told = seen
        .iter()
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

/// `h`'s condition is false in a run that died: `after_h` waits for it
/// alone, `last` for it and `b`. The skip satisfies both, nothing is
/// dispatched in the dead run, and the run is the same live, after a
/// reopen, and from every compaction. Then it is replayed, or discarded.
#[test]
fn test_a_skip_in_a_dead_run_lets_the_steps_after_it_go_on_in_a_replay() -> R {
    let build = |engine: &Engine, broken: bool| -> Res<Arc<Mutex<Vec<&'static str>>>> {
        let ran = Arc::new(Mutex::new(Vec::new()));
        for name in ["h", "after_h", "last"] {
            let r = Arc::clone(&ran);
            engine.handler(name, move |_| {
                r.lock().unwrap_or_else(PoisonError::into_inner).push(name);
                Ok(())
            })?;
        }
        let first = AtomicU32::new(u32::from(broken));
        engine.handler("b", move |_| match first.swap(0, SeqCst) {
            0 => Ok(()),
            _ => Err(StepError::permanent("broken")),
        })?;
        engine.pipeline(
            Pipeline::new("p")
                .on("p")
                .step(Step::new("b"))
                .step(Step::new("h").when(Condition::header("tier").exists()))
                .step(Step::new("after_h").after(["h"]))
                .step(Step::new("last").after(["h", "b"])),
        )?;
        Ok(ran)
    };
    for (compact, discard) in [(false, false), (true, false), (false, true), (true, true)] {
        let dir = TempDir::new("dead-skip");
        let open = || reopened(|| Engine::builder().inline().dir(dir.path()).build());
        let e = open()?;
        let ran = build(&e, true)?;
        let run = e.emit("p", b"")?.runs[0];
        let inner = e.inner();
        let (b, h) = (
            inner.queue.try_pop().ok_or("no b")?,
            inner.queue.try_pop().ok_or("no h")?,
        );
        let rec = Recorder::new(inner);
        rec.before("skip", || inner.run_inline(&b));
        let slot = WorkerSlot::new(0);
        slot.take_bare(h.token.get(), inner.mono(), 0);
        execute(&rec, &h, &slot);
        assert_eq!(rec.said(), ["hold", "skip"]);
        drop(rec);
        assert!(inner.queue.try_pop().is_none(), "dispatched in a dead run");
        assert_eq!(e.run_until_idle()?, 0);
        let seen = |e: &Engine| -> Res<String> {
            let d = detail(e, run)?;
            Ok(format!(
                "{:?} {:?} letters {}",
                d.status,
                d.steps.iter().map(|s| s.state).collect::<Vec<_>>(),
                e.dead_letters().list()?.len()
            ))
        };
        let live = seen(&e)?;
        assert!(live.starts_with("DeadLettered"), "{live}");
        assert!(live.contains("Skipped"), "{live}");
        // Told again, the task records nothing more.
        assert!(inner.skip(&h).is_none());
        if compact {
            inner.compact()?;
        }
        e.shutdown(Duration::from_secs(1))?;
        let e = open()?;
        let again = build(&e, false)?;
        assert_eq!(seen(&e)?, live);
        if discard {
            e.dead_letters().discard(run)?;
            assert!(e.inner().skip(&h).is_none());
            assert_eq!(e.run_until_idle()?, 0);
        } else {
            e.dead_letters().replay(run)?;
            e.run_until_idle()?;
            assert_eq!(detail(&e, run)?.status, RunStatus::Completed);
            let mut a = again.lock().unwrap_or_else(PoisonError::into_inner).clone();
            a.sort_unstable();
            assert_eq!(a, ["after_h", "last"]);
        }
        assert!(
            ran.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        );
        e.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// The run is cancelled, not dead, at each point where `h` asks: nothing is
/// recorded as not run, the handler does not run, and the run is cancelled.
#[test]
fn test_a_cancel_at_each_point_records_nothing_as_not_run() -> R {
    for (kind, at) in [
        (Kind::Plain, "hold"),
        (Kind::AtMostOnce, "hold"),
        (Kind::AtMostOnce, "effect_started"),
        (Kind::Skipped, "skip"),
    ] {
        for (undo, dead_too) in [(false, false), (true, false), (false, true)] {
            let what = format!("{kind:?} at {at}, undo {undo}, dead first {dead_too}");
            let two = Two::new(Engine::builder().inline().build()?, kind, undo)?;
            let (b, h) = two.both()?;
            let rec = Recorder::new(two.engine.inner());
            rec.before(at, || {
                if dead_too {
                    two.die(&b);
                    two.replay();
                }
                assert!(two.engine.cancel(two.run).is_ok());
            });
            execute(&rec, &h, &slot(&two, &h));
            drop(rec);
            two.engine.run_until_idle()?;
            assert_eq!(two.ran.load(SeqCst), 0, "{what}");
            assert_eq!(two.failures()?, [""; 0], "{what}");
            assert_eq!(two.status()?, RunStatus::Cancelled, "{what}");
            assert_eq!(two.engine.dead_letters().list()?.len(), 0, "{what}");
        }
    }
    Ok(())
}

/// Threads that take steps and a thread that replays each letter as soon as
/// it is there: no replayed run dies of a step that did not run. It is what
/// sees the look and the record under two holds of the lock, by chance: with
/// that put back, some 100 of 20,000 runs came back. The limits are far above
/// what a run takes, so a slow machine does not fail it.
#[test]
fn test_replays_at_once_never_come_back_not_run() -> R {
    let runs: usize = std::env::var("EVENTS_IO_REPLAYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3_000);
    for kind in [Kind::Plain, Kind::AtMostOnce, Kind::Skipped] {
        let engine = Engine::builder()
            .memory()
            .workers(3)
            .health_every(Duration::from_secs(60))
            .build()?;
        engine.handler("h", |_| Ok(()))?;
        let failed = Mutex::new(std::collections::HashSet::new());
        engine.handler("b", move |ctx| {
            let mut failed = failed.lock().unwrap_or_else(PoisonError::into_inner);
            if failed.insert(ctx.run_id()) {
                Err(StepError::permanent("broken"))
            } else {
                Ok(())
            }
        })?;
        engine.handler("z", |_| Ok(()))?;
        let h = Step::new("h").after(["z"]).max_replacements(0);
        engine.pipeline(
            Pipeline::new("p")
                .on("p")
                .step(Step::new("z"))
                .step(Step::new("b").after(["z"]))
                .step(match kind {
                    Kind::Plain => h,
                    Kind::AtMostOnce => h.effect(Effect::AtMostOnce),
                    Kind::Skipped => h.when(Condition::header("tier").exists()),
                }),
        )?;
        let (mut back, mut not_run) = (0, 0);
        for _ in 0..runs {
            let run = engine.emit("p", b"")?.runs[0];
            let start = std::time::Instant::now();
            let mut deaths = 0;
            loop {
                if engine.dead_letters().replay(run).is_ok() {
                    deaths += 1;
                }
                let d = detail(&engine, run)?;
                if d.status == RunStatus::Completed {
                    not_run += d
                        .steps
                        .iter()
                        .map(|s| s.failures.iter().filter(|f| f.reason == NOT_RUN).count())
                        .sum::<usize>();
                    break;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(30),
                    "{kind:?} stands still: {d:?}"
                );
            }
            back += usize::from(deaths > 1);
        }
        assert_eq!(
            back, 0,
            "{kind:?}: {back} of {runs} runs came back, {not_run} steps recorded as not run"
        );
        engine.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// The question that a worker asked, and asked again on a new link, comes a
/// second time once the run is dead, and the first was answered yes: it gets
/// the same answer and nothing is recorded, since the handler may run. Its
/// result is recorded, and a replay finds the step done.
#[test]
fn test_a_copy_of_a_question_answered_yes_gets_the_same_answer_once_the_run_died() -> R {
    for once in [false, true] {
        let two = Two::inline(if once { Kind::AtMostOnce } else { Kind::Plain })?;
        let (b, h) = two.both()?;
        let (inner, slot) = (two.engine.inner(), slot(&two, &h));
        assert_eq!(inner.holds(&h, &slot), Holds::Yes);
        if once {
            assert_eq!(inner.mark_effect(&h, &slot), Holds::Yes);
        }
        two.die(&b);
        assert_eq!(inner.holds(&h, &slot), Holds::Yes);
        if once {
            assert_eq!(inner.mark_effect(&h, &slot), Holds::Yes);
        }
        assert_eq!(two.failures()?, [""; 0]);
        assert_eq!(slot.failed.load(SeqCst), 0);
        assert!(inner.complete(&h, &slot, None, &[], 1).is_some());
        // Settled: a copy later still is told no, before a replay and after.
        assert_eq!(inner.holds(&h, &slot), Holds::No);
        assert_eq!(inner.mark_effect(&h, &slot), Holds::No);
        two.replay();
        assert_eq!(inner.holds(&h, &slot), Holds::No);
        two.completes(0)?;
        assert_eq!(two.failures()?, [""; 0]);
    }
    Ok(())
}

/// Told that it may go on, and the run died before its first question about
/// the effect: that yes is no yes to the effect. It is recorded as not run,
/// once, whatever copies of either question come after.
#[test]
fn test_a_yes_to_hold_is_not_a_yes_to_the_effect() -> R {
    let two = Two::inline(Kind::AtMostOnce)?;
    let (b, h) = two.both()?;
    let (inner, slot) = (two.engine.inner(), slot(&two, &h));
    assert_eq!(inner.holds(&h, &slot), Holds::Yes);
    two.die(&b);
    assert_eq!(inner.holds(&h, &slot), Holds::Yes);
    assert_eq!(inner.mark_effect(&h, &slot), Holds::NotRun);
    assert_eq!(inner.mark_effect(&h, &slot), Holds::No);
    assert_eq!(inner.holds(&h, &slot), Holds::No);
    assert_eq!(two.failures()?, [NOT_RUN]);
    assert_eq!(slot.failed.load(SeqCst), 1);
    two.replay();
    two.completes(1)
}

/// An earlier attempt marked the effect and failed cleanly: its mark is not
/// this attempt's. In a live run the new attempt marks it again, and in one
/// that died before that it is recorded as not run.
#[test]
fn test_the_mark_of_an_earlier_attempt_is_not_this_ones() -> R {
    for dead in [false, true] {
        let two = Two::inline(Kind::AtMostOnce)?;
        let (b, first) = two.both()?;
        let inner = two.engine.inner();
        let one = slot(&two, &first);
        assert_eq!(inner.holds(&first, &one), Holds::Yes);
        assert_eq!(inner.mark_effect(&first, &one), Holds::Yes);
        assert!(
            inner
                .fail(&first, &one, &StepError::retry("busy"))
                .is_some()
        );
        let state = || {
            let sh = inner.shard(&two.run);
            sh.run(&two.run).map(|r| {
                (
                    r.steps[usize::from(first.step)].state,
                    r.steps[usize::from(first.step)].mark,
                )
            })
        };
        let Some((StepState::Retry { at_ms }, _)) = state() else {
            return Err("no retry".into());
        };
        inner.wake(two.run, first.step, at_ms);
        let h = two.next("h")?;
        assert_ne!(h.token, first.token);
        let slot = slot(&two, &h);
        assert_eq!(inner.holds(&h, &slot), Holds::Yes);
        if dead {
            two.die(&b);
            assert_eq!(inner.mark_effect(&h, &slot), Holds::NotRun);
            assert_eq!(two.failures()?, ["busy", NOT_RUN]);
        } else {
            assert_eq!(inner.mark_effect(&h, &slot), Holds::Yes);
            let mark = state().map(|(_, m)| m);
            assert_eq!(mark, Some(core::Mark::Started(h.token)));
        }
    }
    Ok(())
}

/// The mark is recorded and on its way to the disk, or, on a standby
/// ledger, on the disk with the owner not checked yet, and the run dies: a
/// copy of the question is not answered before the mark is durable.
#[test]
fn test_a_copy_of_the_mark_is_answered_once_the_mark_is_durable() -> R {
    for (standby, at) in [
        (false, Point::BeforeWrite),
        (true, Point::BeforeWrite),
        (true, Point::AfterDurable),
    ] {
        let what = format!("standby {standby}, stopped {at:?}");
        let dir = TempDir::new("dead-run-copy");
        let two = Two::new(
            reopened(|| {
                Engine::builder()
                    .inline()
                    .dir(dir.path())
                    .standby(standby)
                    .build()
            })?,
            Kind::AtMostOnce,
            false,
        )?;
        let (b, h) = two.both()?;
        let inner = two.engine.inner();
        inner.ledger.commit(&[])?;
        let hold = inner.ledger.hold();
        let held = hold.armed(at);
        std::thread::scope(|s| -> R {
            // Let go before the scope waits for its threads, if this fails.
            let held = held;
            let ask = |tx: mpsc::Sender<Holds>| {
                let (h, two) = (&h, &two);
                s.spawn(move || {
                    let _ = tx.send(two.engine.inner().mark_effect(h, &slot(two, h)));
                });
            };
            let (tx, answers) = mpsc::channel();
            ask(tx.clone());
            hold.wait_held();
            // On a thread: an inline engine waits for the disk here too.
            let death = s.spawn(|| inner.run_inline(&b));
            two.not_live()?;
            ask(tx);
            let early = answers.recv_timeout(Duration::from_millis(200));
            assert!(early.is_err(), "{what}: {early:?} before it was durable");
            drop(held);
            for _ in 0..2 {
                let a = answers.recv_timeout(Duration::from_secs(60))?;
                assert_eq!(a, Holds::Yes, "{what}");
            }
            death.join().map_err(|_| "the failing step panicked")?;
            Ok(())
        })?;
        assert_eq!(two.failures()?, [""; 0], "{what}");
    }
    Ok(())
}

/// The run is cancelled while a copy of the question waits for the disk,
/// after the first was told yes: the handler may run, so the copy does not
/// settle the step as one that never started. Its result is still taken.
#[test]
fn test_a_cancel_while_a_copy_of_the_mark_waits_does_not_settle_the_step() -> R {
    let dir = TempDir::new("dead-run-cancel");
    let two = Two::new(
        reopened(|| Engine::builder().inline().dir(dir.path()).build())?,
        Kind::AtMostOnce,
        false,
    )?;
    let (_b, h) = two.both()?;
    let inner = two.engine.inner();
    let one = slot(&two, &h);
    assert_eq!(inner.holds(&h, &one), Holds::Yes);
    assert_eq!(inner.mark_effect(&h, &one), Holds::Yes);
    let hold = inner.ledger.hold();
    let held = hold.armed(Point::BeforeWrite);
    std::thread::scope(|s| -> R {
        let held = held;
        // Something for the disk, which the copy then waits for.
        let other = s.spawn(|| two.engine.emit("other", b"").is_ok());
        hold.wait_held();
        let copy = s.spawn(|| inner.mark_effect(&h, &slot(&two, &h)));
        std::thread::sleep(Duration::from_millis(200));
        assert!(!copy.is_finished(), "the copy did not wait");
        let cancel = s.spawn(|| two.engine.cancel(two.run).is_ok());
        two.not_live()?;
        drop(held);
        assert_eq!(copy.join().map_err(|_| "the copy panicked")?, Holds::No);
        assert!(cancel.join().map_err(|_| "the cancel panicked")?);
        assert!(other.join().map_err(|_| "the emit panicked")?);
        Ok(())
    })?;
    // Still in flight, so its success is recorded and has a letter.
    assert!(inner.complete(&h, &one, None, &[], 1).is_some());
    let letters = two.engine.dead_letters().list()?;
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].kind, DeadLetterKind::EffectUnsettled);
    Ok(())
}
