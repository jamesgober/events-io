//! The task monitor under faults: one test per verdict, and checkpoints,
//! sub-tasks, poison tasks, the zombie cap, the watchdog, the watch, the
//! run detail and the history.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use super::*;
use crate::{
    error::CtxError,
    ledger::tests::{TempDir, reopened},
    pipeline::{Retry, Step},
};

type R = Result<(), Box<dyn std::error::Error>>;

const MS: Duration = Duration::from_millis(1);

/// Waits up to 20 seconds for `cond`.
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) -> R {
    let until = Instant::now() + Duration::from_secs(20);
    while !cond() {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(5 * MS);
    }
    Ok(())
}

/// An engine with workers and a fast monitor.
fn fast(workers: usize) -> Builder {
    Engine::builder()
        .workers(workers)
        .health_every(30 * MS)
        .heartbeat_timeout(Duration::from_secs(30))
        .stall_timeout(Duration::from_secs(30))
        .step_timeout(Duration::from_secs(60))
}

fn one_step(engine: &Engine, step: Step) -> Result<(), DefineError> {
    engine
        .pipeline(Pipeline::new("job").on("job.run").step(step))
        .map(|_| ())
}

fn run_of(e: &Emitted) -> Result<RunId, String> {
    e.runs.first().copied().ok_or_else(|| "no run".to_owned())
}

fn status(engine: &Engine, run: RunId) -> Option<RunStatus> {
    engine.monitor().run(run).ok().flatten().map(|r| r.status)
}

fn verdicts(engine: &Engine, run: RunId) -> Vec<Verdict> {
    engine
        .monitor()
        .run(run)
        .ok()
        .flatten()
        .map(|r| r.steps.iter().flat_map(|s| s.verdicts.clone()).collect())
        .unwrap_or_default()
}

/// Blocks until `gate` opens, without heartbeats: a frozen handler.
fn freeze(gate: &AtomicBool) {
    while !gate.load(Ordering::Acquire) {
        std::thread::sleep(2 * MS);
    }
}

#[test]
fn test_checkpoints_and_subtasks_carry_across_attempts() -> R {
    let engine = Engine::builder().inline().build()?;
    let runs_a = Arc::new(AtomicU32::new(0));
    let runs_b = Arc::new(AtomicU32::new(0));
    let resumed = Arc::new(Mutex::new(Vec::new()));
    let (a, b, seen) = (
        Arc::clone(&runs_a),
        Arc::clone(&runs_b),
        Arc::clone(&resumed),
    );
    engine.handler("work", move |ctx| {
        seen.lock()
            .map_err(|_| StepError::permanent("poisoned"))?
            .push(ctx.resume().map(<[u8]>::to_vec));
        let x = ctx.subtask("a", |key| {
            assert_eq!(key.subtask_name(), Some("a"));
            a.fetch_add(1, Ordering::SeqCst);
            Ok(b"A".to_vec())
        })?;
        assert_eq!(x, b"A");
        ctx.checkpoint(b"after-a")?;
        ctx.subtask("b", |_| {
            b.fetch_add(1, Ordering::SeqCst);
            Ok(b"B".to_vec())
        })?;
        // The same name again in one attempt is not run again either.
        assert_eq!(ctx.subtask("a", |_| Ok(b"other".to_vec()))?, b"A");
        ctx.checkpoint(b"after-b")?;
        if ctx.attempt() == 1 {
            return Err(StepError::retry("first attempt fails after both"));
        }
        ctx.set_output(b"done")?;
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work").retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    engine.run_until_idle()?;
    assert_eq!(runs_a.load(Ordering::SeqCst), 1, "sub-task a ran again");
    assert_eq!(runs_b.load(Ordering::SeqCst), 1, "sub-task b ran again");
    let r = resumed.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(r, vec![None, Some(b"after-b".to_vec())]);
    let detail = engine.monitor().run(run)?.ok_or("no detail")?;
    assert_eq!(detail.status, RunStatus::Completed);
    assert_eq!(detail.steps[0].attempts, 2);
    assert_eq!(detail.steps[0].failures.len(), 1);
    // Dropped once the step completed.
    assert_eq!(detail.steps[0].checkpoint, None);
    assert!(detail.steps[0].subtasks.is_empty());
    Ok(())
}

#[test]
fn test_checkpoints_and_subtasks_survive_compaction_and_a_restart() -> R {
    let dir = TempDir::new("mon-restate");
    let run = {
        let engine = reopened(|| Engine::builder().inline().dir(dir.path()).build())?;
        engine.handler("work", |ctx| {
            ctx.subtask("charge", |_| Ok(b"receipt-1".to_vec()))?;
            ctx.checkpoint(b"half")?;
            Err(StepError::retry_after(Duration::from_secs(3600), "wait"))
        })?;
        one_step(&engine, Step::new("work"))?;
        let run = run_of(&engine.emit("job.run", b"")?)?;
        engine.run_until_idle()?;
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(5))?;
        run
    };
    let engine = reopened(|| Engine::builder().inline().dir(dir.path()).build())?;
    let detail = engine.monitor().run(run)?.ok_or("no detail")?;
    assert_eq!(detail.steps[0].checkpoint, Some(1));
    assert_eq!(detail.steps[0].subtasks, vec!["charge".to_owned()]);
    assert!(matches!(detail.steps[0].state, StepStatus::Retrying { .. }));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_frozen_worker_is_fenced_replaced_and_its_step_resumes() -> R {
    let engine = fast(2).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let charged = Arc::new(AtomicU32::new(0));
    let completions = Arc::new(AtomicU32::new(0));
    let late = Arc::new(Mutex::new(None));
    let (g, c, done, l) = (
        Arc::clone(&gate),
        Arc::clone(&charged),
        Arc::clone(&completions),
        Arc::clone(&late),
    );
    engine.handler("work", move |ctx| {
        ctx.subtask("charge", |_| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(b"r".to_vec())
        })?;
        if ctx.resume().is_none() {
            ctx.checkpoint(b"charged")?;
            freeze(&g);
            // Back from the freeze: the monitor took the task away.
            *l.lock().map_err(|_| StepError::permanent("poisoned"))? = Some((
                ctx.is_fenced(),
                ctx.heartbeat().err(),
                ctx.checkpoint(b"x").err(),
            ));
            return Ok(());
        }
        done.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work").heartbeat_timeout(Duration::from_millis(150)),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::Frozen]);
    assert_eq!(charged.load(Ordering::SeqCst), 1, "the sub-task ran again");
    assert_eq!(completions.load(Ordering::SeqCst), 1);
    let snap = engine.monitor().snapshot()?;
    assert_eq!(snap.zombies, 1);
    assert_eq!(snap.stuck().len(), 1);
    assert_eq!(snap.stuck()[0].verdict, Verdict::Frozen);
    assert!(!snap.stuck()[0].dead_lettered);
    assert!(
        snap.retired
            .iter()
            .any(|w| w.verdict == Verdict::Frozen && Some(w.worker) == snap.stuck()[0].worker)
    );
    assert_eq!(
        snap.workers
            .iter()
            .filter(|w| w.state != WorkerState::Abandoned)
            .count(),
        2,
        "a replacement started"
    );
    // The frozen worker wakes up: everything it does is refused.
    gate.store(true, Ordering::Release);
    wait_for("the abandoned worker to end", || {
        engine.monitor().snapshot().is_ok_and(|s| s.zombies == 0)
    })?;
    let l = late.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(
        l,
        Some((true, Some(CtxError::Fenced), Some(CtxError::Fenced)))
    );
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    let report = engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(report.abandoned_workers, 0);
    Ok(())
}

#[test]
fn test_a_stalled_task_is_fenced_and_returns_on_the_fence() -> R {
    let engine = fast(2).build()?;
    let attempts = Arc::new(AtomicU32::new(0));
    let a = Arc::clone(&attempts);
    engine.handler("work", move |ctx| {
        if a.fetch_add(1, Ordering::SeqCst) == 0 {
            ctx.progress(1)?;
            // Heartbeats keep coming; progress does not move.
            loop {
                std::thread::sleep(5 * MS);
                ctx.progress(1)?;
            }
        }
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work").stall_timeout(Duration::from_millis(150)),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::Stalled]);
    // The stalled handler saw the fence and returned: no zombie stays.
    wait_for("the abandoned worker to end", || {
        engine.monitor().snapshot().is_ok_and(|s| s.zombies == 0)
    })?;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_task_past_its_timeout_is_fenced_even_while_it_heartbeats() -> R {
    let engine = fast(2).build()?;
    let attempts = Arc::new(AtomicU32::new(0));
    let a = Arc::clone(&attempts);
    engine.handler("work", move |ctx| {
        if a.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut n = 0;
            loop {
                n += 1;
                std::thread::sleep(5 * MS);
                ctx.progress(n)?;
            }
        }
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work").timeout(Duration::from_millis(200)),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::TimedOut]);
    let detail = engine.monitor().run(run)?.ok_or("no detail")?;
    // A replacement is not an attempt.
    assert_eq!(detail.steps[0].attempts, 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_worker_that_crashes_outside_its_handler_is_replaced() -> R {
    let engine = fast(2).build()?;
    let ran = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&ran);
    engine.handler("work", move |_| {
        r.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    one_step(&engine, Step::new("work"))?;
    engine
        .inner()
        .mon
        .faults
        .crash
        .store(true, Ordering::Release);
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::Crashed]);
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    wait_for("the pool to be whole again", || {
        let Ok(snap) = engine.monitor().snapshot() else {
            return false;
        };
        snap.workers.len() == 2 && snap.retired.iter().any(|w| w.verdict == Verdict::Crashed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_task_no_worker_holds_is_found_lost_and_dispatched_again() -> R {
    let engine = fast(2).build()?;
    let ran = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&ran);
    engine.handler("work", move |_| {
        r.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    one_step(&engine, Step::new("work"))?;
    engine
        .inner()
        .mon
        .faults
        .lose
        .store(true, Ordering::Release);
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::Lost]);
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    let stuck = engine.monitor().snapshot()?.stuck;
    assert_eq!(stuck.len(), 1);
    assert_eq!(stuck[0].worker, None);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_worker_whose_failures_succeed_elsewhere_is_retired_as_misbehaving() -> R {
    let engine = fast(3).build()?;
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    engine.handler("work", |_| {
        // Worker 1 is broken (a poisoned thread-local, say): it fails
        // everything; the others succeed.
        if std::thread::current().name() == Some("events-io-worker-1") {
            return Err(StepError::retry("broken worker"));
        }
        // Slow enough that every worker takes tasks.
        std::thread::sleep(2 * MS);
        Ok(())
    })?;
    // Worker 1 fails in microseconds and is idle again at once. With no
    // backoff it could use up a run's 100 attempts before three successes
    // elsewhere retire it, whenever the other workers' steps run slow: that
    // run would be dead-lettered and never complete. A 50 ms backoff lets it
    // fail each run at most once in that time.
    one_step(
        &engine,
        Step::new("work").retries(Retry::attempts(100).backoff(50 * MS, 50 * MS)),
    )?;
    let mut runs = Vec::new();
    for _ in 0..60 {
        runs.push(run_of(&engine.emit("job.run", b"")?)?);
    }
    wait_for("every run to complete", || {
        runs.iter()
            .all(|r| status(&engine, *r) == Some(RunStatus::Completed))
    })?;
    let snap = engine.monitor().snapshot()?;
    let retired: Vec<&RetiredWorker> = snap
        .retired
        .iter()
        .filter(|w| w.verdict == Verdict::Misbehaving)
        .collect();
    assert_eq!(retired.len(), 1, "{:?}", snap.retired);
    assert_eq!(retired[0].worker, 1);
    assert!(snap.workers.iter().all(|w| w.worker != 1));
    assert_eq!(snap.workers.len(), 3);
    let events: Vec<MonitorEvent> = rx.try_iter().collect();
    assert!(events.contains(&MonitorEvent::WorkerRetired {
        worker: 1,
        verdict: Verdict::Misbehaving
    }));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_poison_task_goes_to_the_dead_letter_queue_with_its_verdicts() -> R {
    let engine = fast(2).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work")
            .heartbeat_timeout(Duration::from_millis(100))
            .max_replacements(1),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to be dead-lettered", || {
        status(&engine, run) == Some(RunStatus::DeadLettered)
    })?;
    assert_eq!(
        verdicts(&engine, run),
        vec![Verdict::Frozen, Verdict::Frozen]
    );
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].step, "work");
    assert!(dead[0].reason.contains("poison task"), "{}", dead[0].reason);
    assert!(
        dead[0].reason.contains("frozen, frozen"),
        "{}",
        dead[0].reason
    );
    let snap = engine.monitor().snapshot()?;
    assert_eq!(snap.stuck().len(), 2);
    assert!(snap.stuck()[1].dead_lettered);
    gate.store(true, Ordering::Release);
    wait_for("the abandoned workers to end", || {
        engine.monitor().snapshot().is_ok_and(|s| s.zombies == 0)
    })?;
    assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
    // A replay starts a new series: its verdicts are kept, its count is not.
    gate.store(true, Ordering::Release);
    engine.dead_letters().replay(run)?;
    wait_for("the replayed run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_worker_that_crashes_after_the_monitor_judged_it_is_judged_crashed() -> R {
    // The monitor judges the worker while it holds its task and still runs;
    // the thread then ends before the same scan drops the workers whose
    // threads ended. The task is fenced as crashed there, not left for the
    // health check to judge lost.
    let engine = fast(2).build()?;
    let ran = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&ran);
    engine.handler("work", move |_| {
        r.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    one_step(&engine, Step::new("work"))?;
    let faults = &engine.inner().mon.faults;
    let (crash_reached_tx, crash_reached) = mpsc::channel();
    let (crash_release, crash_release_rx) = mpsc::channel();
    *lock(&faults.crash_hold) = Some((crash_reached_tx, crash_release_rx));
    let (scan_reached_tx, scan_reached) = mpsc::channel();
    let (scan_release, scan_release_rx) = mpsc::channel();
    *lock(&faults.scan_hold) = Some((scan_reached_tx, scan_release_rx));
    faults.crash.store(true, Ordering::Release);
    let run = run_of(&engine.emit("job.run", b"")?)?;
    // The worker holds its task and waits to crash; the monitor judges it
    // (alive) and waits before dropping ended threads.
    crash_reached.recv_timeout(Duration::from_secs(20))?;
    scan_reached.recv_timeout(Duration::from_secs(20))?;
    let _ = crash_release.send(());
    wait_for("the worker's thread to end", || {
        engine.inner().a_worker_ended()
    })?;
    let _ = scan_release.send(());
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(verdicts(&engine, run), vec![Verdict::Crashed]);
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_snapshot_never_shows_a_dead_letter_without_its_stuck_task() -> R {
    // Holds the monitor inside the fence that dead-letters the run, just
    // after the shard is unlocked: whatever the run's status says by then,
    // the snapshot must say too.
    let engine = fast(1).build()?;
    let (reached_tx, reached) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    *lock(&engine.inner().mon.faults.fence_hold) = Some((reached_tx, release_rx));
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work")
            .heartbeat_timeout(Duration::from_millis(50))
            .max_replacements(0),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    reached.recv_timeout(Duration::from_secs(20))?;
    assert_eq!(status(&engine, run), Some(RunStatus::DeadLettered));
    let snap = engine.monitor().snapshot()?;
    let _ = release.send(());
    assert_eq!(snap.dead_letters, 1);
    assert_eq!(
        snap.stuck().len(),
        1,
        "the dead letter's stuck task is missing"
    );
    assert!(snap.stuck()[0].dead_lettered);
    gate.store(true, Ordering::Release);
    wait_for("the abandoned worker to end", || {
        engine.monitor().snapshot().is_ok_and(|s| s.zombies == 0)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_worker_abandoned_after_its_handler_returned_leaves_with_nothing_queued() -> R {
    // Holds the monitor inside the fence that abandons the worker, just
    // after the shard is unlocked and before the worker is told to leave.
    // The handler returns then, and its worker waits for the next task.
    // Told to leave, it must leave now: no task is coming.
    let engine = fast(1).build()?;
    let (reached_tx, reached) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    *lock(&engine.inner().mon.faults.fence_hold) = Some((reached_tx, release_rx));
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work")
            .heartbeat_timeout(Duration::from_millis(50))
            .max_replacements(0),
    )?;
    let _ = engine.emit("job.run", b"")?;
    reached.recv_timeout(Duration::from_secs(20))?;
    gate.store(true, Ordering::Release);
    wait_for("the worker to wait for its next task", || {
        engine.inner().queue.waiting() == 1
    })?;
    let _ = release.send(());
    wait_for("the abandoned worker to end", || {
        engine.monitor().snapshot().is_ok_and(|s| s.zombies == 0)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_past_the_zombie_cap_a_fenced_step_is_dead_lettered_not_replaced() -> R {
    let engine = fast(3).zombie_cap(1).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work")
            .heartbeat_timeout(Duration::from_millis(100))
            .max_replacements(10),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to be dead-lettered", || {
        status(&engine, run) == Some(RunStatus::DeadLettered)
    })?;
    let dead = engine.dead_letters().list()?;
    assert!(dead[0].reason.contains("zombie cap"), "{}", dead[0].reason);
    assert_eq!(engine.monitor().snapshot()?.zombies, 2);
    gate.store(true, Ordering::Release);
    wait_for("the pool to be whole again", || {
        let Ok(s) = engine.monitor().snapshot() else {
            return false;
        };
        s.zombies == 0
            && s.workers
                .iter()
                .filter(|w| w.state != WorkerState::Abandoned)
                .count()
                == 3
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_the_watchdog_restarts_a_failed_monitor() -> R {
    let engine = fast(2).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("stuck", move |_| {
        freeze(&g);
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("stuck")
            .on("stuck")
            .step(Step::new("stuck").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    engine
        .inner()
        .mon
        .faults
        .monitor
        .store(true, Ordering::Release);
    // The monitor fails at its next wake-up.
    engine.inner().mon.wake.poke();
    wait_for("the monitor to fail", || {
        engine.inner().mon.ended.load(Ordering::Acquire)
    })?;
    // The next task taken restarts it, and the frozen task is found.
    let run = run_of(&engine.emit("stuck", b"")?)?;
    wait_for("the frozen task to be fenced", || {
        !verdicts(&engine, run).is_empty()
    })?;
    assert_eq!(engine.monitor().snapshot()?.monitor_restarts, 1);
    gate.store(true, Ordering::Release);
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The monitor hangs while the only task's handler is silent, and the only
/// other reader of the clock is an operator reading the monitor less often
/// than the gap the judging clock leaves out (D-085). Each read's gap is
/// left out, so on the judging clock alone the monitor never looks overdue:
/// the watchdog must still restart it.
#[test]
fn test_the_watchdog_restarts_a_hung_monitor_read_less_often_than_the_gap() -> R {
    let engine = fast(2).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(&engine, Step::new("work"))?;
    let faults = &engine.inner().mon.faults;
    let (scan_reached_tx, scan_reached) = mpsc::channel();
    let (scan_release, scan_release_rx) = mpsc::channel();
    *lock(&faults.scan_hold) = Some((scan_reached_tx, scan_release_rx));
    let run = run_of(&engine.emit("job.run", b"")?)?;
    scan_reached.recv_timeout(Duration::from_secs(20))?;
    // 30 ms health checks leave out gaps over 1,060 ms.
    let mut restarts = 0;
    for _ in 0..5 {
        std::thread::sleep(Duration::from_millis(1_500));
        restarts = engine.monitor().snapshot()?.monitor_restarts;
        if restarts > 0 {
            break;
        }
    }
    let _ = scan_release.send(());
    gate.store(true, Ordering::Release);
    assert!(restarts >= 1, "the hung monitor was never restarted");
    wait_for("the run to complete", || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A machine that sleeps an hour, wakes, and sleeps again before the monitor
/// has run: the monitor is not hung and is not restarted.
#[test]
fn test_two_sleeps_in_a_row_do_not_restart_the_monitor() -> R {
    let mut restarted = 0u64;
    for _ in 0..40 {
        let engine = Engine::builder().memory().workers(1).build()?;
        engine.on("w.in", |_| {
            std::thread::sleep(Duration::from_millis(60));
            Ok(())
        })?;
        engine.emit("w.in", b"")?;
        std::thread::sleep(Duration::from_millis(15));
        let inner = engine.inner();
        inner.jump(3_600_000);
        inner.watchdog(inner.mono());
        inner.jump(3_600_000);
        inner.watchdog(inner.mono());
        std::thread::sleep(Duration::from_millis(20));
        restarted += engine.monitor().snapshot()?.monitor_restarts;
        engine.shutdown(Duration::from_secs(2))?;
    }
    assert_eq!(restarted, 0);
    Ok(())
}

#[test]
fn test_watch_pushes_events_in_order_and_stops_when_dropped() -> R {
    let engine = Engine::builder().inline().build()?;
    engine.handler("one", |ctx| {
        ctx.set_output(b"x")?;
        Ok(())
    })?;
    engine.handler("two", |ctx| {
        if ctx.attempt() == 1 {
            return Err(StepError::retry("again"));
        }
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("one")).step(
        Step::new("two").retries(Retry::attempts(2).backoff(Duration::ZERO, Duration::ZERO)),
    ))?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    let watch = engine.monitor().watch(move |e: &MonitorEvent| {
        if let Ok(mut s) = s.lock() {
            s.push(e.clone());
        }
    });
    let run = run_of(&engine.emit("go", b"")?)?;
    engine.run_until_idle()?;
    wait_for("the run's events", || {
        seen.lock().is_ok_and(|s| {
            s.iter()
                .any(|e| matches!(e, MonitorEvent::RunFinished { .. }))
        })
    })?;
    let kinds: Vec<&'static str> = seen
        .lock()
        .map_err(|_| "poisoned")?
        .iter()
        .map(|e| match e {
            MonitorEvent::RunStarted { run: r, .. } if *r == run => "run",
            MonitorEvent::StepStarted { .. } => "start",
            MonitorEvent::StepCompleted { .. } => "done",
            MonitorEvent::StepFailed { .. } => "fail",
            MonitorEvent::RunFinished {
                status: RunStatus::Completed,
                ..
            } => "finished",
            _ => "other",
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "run", "start", "done", "start", "fail", "start", "done", "finished"
        ]
    );
    drop(watch);
    let before = seen.lock().map_err(|_| "poisoned")?.len();
    engine.emit("go", b"")?;
    engine.run_until_idle()?;
    std::thread::sleep(50 * MS);
    assert_eq!(seen.lock().map_err(|_| "poisoned")?.len(), before);
    Ok(())
}

#[test]
fn test_snapshot_counts_latency_and_writes_json() -> R {
    let engine = Engine::builder().inline().build()?;
    engine.handler("a", |_| Ok(()))?;
    engine.handler("b", |_| Err(StepError::permanent("no")))?;
    engine.pipeline(Pipeline::new("ok").on("ok").step(Step::new("a")))?;
    engine.pipeline(Pipeline::new("bad").on("bad").step(Step::new("b")))?;
    for _ in 0..10 {
        engine.emit("ok", b"")?;
    }
    engine.emit("bad", b"")?;
    engine.emit("ok", b"")?;
    // One left in flight.
    let snap = engine.monitor().snapshot()?;
    assert_eq!(snap.live_runs, 12);
    engine.run_until_idle()?;
    let snap = engine.monitor().snapshot()?;
    assert_eq!(snap.live_runs, 0);
    assert_eq!(snap.dead_letters, 1);
    let ok = snap
        .pipelines
        .iter()
        .find(|p| p.pipeline == "ok")
        .ok_or("no ok")?;
    assert_eq!(ok.completed_kept, 11);
    let bad = snap
        .pipelines
        .iter()
        .find(|p| p.pipeline == "bad")
        .ok_or("no bad")?;
    assert_eq!(bad.dead, 1);
    let lat = snap
        .latency
        .iter()
        .find(|l| l.pipeline == "ok")
        .ok_or("no latency")?;
    assert_eq!(lat.count, 11);
    assert!(lat.p50_us <= lat.p99_us && lat.p99_us <= lat.max_us);
    assert_eq!(snap.health[0].component, "ledger");
    assert_eq!(snap.health[0].health, Health::Ok);
    let mut json = Vec::new();
    snap.write_json(&mut json)?;
    let json = String::from_utf8(json)?;
    assert!(json.starts_with('{') && json.ends_with('}'));
    assert!(json.contains("\"dead_letters\":1"));
    assert!(json.contains("\"pipeline\":\"bad\""));
    assert!(json.contains("\"health\":[{\"component\":\"ledger\""));
    assert_eq!(json.matches('{').count(), json.matches('}').count());
    assert!(!json.contains(",,") && !json.contains("[,") && !json.contains("{,"));
    Ok(())
}

#[test]
fn test_history_keeps_the_newest_runs_across_compaction_and_restart() -> R {
    let dir = TempDir::new("mon-history");
    let mut runs = Vec::new();
    {
        let engine = reopened(|| {
            Engine::builder()
                .inline()
                .dir(dir.path())
                .history(SHARDS) // one per shard
                .build()
        })?;
        engine.handler("a", |_| Ok(()))?;
        engine.pipeline(Pipeline::new("p").on("go").step(Step::new("a")))?;
        for _ in 0..200 {
            runs.push(run_of(&engine.emit("go", b"payload")?)?);
            engine.run_until_idle()?;
        }
        engine.inner().compact()?;
        engine.shutdown(Duration::from_secs(5))?;
    }
    let engine = reopened(|| {
        Engine::builder()
            .inline()
            .dir(dir.path())
            .history(SHARDS)
            .build()
    })?;
    let kept: Vec<RunId> = runs
        .iter()
        .copied()
        .filter(|r| engine.monitor().run(*r).is_ok_and(|d| d.is_some()))
        .collect();
    assert!(!kept.is_empty() && kept.len() <= SHARDS, "{}", kept.len());
    // The newest run of each shard is kept.
    let last = *runs.last().ok_or("no runs")?;
    let detail = engine
        .monitor()
        .run(last)?
        .ok_or("the newest run is gone")?;
    assert_eq!(detail.status, RunStatus::Completed);
    assert_eq!(detail.topic, "go");
    assert!(detail.steps[0].done_ms.is_some());
    engine.shutdown(Duration::from_secs(5))?;

    // A short retention drops them at the next open.
    let engine = reopened(|| {
        Engine::builder()
            .inline()
            .dir(dir.path())
            .retention(Duration::ZERO)
            .build()
    })?;
    std::thread::sleep(5 * MS);
    engine.inner().compact()?;
    assert!(engine.monitor().run(last)?.is_none());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_subtask_recorded_first_by_another_worker_wins() -> R {
    // A sub-task a fenced worker recorded is kept, and the worker that
    // replaced it gets that output, not its own.
    let engine = Engine::builder().inline().build()?;
    let got = Arc::new(Mutex::new(Vec::new()));
    let g = Arc::clone(&got);
    engine.handler("work", move |ctx| {
        let o = ctx.subtask("pick", |_| Ok(b"mine".to_vec()))?;
        g.lock()
            .map_err(|_| StepError::permanent("poisoned"))?
            .push(o);
        Ok(())
    })?;
    one_step(&engine, Step::new("work"))?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    let inner = engine.inner();
    let task = inner.queue.try_pop().ok_or("no task")?;
    // Recorded after this task was dispatched, so the task does not carry
    // it: the record under the shard lock decides.
    inner
        .subtask_done(&task, "pick", b"theirs".to_vec())
        .map_err(|e| e.to_string())?;
    inner.run_inline(&task);
    assert_eq!(
        *got.lock().map_err(|_| "poisoned")?,
        vec![b"theirs".to_vec()]
    );
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    Ok(())
}

// ------------------------------------------- requests the engine holds

/// What a local handler asks of the core, for the tests of requests the
/// engine holds (D-087). A sub-task lookup reads memory and waits for no
/// sync, so it is not among them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ask {
    Mark,
    Checkpoint,
    SubtaskDone,
}

/// One run of a step with a 100 ms heartbeat window and no replacement
/// allowed, on an engine whose syncs take `sync_ms` once it is ready. The
/// handler makes `ask`, then stays silent for `hang` and returns. How the
/// run ended and its verdicts; fails if the request failed or the task was
/// fenced while it waited, unless the handler hangs.
fn held_locally(
    ask: Ask,
    sync_ms: u64,
    hang: Duration,
) -> Result<(RunStatus, Vec<Verdict>), Box<dyn std::error::Error>> {
    let store = crate::ledger::tests::SharedMem::default();
    let engine = Engine::builder()
        .ledger_store(store.clone())
        .workers(1)
        .health_every(20 * MS)
        .build()?;
    let heard = Arc::new(Mutex::new(Vec::<String>::new()));
    let h = Arc::clone(&heard);
    engine.handler("h", move |ctx| {
        let asked: Result<(), String> = match ask {
            Ask::Mark => Ok(()),
            Ask::Checkpoint => ctx.checkpoint(b"c").map_err(|e| e.to_string()),
            Ask::SubtaskDone => ctx
                .subtask("a", |_| Ok(b"a".to_vec()))
                .map(|_| ())
                .map_err(|e| e.reason().to_owned()),
        };
        let mut heard = h.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Err(e) = asked {
            heard.push(e);
        }
        if ctx.is_fenced() {
            heard.push("fenced while it waited".to_owned());
        }
        drop(heard);
        std::thread::sleep(hang);
        Ok(())
    })?;
    let effect = if ask == Ask::Mark {
        crate::Effect::AtMostOnce
    } else {
        crate::Effect::AtLeastOnce
    };
    one_step(
        &engine,
        Step::new("h")
            .effect(effect)
            .heartbeat_timeout(100 * MS)
            .max_replacements(0),
    )?;
    std::thread::sleep(100 * MS);
    store.slow_syncs(sync_ms);
    let run = run_of(&engine.emit("job.run", b"")?)?;
    let ended = wait_for("the run to end", || {
        !matches!(status(&engine, run), Some(RunStatus::Running) | None)
    });
    store.slow_syncs(0);
    let v = verdicts(&engine, run);
    let end = status(&engine, run);
    let heard = heard
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    engine.shutdown(Duration::from_secs(1))?;
    ended.map_err(|e| format!("{ask:?}: {e}; verdicts {v:?}"))?;
    if hang.is_zero() && !heard.is_empty() {
        return Err(format!("{ask:?}: the handler saw {heard:?}; verdicts {v:?}").into());
    }
    Ok((end.ok_or("no run")?, v))
}

/// A request whose answer waits three heartbeat windows for a sync: the
/// time is the engine's, so the task completes with no verdict.
fn held_locally_three_windows(ask: Ask) -> R {
    let (end, v) = held_locally(ask, 300, Duration::ZERO)?;
    assert_eq!(
        (end, v.as_slice()),
        (RunStatus::Completed, &[][..]),
        "{ask:?}"
    );
    Ok(())
}

#[test]
fn test_a_local_mark_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_locally_three_windows(Ask::Mark)
}

#[test]
fn test_a_local_checkpoint_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_locally_three_windows(Ask::Checkpoint)
}

#[test]
fn test_a_local_sub_task_record_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_locally_three_windows(Ask::SubtaskDone)
}

/// A local handler that freezes once its mark is recorded is still judged
/// frozen: the window runs again from the answer.
#[test]
fn test_a_local_handler_frozen_after_its_slow_mark_is_judged_frozen() -> R {
    let (end, v) = held_locally(Ask::Mark, 300, Duration::from_secs(2))?;
    assert_eq!(end, RunStatus::DeadLettered, "{v:?}");
    assert_eq!(v.first(), Some(&Verdict::Frozen), "{v:?}");
    Ok(())
}

// ------------------------------------- nothing runs before its cause is written

/// A durable engine with four workers and a fast monitor.
fn durable(dir: &TempDir) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(reopened(|| fast(4).dir(dir.path()).build())?)
}

/// Sends `name` when handler `name` starts, then waits for `gate`.
fn says(
    engine: &Engine,
    name: &'static str,
    tx: &mpsc::Sender<&'static str>,
    gate: Option<Arc<AtomicBool>>,
    then: Result<(), StepError>,
) -> R {
    let tx = Mutex::new(tx.clone());
    engine.handler(name, move |_| {
        let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send(name);
        if let Some(g) = &gate {
            freeze(g);
        }
        then.clone()
    })?;
    Ok(())
}

/// Whether `name` starts within 3 s.
fn starts(rx: &mpsc::Receiver<&'static str>, name: &str) -> bool {
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        if rx.recv_timeout(50 * MS).is_ok_and(|n| n == name) {
            return true;
        }
    }
    false
}

/// The process dies with the committer held: nothing held or queued
/// reaches the log. Returns the steps the engine dispatched before what
/// they rest on was durable, taken so that dropping it does not fail.
fn die_held(
    engine: Engine,
    held: crate::ledger::hold::ToKill<'_>,
    gates: &[&AtomicBool],
) -> Vec<String> {
    let early = std::mem::take(&mut *lock(&engine.inner().early));
    drop(held);
    let _ = engine.shutdown(Duration::ZERO);
    for g in gates {
        g.store(true, Ordering::Release);
    }
    early
}

fn completes(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::StepCompleted { .. })
}

fn fails(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::StepFailed { .. })
}

/// `a` and `b` run side by side, and `c` follows `a`. `a` returns, and
/// while its result waits for the disk, `b` is fenced for its timeout. The
/// fence sends `b` out again at once (D-044), and nothing else: `c` waits
/// for `a`'s result to be durable. Through 0.7.1 the fence started `c` as
/// well, which then ran on an output that a crash could lose, and `a` ran
/// again.
#[test]
fn test_a_fence_starts_no_other_step_before_its_cause_is_durable() -> R {
    let dir = TempDir::new("fence-sibling");
    let engine = durable(&dir)?;
    let (gate_a, gate_b) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (tx, rx) = mpsc::channel();
    says(&engine, "a", &tx, Some(Arc::clone(&gate_a)), Ok(()))?;
    says(&engine, "b", &tx, Some(Arc::clone(&gate_b)), Ok(()))?;
    says(&engine, "c", &tx, None, Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a"))
            .step(Step::new("b").after([]).timeout(800 * MS))
            .step(Step::new("c").after(["a"])),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    let mut two = [
        rx.recv_timeout(10 * Duration::from_secs(1))?,
        rx.recv_timeout(10 * Duration::from_secs(1))?,
    ];
    two.sort_unstable();
    assert_eq!(two, ["a", "b"]);
    engine.inner().settle()?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, completes);
    gate_a.store(true, Ordering::Release);
    hold.wait_held();
    // `b` is fenced while `a`'s result is held.
    wait_for("b's fence", || {
        verdicts(&engine, k) == vec![Verdict::TimedOut]
    })?;
    let c = starts(&rx, "c");
    let early = die_held(engine, held, &[&gate_b]);
    drop(inner);

    let engine = durable(&dir)?;
    let a = engine.monitor().run(k)?.ok_or("no run")?.steps[0].state;
    engine.shutdown(Duration::from_secs(5))?;
    assert_ne!(a, StepStatus::Done, "a's result reached the disk after all");
    assert!(!c, "c ran on a result that was never recorded: {early:#?}");
    assert!(early.is_empty(), "{early:#?}");
    Ok(())
}

/// `pay` is done, `q` fails for good, and `r`, still running, is fenced
/// for its timeout while the failure waits for the disk. The compensation
/// of `pay` waits for the failure to be durable. Through 0.7.1 the fence
/// started it at once: after a crash the ledger knew nothing of the
/// failure, `q` ran again and succeeded, and the run completed with its
/// payment refunded.
#[test]
fn test_a_fence_starts_no_compensation_before_its_failure_is_durable() -> R {
    let dir = TempDir::new("fence-undo");
    let p = || {
        Pipeline::new("p")
            .on("go")
            .step(Step::new("pay").compensate("refund"))
            .step(Step::new("q").after(["pay"]))
            .step(Step::new("r").after(["pay"]).timeout(800 * MS))
    };
    let engine = durable(&dir)?;
    let (gate_q, gate_r) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (tx, rx) = mpsc::channel();
    says(&engine, "pay", &tx, None, Ok(()))?;
    says(
        &engine,
        "q",
        &tx,
        Some(Arc::clone(&gate_q)),
        Err(StepError::permanent("no")),
    )?;
    says(&engine, "r", &tx, Some(Arc::clone(&gate_r)), Ok(()))?;
    says(&engine, "refund", &tx, None, Ok(()))?;
    engine.pipeline(p())?;
    let k = run_of(&engine.emit("go", b"")?)?;
    assert_eq!(rx.recv_timeout(10 * Duration::from_secs(1))?, "pay");
    let mut two = [
        rx.recv_timeout(10 * Duration::from_secs(1))?,
        rx.recv_timeout(10 * Duration::from_secs(1))?,
    ];
    two.sort_unstable();
    assert_eq!(two, ["q", "r"]);
    engine.inner().settle()?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, fails);
    gate_q.store(true, Ordering::Release);
    hold.wait_held();
    wait_for("r's fence", || {
        verdicts(&engine, k) == vec![Verdict::TimedOut]
    })?;
    let refunded = starts(&rx, "refund");
    let early = die_held(engine, held, &[&gate_r]);
    drop(inner);

    // After the death the failure is not in the ledger: the run goes on.
    let engine = durable(&dir)?;
    let (tx, _rx) = mpsc::channel();
    for n in ["pay", "q", "r", "refund"] {
        says(&engine, n, &tx, None, Ok(()))?;
    }
    engine.pipeline(p())?;
    wait_for("the run to end", || {
        status(&engine, k) != Some(RunStatus::Running)
    })?;
    let end = status(&engine, k);
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(end, Some(RunStatus::Completed));
    assert!(
        !refunded,
        "the run completed after its payment was refunded: {early:#?}"
    );
    assert!(early.is_empty(), "{early:#?}");
    Ok(())
}

fn replays(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::DeadLetterReplayed { .. })
}

/// A step waits for its handler (it is parked), and its run goes to the
/// dead letters for another step's failure. A replay is recorded, and the
/// handler is registered while the replay waits for the disk: the parked
/// step waits for the replay to be durable, as the replay's own dispatch
/// does.
#[test]
fn test_a_handler_registered_during_a_replay_waits_for_the_replay() -> R {
    let dir = TempDir::new("parked-replay");
    // Life 1: both steps run, and the process ends.
    let engine = durable(&dir)?;
    let gate = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    says(&engine, "a", &tx, Some(Arc::clone(&gate)), Ok(()))?;
    says(&engine, "h", &tx, Some(Arc::clone(&gate)), Ok(()))?;
    says(&engine, "z", &tx, None, Ok(()))?;
    // A DAG: `a` and `h` start together, and `z` follows `a`.
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a"))
            .step(Step::new("h"))
            .step(Step::new("z").after(["a"])),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    for _ in 0..2 {
        rx.recv_timeout(10 * Duration::from_secs(1))?;
    }
    engine.inner().settle()?;
    let _ = engine.shutdown(Duration::ZERO);
    gate.store(true, Ordering::Release);
    // Life 2: `a` fails for good, and `h`, with no handler, is parked.
    let engine = durable(&dir)?;
    let (tx, rx) = mpsc::channel();
    says(&engine, "a", &tx, None, Err(StepError::permanent("no")))?;
    wait_for("the dead letter", || {
        status(&engine, k) == Some(RunStatus::DeadLettered)
    })?;
    engine.inner().settle()?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, replays);
    let ran = std::thread::scope(|s| -> Result<bool, Box<dyn std::error::Error>> {
        let replay = s.spawn(|| engine.dead_letters().replay(k));
        hold.wait_held();
        // Registering waits for the disk, as the replay does.
        let register = s.spawn(|| says(&engine, "h", &tx, None, Ok(())).map_err(|e| e.to_string()));
        let ran = starts(&rx, "h");
        let early = std::mem::take(&mut *lock(&engine.inner().early));
        drop(held);
        let replayed = replay.join().map_err(|_| "the replay panicked")?;
        assert!(
            replayed.is_err(),
            "the replay was acknowledged: {replayed:?}"
        );
        register.join().map_err(|_| "the registration panicked")??;
        assert!(
            !ran,
            "h ran in a replay that was never recorded: {early:#?}"
        );
        assert!(early.is_empty(), "{early:#?}");
        Ok(ran)
    })?;
    let _ = engine.shutdown(Duration::ZERO);
    drop(inner);
    assert!(!ran);
    Ok(())
}

/// Watchers hear that a run finished once its end is on the disk: a
/// program that exits on `RunFinished` finds the run ended at its next
/// start. The step's own event, and the monitor's status, come first.
#[test]
fn test_run_finished_is_told_once_the_end_is_durable() -> R {
    let dir = TempDir::new("finished-durable");
    let engine = durable(&dir)?;
    engine.handler("h", |_| Ok(()))?;
    one_step(&engine, Step::new("h"))?;
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    engine.inner().settle()?;
    let hold = engine.inner().ledger.hold();
    let held = hold.armed_when(crate::ledger::hold::Point::BeforeWrite, completes);
    let k = run_of(&engine.emit("job.run", b"")?)?;
    hold.wait_held();
    // The step's event comes while its record is held.
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        match rx.recv_timeout(until.saturating_duration_since(Instant::now()))? {
            MonitorEvent::StepCompleted { .. } => break,
            MonitorEvent::RunFinished { .. } => {
                return Err("RunFinished came before the end was durable".into());
            }
            _ => {}
        }
    }
    let early = rx
        .recv_timeout(300 * MS)
        .ok()
        .filter(|e| matches!(e, MonitorEvent::RunFinished { .. }));
    drop(held);
    let mut told = early.is_some();
    while !told {
        told = matches!(
            rx.recv_timeout(10 * Duration::from_secs(1))?,
            MonitorEvent::RunFinished {
                status: RunStatus::Completed,
                ..
            }
        );
    }
    assert_eq!(status(&engine, k), Some(RunStatus::Completed));
    engine.shutdown(Duration::from_secs(5))?;
    assert!(
        early.is_none(),
        "RunFinished came before the end was durable: {early:?}"
    );
    Ok(())
}
