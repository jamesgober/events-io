//! The task monitor under faults: one test per verdict, and checkpoints,
//! sub-tasks, poison tasks, the zombie cap, the watchdog, the watch, the
//! run detail and the history.

use crate::locks::Mutex;
use std::{
    sync::{
        Arc,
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
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const MS: Duration = Duration::from_millis(1);

/// The shard of a run, held until it is dropped by a thread of its own: the
/// test may take other shards meanwhile, in any order.
struct HeldShard(Option<(mpsc::Sender<()>, std::thread::JoinHandle<()>)>);

impl HeldShard {
    fn of(inner: &Arc<Inner>, run: RunId) -> Result<Self, mpsc::RecvError> {
        let (held, is_held) = mpsc::channel();
        let (stop, stopped) = mpsc::channel();
        let inner = Arc::clone(inner);
        let holder = std::thread::spawn(move || {
            let _shard = inner.shard(&run);
            let _ = held.send(());
            let _ = stopped.recv();
        });
        is_held.recv()?;
        Ok(Self(Some((stop, holder))))
    }
}

impl Drop for HeldShard {
    fn drop(&mut self) {
        if let Some((stop, holder)) = self.0.take() {
            drop(stop);
            let _ = holder.join();
        }
    }
}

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
fn test_a_poison_task_that_timed_out_gives_its_timeout() -> R {
    let engine = fast(2).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("work", move |ctx| {
        while !g.load(Ordering::Acquire) {
            let _ = ctx.heartbeat();
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    })?;
    one_step(
        &engine,
        Step::new("work")
            .timeout(Duration::from_millis(150))
            .max_replacements(1),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    wait_for("the run to be dead-lettered", || {
        status(&engine, run) == Some(RunStatus::DeadLettered)
    })?;
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead.len(), 1);
    assert!(
        dead[0]
            .reason
            .contains("(timed out, timed out, with a timeout of 150 ms)"),
        "{}",
        dead[0].reason
    );
    gate.store(true, Ordering::Release);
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

/// A monitor that was held up and the one the watchdog started in its place
/// can fill the pool at the same moment: together they start what is
/// missing, and not a worker more, which would never leave.
#[test]
fn test_two_monitors_that_fill_the_pool_at_once_start_no_worker_too_many() -> R {
    const PAIR: usize = 2;
    let engine = fast(1).memory().build()?;
    let inner = engine.inner();
    let gate = std::sync::Barrier::new(PAIR);
    for n in 2..=60 {
        inner.want_workers(n);
        std::thread::scope(|s| {
            for _ in 0..PAIR {
                s.spawn(|| {
                    gate.wait();
                    inner.top_up();
                });
            }
        });
        assert_eq!(engine.monitor().snapshot()?.workers.len(), n);
    }
    engine.shutdown(Duration::from_secs(20))?;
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

/// The heartbeat window of the held requests, and three of them: wide
/// enough that a thread which starts late on a busy machine is not taken
/// for a silent one.
const WINDOW: Duration = Duration::from_millis(500);
const THREE_WINDOWS_MS: u64 = 1_500;

/// One run of a step with a [`WINDOW`] to beat in and no replacement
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
            .heartbeat_timeout(WINDOW)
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
    let (end, v) = held_locally(ask, THREE_WINDOWS_MS, Duration::ZERO)?;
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
    let (end, v) = held_locally(Ask::Mark, THREE_WINDOWS_MS, 8 * WINDOW)?;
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

fn held_point() -> crate::ledger::hold::Point {
    crate::ledger::hold::Point::BeforeWrite
}

fn subtasked(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::SubtaskDone { .. })
}

fn checkpointed(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::Checkpoint { .. })
}

/// The fenced step itself goes at once, with the sub-task outputs and the
/// checkpoint in memory, which may still be on their way to the disk. The
/// next attempt acts on them, and a crash loses them.
fn progress_then_fence(sub: bool) -> Res<(Vec<u8>, Option<Vec<u8>>)> {
    let dir = TempDir::new(if sub { "fence-sub" } else { "fence-cp" });
    let engine = durable(&dir)?;
    let (tx, rx) = mpsc::channel::<Vec<u8>>();
    let charges = Arc::new(AtomicU32::new(0));
    let handler = |tx: mpsc::Sender<Vec<u8>>, charges: Arc<AtomicU32>| {
        let tx = Mutex::new(tx);
        move |ctx: &mut Ctx<'_>| {
            let got = if sub {
                ctx.subtask("charge", |_| {
                    let n = charges.fetch_add(1, Ordering::SeqCst) + 1;
                    Ok(format!("receipt {n}").into_bytes())
                })?
            } else if let Some(r) = ctx.resume() {
                r.to_vec()
            } else {
                let n = charges.fetch_add(1, Ordering::SeqCst) + 1;
                let v = format!("receipt {n}").into_bytes();
                ctx.checkpoint(&v)?;
                v
            };
            // The effect that uses it.
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send(got);
            Ok(())
        }
    };
    engine.handler("h", handler(tx, Arc::clone(&charges)))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("h").timeout(500 * MS)),
    )?;
    engine.inner().settle()?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let held = hold.armed_to_kill_when(held_point(), if sub { subtasked } else { checkpointed });
    engine.emit("go", b"")?;
    hold.wait_held();
    // The attempt waits for the disk, is judged, and the next one starts.
    let used = rx.recv_timeout(Duration::from_secs(5)).ok();
    let early = die_held(engine, held, &[]);
    assert!(early.is_empty(), "{early:#?}");
    drop(inner);
    let engine = durable(&dir)?;
    let (tx, rx) = mpsc::channel::<Vec<u8>>();
    engine.handler("h", handler(tx, charges))?;
    let after = rx.recv_timeout(Duration::from_secs(10))?;
    engine.shutdown(Duration::from_secs(5))?;
    println!(
        "acted on {:?} before the crash, on {:?} after it",
        used.as_deref().map(String::from_utf8_lossy),
        String::from_utf8_lossy(&after)
    );
    Ok((after, used))
}

#[test]
fn test_a_replacement_uses_no_subtask_output_not_on_the_disk() -> R {
    let (after, used) = progress_then_fence(true)?;
    assert!(used.is_none_or(|u| u == after), "acted on a lost output");
    Ok(())
}

#[test]
fn test_a_replacement_resumes_from_no_checkpoint_not_on_the_disk() -> R {
    let (after, used) = progress_then_fence(false)?;
    assert!(
        used.is_none_or(|u| u == after),
        "acted on a lost checkpoint"
    );
    Ok(())
}

/// A run on another shard than `k`, so that its shard lock stops the
/// acknowledger without stopping `k`.
fn elsewhere(engine: &Engine, topic: &str, k: RunId) -> Result<RunId, Box<dyn std::error::Error>> {
    for _ in 0..64 {
        let r = run_of(&engine.emit(topic, b"")?)?;
        if shard_of(&r) != shard_of(&k) {
            return Ok(r);
        }
    }
    Err("no other shard".into())
}

/// The acknowledger is behind. `a`'s result is durable and its act (start
/// `c`) waits its turn; the run dies of `q`, and an operator replays it.
/// The old act then starts `c` before the replay is on the disk.
#[test]
fn test_an_old_act_starts_no_step_of_a_replay_not_on_the_disk() -> R {
    let dir = TempDir::new("old-act");
    let engine = durable(&dir)?;
    let (ga, gq, gx) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (tx, rx) = mpsc::channel();
    says(&engine, "a", &tx, Some(Arc::clone(&ga)), Ok(()))?;
    says(
        &engine,
        "q",
        &tx,
        Some(Arc::clone(&gq)),
        Err(StepError::permanent("no")),
    )?;
    says(&engine, "c", &tx, None, Ok(()))?;
    says(&engine, "x", &tx, Some(Arc::clone(&gx)), Ok(()))?;
    says(&engine, "y", &tx, None, Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a"))
            .step(Step::new("q").after([]))
            .step(Step::new("c").after(["a"])),
    )?;
    engine.pipeline(
        Pipeline::new("other")
            .on("other")
            .step(Step::new("x"))
            .step(Step::new("y").after(["x"])),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    let o = elsewhere(&engine, "none", k).or_else(|_| {
        // One worker each is enough: the first on another shard is kept.
        let r = run_of(&engine.emit("other", b"").map_err(|e| e.to_string())?)?;
        if shard_of(&r) == shard_of(&k) {
            return Err(Box::<dyn std::error::Error>::from("same shard: run again"));
        }
        Ok(r)
    })?;
    for _ in 0..3 {
        rx.recv_timeout(Duration::from_secs(10))?;
    }
    engine.inner().settle()?;
    // `x` ends, and the acknowledger stops at the other run's shard.
    gx.store(true, Ordering::Release);
    wait_for("x", || {
        engine
            .monitor()
            .run(o)
            .ok()
            .flatten()
            .is_some_and(|d| d.steps[0].state == StepStatus::Done)
    })?;
    // It may have started `y` already; a second hold on the lock is what
    // matters: every act for `o`'s shard waits.
    let inner = Arc::clone(engine.inner());
    let stop = HeldShard::of(&inner, o)?;
    // An act for that shard, ahead of `a`'s.
    inner.acts.push(Act {
        ticket: inner.ledger.submit(&[])?,
        run: o,
        ready: vec![1],
        outbox: false,
        retry: None,
        compact: false,
        finished: None,
    });
    ga.store(true, Ordering::Release);
    let state = |i: usize| inner.shard(&k).run(&k).map(|r| r.steps[i].state);
    wait_for("a's result", || {
        matches!(state(0), Some(StepState::Done { .. }))
    })?;
    gq.store(true, Ordering::Release);
    wait_for("the dead letter", || inner.shard(&k).dead.contains_key(&k))?;
    inner.settle()?;
    let hold = inner.ledger.hold();
    let held = hold.armed_to_kill_when(held_point(), replays);
    let ran = std::thread::scope(|s| {
        let replay = s.spawn(|| engine.dead_letters().replay(k));
        hold.wait_held();
        drop(stop);
        let ran = starts(&rx, "c");
        let early = std::mem::take(&mut *lock(&inner.early));
        println!("c started: {ran}; the branch's check said: {early:?}");
        drop(held);
        let _ = replay.join();
        ran
    });
    drop(inner);
    let _ = engine.shutdown(Duration::ZERO);
    let engine = durable(&dir)?;
    println!("after the crash: {:?}", status(&engine, k));
    drop(engine);
    assert!(!ran, "c ran in a replay that was never recorded");
    Ok(())
}

/// The run dies, is replayed and cancelled while the acknowledger is
/// behind: the watcher hears of the cancel first and of the old death last.
#[test]
fn test_run_finished_events_of_one_run_come_in_order() -> R {
    let dir = TempDir::new("finished-order");
    let engine = durable(&dir)?;
    let (go, first) = (Arc::new(AtomicBool::new(false)), AtomicBool::new(true));
    let g = Arc::clone(&go);
    engine.handler("h", move |_| {
        freeze(&g);
        if first.swap(false, Ordering::SeqCst) {
            return Err(StepError::permanent("no"));
        }
        std::thread::sleep(100 * MS);
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let k = run_of(&engine.emit("go", b"")?)?;
    let inner = Arc::clone(engine.inner());
    // The acknowledger is busy with a run on another shard.
    let o = loop {
        let r = inner.ids.run();
        if shard_of(&r) != shard_of(&k) {
            break r;
        }
    };
    let stop = HeldShard::of(&inner, o)?;
    inner.after(Act {
        ticket: inner.ledger.submit(&[])?,
        run: o,
        ready: vec![0],
        outbox: false,
        retry: None,
        compact: false,
        finished: None,
    });
    go.store(true, Ordering::Release);
    wait_for("the dead letter", || inner.shard(&k).dead.contains_key(&k))?;
    engine.dead_letters().replay(k)?;
    engine.cancel(k)?;
    drop(stop);
    drop(inner);
    let mut ends = Vec::new();
    while ends.len() < 2 {
        if let MonitorEvent::RunFinished { status, .. } =
            rx.recv_timeout(Duration::from_secs(10))?
        {
            ends.push(status);
        }
    }
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(ends, [RunStatus::DeadLettered, RunStatus::Cancelled]);
    Ok(())
}

/// A run ends, and the engine is shut down with time to spare while the end
/// is on its way to the disk: the run is recorded, and its watcher should
/// hear that it finished.
#[test]
fn test_a_shutdown_still_tells_a_run_that_finished() -> R {
    let dir = TempDir::new("finished-shutdown");
    let engine = reopened(|| fast(4).dir(dir.path()).build())?;
    let go = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&go);
    engine.handler("h", move |_| {
        freeze(&g);
        Ok(())
    })?;
    one_step(&engine, Step::new("h"))?;
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let k = run_of(&engine.emit("job.run", b"")?)?;
    engine.inner().settle()?;
    let inner = Arc::clone(engine.inner());
    let held = inner
        .ledger
        .hold()
        .armed(crate::ledger::hold::Point::BeforeWrite);
    go.store(true, Ordering::Release);
    inner.ledger.hold().wait_held();
    wait_for("the end in memory", || {
        status(&engine, k) == Some(RunStatus::Completed)
    })?;
    let t = std::thread::spawn(move || {
        engine
            .shutdown(Duration::from_secs(10))
            .map_err(|e| e.to_string())
    });
    std::thread::sleep(300 * MS);
    drop(held);
    t.join().map_err(|_| "shutdown panicked")??;
    drop(inner);
    let told = rx
        .try_iter()
        .any(|e| matches!(e, MonitorEvent::RunFinished { .. }));
    let engine = reopened(|| fast(4).dir(dir.path()).build())?;
    println!("recorded: {:?}, told: {told}", status(&engine, k));
    drop(engine);
    assert!(told, "the run is recorded as finished and nobody was told");
    Ok(())
}

/// Registering a handler after a restart releases the steps that waited for
/// it. How long that takes, by their number.
#[test]
#[ignore = "a timing to read by eye: run with --ignored --nocapture"]
fn test_registering_after_a_restart_takes_time_in_line_with_the_waiting_runs() -> R {
    let engine = Engine::builder().workers(2).build()?;
    engine.on("nothing", |_| Ok(()))?;
    for n in [12_500usize, 25_000, 50_000, 100_000] {
        let parked: Vec<(RunId, u16)> = (0..n).map(|_| (engine.inner().ids.run(), 0)).collect();
        let t = Instant::now();
        engine.inner().dispatch_parked(parked);
        println!("{n} steps: {:?}", t.elapsed());
    }
    Ok(())
}

/// A run of 100 steps: 24 checkpoint in a loop, and steps 60 and 90 come
/// after one that returns 400 ms after the emit, so both are made ready by
/// the same entry. Each entry of the run stamped the steps past the 64th
/// again, so each time step 90 was dispatched another checkpoint had moved
/// its stamp, and it could wait for as long as the others kept recording:
/// here 0.1 to 3.6 s after step 60, in every run. Both rest on the same
/// record, so they start together, however slow the disk: within 0.2 ms
/// here.
#[test]
fn test_a_step_past_the_first_64_starts_while_others_of_its_run_record() -> R {
    let busy = 24usize;
    for _ in 0..4 {
        let dir = TempDir::new("wide-busy");
        let engine = Engine::builder()
            .dir(dir.path())
            .workers(busy + 5)
            .build()?;
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<(usize, Instant)>();
        let s = Arc::clone(&stop);
        engine.handler("busy", move |ctx| {
            let t = Instant::now();
            let mut n = 0u64;
            while !s.load(Ordering::Acquire) && t.elapsed() < Duration::from_secs(4) {
                n += 1;
                ctx.checkpoint(&n.to_be_bytes())?;
            }
            Ok(())
        })?;
        engine.handler("first", |_| {
            std::thread::sleep(400 * MS);
            Ok(())
        })?;
        engine.handler("quick", |_| Ok(()))?;
        for (name, at) in [("sixty", 60usize), ("ninety", 90)] {
            let (s, tx) = (Arc::clone(&stop), Mutex::new(tx.clone()));
            engine.handler(name, move |_| {
                let now = Instant::now();
                // The others stop once the step past the 64th has started.
                if at == 90 {
                    s.store(true, Ordering::Release);
                }
                let _ = tx
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .send((at, now));
                Ok(())
            })?;
        }
        let mut p = Pipeline::new("p").on("go");
        for i in 0..100usize {
            let n = format!("s{i}");
            p = p.step(if i < 4 || (i > 4 && i <= busy) {
                Step::new(&n)
                    .run("busy")
                    .after([])
                    .timeout(Duration::from_secs(60))
            } else if i == 4 {
                Step::new(&n).run("first").after([])
            } else if i == 60 {
                Step::new(&n).run("sixty").after(["s4"])
            } else if i == 90 {
                Step::new(&n).run("ninety").after(["s4"])
            } else {
                Step::new(&n).run("quick").after([])
            });
        }
        engine.pipeline(p)?;
        engine.emit("go", b"")?;
        let mut at = [None, None];
        for _ in 0..2 {
            let (step, t) = rx.recv_timeout(Duration::from_secs(20))?;
            at[usize::from(step == 90)] = Some(t);
        }
        engine.shutdown(Duration::from_secs(5))?;
        let (Some(sixty), Some(ninety)) = (at[0], at[1]) else {
            return Err("a step did not start".into());
        };
        let late = ninety.saturating_duration_since(sixty);
        assert!(
            late < 50 * MS,
            "step 90 started {late:?} after step 60, both ready from the same record"
        );
    }
    Ok(())
}

// ------------------------------------------- at most once, beside other steps

/// `pay` runs at most once beside `q`, which fails for good: the run is in
/// the dead letters for `q` while `pay` is still in its handler.
fn paid_beside_a_failure(engine: &Engine, pay: Step) -> Result<RunId, Box<dyn std::error::Error>> {
    engine.handler("z", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(pay.effect(crate::Effect::AtMostOnce))
            .step(Step::new("q").after([]))
            .step(Step::new("z").after(["pay", "q"])),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    wait_for("the dead letter", || {
        status(engine, k) == Some(RunStatus::DeadLettered)
    })?;
    Ok(k)
}

/// The process dies with `pay` in its handler, its run already dead-lettered
/// for `q`. A replay asks for `q`: `pay`, which may have paid, never runs
/// again, and the run comes back as `EffectUnknown`.
#[test]
fn test_a_replay_for_another_step_never_repeats_an_effect_lost_in_a_crash() -> R {
    let dir = TempDir::new("amo-sibling-crash");
    let (tx, rx) = mpsc::channel();
    let k = {
        let engine = durable(&dir)?;
        let paying = Arc::new(AtomicBool::new(false));
        engine.handler("z", |_| Ok(()))?;
        says(&engine, "pay", &tx, Some(Arc::clone(&paying)), Ok(()))?;
        {
            let gate = Arc::new(AtomicBool::new(false));
            let g = Arc::clone(&gate);
            engine.handler("q", move |_| {
                freeze(&g);
                Err(StepError::permanent("no"))
            })?;
            engine.pipeline(
                Pipeline::new("p")
                    .on("go")
                    .step(Step::new("pay").effect(crate::Effect::AtMostOnce))
                    .step(Step::new("q").after([]))
                    .step(Step::new("z").after(["pay", "q"])),
            )?;
            let k = run_of(&engine.emit("go", b"")?)?;
            assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "pay");
            gate.store(true, Ordering::Release);
            wait_for("the dead letter", || {
                status(&engine, k) == Some(RunStatus::DeadLettered)
            })?;
            engine.inner().settle()?;
            let inner = Arc::clone(engine.inner());
            let held = inner
                .ledger
                .hold()
                .armed_to_kill(crate::ledger::hold::Point::BeforeWrite);
            let e = die_held(engine, held, &[&paying]);
            assert!(e.is_empty());
            // The dead process's handler never returns to a working ledger.
            drop(inner);
            k
        }
    };
    let engine = durable(&dir)?;
    says(&engine, "pay", &tx, None, Ok(()))?;
    says(&engine, "q", &tx, None, Ok(()))?;
    engine.handler("z", |_| Ok(()))?;
    let was = engine.dead_letters().list()?;
    println!(
        "after a crash: letter {:?} step {} reason {}",
        was[0].kind, was[0].step, was[0].reason
    );
    engine.dead_letters().replay(k)?;
    let again = starts(&rx, "pay");
    let end = status(&engine, k);
    let kind = engine
        .dead_letters()
        .list()?
        .first()
        .map(|d| (d.kind, d.step.clone()));
    println!("after a crash: pay ran again {again}, run {end:?} {kind:?}");
    engine.shutdown(Duration::from_secs(5))?;
    assert!(!again, "the payment ran twice");
    assert_eq!(
        kind,
        Some((DeadLetterKind::EffectUnknown, "pay".to_owned()))
    );
    Ok(())
}

/// The same with no crash: the run is replayed while `pay` is still in its
/// handler, which then times out.
#[test]
fn test_a_replay_beside_a_running_effect_never_repeats_it() -> R {
    let engine = fast(4).build()?;
    let (tx, rx) = mpsc::channel();
    let gate = Arc::new(AtomicBool::new(false));
    says(&engine, "pay", &tx, Some(Arc::clone(&gate)), Ok(()))?;
    let first = AtomicBool::new(true);
    engine.handler("q", move |_| {
        if first.swap(false, Ordering::AcqRel) {
            std::thread::sleep(200 * MS);
            return Err(StepError::permanent("no"));
        }
        Ok(())
    })?;
    let k = paid_beside_a_failure(&engine, Step::new("pay").timeout(1500 * MS))?;
    assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "pay");
    engine.dead_letters().replay(k)?;
    let again = starts(&rx, "pay");
    let kind = engine
        .dead_letters()
        .list()?
        .first()
        .map(|d| (d.kind, d.step.clone()));
    println!(
        "beside a running effect: pay ran again {again}, {:?} {kind:?}",
        status(&engine, k)
    );
    gate.store(true, Ordering::Release);
    engine.shutdown(Duration::from_secs(5))?;
    assert!(!again, "the payment ran twice");
    assert_eq!(
        kind,
        Some((DeadLetterKind::EffectUnknown, "pay".to_owned()))
    );
    Ok(())
}

/// `pay` answers that it does not know its outcome after its run was
/// dead-lettered for `q`: a replay does not run it again.
#[test]
fn test_an_unknown_outcome_in_a_dead_run_is_not_forgotten() -> R {
    let engine = fast(4).build()?;
    let (tx, rx) = mpsc::channel();
    let gate = Arc::new(AtomicBool::new(false));
    says(
        &engine,
        "pay",
        &tx,
        Some(Arc::clone(&gate)),
        Err(StepError::unknown("sent, no answer")),
    )?;
    let first = AtomicBool::new(true);
    engine.handler("q", move |_| {
        if first.swap(false, Ordering::AcqRel) {
            std::thread::sleep(200 * MS);
            return Err(StepError::permanent("no"));
        }
        Ok(())
    })?;
    let k = paid_beside_a_failure(&engine, Step::new("pay"))?;
    assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "pay");
    gate.store(true, Ordering::Release);
    wait_for("pay's answer", || {
        engine
            .monitor()
            .run(k)
            .ok()
            .flatten()
            .is_some_and(|d| d.steps[0].state != StepStatus::Running)
    })?;
    let l = engine.dead_letters().list()?;
    println!(
        "unknown outcome: letter {:?} step {} reason {}",
        l[0].kind, l[0].step, l[0].reason
    );
    engine.dead_letters().replay(k)?;
    let again = starts(&rx, "pay");
    let kind = engine
        .dead_letters()
        .list()?
        .first()
        .map(|d| (d.kind, d.step.clone()));
    println!(
        "unknown outcome: pay ran again {again}, {:?} {kind:?}",
        status(&engine, k)
    );
    engine.shutdown(Duration::from_secs(5))?;
    assert!(!again, "the payment ran twice");
    assert_eq!(kind.map(|k| k.0), Some(DeadLetterKind::EffectUnknown));
    Ok(())
}

/// With `max_replacements(0)`, or at the zombie cap, a started at-most-once
/// step that times out is dead-lettered as `EffectUnknown`, as with any
/// other limit: its effect may have happened.
#[test]
fn test_a_poison_verdict_on_a_started_effect_says_it_may_have_run() -> R {
    for (max, cap) in [(0, 8), (3, 0), (3, 8)] {
        let engine = fast(4).zombie_cap(cap).build()?;
        let (tx, rx) = mpsc::channel();
        let gate = Arc::new(AtomicBool::new(false));
        says(&engine, "pay", &tx, Some(Arc::clone(&gate)), Ok(()))?;
        engine.pipeline(
            Pipeline::new("p").on("go").step(
                Step::new("pay")
                    .effect(crate::Effect::AtMostOnce)
                    .timeout(300 * MS)
                    .max_replacements(max),
            ),
        )?;
        let k = run_of(&engine.emit("go", b"")?)?;
        assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "pay");
        wait_for("the dead letter", || {
            status(&engine, k) == Some(RunStatus::DeadLettered)
        })?;
        let l = engine.dead_letters().list()?;
        println!(
            "poison max {max} cap {cap}: {:?}: {}",
            l[0].kind, l[0].reason
        );
        gate.store(true, Ordering::Release);
        engine.shutdown(Duration::from_secs(5))?;
        assert_eq!(
            l[0].kind,
            DeadLetterKind::EffectUnknown,
            "max {max} cap {cap}: {}",
            l[0].reason
        );
    }
    Ok(())
}

/// The step times out while its effect record waits for the disk: its run
/// is dead-lettered. The record then lands: the handler must not start any
/// more, since an operator may already have settled the letter.
#[test]
fn test_an_at_most_once_step_fenced_in_its_wait_never_starts() -> R {
    let dir = TempDir::new("amo-late-start");
    let engine = durable(&dir)?;
    let (tx, rx) = mpsc::channel();
    says(&engine, "pay", &tx, None, Ok(()))?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let held = hold.armed_when(crate::ledger::hold::Point::BeforeWrite, |e| {
        matches!(e, crate::ledger::entry::Entry::EffectStarted { .. })
    });
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("pay")
                .effect(crate::Effect::AtMostOnce)
                .timeout(300 * MS),
        ),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    hold.wait_held();
    wait_for("the dead letter", || {
        status(&engine, k) == Some(RunStatus::DeadLettered)
    })?;
    let l = engine.dead_letters().list()?;
    println!("fenced in the wait: {:?}: {}", l[0].kind, l[0].reason);
    drop(held);
    let ran = starts(&rx, "pay");
    println!("fenced in the wait: handler started after its dead letter: {ran}");
    drop(inner);
    engine.shutdown(Duration::from_secs(5))?;
    assert!(!ran);
    Ok(())
}

/// The run is dead-lettered for `q` while at-most-once `pay` is still in
/// its condition. A replay runs `pay`, which never started.
#[test]
fn test_an_at_most_once_step_in_its_condition_when_its_run_died_runs_at_the_replay() -> R {
    let engine = fast(4).build()?;
    let (tx, rx) = mpsc::channel();
    says(&engine, "pay", &tx, None, Ok(()))?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.condition("c", move |_| {
        freeze(&g);
        true
    })?;
    let first = AtomicBool::new(true);
    engine.handler("q", move |_| {
        if first.swap(false, Ordering::AcqRel) {
            std::thread::sleep(200 * MS);
            return Err(StepError::permanent("no"));
        }
        Ok(())
    })?;
    let k = paid_beside_a_failure(
        &engine,
        Step::new("pay")
            .when(crate::Condition::named("c"))
            .timeout(Duration::from_secs(60)),
    )?;
    gate.store(true, Ordering::Release);
    std::thread::sleep(300 * MS);
    engine.dead_letters().replay(k)?;
    let ran = starts(&rx, "pay");
    std::thread::sleep(500 * MS);
    let end = status(&engine, k);
    println!(
        "in its condition: pay ran {ran}, run {end:?}, step {:?}",
        engine.monitor().run(k)?.map(|d| d.steps[0].state)
    );
    engine.shutdown(Duration::from_secs(1))?;
    assert_eq!(end, Some(RunStatus::Completed));
    Ok(())
}

/// `q` fails for good and ends the run while `a`, before it in the
/// pipeline, is still in its handler; then `a` fails too. The letter names
/// `q`, whose failure ended the run, not the first failed step by position.
#[test]
fn test_a_dead_letter_names_the_step_whose_failure_ended_the_run() -> R {
    let engine = fast(4).build()?;
    let gate = Arc::new(AtomicBool::new(false));
    let g = Arc::clone(&gate);
    engine.handler("a", move |_| {
        freeze(&g);
        Err(StepError::permanent("a refused"))
    })?;
    engine.handler("q", |_| Err(StepError::permanent("q refused")))?;
    engine.handler("z", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("a"))
            .step(Step::new("q").after([]))
            .step(Step::new("z").after(["a", "q"])),
    )?;
    let k = run_of(&engine.emit("go", b"")?)?;
    wait_for("the dead letter", || {
        status(&engine, k) == Some(RunStatus::DeadLettered)
    })?;
    gate.store(true, Ordering::Release);
    wait_for("a's failure", || {
        engine
            .monitor()
            .run(k)
            .ok()
            .flatten()
            .is_some_and(|d| d.steps[0].state == StepStatus::Failed)
    })?;
    let l = engine.dead_letters().list()?;
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(l.len(), 1);
    assert_eq!(l[0].step, "q", "{}", l[0].reason);
    assert!(l[0].reason.contains("q refused"), "{}", l[0].reason);
    Ok(())
}

/// `pay` times out while its handler holds off its effect: the letter says
/// it may have run, and an operator finds it has not. A replay now would
/// run it beside the attempt still inside, which makes the effect later:
/// twice. The replay is refused, naming the step and the worker, until
/// that handler returns; the effect then shows it happened, and the
/// operator discards.
#[test]
fn test_an_effect_letter_is_not_replayed_while_its_attempt_still_runs() -> R {
    let engine = fast(2).build()?;
    let made = Arc::new(AtomicU32::new(0));
    let inside = Arc::new(AtomicU32::new(0));
    let gate = Arc::new(AtomicBool::new(false));
    {
        let (made, inside, gate) = (Arc::clone(&made), Arc::clone(&inside), Arc::clone(&gate));
        engine.handler("pay", move |_| {
            if inside.fetch_add(1, Ordering::AcqRel) == 0 {
                freeze(&gate);
            }
            made.fetch_add(1, Ordering::AcqRel);
            Ok(())
        })?;
    }
    one_step(
        &engine,
        Step::new("pay")
            .effect(crate::Effect::AtMostOnce)
            .timeout(100 * MS),
    )?;
    let run = run_of(&engine.emit("job.run", b"")?)?;
    let mut letter = None;
    wait_for("the letter", || {
        letter = engine
            .dead_letters()
            .list()
            .ok()
            .and_then(|l| l.into_iter().find(|d| d.run == run));
        letter.is_some()
    })?;
    let letter = letter.ok_or("no letter")?;
    assert_eq!(letter.kind, DeadLetterKind::EffectUnknown);
    assert!(
        letter.reason.contains("may still be running"),
        "{}",
        letter.reason
    );
    assert_eq!(
        made.load(Ordering::Acquire),
        0,
        "the effect is not made yet"
    );
    let refused = engine.dead_letters().replay(run);
    println!("replay while the attempt runs: {refused:?}");
    gate.store(true, Ordering::Release);
    match refused {
        Err(DeadLetterError::StillRunning {
            run: r,
            step,
            worker,
        }) => {
            assert_eq!((r, step.as_str()), (run, "pay"));
            assert!(worker.contains("of this process"), "{worker}");
        }
        other => {
            wait_for("both effects", || made.load(Ordering::Acquire) == 2)?;
            return Err(
                format!("the replay was not refused: {other:?}, effects made twice").into(),
            );
        }
    }
    // The attempt ends: its effect happened, so the operator discards.
    wait_for("the effect", || made.load(Ordering::Acquire) == 1)?;
    wait_for("the attempt to end", || {
        !engine.inner().dead_effect_still_runs(run)
    })?;
    engine.dead_letters().discard(run)?;
    std::thread::sleep(100 * MS);
    assert_eq!(made.load(Ordering::Acquire), 1);
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A snapshot reads the latest verdicts and each run's health; a verdict is
/// recorded under its run's lock. Neither may wait for the other for good.
#[test]
fn test_a_snapshot_beside_verdicts_never_stands_still() -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    let engine = Arc::new(
        Engine::builder()
            .memory()
            .workers(4)
            .max_replacements(100)
            .zombie_cap(100_000)
            .build()?,
    );
    engine.handler("h", |ctx| {
        while ctx.heartbeat().is_ok() {
            std::thread::sleep(Duration::from_micros(200));
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("h").timeout(Duration::from_millis(1))),
    )?;
    let (reads, stop) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let mut readers = Vec::new();
    for _ in 0..2 {
        let (e, r, s) = (Arc::clone(&engine), Arc::clone(&reads), Arc::clone(&stop));
        readers.push(std::thread::spawn(move || {
            while !s.load(SeqCst) {
                let _ = e.monitor().snapshot();
                r.fetch_add(1, SeqCst);
            }
        }));
    }
    for _ in 0..8 {
        engine.emit("go", b"")?;
    }
    let start = std::time::Instant::now();
    let mut last = (0, start);
    while start.elapsed() < Duration::from_secs(2) || last.1.elapsed() > Duration::from_millis(500)
    {
        std::thread::sleep(Duration::from_millis(20));
        let n = reads.load(SeqCst);
        if n != last.0 {
            last = (n, std::time::Instant::now());
        }
        if last.1.elapsed() > Duration::from_secs(5) {
            // Its threads hold locks: a drop would wait for them for good.
            std::mem::forget(engine);
            return Err(format!("stood still after {n} snapshots").into());
        }
    }
    stop.store(true, SeqCst);
    for r in readers {
        r.join().map_err(|_| "a reader")?;
    }
    assert!(engine.monitor().snapshot()?.stuck.len() > 10);
    Ok(())
}
