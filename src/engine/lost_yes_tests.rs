//! A worker's yes that never reaches it, or a worker that is gone: no
//! handler runs and no result comes. Whatever else happens to the run,
//! something settles the step and frees its room.

use crate::locks::Mutex;
use std::{
    sync::{
        Arc, PoisonError, Weak,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use super::{
    Inner,
    remote::TaskAnswer,
    serving::{ServerId, TaskSink},
};
use crate::{
    DeadLetterKind, Effect, Engine, Pipeline, RunDetail, RunId, RunStatus, Step, StepDetail,
    StepError, StepStatus,
    ledger::tests::{TempDir, reopened},
    remote::{
        host::OwnedAsk,
        wire::{FailKind, Msg, Status, TaskRef},
    },
};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

/// A connection whose worker answers probes: it runs nothing.
#[derive(Default)]
struct Conn {
    inner: Mutex<Weak<Inner>>,
    id: Mutex<ServerId>,
    tasks: Mutex<Vec<TaskRef>>,
}

impl TaskSink for Arc<Conn> {
    fn push(&self, frame: Vec<u8>) -> bool {
        match Msg::decode(&frame) {
            Ok(Msg::Task { task, .. }) => {
                let mut t = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
                t.push(task);
            }
            Ok(Msg::Probe { nonce }) => {
                let me = Arc::clone(self);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(5));
                    let id = *me.id.lock().unwrap_or_else(PoisonError::into_inner);
                    let i = me
                        .inner
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .upgrade();
                    if let Some(i) = i {
                        i.link_probed(id, nonce, &[]);
                    }
                });
            }
            _ => {}
        }
        true
    }
    fn close(&self) {}
}

impl Conn {
    fn open(inner: &Arc<Inner>) -> Arc<Self> {
        let c = Arc::new(Self::default());
        *c.inner.lock().unwrap_or_else(PoisonError::into_inner) = Arc::downgrade(inner);
        let mut id = c.id.lock().unwrap_or_else(PoisonError::into_inner);
        *id = inner.serve_open(1, 1, &["h"], None, Arc::new(Arc::clone(&c)));
        drop(id);
        c
    }
    fn id(&self) -> ServerId {
        *self.id.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn got(&self) -> Vec<TaskRef> {
        self.tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

fn wait(what: &str, f: impl Fn() -> bool) -> Res<()> {
    let start = Instant::now();
    while !f() {
        if start.elapsed() > Duration::from_secs(40) {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Ok(())
}

fn detail(e: &Engine, run: RunId) -> Res<RunDetail> {
    Ok(e.monitor().run(run)?.ok_or("no run")?)
}

fn build(dir: &TempDir, undo: bool, go: &Arc<AtomicBool>) -> Res<Engine> {
    // Longer than a busy machine's pause between two questions: a lease that
    // lapses before the copy is asked is not what is tested.
    let h = Step::new("h")
        .effect(Effect::AtMostOnce)
        .heartbeat_timeout(Duration::from_secs(3));
    build_with(dir, undo, go, h, Duration::from_millis(50))
}

fn build_with(
    dir: &TempDir,
    undo: bool,
    go: &Arc<AtomicBool>,
    h: Step,
    health: Duration,
) -> Res<Engine> {
    let e = reopened(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(3)
            .health_every(health)
            .serve_any()
            .build()
    })?;
    e.handler("z", |_| Ok(()))?;
    e.handler("undo", |_| Ok(()))?;
    let (go, first) = (Arc::clone(go), AtomicBool::new(true));
    e.handler("b", move |_| {
        if first.swap(false, SeqCst) {
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
            return Err(StepError::permanent("broken"));
        }
        Ok(())
    })?;
    let mut z = Step::new("z");
    if undo {
        z = z.compensate("undo");
    }
    let h = h.after(["z"]);
    let mut p = Pipeline::new("p").on("p").step(z).step(h);
    if !undo {
        p = p.step(Step::new("b").after(["z"]));
    }
    e.pipeline(p.compensate_on_cancel(undo))?;
    Ok(e)
}

fn ask(i: &Inner, c: &Conn, t: &TaskRef, a: &OwnedAsk) -> TaskAnswer {
    i.link_task(c.id(), t, a).0
}

fn recorded(a: &TaskAnswer) -> bool {
    matches!(
        a,
        TaskAnswer::Ack {
            status: Status::Recorded,
            ..
        }
    )
}

/// The mark was answered yes on a link that went down with the answer. The
/// copy waits for the disk, the run is cancelled, and the copy is told no:
/// nobody runs the handler. The step gets a letter that says it may have
/// run, and its room goes to the next task, in a run that ends at once and
/// in one that compensates.
#[test]
fn test_a_cancel_after_a_yes_that_was_lost_leaves_no_step_and_no_room_hanging() -> Res<()> {
    for undo in [false, true] {
        let dir = TempDir::new("lost-yes");
        let go = Arc::new(AtomicBool::new(false));
        let e = build(&dir, undo, &go)?;
        let inner = Arc::clone(e.inner());
        let one = Conn::open(&inner);
        let run = e.emit("p", b"")?.runs[0];
        wait("the task", || one.got().len() == 1)?;
        let t = one.got()[0];
        assert_eq!(
            ask(&inner, &one, &t, &OwnedAsk::Hold),
            TaskAnswer::Held {
                holds: true,
                live: true
            }
        );
        assert!(recorded(&ask(&inner, &one, &t, &OwnedAsk::EffectStarted)));
        inner.serve_close(one.id());
        let two = Conn::open(&inner);
        wait("the greeting", || {
            inner.remote_workers().iter().all(|w| !w.suspect)
        })?;
        let hold = inner.ledger.hold();
        let held = hold.armed(crate::ledger::hold::Point::BeforeWrite);
        std::thread::scope(|s| -> Res<()> {
            let held = held;
            s.spawn(|| e.emit("other", b"").is_ok());
            hold.wait_held();
            let copy = s.spawn(|| ask(&inner, &two, &t, &OwnedAsk::EffectStarted));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!copy.is_finished());
            let c = s.spawn(|| e.cancel(run).is_ok());
            wait("the cancel", || {
                inner
                    .shard(&run)
                    .live
                    .get(&run)
                    .is_none_or(|r| r.ending.is_some())
            })?;
            drop(held);
            let a = copy.join().map_err(|_| "copy")?;
            assert!(
                matches!(
                    a,
                    TaskAnswer::Ack {
                        status: Status::Refused,
                        ..
                    }
                ),
                "{a:?}"
            );
            assert!(c.join().map_err(|_| "cancel")?);
            Ok(())
        })?;
        wait("the letter", || {
            e.dead_letters().list().is_ok_and(|l| l.len() == 1)
        })?;
        assert_eq!(detail(&e, run)?.status, RunStatus::Cancelled);
        // The connection has one room: the next run's step gets it.
        let next = e.emit("p", b"")?.runs[0];
        wait("the room", || two.got().iter().any(|t| t.run == next))?;
        e.dead_letters().discard(run)?;
        assert_eq!(e.dead_letters().list()?.len(), 0);
        go.store(true, SeqCst);
        e.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// How far a task got before its worker was gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Got {
    /// It was sent, and its worker never asked to hold it.
    Sent,
    Held,
    /// An at-most-once step's effect record was written.
    Started,
}

/// A run in the dead letters whose step `h` a worker had, and the worker
/// gone after the run died. The health check never comes: nothing here may
/// rest on it.
fn gone(dir: &TempDir, got: Got) -> Res<(Engine, RunId)> {
    let go = Arc::new(AtomicBool::new(false));
    let mut h = Step::new("h").heartbeat_timeout(Duration::from_secs(2));
    if got == Got::Started {
        h = h.effect(Effect::AtMostOnce);
    }
    let e = build_with(dir, false, &go, h, Duration::from_secs(3600))?;
    let inner = e.inner();
    let one = Conn::open(inner);
    let run = e.emit("p", b"")?.runs[0];
    wait("the task", || one.got().len() == 1)?;
    let t = one.got()[0];
    if got != Got::Sent {
        assert_eq!(
            ask(inner, &one, &t, &OwnedAsk::Hold),
            TaskAnswer::Held {
                holds: true,
                live: true
            }
        );
    }
    if got == Got::Started {
        assert!(recorded(&ask(inner, &one, &t, &OwnedAsk::EffectStarted)));
    }
    go.store(true, SeqCst);
    wait("the death", || {
        detail(&e, run).is_ok_and(|d| d.status == RunStatus::DeadLettered)
    })?;
    assert_eq!(step(&e, run)?.state, StepStatus::Running);
    inner.serve_close(one.id());
    Ok((e, run))
}

/// The step `h` as recorded.
fn step(e: &Engine, run: RunId) -> Res<StepDetail> {
    let d = detail(e, run)?;
    Ok(d.steps.into_iter().find(|s| s.name == "h").ok_or("no h")?)
}

fn judged(e: &Engine, run: RunId) -> Res<()> {
    wait("the verdict", || {
        step(e, run).is_ok_and(|s| s.state != StepStatus::Running)
    })
}

/// Its worker gone, the step of a dead run is taken back without a restart:
/// the letter says an at-most-once step may have run, a task whose worker
/// never asked to hold it counts no verdict, and the next life says the
/// same.
#[test]
fn test_a_worker_gone_while_its_run_is_dead_is_noticed() -> Res<()> {
    for got in [Got::Sent, Got::Held, Got::Started] {
        let dir = TempDir::new("gone");
        let (e, run) = gone(&dir, got)?;
        judged(&e, run)?;
        let verdicts = step(&e, run)?.verdicts;
        assert_eq!(verdicts.len(), usize::from(got != Got::Sent), "{got:?}");
        let said = e.dead_letters().list()?;
        assert_eq!(said.len(), 1, "{got:?}");
        assert_eq!(
            said[0]
                .reason
                .contains("step \"h\" runs at most once and may have run"),
            got == Got::Started,
            "{said:?}"
        );
        assert!(!said[0].reason.contains("still running"), "{said:?}");
        let was = detail(&e, run)?;
        e.shutdown(Duration::from_secs(5))?;
        let go = Arc::new(AtomicBool::new(true));
        let e = build(&dir, false, &go)?;
        assert_eq!(e.dead_letters().list()?, said, "{got:?}");
        assert_eq!(detail(&e, run)?, was, "{got:?}");
        e.shutdown(Duration::from_secs(5))?;
    }
    Ok(())
}

/// The run replayed goes on by itself, whether its worker's lease lapsed
/// before the replay or lapses after it, on an engine where nothing else
/// happens.
#[test]
fn test_a_replay_goes_on_after_its_worker_was_gone() -> Res<()> {
    for got in [Got::Sent, Got::Held, Got::Started] {
        for lapsed in [true, false] {
            let what = format!("{got:?}, lapsed first {lapsed}");
            let dir = TempDir::new("gone");
            let (e, run) = gone(&dir, got)?;
            if lapsed {
                judged(&e, run)?;
            }
            let two = Conn::open(e.inner());
            e.dead_letters().replay(run)?;
            if got == Got::Started {
                wait(&what, || {
                    e.dead_letters().list().is_ok_and(|l| {
                        l.first()
                            .is_some_and(|l| l.kind == DeadLetterKind::EffectUnknown)
                    })
                })?;
                assert_eq!(two.got().len(), 0, "{what}");
            } else {
                wait(&what, || two.got().iter().any(|t| t.run == run))?;
            }
            e.shutdown(Duration::from_secs(1))?;
        }
    }
    Ok(())
}

/// A replay that brings a run back with a step still running wakes the
/// monitor. Here nobody has the step, which the monitor finds after two
/// looks. The step that is replayed waits for a worker that never comes, so
/// nothing else wakes the monitor.
#[test]
fn test_a_replay_has_the_monitor_look_for_a_step_nobody_runs() -> Res<()> {
    const HEALTH: Duration = Duration::from_millis(400);
    let e = Engine::builder()
        .memory()
        .workers(2)
        .health_every(HEALTH)
        .heartbeat_timeout(5 * HEALTH)
        .serve_any()
        .build()?;
    let (go, ran) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (g, r) = (Arc::clone(&go), Arc::clone(&ran));
    e.handler("z", |_| Ok(()))?;
    e.handler("a", move |_| {
        while !g.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    })?;
    e.handler("lost", move |_| {
        r.store(true, SeqCst);
        Ok(())
    })?;
    e.pipeline(
        Pipeline::new("p")
            .on("p")
            .step(Step::new("z"))
            .step(Step::new("h").after(["z"]))
            .step(Step::new("a").after(["z"]))
            .step(Step::new("lost").after(["a"])),
    )?;
    let inner = e.inner();
    let one = Conn::open(inner);
    let run = e.emit("p", b"")?.runs[0];
    wait("the task", || one.got().len() == 1)?;
    let t = one.got()[0];
    ask(inner, &one, &t, &OwnedAsk::Hold);
    wait("a", || {
        e.monitor()
            .snapshot()
            .is_ok_and(|s| s.tasks.iter().any(|t| t.step == "a"))
    })?;
    // `lost` is taken and dropped, and its run dies, before the monitor has
    // looked for it twice.
    inner.mon.faults.lose.store(true, SeqCst);
    go.store(true, SeqCst);
    wait("the lost task", || !inner.mon.faults.lose.load(SeqCst))?;
    ask(
        inner,
        &one,
        &t,
        &OwnedAsk::Fail {
            kind: FailKind::Permanent,
            reason: "broken".into(),
        },
    );
    inner.serve_close(one.id());
    assert_eq!(detail(&e, run)?.status, RunStatus::DeadLettered);
    // The engine remembers the link's task for a heartbeat window after its
    // end. Then the monitor has nothing in hand and goes to sleep for good.
    wait("the monitor to sleep", || {
        let (wakes, _) = inner.monitor_wakes();
        std::thread::sleep(HEALTH * 3);
        inner.monitor_wakes().0 == wakes
    })?;
    assert!(!ran.load(SeqCst));
    let running = |d: &RunDetail| {
        d.steps
            .iter()
            .any(|s| s.name == "lost" && s.state == StepStatus::Running)
    };
    assert!(running(&detail(&e, run)?));
    e.dead_letters().replay(run)?;
    wait("the step nobody ran", || ran.load(SeqCst))?;
    e.shutdown(Duration::from_secs(1))?;
    Ok(())
}
