//! A worker's yes that never reaches it: no handler runs and no result
//! comes. Whatever else happens to the run, something settles the step and
//! frees its room.

use std::{
    sync::{
        Arc, Mutex, PoisonError, Weak,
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
    Effect, Engine, Pipeline, RunDetail, RunId, RunStatus, Step, StepError,
    ledger::tests::{TempDir, reopened},
    remote::{
        host::OwnedAsk,
        wire::{Msg, Status, TaskRef},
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
    let e = reopened(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(3)
            .health_every(Duration::from_millis(50))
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
    let h = Step::new("h")
        .after(["z"])
        // Longer than a busy machine's pause between two questions: a lease
        // that lapses before the copy is asked is not what is tested.
        .heartbeat_timeout(Duration::from_secs(3))
        .effect(Effect::AtMostOnce);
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
