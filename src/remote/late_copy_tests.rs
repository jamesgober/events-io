//! A worker's question that arrives twice: the link went down before the
//! answer, the worker asked again on a new one and was told to go on, and
//! the first copy reaches the engine only then, delayed by the network. The
//! run has died meanwhile. The copy must not record the step as not run: its
//! handler runs.

use crate::locks::Mutex;
use std::{
    io,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc,
    },
    time::{Duration, Instant},
};

use crypt_io::Zeroizing;

use super::{
    client::{Client, ClientConfig, Dialer, Halves, ReadHalf, Reply, Served, Tcp, WriteHalf},
    keys::{PeerKey, Rights},
    outbox::Closer,
    wire::{Msg, Status, TaskRef},
};
use crate::{
    Effect, Engine, Pipeline, RunDetail, RunId, RunStatus, SecurityLog, Step, StepDetail, StepError,
};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [7; 32];

type Half = Arc<Mutex<Box<dyn WriteHalf>>>;

/// TCP whose first connection can go bad: from then on the worker finds it
/// broken, and what it wrote last is still on its way.
#[derive(Default)]
struct Late {
    bad: AtomicBool,
    dialled: AtomicBool,
    kept: Mutex<Option<(Half, Vec<u8>)>>,
}

impl Late {
    /// The delayed bytes arrive.
    fn arrive(&self) -> Res<()> {
        let kept = self
            .kept
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let (half, bytes) = kept.ok_or("nothing was delayed")?;
        half.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_all(&bytes, Duration::from_secs(5))?;
        Ok(())
    }
}

struct Dial(Arc<Late>);
struct Read(Box<dyn ReadHalf>, Arc<Late>);
struct Write(Half, Arc<Late>);

impl Dialer for Dial {
    fn dial(&self, addr: &str, timeout: Duration, wanted: &dyn Fn() -> bool) -> io::Result<Halves> {
        let (r, w) = Tcp.dial(addr, timeout, wanted)?;
        if self.0.dialled.swap(true, SeqCst) {
            return Ok((r, w));
        }
        let w = Arc::new(Mutex::new(w));
        Ok((
            Box::new(Read(r, Arc::clone(&self.0))),
            Box::new(Write(w, Arc::clone(&self.0))),
        ))
    }
}

impl ReadHalf for Read {
    fn read(&mut self, buf: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let until = Instant::now() + timeout;
        loop {
            // Broken once something was written that did not arrive.
            if self
                .1
                .kept
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
            {
                return Err(io::ErrorKind::ConnectionReset.into());
            }
            match self.0.read(buf, Duration::from_millis(10)) {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) && Instant::now() < until => {}
                r => return r,
            }
        }
    }
}

impl WriteHalf for Write {
    fn write_all(&mut self, bytes: &[u8], limit: Duration) -> io::Result<()> {
        if self.1.bad.load(SeqCst) {
            let mut kept = self.1.kept.lock().unwrap_or_else(PoisonError::into_inner);
            kept.get_or_insert_with(|| (Arc::clone(&self.0), Vec::new()))
                .1
                .extend_from_slice(bytes);
            return Ok(());
        }
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .write_all(bytes, limit)
    }
    fn closer(&self) -> io::Result<Box<dyn Closer>> {
        Ok(Box::new(Unheard))
    }
}

/// The engine hears of the end after the delayed bytes, if at all.
struct Unheard;

impl Closer for Unheard {
    fn close(&self) {}
}

#[derive(Default)]
struct Catch(Mutex<Vec<TaskRef>>);

impl Catch {
    fn got(&self) -> Vec<TaskRef> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Served for Catch {
    fn task(&self, msg: &Msg<'_>) {
        if let Msg::Task { task, .. } = msg {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(*task);
        }
    }
    fn pong(&self, _: u64) {}
    fn probe(&self, _: u64) {}
    fn cancel(&self, _: &TaskRef) {}
}

fn wait(what: &str, f: impl Fn() -> bool) -> Res<()> {
    let start = Instant::now();
    while !f() {
        if start.elapsed() > Duration::from_secs(10) {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn hold(c: &Client, task: TaskRef) -> Res<bool> {
    match c.task_request(|req, out| Msg::Hold { req, task }.encode(out)) {
        Ok(Reply::Held { holds, .. }) => Ok(holds),
        other => Err(format!("{other:?}").into()),
    }
}

fn ack(r: Result<Reply, super::client::ClientError>) -> Res<Status> {
    match r {
        Ok(Reply::Ack { status, .. }) => Ok(status),
        other => Err(format!("{other:?}").into()),
    }
}

fn detail(e: &Engine, run: RunId) -> Res<RunDetail> {
    Ok(e.monitor().run(run)?.ok_or("no run")?)
}

fn step(e: &Engine, run: RunId) -> Res<StepDetail> {
    let d = detail(e, run)?;
    Ok(d.steps
        .into_iter()
        .find(|s| s.name == "h")
        .ok_or("no step")?)
}

/// `once`: `h` runs at most once; `at_mark`: the delayed question is the
/// one that marks its effect, not the one to hold it.
fn late_copy(once: bool, at_mark: bool) -> Res<()> {
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .memory()
            .workers(2)
            .health_every(Duration::from_millis(20))
            .probe_timeout(Duration::from_millis(200))
            .listen("127.0.0.1:0")
            .peer_key(PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL))
            .security_sink(log.clone())
            .build()
    })?;
    let (tx, rx) = mpsc::channel::<()>();
    let go = Mutex::new(Some(rx));
    owner.handler("b", move |_| {
        let first = go.lock().unwrap_or_else(PoisonError::into_inner).take();
        match first {
            Some(rx) => {
                let _ = rx.recv();
                Err(StepError::permanent("broken"))
            }
            None => Ok(()),
        }
    })?;
    owner.handler("z", |_| Ok(()))?;
    let h = Step::new("h").after(["z"]);
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("z"))
            .step(Step::new("b").after(["z"]))
            .step(if once {
                h.effect(Effect::AtMostOnce)
            } else {
                h
            }),
    )?;
    let late = Arc::new(Late::default());
    let c = Client::start(
        ClientConfig {
            addrs: vec![owner.listening()[0].to_string()],
            key_id: 1,
            secret: Zeroizing::new(SECRET),
            timeout: Duration::from_secs(8),
            connect_timeout: Duration::from_secs(2),
        },
        Arc::new(Dial(Arc::clone(&late))),
    )?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    let mark = || ack(c.task_request(|req, out| Msg::EffectStarted { req, task: t }.encode(out)));

    if at_mark {
        assert!(hold(&c, t)?);
    }
    late.bad.store(true, SeqCst);
    if !at_mark {
        assert!(hold(&c, t)?);
    }
    if once {
        assert_eq!(mark()?, Status::Recorded);
    }
    // The handler of `h` runs from here on: its effect happens. The run
    // fails for good beside it, and then the first copy arrives.
    tx.send(())?;
    wait("the run's death", || {
        detail(&owner, run).is_ok_and(|d| d.status == RunStatus::DeadLettered)
    })?;
    late.arrive()?;
    std::thread::sleep(Duration::from_millis(400));

    let s = step(&owner, run)?;
    println!(
        "LATE once {once}, at_mark {at_mark}: {:?}, failures {:?}",
        s.state, s.failures
    );
    owner.dead_letters().replay(run)?;
    std::thread::sleep(Duration::from_millis(400));
    let again = catch.got().len() - 1;
    let marked_again = match catch.got().get(1).copied() {
        Some(n) if once => {
            let _ = hold(&c, n)?;
            Some(ack(c.task_request(|req, out| {
                Msg::EffectStarted { req, task: n }.encode(out)
            }))?)
        }
        _ => None,
    };
    let done = ack(c.task_request(|req, out| {
        Msg::Complete {
            req,
            task: t,
            output: None,
            emits: Vec::new(),
            micros: 1,
        }
        .encode(out)
    }))?;
    println!(
        "LATE once {once}, at_mark {at_mark}: sent again after the replay {again}, \
         second effect {marked_again:?}, first handler's result {done:?}, run {:?}",
        detail(&owner, run)?.status
    );
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        s.failures.is_empty(),
        "recorded as not run while its handler ran: {s:?}"
    );
    assert_eq!((again, marked_again, done), (0, None, Status::Recorded));
    Ok(())
}

#[test]
fn test_a_late_copy_of_the_mark_does_not_clear_it() -> Res<()> {
    late_copy(true, true)
}

#[test]
fn test_a_late_copy_of_a_hold_does_not_clear_the_mark() -> Res<()> {
    late_copy(true, false)
}

#[test]
fn test_a_late_copy_of_a_hold_does_not_end_a_running_step() -> Res<()> {
    late_copy(false, false)
}
