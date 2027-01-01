//! Remote workers end to end (D-072): a connected engine serving handlers
//! to an engine over TCP, and raw serving clients for the refusals and the
//! leases.

use crate::locks::Mutex;
use std::{
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use crypt_io::Zeroizing;

use super::{
    client::{Client, ClientConfig, Reply, Served, Tcp},
    keys::{PeerKey, Rights},
    wire::{FailKind, Msg, Status, TaskRef},
};
use crate::{
    Engine, Pipeline, RunId, RunStatus, SecurityLog, Step, StepError,
    pipeline::{Effect, Retry},
};

type R = Result<(), Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [7; 32];

/// An engine listening on the loopback, with one key of `rights`, its
/// health checked often and its probes answered within 200 ms.
/// An owner listening on loopback. `key` makes its peer key, once for each
/// listen tried (`test_net::listening`).
fn owner(
    log: &Arc<SecurityLog>,
    key: impl Fn() -> PeerKey,
) -> Result<Engine, Box<dyn std::error::Error>> {
    owner_probing(log, key, Duration::from_millis(200))
}

/// The same with `probe` for a probe's answer.
fn owner_probing(
    log: &Arc<SecurityLog>,
    key: impl Fn() -> PeerKey,
    probe: Duration,
) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(crate::test_net::listening(|| {
        Engine::builder()
            .memory()
            .workers(2)
            .health_every(Duration::from_millis(20))
            .probe_timeout(probe)
            .listen("127.0.0.1:0")
            .peer_key(key())
            .security_sink(log.clone())
            .build()
    })?)
}

fn worker_key() -> PeerKey {
    PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL)
}

/// A connected engine to `owner` with `workers` threads.
fn worker(owner: &Engine, workers: usize) -> Result<Engine, Box<dyn std::error::Error>> {
    let addr = owner.listening()[0].to_string();
    Ok(Engine::builder()
        .connect(&[&addr], crate::RemoteKey::new(1, &SECRET))
        .workers(workers)
        .remote_timeout(Duration::from_secs(10))
        .build()?)
}

/// Waits up to 10 s for `run` to end; its status then.
fn ended(engine: &Engine, run: RunId) -> Result<RunStatus, Box<dyn std::error::Error>> {
    let start = Instant::now();
    loop {
        let d = engine.monitor().run(run)?.ok_or("no such run")?;
        if !matches!(d.status, RunStatus::Running | RunStatus::Compensating) {
            return Ok(d.status);
        }
        if start.elapsed() > Duration::from_secs(10) {
            return Err(format!("run still {:?}: {d:?}", d.status).into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Waits for a signal with `path` in the log.
fn signal(log: &SecurityLog, path: &str) -> Option<crate::SecuritySignal> {
    for _ in 0..500 {
        if let Some(s) = log.signals().into_iter().find(|s| s.path == path) {
            return Some(s);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    None
}

fn wait(what: &str, f: impl Fn() -> bool) -> R {
    let start = Instant::now();
    while !f() {
        if start.elapsed() > Duration::from_secs(10) {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

#[test]
fn test_a_remote_worker_runs_a_step_with_checkpoints_sub_tasks_and_follow_ups() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    // The pipeline names a handler only a worker serves: the key may serve
    // any handler, so the engine takes it before any worker connects.
    owner.pipeline(
        Pipeline::new("orders")
            .on("order.placed")
            .step(Step::new("pack"))
            .step(Step::new("ship").input("pack")),
    )?;
    let shipped = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&shipped);
    owner.handler("ship", move |ctx| {
        seen.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(ctx.input().to_vec());
        Ok(())
    })?;
    owner.handler("count", |_| Ok(()))?;
    owner.pipeline(
        Pipeline::new("packed")
            .on("order.packed")
            .step(Step::new("count")),
    )?;
    // A run before any worker serves "pack" parks, then runs when one does.
    let early = owner.emit("order.placed", b"early")?.runs[0];

    let w = worker(&owner, 2)?;
    w.handler("pack", |ctx| {
        assert_eq!(ctx.topic(), "order.placed");
        ctx.heartbeat()?;
        // The first attempt checkpoints and records a sub-task, then fails;
        // the second resumes from both, as the engine kept them.
        if ctx.attempt() == 1 {
            assert_eq!(ctx.resume(), None);
            ctx.checkpoint(b"half")?;
            let label = ctx.subtask("label", |key| Ok(key.to_string().into_bytes()))?;
            assert!(!label.is_empty());
            return Err(StepError::retry_after(Duration::from_millis(1), "again"));
        }
        assert_eq!(ctx.resume(), Some(&b"half"[..]));
        let label = ctx.subtask("label", |_| Err(StepError::permanent("ran twice")))?;
        assert!(!label.is_empty());
        let input = ctx.input().to_vec();
        ctx.emit("order.packed", &input)?;
        let mut out = b"packed:".to_vec();
        out.extend_from_slice(ctx.input());
        ctx.set_output(&out)?;
        Ok(())
    })?;
    assert_eq!(ended(&owner, early)?, RunStatus::Completed);
    let run = owner.emit("order.placed", b"1")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);

    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].attempts, 2);
    let got = shipped
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert!(got.contains(&b"packed:1".to_vec()), "{got:?}");
    assert!(got.contains(&b"packed:early".to_vec()), "{got:?}");
    // The follow-ups started their runs.
    wait("the follow-ups", || {
        owner
            .monitor()
            .snapshot()
            .map(|s| s.live_runs == 0)
            .unwrap_or(false)
    })?;
    assert!(log.signals().is_empty(), "{:?}", log.signals());
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_remote_failure_is_retried_and_a_permanent_one_dead_letters() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("flaky")
            .on("flaky.in")
            .step(Step::new("flaky").retries(Retry::attempts(3))),
    )?;
    owner.pipeline(Pipeline::new("bad").on("bad.in").step(Step::new("bad")))?;
    owner.pipeline(
        Pipeline::new("panics")
            .on("panics.in")
            .step(Step::new("panics").retries(Retry::attempts(2))),
    )?;
    let w = worker(&owner, 2)?;
    w.handler("flaky", |ctx| {
        if ctx.attempt() == 1 {
            return Err(StepError::retry_after(
                Duration::from_millis(1),
                "try again",
            ));
        }
        Ok(())
    })?;
    w.handler("bad", |_| Err(StepError::permanent("no stock")))?;
    w.handler("panics", |ctx| {
        assert!(ctx.attempt() > 1, "the first attempt panics");
        Ok(())
    })?;

    let run = owner.emit("flaky.in", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].attempts, 2);
    assert_eq!(d.steps[0].failures[0].reason, "try again");

    let bad = owner.emit("bad.in", b"")?.runs[0];
    assert_eq!(ended(&owner, bad)?, RunStatus::DeadLettered);
    let d = owner.monitor().run(bad)?.ok_or("no run")?;
    let reason = d.reason.unwrap_or_default();
    assert!(reason.ends_with(": no stock"), "{reason}");

    let p = owner.emit("panics.in", b"")?.runs[0];
    assert_eq!(ended(&owner, p)?, RunStatus::Completed);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_remote_compensation_runs_on_the_worker() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("trip")
            .on("trip.booked")
            .step(Step::new("hotel").compensate("cancel_hotel"))
            .step(Step::new("flight")),
    )?;
    let undone = Arc::new(Mutex::new(0u32));
    let count = Arc::clone(&undone);
    let w = worker(&owner, 2)?;
    w.handler("hotel", |_| Ok(()))?;
    w.handler("flight", |_| Err(StepError::permanent("sold out")))?;
    w.handler("cancel_hotel", move |_| {
        *count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        Ok(())
    })?;
    let run = owner.emit("trip.booked", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Compensated);
    assert_eq!(
        *undone
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        1
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A file's `[node] mode` is checked where it is loaded: on the engine that
/// listens and in the connected process (D-077).
#[test]
fn test_a_files_node_mode_is_checked_on_each_side_of_a_link() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let w = worker(&owner, 1)?;
    let file = |mode: &str| format!("[node]\nmode = \"{mode}\"\n");
    assert!(owner.load_str(&file("engine"))?.is_empty());
    assert!(w.load_str(&file("connect"))?.is_empty());
    for (engine, mode, fix) in [
        (&owner, "single", "without Builder::listen"),
        (&owner, "connect", "with Builder::connect"),
        (&w, "engine", "with Builder::dir and Builder::listen"),
        (&w, "single", "without Builder::listen"),
    ] {
        match engine.load_str(&file(mode)) {
            Err(crate::DefineError::File(e)) => assert!(e.to_string().contains(fix), "{mode}: {e}"),
            other => return Err(format!("{mode}: {other:?}").into()),
        }
    }
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_an_at_most_once_step_runs_after_its_effect_is_recorded() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("charge")
            .on("charge.in")
            .step(Step::new("charge").effect(Effect::AtMostOnce)),
    )?;
    let w = worker(&owner, 1)?;
    w.handler("charge", |_| Ok(()))?;
    let run = owner.emit("charge.in", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------------ raw serving clients

/// A serving client that keeps the tasks pushed to it, the probes it was
/// sent and the tasks it was told to stop.
#[derive(Default)]
struct Catch {
    tasks: Mutex<Vec<TaskRef>>,
    probes: Mutex<Vec<u64>>,
    cancels: Mutex<Vec<TaskRef>>,
}

impl Served for Catch {
    fn task(&self, msg: &Msg<'_>) {
        if let Msg::Task { task, .. } = msg {
            self.tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(*task);
        }
    }
    fn pong(&self, _: u64) {}
    fn probe(&self, nonce: u64) {
        self.probes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(nonce);
    }
    fn cancel(&self, task: &TaskRef) {
        self.cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(*task);
    }
}

impl Catch {
    fn probes(&self) -> Vec<u64> {
        self.probes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn cancels(&self) -> Vec<TaskRef> {
        self.cancels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn got(&self) -> Vec<TaskRef> {
        self.tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

fn raw(owner: &Engine, id: u32) -> std::io::Result<Client> {
    Client::start(
        ClientConfig {
            addrs: vec![owner.listening()[0].to_string()],
            key_id: id,
            secret: Zeroizing::new(SECRET),
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(2),
        },
        Arc::new(Tcp),
    )
}

fn complete(c: &Client, task: TaskRef) -> Result<Reply, super::client::ClientError> {
    c.task_request(|req, out| {
        Msg::Complete {
            req,
            task,
            output: None,
            emits: Vec::new(),
            micros: 1,
        }
        .encode(out)
    })
}

/// Asks to hold `task`, as a worker does before it runs the handler.
fn hold(c: &Client, task: TaskRef) -> Result<bool, String> {
    match c.task_request(|req, out| Msg::Hold { req, task }.encode(out)) {
        Ok(Reply::Held { holds, .. }) => Ok(holds),
        other => Err(format!("{other:?}")),
    }
}

fn status(r: Result<Reply, super::client::ClientError>) -> Result<Status, String> {
    match r {
        Ok(Reply::Ack { status, .. }) => Ok(status),
        other => Err(format!("{other:?}")),
    }
}

/// Reports `task` failed for good, as a worker before 0.7.3 does for one it
/// is told holds its step in a run that is dead.
fn failed(c: &Client, task: TaskRef) -> Result<Reply, super::client::ClientError> {
    c.task_request(|req, out| {
        Msg::Fail {
            req,
            task,
            kind: FailKind::Permanent,
            reason: "not run",
        }
        .encode(out)
    })
}

/// A run goes to the dead letters while `h` of it is out on a link, before
/// its worker asks to hold it, or, for an at-most-once step, to mark its
/// effect: the engine records it as not run with its answer, once, and frees
/// its room. A replay runs the step again, and nothing the worker sends
/// about the old task ends the replayed run.
#[test]
fn test_a_replay_is_not_ended_by_a_remote_step_that_was_waiting_when_the_run_died() -> R {
    for once in [false, true] {
        let log = Arc::new(SecurityLog::new());
        let owner = owner(&log, worker_key)?;
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let go = Mutex::new(Some(rx));
        owner.handler("b", move |_| {
            let first = go
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            match first {
                Some(rx) => {
                    let _ = rx.recv();
                    Err(StepError::permanent("broken"))
                }
                None => Ok(()),
            }
        })?;
        let h = Step::new("h").after(["z"]).max_replacements(0);
        owner.handler("z", |_| Ok(()))?;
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
        let c = raw(&owner, 1)?;
        let catch = Arc::new(Catch::default());
        c.serve(1, vec!["h".to_owned()], catch.clone());
        let run = owner.emit("p.in", b"")?.runs[0];
        wait("the task", || !catch.got().is_empty())?;
        let old = catch.got()[0];
        if once {
            assert!(hold(&c, old)?);
        }
        tx.send(())?;
        assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);

        // Asked twice, as after a lost answer: recorded once.
        for _ in 0..2 {
            if once {
                let r =
                    c.task_request(|req, out| Msg::EffectStarted { req, task: old }.encode(out));
                assert_eq!(status(r)?, Status::Refused);
            } else {
                assert!(!hold(&c, old)?);
            }
        }
        let step = || -> Result<crate::StepDetail, Box<dyn std::error::Error>> {
            let d = owner.monitor().run(run)?.ok_or("no run")?;
            Ok(d.steps
                .into_iter()
                .find(|s| s.name == "h")
                .ok_or("no step")?)
        };
        let s = step()?;
        assert_eq!(s.failures.len(), 1, "{s:?}");
        assert!(s.failures[0].reason.contains("not run"), "{s:?}");

        owner.dead_letters().replay(run)?;
        // The connection has room for one task: the old one gave it up with
        // the answer, with nothing more from its worker.
        wait("the step again", || catch.got().len() == 2)?;
        let new = catch.got()[1];
        assert_ne!(new.token, old.token);
        // An older worker's own report of it, come after the replay.
        let _ = failed(&c, old);
        assert!(hold(&c, new)?);
        if once {
            let r = c.task_request(|req, out| Msg::EffectStarted { req, task: new }.encode(out));
            assert_eq!(status(r)?, Status::Recorded);
        }
        assert_eq!(status(complete(&c, new))?, Status::Recorded);
        assert_eq!(ended(&owner, run)?, RunStatus::Completed);
        let s = step()?;
        assert_eq!(s.failures.len(), 1, "{s:?}");
        assert_eq!(s.verdicts, []);
        c.close();
        owner.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

#[test]
fn test_a_result_with_another_secret_is_refused_and_reported() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(Pipeline::new("p").on("p.in").step(Step::new("h")))?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];

    let forged = TaskRef {
        secret: t.secret ^ 1,
        ..t
    };
    assert_eq!(status(complete(&c, forged))?, Status::Refused);
    let s = signal(&log, "remote.task.forged").ok_or("no signal")?;
    assert_eq!(s.id, 13);
    assert_eq!(s.key_name.as_deref(), Some("worker"));

    // The real secret completes it once; a resend is told it was recorded.
    assert_eq!(status(complete(&c, t))?, Status::Recorded);
    assert_eq!(status(complete(&c, t))?, Status::Already);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_task_messages_need_the_serve_right_and_the_keys_handlers() -> R {
    let log = Arc::new(SecurityLog::new());
    let first = owner(&log, || {
        PeerKey::new("web", 1, &SECRET).rights(Rights::EMIT)
    })?;
    let c = raw(&first, 1)?;
    let task = TaskRef {
        run: RunId::from_bytes([1; 16]),
        step: 0,
        token: crate::id::Token::from_u64(1),
        secret: 9,
    };
    let r = complete(&c, task);
    assert!(matches!(r, Ok(Reply::Error(_))), "{r:?}");
    assert!(signal(&log, "remote.rights.exceeded").is_some());
    c.close();
    first.shutdown(Duration::from_secs(1))?;

    // A key limited to some handlers may not serve another.
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, || {
        PeerKey::new("mail", 1, &SECRET)
            .rights(Rights::SERVE)
            .serve_only(["send_email"])
    })?;
    let c = raw(&owner, 1)?;
    c.serve(
        1,
        vec!["charge_card".to_owned()],
        Arc::new(Catch::default()),
    );
    let s = signal(&log, "remote.rights.exceeded").ok_or("no signal")?;
    assert!(s.reason.contains("charge_card"), "{}", s.reason);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_silent_remote_task_is_judged_dead_and_its_late_result_refused() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    // A worker that takes the task, never heartbeats and never answers a
    // probe.
    let silent = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    silent.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let old = catch.got()[0];
    assert!(hold(&silent, old)?);
    // The engine judges it dead, closes the connection and sends the task
    // again, with a new token, on the client's next connection.
    wait("the second task", || catch.got().len() >= 2)?;
    let new = catch.got()[1];
    assert_ne!(old.token, new.token);
    assert_ne!(old.secret, new.secret);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert!(
        d.steps[0].verdicts.contains(&crate::Verdict::Dead),
        "{:?}",
        d.steps[0].verdicts
    );
    // The first attempt's result is refused by its token.
    assert_eq!(status(complete(&silent, old))?, Status::Refused);
    assert_eq!(status(complete(&silent, new))?, Status::Recorded);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    silent.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_heartbeating_remote_task_keeps_its_lease_past_the_timeout() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("slow").heartbeat_timeout(Duration::from_millis(600))),
    )?;
    let w = worker(&owner, 1)?;
    // Twice the timeout, heartbeating every 40 ms: a wide margin for a
    // loaded machine, and still past the timeout.
    w.handler("slow", |ctx| {
        for _ in 0..30 {
            std::thread::sleep(Duration::from_millis(40));
            ctx.heartbeat()?;
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_fail_carries_its_kind() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").retries(Retry::attempts(5))),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    let r = c.task_request(|req, out| {
        Msg::Fail {
            req,
            task: t,
            kind: FailKind::Permanent,
            reason: "for good",
        }
        .encode(out)
    });
    assert_eq!(status(r)?, Status::Recorded);
    assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------- the simulated network

use super::{
    door::DoorConfig,
    host::{Host, Job, OwnedAsk},
    listen::{Config, Hosted},
    sim::{Fault, Script, Sim},
};

/// The owner as a host on the simulated network, with a real link's 1 s
/// heartbeat: a client gives up on a link only after 3 s of silence, so a
/// busy machine does not make it dial again.
fn sim_host(owner: &Engine, log: &Arc<SecurityLog>) -> Arc<dyn Host> {
    sim_host_beating(owner, log, Duration::from_secs(1))
}

/// The same with the heartbeat `heartbeat`, short for the tests about a
/// silent link itself; the hello has six heartbeats.
fn sim_host_beating(owner: &Engine, log: &Arc<SecurityLog>, heartbeat: Duration) -> Arc<dyn Host> {
    let cfg = Config {
        addr: "127.0.0.1:0".to_owned(),
        keys: vec![Arc::new(worker_key())],
        define: true,
        heartbeat,
        door: DoorConfig::default(),
        jobs: 4,
        hello_timeout: heartbeat * 6,
        resend: Duration::from_secs(60),
    };
    Arc::new(Hosted::new(
        Arc::downgrade(owner.inner()),
        &cfg,
        Arc::clone(log) as Arc<dyn crate::SecuritySink>,
    ))
}

/// Prints, when a test ends, how many times its worker dialled: shown when
/// the test fails, it tells a link that kept dropping from a slow engine.
struct Dials(Arc<Sim>);

impl Drop for Dials {
    fn drop(&mut self) {
        println!("the worker dialled {} times", self.0.dials());
    }
}

/// A connected engine over `sim`.
fn sim_worker(sim: &Arc<Sim>) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(Engine::connected_over(
        Arc::clone(sim) as Arc<dyn super::client::Dialer>,
        &crate::RemoteKey::new(1, &SECRET),
        Duration::from_secs(10),
    )?)
}

/// What the owner's last step saw as its input, by run.
type Seen = Arc<Mutex<Vec<(RunId, Vec<u8>)>>>;

/// An owner whose `work` pipeline runs `pack` on a worker (at least once,
/// or at most once), then `record` here, which keeps `pack`'s output.
fn sim_owner(
    log: &Arc<SecurityLog>,
    heartbeat: Duration,
) -> Result<(Engine, Seen), Box<dyn std::error::Error>> {
    let owner = owner(log, worker_key)?;
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    owner.handler("record", move |ctx| {
        s.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((ctx.run_id(), ctx.input().to_vec()));
        Ok(())
    })?;
    for (name, effect) in [("work", Effect::AtLeastOnce), ("once", Effect::AtMostOnce)] {
        owner.pipeline(
            Pipeline::new(name)
                .on(&format!("{name}.in"))
                .step(
                    Step::new("pack")
                        .effect(effect)
                        .heartbeat_timeout(heartbeat),
                )
                .step(Step::new("record").input("pack")),
        )?;
    }
    Ok((owner, seen))
}

fn seen(seen: &Seen, run: RunId) -> Vec<Vec<u8>> {
    seen.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|(r, _)| *r == run)
        .map(|(_, v)| v.clone())
        .collect()
}

#[test]
fn test_a_cut_at_every_frame_of_a_remote_task_records_its_step_once() -> R {
    let faults = (1..=12)
        .map(Fault::CutUp)
        .chain((1..=12).map(Fault::CutDown))
        .chain((2..=8).map(Fault::HoldDown));
    for fault in faults {
        for pipeline in ["work", "once"] {
            let log = Arc::new(SecurityLog::new());
            let (owner, recorded) = sim_owner(&log, Duration::from_millis(200))?;
            let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::new([fault])));
            let _dials = Dials(Arc::clone(&sim));
            let w = sim_worker(&sim)?;
            let effects = Arc::new(Mutex::new(0u32));
            let e = Arc::clone(&effects);
            w.handler("pack", move |ctx| {
                *e.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
                let mut out = b"packed:".to_vec();
                out.extend_from_slice(ctx.input());
                ctx.set_output(&out)?;
                Ok(())
            })?;
            let run = owner.emit(&format!("{pipeline}.in"), b"x")?.runs[0];
            let end = ended(&owner, run)?;
            let n = *effects
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let what = format!("{fault:?} {pipeline}: {end:?}, {n} effects");
            match (pipeline, end) {
                (_, RunStatus::Completed) => {
                    // Recorded once, with the output of an attempt that ran.
                    assert_eq!(seen(&recorded, run), vec![b"packed:x".to_vec()], "{what}");
                    assert!(n >= 1, "{what}");
                }
                // A lost at-most-once step whose effect may have happened.
                ("once", RunStatus::DeadLettered) => {}
                _ => return Err(what.into()),
            }
            if pipeline == "once" {
                assert!(n <= 1, "{what}");
            }
            assert!(log.signals().is_empty(), "{what}: {:?}", log.signals());
            w.shutdown(Duration::from_secs(1))?;
            owner.shutdown(Duration::from_secs(1))?;
        }
    }
    Ok(())
}

#[test]
fn test_a_split_fences_the_far_side_and_its_late_result_is_dropped() -> R {
    let log = Arc::new(SecurityLog::new());
    let (owner, recorded) = sim_owner(&log, Duration::from_millis(300))?;
    let sim = Arc::new(Sim::new(
        sim_host_beating(&owner, &log, Duration::from_millis(50)),
        Script::default(),
    ));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let started = Arc::new(Mutex::new(false));
    let fenced = Arc::new(Mutex::new(false));
    let (s, f) = (Arc::clone(&started), Arc::clone(&fenced));
    w.handler("pack", move |ctx| {
        // A lost task is sent again as the same attempt: count runs here.
        {
            let mut first = s.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if *first {
                drop(first);
                ctx.set_output(b"fresh")?;
                return Ok(());
            }
            *first = true;
        }
        let start = Instant::now();
        while ctx.heartbeat().is_ok() {
            if start.elapsed() > Duration::from_secs(5) {
                return Err(StepError::permanent("never fenced"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(ctx.is_fenced());
        *f.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        // Its result is dropped: the attempt no longer holds the step.
        ctx.set_output(b"stale")?;
        Ok(())
    })?;
    let run = owner.emit("work.in", b"")?.runs[0];
    wait("the first attempt", || {
        *started
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    })?;
    sim.split(true);
    wait("the worker to fence its task", || {
        *fenced
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    })?;
    sim.split(false);
    let end = ended(&owner, run)?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(end, RunStatus::Completed, "{d:?}");
    assert_eq!(seen(&recorded, run), vec![b"fresh".to_vec()]);
    // The far side of the split answered no probe.
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Dead], "{d:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A host that holds the `EffectStarted` of the first task it sees (resends
/// after a reconnect included) until `released`, which the test sets once
/// the engine has judged that task; at most 10 s. Marks of later tasks pass
/// at once, so no later copy's lease can lapse while its mark is held. It
/// counts no arrivals, so the engine does not know of a mark until it lets
/// it through: as if it were held on the network, not by the engine.
struct LateMark {
    host: Arc<dyn Host>,
    released: Arc<std::sync::atomic::AtomicBool>,
    first: Mutex<Option<u64>>,
}

impl Host for LateMark {
    fn welcome(&self) -> (u32, u32, crate::pipeline::Policy) {
        self.host.welcome()
    }
    fn keys(&self) -> &std::collections::HashMap<u32, Arc<PeerKey>> {
        self.host.keys()
    }
    fn remote_define(&self) -> bool {
        self.host.remote_define()
    }
    fn report(&self, refusal: &super::door::LinkRefusal) {
        self.host.report(refusal);
    }
    fn run(&self, job: Job, key: &PeerKey, peer: Option<std::net::SocketAddr>, out: &mut Vec<u8>) {
        let held = match &job {
            Job::Task {
                ask: OwnedAsk::EffectStarted,
                task,
                ..
            } => {
                let mut first = self
                    .first
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *first.get_or_insert(task.token.get()) == task.token.get()
            }
            _ => false,
        };
        if held {
            let start = Instant::now();
            while !self.released.load(std::sync::atomic::Ordering::Acquire)
                && start.elapsed() < Duration::from_secs(10)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        self.host.run(job, key, peer, out);
    }
    fn watch(&self, sink: Box<dyn FnMut(&crate::MonitorEvent) + Send>) -> Box<dyn Send> {
        self.host.watch(sink)
    }
    fn serve(
        &self,
        key: &PeerKey,
        capacity: u32,
        handlers: &[&str],
        instance: Option<&str>,
        sink: Arc<dyn crate::engine::serving::TaskSink>,
    ) -> Option<(u64, Box<dyn Send>)> {
        self.host.serve(key, capacity, handlers, instance, sink)
    }
    fn heartbeat(
        &self,
        from: u64,
        task: &TaskRef,
        progress: Option<u64>,
        key: &PeerKey,
        peer: Option<std::net::SocketAddr>,
    ) {
        self.host.heartbeat(from, task, progress, key, peer);
    }
    fn probed(&self, from: u64, nonce: u64, tokens: &[crate::Token]) {
        self.host.probed(from, nonce, tokens);
    }
}

/// An at-most-once handler waits for its start to be recorded: when the
/// engine refuses the mark (it arrives after the task was judged lost),
/// the handler does not run, and the task sent again runs it once. Only
/// the first copy's mark is held: a later copy whose mark was held past its
/// lease would be found running with its start recorded, and dead-lettered
/// as outcome unknown, as the next test shows.
#[test]
fn test_an_at_most_once_handler_waits_for_its_mark() -> R {
    let log = Arc::new(SecurityLog::new());
    let (owner, recorded) = sim_owner(&log, Duration::from_millis(150))?;
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let host: Arc<dyn Host> = Arc::new(LateMark {
        host: sim_host(&owner, &log),
        released: Arc::clone(&released),
        first: Mutex::new(None),
    });
    let sim = Arc::new(Sim::new(host, Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let runs = Arc::new(Mutex::new(0u32));
    let r = Arc::clone(&runs);
    w.handler("pack", move |ctx| {
        *r.lock().unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        ctx.set_output(b"once")?;
        Ok(())
    })?;
    let run = owner.emit("once.in", b"")?.runs[0];
    // The marks are let through once the first task is judged: its mark is
    // then refused, and the copy sent again is marked. The simulated network
    // runs the host's jobs on the connection's own thread, so while a mark
    // is held the engine reads nothing from it and the probe goes
    // unanswered: dead, here (over TCP, frozen).
    wait("the task to be judged", || {
        owner
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .is_some_and(|d| !d.steps[0].verdicts.is_empty())
    })?;
    released.store(true, std::sync::atomic::Ordering::Release);
    let end = ended(&owner, run)?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(end, RunStatus::Completed, "{d:?}");
    let verdicts = &d.steps[0].verdicts;
    assert!(
        !verdicts.is_empty()
            && verdicts.iter().all(|v| matches!(
                v,
                crate::Verdict::Dead | crate::Verdict::Frozen | crate::Verdict::Lost
            )),
        "{d:?}"
    );
    // Every refused mark has been answered by now.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        *runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        1,
        "the handler ran without its mark"
    );
    assert_eq!(seen(&recorded, run), vec![b"once".to_vec()]);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The other order, forced: an at-most-once task's start is recorded, then
/// its lease lapses and the probe finds it running. Its effect may have
/// happened, so the run is dead-lettered as outcome unknown, and the step
/// is never sent again.
#[test]
fn test_an_at_most_once_task_found_running_after_its_mark_is_dead_lettered_as_unknown() -> R {
    let log = Arc::new(SecurityLog::new());
    // A window the monitor's own sweeps never reach: the test sweeps.
    let (owner, _recorded) = sim_owner(&log, Duration::from_secs(60))?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["pack".to_owned()], catch.clone());
    let run = owner.emit("once.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    assert!(matches!(
        c.task_request(|req, out| Msg::Hold { req, task: t }.encode(out)),
        Ok(Reply::Held { holds: true, .. })
    ));
    let r = c.task_request(|req, out| Msg::EffectStarted { req, task: t }.encode(out));
    assert_eq!(status(r)?, Status::Recorded);
    let inner = owner.inner();
    let lapsed = inner.mono().saturating_add(60_001);
    let asked = catch.probes().len();
    let _ = inner.remote_sweep(lapsed);
    wait("the probe", || catch.probes().len() > asked)?;
    let nonce = catch.probes()[asked];
    assert!(c.send_now(&Msg::ProbeReply {
        nonce,
        tokens: vec![t.token],
    }));
    wait("the verdict", || {
        let _ = inner.remote_sweep(lapsed);
        owner
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .is_some_and(|d| d.status != RunStatus::Running)
    })?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::DeadLettered, "{d:?}");
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Frozen], "{d:?}");
    let dead = owner.dead_letters().list()?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].kind, crate::DeadLetterKind::EffectUnknown);
    assert_eq!(catch.got().len(), 1, "the step was sent again");
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// One run of a step with no replacement left. Its worker lists the task
/// when it is probed, and `asked` to hold it before or not. How the run
/// ended, the step's verdicts, and how often the task was sent.
fn listed_when_probed(
    asked: bool,
) -> Result<(RunStatus, Vec<crate::Verdict>, usize), Box<dyn std::error::Error>> {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_secs(1))
                .max_replacements(0),
        ),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let first = catch.got()[0];
    if asked {
        assert!(hold(&c, first)?);
    }
    let answered = std::cell::Cell::new(catch.probes().len());
    wait("the verdict", || {
        let told = catch.cancels().contains(&first);
        let probes = catch.probes();
        for nonce in &probes[answered.get()..] {
            let tokens = if told { Vec::new() } else { vec![first.token] };
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens,
            });
        }
        answered.set(probes.len());
        let ended = owner.monitor().run(run).ok().flatten();
        catch.got().len() > 1 || ended.is_some_and(|d| d.status != RunStatus::Running)
    })?;
    // Its request to hold it comes now, and its handler never runs.
    assert!(!hold(&c, first)?, "the engine let it run after all");
    if let Some(next) = catch.got().get(1) {
        assert!(hold(&c, *next)?);
        assert_eq!(status(complete(&c, *next))?, Status::Recorded);
    }
    let end = ended(&owner, run)?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    let sent = catch.got().len();
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok((end, d.steps[0].verdicts.clone(), sent))
}

/// A task listed by its worker before the worker asked to hold it never
/// ran: it is sent again and counts nothing, so a step with no replacement
/// left completes.
#[test]
fn test_a_task_listed_before_its_worker_asked_for_it_counts_nothing() -> R {
    assert_eq!(
        listed_when_probed(false)?,
        (RunStatus::Completed, Vec::new(), 2)
    );
    Ok(())
}

/// A task its worker did ask for, and that says nothing, is frozen: it
/// counts, as before.
#[test]
fn test_a_task_listed_after_its_worker_asked_for_it_is_frozen() -> R {
    assert_eq!(
        listed_when_probed(true)?,
        (RunStatus::DeadLettered, vec![crate::Verdict::Frozen], 1)
    );
    Ok(())
}

// --------------------------------------------- an engine restart

/// A durable owner in `dir`, listening, with a `p` pipeline for `h`.
fn durable(
    dir: &std::path::Path,
    log: &Arc<SecurityLog>,
) -> Result<Engine, Box<dyn std::error::Error>> {
    let owner = crate::test_net::listening(|| {
        crate::ledger::tests::reopened(|| {
            Engine::builder()
                .dir(dir)
                .workers(1)
                .health_every(Duration::from_millis(20))
                .listen("127.0.0.1:0")
                .peer_key(worker_key())
                .security_sink(log.clone())
                .build()
        })
    })?;
    owner.pipeline(Pipeline::new("p").on("p.in").step(Step::new("h")))?;
    Ok(owner)
}

/// A raw client serving `h` to `owner`, and the tasks it is pushed.
fn serving(owner: &Engine) -> Result<(Client, Arc<Catch>), Box<dyn std::error::Error>> {
    let c = raw(owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    Ok((c, catch))
}

#[test]
fn test_a_result_resent_after_an_engine_restart_is_already_once_recorded() -> R {
    let dir = crate::ledger::tests::TempDir::new("worker-restart-already");
    let log = Arc::new(SecurityLog::new());
    let owner = durable(dir.path(), &log)?;
    let (c, catch) = serving(&owner)?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    assert_eq!(status(complete(&c, t))?, Status::Recorded);
    c.close();
    // The answer was lost, and the engine restarted: the resend reaches an
    // engine that knows nothing of the lease, and is told it was recorded.
    owner.shutdown(Duration::from_secs(1))?;
    let owner = durable(dir.path(), &log)?;
    let (c, _) = serving(&owner)?;
    assert_eq!(status(complete(&c, t))?, Status::Already);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    assert!(log.signals().is_empty(), "{:?}", log.signals());
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_failure_resent_after_an_engine_restart_is_already_once_recorded() -> R {
    // With and without a compaction before the restart: a snapshot keeps
    // the attempt each failure was recorded for.
    for compact in [false, true] {
        let dir = crate::ledger::tests::TempDir::new("worker-restart-failed");
        let log = Arc::new(SecurityLog::new());
        let owner = durable(dir.path(), &log)?;
        let (c, catch) = serving(&owner)?;
        let run = owner.emit("p.in", b"")?.runs[0];
        wait("the task", || !catch.got().is_empty())?;
        let t = catch.got()[0];
        let fail = |c: &Client| {
            c.task_request(|req, out| {
                Msg::Fail {
                    req,
                    task: t,
                    kind: FailKind::Permanent,
                    reason: "for good",
                }
                .encode(out)
            })
        };
        assert_eq!(status(fail(&c))?, Status::Recorded);
        assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);
        c.close();
        if compact {
            owner.inner().compact()?;
        }
        // The answer was lost, and the engine restarted: the resend is told
        // the failure was recorded, not refused.
        owner.shutdown(Duration::from_secs(1))?;
        let owner = durable(dir.path(), &log)?;
        let (c, _) = serving(&owner)?;
        assert_eq!(status(fail(&c))?, Status::Already, "compact {compact}");
        assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);
        assert!(log.signals().is_empty(), "{:?}", log.signals());
        c.close();
        owner.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

#[test]
fn test_a_result_from_before_an_engine_restart_is_refused_and_the_step_runs_again() -> R {
    let dir = crate::ledger::tests::TempDir::new("worker-restart-refused");
    let log = Arc::new(SecurityLog::new());
    let owner = durable(dir.path(), &log)?;
    let (c, catch) = serving(&owner)?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let old = catch.got()[0];
    c.close();
    // The engine restarts before the result was recorded.
    owner.shutdown(Duration::from_secs(1))?;
    let owner = durable(dir.path(), &log)?;
    let (c, catch) = serving(&owner)?;
    wait("the task again", || !catch.got().is_empty())?;
    let new = catch.got()[0];
    assert_ne!(old.token, new.token);
    assert_eq!(status(complete(&c, old))?, Status::Refused);
    assert_eq!(status(complete(&c, new))?, Status::Recorded);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_worker_keeps_its_result_across_an_engine_restart_and_drops_it_when_refused() -> R {
    let dir = crate::ledger::tests::TempDir::new("worker-restart-held");
    let log = Arc::new(SecurityLog::new());
    let owner = durable(dir.path(), &log)?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let runs = Arc::new(Mutex::new(0u32));
    let gate = Arc::new((Mutex::new(false), crate::locks::Condvar::new()));
    let (n, g) = (Arc::clone(&runs), Arc::clone(&gate));
    w.handler("h", move |ctx| {
        let first = {
            let mut n = n.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *n += 1;
            *n == 1
        };
        if first {
            // Held until the engine has restarted.
            let (open, cv) = &*g;
            let mut o = open
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while !*o {
                o = cv
                    .wait(o)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
            ctx.set_output(b"before")?;
        } else {
            ctx.set_output(b"after")?;
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the first run", || {
        *runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            == 1
    })?;
    owner.shutdown(Duration::from_secs(1))?;
    let owner = durable(dir.path(), &log)?;
    sim.host(sim_host(&owner, &log));
    // The worker reconnects and serves again; the recovered step comes to
    // it with a new token. The first result then reaches the new engine,
    // which refuses it.
    wait("the second run", || {
        *runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            == 2
    })?;
    {
        let (open, cv) = &*gate;
        *open
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        cv.notify_all();
    }
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].state, crate::StepStatus::Done, "{d:?}");
    assert!(log.signals().is_empty(), "{:?}", log.signals());
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// R-3 (D-072), over loopback TCP: a one-step run on a remote worker, from
/// the emit to the run finishing at the engine (dispatch, the task pushed,
/// the handler, `Complete` recorded and answered), against the same run on
/// one of the engine's own workers. Memory ledger, an empty handler, one
/// run at a time (latency) and 8 workers with 20,000 runs in flight
/// (throughput). B-4 is the inline run with no worker hand-off at all.
/// Nine rounds alternating; medians. Release build, pinned:
/// `cargo test --release --features remote --lib bench_r3 -- --ignored --nocapture`.
#[test]
#[ignore = "a benchmark: run it in release, pinned"]
fn bench_r3_one_step_run_on_a_remote_worker() -> R {
    use std::sync::mpsc;

    const ONE: u32 = 2_000;
    const MANY: u32 = 20_000;
    let log = Arc::new(SecurityLog::new());
    // Remote: the engine serves "r" to a connected engine.
    let far = Engine::builder()
        .memory()
        .workers(1)
        .listen("127.0.0.1:0")
        .peer_key(worker_key())
        .security_sink(log.clone())
        .build()?;
    far.pipeline(
        Pipeline::new("r")
            .on("bench.r")
            .step(Step::new("a").run("r")),
    )?;
    let w = worker(&far, 8)?;
    w.handler("r", |_| Ok(()))?;
    // Local: the same run on the engine's own workers.
    let near = Engine::builder().memory().workers(8).build()?;
    near.handler("r", |_| Ok(()))?;
    near.pipeline(
        Pipeline::new("r")
            .on("bench.r")
            .step(Step::new("a").run("r")),
    )?;
    let finished = |engine: &Engine| {
        let (tx, rx) = mpsc::channel();
        let h = engine.monitor().watch(move |e: &crate::MonitorEvent| {
            if matches!(e, crate::MonitorEvent::RunFinished { .. }) {
                let _ = tx.send(());
            }
        });
        (h, rx)
    };
    let (_fh, far_done) = finished(&far);
    let (_nh, near_done) = finished(&near);
    // Warm both up.
    for (e, rx) in [(&far, &far_done), (&near, &near_done)] {
        for i in 0..100u64 {
            e.emit("bench.r", &i.to_le_bytes())?;
        }
        for _ in 0..100 {
            rx.recv_timeout(Duration::from_secs(10))?;
        }
    }
    let mut res: [Vec<f64>; 4] = Default::default();
    for round in 0..9 {
        let order: [usize; 4] = if round % 2 == 0 {
            [0, 1, 2, 3]
        } else {
            [3, 2, 1, 0]
        };
        for which in order {
            let (e, rx) = if which % 2 == 0 {
                (&near, &near_done)
            } else {
                (&far, &far_done)
            };
            let start = Instant::now();
            let n = if which < 2 {
                for i in 0..ONE {
                    e.emit("bench.r", &i.to_le_bytes())?;
                    rx.recv_timeout(Duration::from_secs(10))?;
                }
                ONE
            } else {
                for i in 0..MANY {
                    e.emit("bench.r", &i.to_le_bytes())?;
                }
                for _ in 0..MANY {
                    rx.recv_timeout(Duration::from_secs(30))?;
                }
                MANY
            };
            res[which].push(start.elapsed().as_nanos() as f64 / f64::from(n));
        }
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        (v[v.len() / 2], v[0], v[v.len() - 1])
    };
    let [mut a, mut b, mut c, mut d] = res;
    let (a, b, c, d) = (
        median(&mut a),
        median(&mut b),
        median(&mut c),
        median(&mut d),
    );
    println!(
        "R-3 one run at a time, local worker:  {:>9.0} ns/run ({:.0} to {:.0})",
        a.0, a.1, a.2
    );
    println!(
        "R-3 one run at a time, remote worker: {:>9.0} ns/run ({:.0} to {:.0}), {:.1}x local",
        b.0,
        b.1,
        b.2,
        b.0 / a.0
    );
    println!(
        "R-3 8 workers, {MANY} in flight, local:  {:>9.0} ns/run ({:.0} to {:.0})",
        c.0, c.1, c.2
    );
    println!(
        "R-3 8 workers, {MANY} in flight, remote: {:>9.0} ns/run ({:.0} to {:.0}), {:.1}x local",
        d.0,
        d.1,
        d.2,
        d.0 / c.0
    );
    w.shutdown(Duration::from_secs(1))?;
    far.shutdown(Duration::from_secs(1))?;
    near.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------------------------- verdicts

/// The verdicts on the first step of `run`, once there are `n`.
fn verdicts_of(
    owner: &Engine,
    run: RunId,
    n: usize,
) -> Result<Vec<crate::Verdict>, Box<dyn std::error::Error>> {
    wait("the verdicts", || {
        owner
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .is_some_and(|d| d.steps[0].verdicts.len() >= n)
    })?;
    Ok(owner.monitor().run(run)?.ok_or("no run")?.steps[0]
        .verdicts
        .clone())
}

#[test]
fn test_a_probe_answer_judges_a_held_task_frozen_and_a_missing_one_lost() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(2, vec!["h".to_owned()], catch.clone());
    let held = owner.emit("p.in", b"1")?.runs[0];
    let missing = owner.emit("p.in", b"2")?.runs[0];
    wait("both tasks", || catch.got().len() >= 2)?;
    let first: Vec<TaskRef> = catch.got();
    // Both started: a task never asked about is taken back, not judged.
    for t in &first {
        assert!(hold(&c, *t)?);
    }
    let token_of = |run: RunId| first.iter().find(|t| t.run == run).map(|t| t.token);
    let kept = token_of(held).ok_or("no task for the first run")?;
    // Answer every probe: the worker runs the first run's task only.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    wait("both verdicts", || {
        let probes = catch.probes();
        let done = answered.load(std::sync::atomic::Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: vec![kept],
            });
        }
        answered.store(probes.len(), std::sync::atomic::Ordering::Relaxed);
        [held, missing].iter().all(|r| {
            owner
                .monitor()
                .run(*r)
                .ok()
                .flatten()
                .is_some_and(|d| !d.steps[0].verdicts.is_empty())
        })
    })?;
    assert_eq!(verdicts_of(&owner, held, 1)?, vec![crate::Verdict::Frozen]);
    assert_eq!(verdicts_of(&owner, missing, 1)?, vec![crate::Verdict::Lost]);
    // Each was told to stop, and each is sent again under a new token.
    wait("the cancels", || catch.cancels().len() >= 2)?;
    let cancelled: Vec<u64> = catch.cancels().iter().map(|t| t.token.get()).collect();
    for t in &first {
        assert!(cancelled.contains(&t.token.get()), "no cancel for {t:?}");
    }
    // The first run's task holds its room until the worker no longer
    // runs it: told to stop, it says so at the next probe.
    wait("the tasks sent again", || {
        let probes = catch.probes();
        let done = answered.load(std::sync::atomic::Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), std::sync::atomic::Ordering::Relaxed);
        catch.got().len() >= 4
    })?;
    for t in catch.got().into_iter().skip(2) {
        assert_eq!(status(complete(&c, t))?, Status::Recorded);
    }
    assert_eq!(ended(&owner, held)?, RunStatus::Completed);
    assert_eq!(ended(&owner, missing)?, RunStatus::Completed);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A task the worker never asked to hold never ran its handler: missing
/// from the probe's answer, it is taken back and sent again under a new
/// token, and nothing counts against the poison limit (here 0). The
/// connection that lost it is given nothing for a window, so the task goes
/// to the other worker, which runs it.
#[test]
fn test_a_task_never_asked_for_is_sent_again_without_counting() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_millis(200))
                .max_replacements(0),
        ),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    // Its first probe goes unanswered, so it takes tasks after 200 ms.
    wait("the raw worker to take tasks", || {
        owner
            .monitor()
            .snapshot()
            .is_ok_and(|s| s.remote_workers.len() == 1 && catch.probes().len() == 1)
    })?;
    std::thread::sleep(Duration::from_millis(300));
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let first = catch.got()[0];
    let w = worker(&owner, 1)?;
    w.handler("h", |_| Ok(()))?;
    // Every probe is answered: it runs nothing.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    wait("the run", || {
        let probes = catch.probes();
        let done = answered.load(std::sync::atomic::Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), std::sync::atomic::Ordering::Relaxed);
        owner
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .is_some_and(|d| d.status != RunStatus::Running)
    })?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Completed, "{d:?}");
    assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
    // Told to stop the copy it never started, which may not start now.
    wait("the cancel", || {
        catch.cancels().iter().any(|t| t.token == first.token)
    })?;
    assert!(!hold(&c, first)?);
    w.shutdown(Duration::from_secs(1))?;
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// Says the client's worker started the at-most-once handler of `task`.
fn effect_started(c: &Client, task: TaskRef) -> Result<Status, String> {
    status(c.task_request(|req, out| Msg::EffectStarted { req, task }.encode(out)))
}

/// A worker that stops says it serves nothing, and answers which tasks it
/// runs. An at-most-once step's request to start crosses that answer, both
/// ways: the engine has it before the answer, and the handler runs there,
/// once, or after it has taken the task back, and it is refused, so the
/// handler runs elsewhere, once. The leases are far from their end
/// throughout, and nothing counts against the steps (their limit is 0).
#[test]
fn test_a_start_that_crosses_a_stopping_workers_answer_runs_once() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner_probing(&log, worker_key, Duration::from_secs(10))?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("pay")
                .heartbeat_timeout(Duration::from_secs(60))
                .max_replacements(0)
                .effect(crate::Effect::AtMostOnce),
        ),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    let answer = |n: usize| -> R {
        wait("the question", || catch.probes().len() >= n)?;
        let nonce = catch.probes()[n - 1];
        let tokens = Vec::new();
        assert!(c.send_now(&Msg::ProbeReply { nonce, tokens }));
        Ok(())
    };
    c.serve(2, vec!["pay".to_owned()], catch.clone());
    answer(1)?;
    let mut runs = Vec::new();
    for _ in 0..2 {
        runs.push(owner.emit("p.in", b"")?.runs[0]);
    }
    wait("both tasks", || catch.got().len() == 2)?;
    let (early, late) = (catch.got()[0], catch.got()[1]);

    // It stops. The first task's thread has just taken it, so the answer
    // does not list it; its request is there before the answer all the same.
    c.serve(2, Vec::new(), catch.clone());
    wait("the question", || catch.probes().len() == 2)?;
    assert!(hold(&c, early)?);
    answer(2)?;
    let elsewhere = Arc::new(Mutex::new(Vec::new()));
    let w = worker(&owner, 2)?;
    let seen = Arc::clone(&elsewhere);
    w.handler("pay", move |ctx| {
        seen.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(ctx.run_id());
        Ok(())
    })?;
    // The second task runs on the other worker long before its lease ends.
    assert_eq!(ended(&owner, late.run)?, RunStatus::Completed);
    // Its first worker's request comes after that: it must not start.
    assert!(!hold(&c, late)?);
    assert_eq!(effect_started(&c, late)?, Status::Refused);
    // The first one's handler runs where it asked to.
    assert_eq!(effect_started(&c, early)?, Status::Recorded);
    assert_eq!(status(complete(&c, early))?, Status::Recorded);
    assert_eq!(ended(&owner, early.run)?, RunStatus::Completed);
    let elsewhere = elsewhere
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert_eq!(elsewhere, [late.run]);
    for run in runs {
        let d = owner.monitor().run(run)?.ok_or("no run")?;
        assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
        assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    }
    c.close();
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The same with workers as they are. One stops with a task in hand while
/// events pour in, so tasks reach it as it stops and are dropped there. Every
/// run ends all the same, long before a lease could.
#[test]
fn test_tasks_that_reach_a_stopping_worker_run_elsewhere_at_once() -> R {
    const ROUNDS: usize = 20;
    let log = Arc::new(SecurityLog::new());
    let owner = owner_probing(&log, worker_key, Duration::from_secs(10))?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_secs(60))
                .max_replacements(0),
        ),
    )?;
    let stays = worker(&owner, 1)?;
    stays.handler("h", |_| Ok(()))?;
    let mut runs = Vec::new();
    for _ in 0..ROUNDS {
        let stops = worker(&owner, 4)?;
        let (in_hand, taken) = std::sync::mpsc::channel();
        let (go, gate) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(Some(gate));
        stops.handler("h", move |_| {
            let first = gate
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(gate) = first {
                let _ = in_hand.send(());
                let _ = gate.recv_timeout(Duration::from_secs(20));
            }
            Ok(())
        })?;
        while taken.try_recv().is_err() {
            runs.push(owner.emit("p.in", b"")?.runs[0]);
        }
        let stopping = std::thread::spawn(move || stops.shutdown(Duration::from_secs(20)));
        for _ in 0..40 {
            runs.push(owner.emit("p.in", b"")?.runs[0]);
        }
        go.send(())?;
        let _ = stopping.join().map_err(|_| "the shutdown panicked")??;
    }
    for run in runs {
        assert_eq!(ended(&owner, run)?, RunStatus::Completed);
        let d = owner.monitor().run(run)?.ok_or("no run")?;
        assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
    }
    stays.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The link of a worker with two threads goes just as the result of one of
/// its two tasks is recorded. It has no answer yet, so it lists both on its
/// next connection. One thread is free: the next task goes to it, while the
/// other still runs.
#[test]
fn test_a_worker_back_with_a_finished_task_is_given_the_next_one() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_secs(60))),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(2, vec!["h".to_owned()], catch.clone());
    for _ in 0..2 {
        owner.emit("p.in", b"")?;
    }
    wait("both tasks", || catch.got().len() == 2)?;
    let (over, runs) = (catch.got()[0], catch.got()[1]);
    for t in [over, runs] {
        assert!(hold(&c, t)?);
    }
    assert_eq!(status(complete(&c, over))?, Status::Recorded);
    c.close();

    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(2, vec!["h".to_owned()], catch.clone());
    wait("the question", || !catch.probes().is_empty())?;
    assert!(c.send_now(&Msg::ProbeReply {
        nonce: catch.probes()[0],
        tokens: vec![over.token, runs.token],
    }));
    // Told so when it sends the result again.
    assert_eq!(status(complete(&c, over))?, Status::Already);
    owner.emit("p.in", b"")?;
    wait("the next task", || !catch.got().is_empty())?;
    let next = catch.got()[0];
    assert!(hold(&c, next)?);
    for t in [next, runs] {
        assert_eq!(status(complete(&c, t))?, Status::Recorded);
        assert_eq!(ended(&owner, t.run)?, RunStatus::Completed);
    }
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A remote task taken back because it never started goes out again at
/// once, and nothing else does: here `c`, which follows `a`, waits for
/// `a`'s result to be durable. Through 0.7.1 the take-back
/// started every ready step of the run, `c` among them, on a result that a
/// crash could lose.
#[test]
fn test_a_task_taken_back_starts_no_other_step_before_its_cause_is_durable() -> R {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = crate::ledger::tests::TempDir::new("withdraw-sibling");
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(2)
            .health_every(Duration::from_millis(20))
            .probe_timeout(Duration::from_millis(200))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
    let gate = Arc::new(AtomicBool::new(false));
    {
        let (tx, gate) = (Mutex::new(tx.clone()), Arc::clone(&gate));
        owner.handler("a", move |_| {
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send("a");
            while !gate.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        })?;
    }
    {
        let tx = Mutex::new(tx);
        owner.handler("c", move |_| {
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send("c");
            Ok(())
        })?;
    }
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["b".to_owned()], catch.clone());
    // Its first probe goes unanswered, so it takes tasks after 200 ms.
    wait("the raw worker to take tasks", || {
        owner
            .monitor()
            .snapshot()
            .is_ok_and(|s| s.remote_workers.len() == 1 && catch.probes().len() == 1)
    })?;
    std::thread::sleep(Duration::from_millis(300));
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("a"))
            .step(
                Step::new("b")
                    .after([])
                    .heartbeat_timeout(Duration::from_millis(400)),
            )
            .step(Step::new("c").after(["a"])),
    )?;
    let run = owner.emit("p.in", b"")?.runs[0];
    assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "a");
    wait("b on the raw worker", || !catch.got().is_empty())?;
    let first = catch.got()[0];
    owner.inner().settle()?;
    let inner = Arc::clone(owner.inner());
    let hold = inner.ledger_hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, |e| {
        matches!(e, crate::ledger::entry::Entry::StepCompleted { .. })
    });
    gate.store(true, Ordering::Release);
    hold.wait_held();
    // Every probe is answered: it runs nothing, so `b` is taken back.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    wait("b to be taken back", || {
        let probes = catch.probes();
        let done = answered.load(Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), Ordering::Relaxed);
        catch.cancels().iter().any(|t| t.token == first.token)
    })?;
    let until = Instant::now() + Duration::from_secs(2);
    let mut started_c = false;
    while !started_c && Instant::now() < until {
        started_c = rx
            .recv_timeout(Duration::from_millis(50))
            .is_ok_and(|n| n == "c");
    }
    let early = std::mem::take(
        &mut *inner
            .early
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    let verdicts = owner.monitor().run(run)?.ok_or("no run")?.steps[1]
        .verdicts
        .clone();
    drop(held);
    c.close();
    let _ = owner.shutdown(Duration::ZERO);
    drop(inner);
    assert!(
        verdicts.is_empty(),
        "b was fenced, not taken back: {verdicts:?}"
    );
    assert!(
        !started_c,
        "c ran on a result that was never recorded: {early:#?}"
    );
    assert!(early.is_empty(), "{early:#?}");
    Ok(())
}

/// A remote task taken back because it never started is the last thing its
/// failed run waited for: the compensation this makes ready waits until the
/// failure that called for it is durable.
#[test]
fn test_a_task_taken_back_starts_no_compensation_before_its_failure_is_durable() -> R {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = crate::ledger::tests::TempDir::new("withdraw-undo");
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(2)
            .health_every(Duration::from_millis(20))
            .probe_timeout(Duration::from_millis(200))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    let (tx, rx) = std::sync::mpsc::channel::<&'static str>();
    let gate = Arc::new(AtomicBool::new(false));
    {
        let (tx, gate) = (Mutex::new(tx.clone()), Arc::clone(&gate));
        owner.handler("a", move |_| {
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send("a");
            while !gate.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(crate::StepError::permanent("no"))
        })?;
        owner.handler("pay", |_| Ok(()))?;
    }
    {
        let tx = Mutex::new(tx);
        owner.handler("c", move |_| {
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send("c");
            Ok(())
        })?;
    }
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["b".to_owned()], catch.clone());
    // Its first probe goes unanswered, so it takes tasks after 200 ms.
    wait("the raw worker to take tasks", || {
        owner
            .monitor()
            .snapshot()
            .is_ok_and(|s| s.remote_workers.len() == 1 && catch.probes().len() == 1)
    })?;
    std::thread::sleep(Duration::from_millis(300));
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("pay").compensate("c"))
            .step(Step::new("a"))
            .step(
                Step::new("b")
                    .after(["pay"])
                    .heartbeat_timeout(Duration::from_millis(400)),
            ),
    )?;
    let run = owner.emit("p.in", b"")?.runs[0];
    assert_eq!(rx.recv_timeout(Duration::from_secs(10))?, "a");
    wait("b on the raw worker", || !catch.got().is_empty())?;
    let first = catch.got()[0];
    owner.inner().settle()?;
    let inner = Arc::clone(owner.inner());
    let hold = inner.ledger_hold();
    let held = hold.armed_to_kill_when(crate::ledger::hold::Point::BeforeWrite, |e| {
        matches!(e, crate::ledger::entry::Entry::StepFailed { .. })
    });
    gate.store(true, Ordering::Release);
    hold.wait_held();
    // Every probe is answered: it runs nothing, so `b` is taken back.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    wait("b to be taken back", || {
        let probes = catch.probes();
        let done = answered.load(Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), Ordering::Relaxed);
        catch.cancels().iter().any(|t| t.token == first.token)
    })?;
    let until = Instant::now() + Duration::from_secs(2);
    let mut started_c = false;
    while !started_c && Instant::now() < until {
        started_c = rx
            .recv_timeout(Duration::from_millis(50))
            .is_ok_and(|n| n == "c");
    }
    let early = std::mem::take(
        &mut *inner
            .early
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    let verdicts = owner.monitor().run(run)?.ok_or("no run")?.steps[2]
        .verdicts
        .clone();
    drop(held);
    c.close();
    let _ = owner.shutdown(Duration::ZERO);
    drop(inner);
    assert!(
        verdicts.is_empty(),
        "b was fenced, not taken back: {verdicts:?}"
    );
    assert!(
        !started_c,
        "the refund ran for a failure that was never recorded: {early:#?}"
    );
    assert!(early.is_empty(), "{early:#?}");
    Ok(())
}

/// A task whose worker recorded a checkpoint without asking to hold it
/// has run: judged lost, it is fenced and counts against the poison limit
/// (here 0), so its run is dead-lettered at once instead of the task being
/// taken back as one that never started and sent again.
#[test]
fn test_a_task_that_recorded_without_asking_counts_when_lost() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_millis(150))
                .max_replacements(0),
        ),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    let r = c.task_request(|req, out| {
        Msg::Checkpoint {
            req,
            task: t,
            state: b"cp",
        }
        .encode(out)
    });
    assert_eq!(status(r)?, Status::Recorded);
    // Every probe is answered without the task: it is lost.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    wait("the run to end", || {
        let probes = catch.probes();
        let done = answered.load(std::sync::atomic::Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), std::sync::atomic::Ordering::Relaxed);
        owner
            .monitor()
            .run(run)
            .ok()
            .flatten()
            .is_some_and(|d| d.status != RunStatus::Running)
    })?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::DeadLettered, "{d:?}");
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Lost], "{d:?}");
    assert_eq!(catch.got().len(), 1, "copies sent");
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A worker that loses every task before it asks to hold it, as one ended
/// by the task's payload while decoding it: each copy is taken back without
/// counting until the step has been taken back 4 times in a row, and the
/// next counts, so the poison limit (here 0) ends the run.
#[test]
fn test_a_task_its_worker_always_loses_before_asking_ends_in_the_dead_letters() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_millis(100))
                .max_replacements(0),
        ),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    // Every probe is answered: it runs nothing.
    let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let start = Instant::now();
    loop {
        let probes = catch.probes();
        let done = answered.load(std::sync::atomic::Ordering::Relaxed);
        for nonce in probes.iter().skip(done) {
            let _ = c.send_now(&Msg::ProbeReply {
                nonce: *nonce,
                tokens: Vec::new(),
            });
        }
        answered.store(probes.len(), std::sync::atomic::Ordering::Relaxed);
        if owner
            .monitor()
            .run(run)?
            .is_some_and(|d| d.status != RunStatus::Running)
        {
            break;
        }
        if start.elapsed() > Duration::from_secs(60) {
            return Err(format!("still running after {} copies", catch.got().len()).into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::DeadLettered, "{d:?}");
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Lost], "{d:?}");
    assert_eq!(
        catch.got().len(),
        usize::try_from(crate::engine::serving::MAX_TAKEN_BACK)? + 1,
        "copies sent"
    );
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// One connection that takes the step's task and drops before its worker
/// asks to hold it, as a reconnect landing in that gap does; with `hold`,
/// it asks first and fails the attempt for a retry. Asserts the task came
/// with `verdicts` verdicts recorded on the step so far.
fn drop_before_asking(
    owner: &Engine,
    run: RunId,
    round: usize,
    verdicts: usize,
    hold_it: bool,
) -> R {
    let c = raw(owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    // Answers its greeting, so it takes the task at once.
    wait("the greeting", || !catch.probes().is_empty())?;
    let _ = c.send_now(&Msg::ProbeReply {
        nonce: catch.probes()[0],
        tokens: Vec::new(),
    });
    wait(&format!("the task, round {round}"), || {
        !catch.got().is_empty()
    })?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts.len(), verdicts, "round {round}: {d:?}");
    if hold_it {
        let t = catch.got()[0];
        assert!(hold(&c, t)?, "round {round}");
        let r = c.task_request(|req, out| {
            Msg::Fail {
                req,
                task: t,
                kind: FailKind::Retry,
                reason: "again",
            }
            .encode(out)
        });
        assert_eq!(status(r)?, Status::Recorded, "round {round}");
    }
    c.close();
    Ok(())
}

fn reconnect_owner(replacements: Option<u32>) -> Result<Engine, Box<dyn std::error::Error>> {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let step = Step::new("h")
        .heartbeat_timeout(Duration::from_millis(100))
        .retries(crate::pipeline::Retry::attempts(3));
    let step = match replacements {
        Some(n) => step.max_replacements(n),
        None => step,
    };
    owner.pipeline(Pipeline::new("p").on("p.in").step(step))?;
    Ok(owner)
}

/// Four reconnects in a row, each landing after the task was sent and
/// before its worker asked to hold it, count nothing; a fifth counts one
/// replacement. With the poison limit at 0 the run is dead-lettered at the
/// fifth; at the default it goes on, and the healthy worker that comes back
/// runs the step.
#[test]
fn test_four_reconnects_before_the_worker_asks_count_nothing_and_a_fifth_counts_one() -> R {
    let takes = usize::try_from(crate::engine::serving::MAX_TAKEN_BACK)?;
    assert_eq!(takes, 4);
    for limit in [Some(0), None] {
        let owner = reconnect_owner(limit)?;
        let run = owner.emit("p.in", b"")?.runs[0];
        for round in 0..=takes {
            drop_before_asking(&owner, run, round, 0, false)?;
        }
        wait("the fifth take judged", || {
            owner
                .monitor()
                .run(run)
                .ok()
                .flatten()
                .is_some_and(|d| d.steps[0].verdicts.len() == 1)
        })?;
        let d = owner.monitor().run(run)?.ok_or("no run")?;
        assert!(
            matches!(
                d.steps[0].verdicts[..],
                [crate::Verdict::Lost | crate::Verdict::Dead]
            ),
            "{limit:?}: {d:?}"
        );
        if limit == Some(0) {
            assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);
        } else {
            let w = worker(&owner, 1)?;
            w.handler("h", |_| Ok(()))?;
            assert_eq!(ended(&owner, run)?, RunStatus::Completed);
            let d = owner.monitor().run(run)?.ok_or("no run")?;
            assert_eq!(d.steps[0].verdicts.len(), 1, "{d:?}");
            w.shutdown(Duration::from_secs(1))?;
        }
        owner.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// A task its worker asks to hold sets the count back to nothing: four
/// reconnects, a fifth connection that holds the task and fails it for a
/// retry, four reconnects more, and the healthy worker on the tenth runs
/// the step. Never more than four in a row, so nothing counts, with the
/// poison limit at 0.
#[test]
fn test_a_hold_between_reconnects_sets_their_count_back() -> R {
    let owner = reconnect_owner(Some(0))?;
    let run = owner.emit("p.in", b"")?.runs[0];
    for round in 0..9 {
        drop_before_asking(&owner, run, round, 0, round == 4)?;
    }
    let w = worker(&owner, 1)?;
    w.handler("h", |_| Ok(()))?;
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_frozen_remote_handler_is_judged_frozen_and_its_step_runs_again() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("slow").heartbeat_timeout(Duration::from_millis(150))),
    )?;
    let w = worker(&owner, 2)?;
    let runs = Arc::new(Mutex::new(0u32));
    let again = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (r, a) = (Arc::clone(&runs), Arc::clone(&again));
    w.handler("slow", move |_| {
        let n = {
            let mut n = r.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *n += 1;
            *n
        };
        if n == 1 {
            // Frozen: sending nothing, and not looking at `is_fenced`, until
            // the step has run again. That attempt starts only once the
            // engine has judged this one, so every probe finds it running.
            // (A handler that returned as soon as the worker fenced it would
            // be gone before a late probe, and rightly judged `Lost`.)
            let start = Instant::now();
            while !a.load(std::sync::atomic::Ordering::SeqCst)
                && start.elapsed() < Duration::from_secs(10)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            return Err(StepError::permanent("the stale attempt's failure"));
        }
        a.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    // The worker answered the probe holding the task: frozen, not dead.
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Frozen], "{d:?}");
    assert_eq!(
        *runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        2
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_remote_heartbeats_without_progress_are_judged_stalled() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            // Only a silence of 2 s lapses the lease and gets the task
            // probed: well past a busy machine's pauses, so heartbeats keep
            // it and the unchanged progress is what is judged. (A stalled
            // task's connection is suspect for as long before the retry.)
            Step::new("spin")
                .heartbeat_timeout(Duration::from_secs(2))
                .stall_timeout(Duration::from_millis(200)),
        ),
    )?;
    let w = worker(&owner, 2)?;
    let runs = Arc::new(Mutex::new(0u32));
    let r = Arc::clone(&runs);
    w.handler("spin", move |ctx| {
        let n = {
            let mut n = r.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *n += 1;
            *n
        };
        if n == 1 {
            // Slow to start, as a worker on a busy machine can be, then
            // alive but stuck on the same row.
            std::thread::sleep(Duration::from_millis(400));
            let start = Instant::now();
            while ctx.progress(7).is_ok() && start.elapsed() < Duration::from_secs(5) {
                std::thread::sleep(Duration::from_millis(20));
            }
            return Ok(());
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Stalled], "{d:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_replacement_waiting_behind_its_fenced_attempt_is_not_judged_lost() -> R {
    // One worker thread. The first attempt is silent past its lease: the
    // probe finds it running, so it is judged frozen and replaced. Its
    // handler goes on for 2 s more and holds the thread. The replacement
    // waits in the engine until the worker no longer runs the first: it is
    // never sent to wait behind it, silent, to be judged lost there.
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("slow")
                .heartbeat_timeout(Duration::from_millis(300))
                .max_replacements(3),
        ),
    )?;
    let w = worker(&owner, 1)?;
    let calls = Arc::new(Mutex::new(0u32));
    let c = Arc::clone(&calls);
    w.handler("slow", move |_| {
        let n = {
            let mut n = c.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            *n += 1;
            *n
        };
        if n == 1 {
            std::thread::sleep(Duration::from_millis(2_500));
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    let status = ended(&owner, run)?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(status, RunStatus::Completed, "{d:?}");
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Frozen], "{d:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

const HOUR_MS: u64 = 3_600_000;

/// The engine and its worker on one machine that sleeps an hour, on a system
/// whose monotonic clock counts the sleep. The engine leaves the gap out and
/// does not judge the task; the worker's clock says its lease lapsed, so it
/// fences the task itself. The handler stops, the engine hears nothing more,
/// and the step is replaced once, a lease after the wake: not dead-lettered,
/// and the first attempt is not left running.
#[test]
fn test_a_worker_that_fences_itself_after_a_sleep_is_replaced_once() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("beat")
                .heartbeat_timeout(Duration::from_secs(1))
                .max_replacements(3),
        ),
    )?;
    let w = worker(&owner, 2)?;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (c, st) = (Arc::clone(&calls), Arc::clone(&stopped));
    w.handler("beat", move |ctx| {
        if c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(10) {
                if ctx.heartbeat().is_err() || ctx.is_fenced() {
                    st.store(true, std::sync::atomic::Ordering::SeqCst);
                    return Ok(());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the first attempt to start", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    std::thread::sleep(Duration::from_millis(200));
    owner.inner().jump(HOUR_MS);
    w.jump_worker(HOUR_MS);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Lost], "{d:?}");
    assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The engine's machine sleeps an hour; its remote workers' machines do
/// not. The workers beat throughout, and the engine judges nothing on
/// waking: the gap is left out of its clock.
#[test]
fn test_remote_workers_that_did_not_sleep_are_not_judged_when_the_engine_slept() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("beat")
                .heartbeat_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(60)),
        ),
    )?;
    let w = worker(&owner, 2)?;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = Arc::clone(&calls);
    w.handler("beat", move |ctx| {
        c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        for _ in 0..75 {
            ctx.heartbeat()?;
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the attempt to start", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    std::thread::sleep(Duration::from_millis(200));
    owner.inner().jump(HOUR_MS);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
    assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_worker_that_answers_no_probe_is_dead_and_reported_retired() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    assert!(hold(&c, catch.got()[0])?);
    assert_eq!(verdicts_of(&owner, run, 1)?, vec![crate::Verdict::Dead]);
    assert!(!catch.probes().is_empty(), "it was probed first");
    assert!(
        catch.cancels().is_empty(),
        "a dead worker is not told to stop"
    );
    // The sweep fences the task, which records the verdict, and reports the
    // worker retired after that: wait for the report too.
    wait("the worker reported retired", || {
        owner.monitor().snapshot().is_ok_and(|s| {
            s.retired.iter().any(|r| {
                r.verdict == crate::Verdict::Dead
                    && r.worker & crate::engine::serving::REMOTE_WORKER != 0
            })
        })
    })?;
    // The client reconnects; the step runs on its new connection.
    wait("the task sent again", || catch.got().len() >= 2)?;
    let again = catch.got()[1];
    assert_eq!(status(complete(&c, again))?, Status::Recorded);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_cancelled_run_tells_its_remote_worker_to_stop() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("long").heartbeat_timeout(Duration::from_secs(5))),
    )?;
    let w = worker(&owner, 1)?;
    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = Arc::new(Mutex::new(None::<Duration>));
    let (s, st) = (Arc::clone(&started), Arc::clone(&stopped));
    w.handler("long", move |ctx| {
        s.store(true, std::sync::atomic::Ordering::Release);
        let start = Instant::now();
        while ctx.heartbeat().is_ok() && start.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(10));
        }
        *st.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(start.elapsed());
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the handler", || {
        started.load(std::sync::atomic::Ordering::Acquire)
    })?;
    let at = Instant::now();
    owner.cancel(run)?;
    wait("the handler to see the cancel", || {
        stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    })?;
    // Well inside the 5 s lease: the engine told it, the worker did not
    // find out by itself.
    assert!(at.elapsed() < Duration::from_secs(2), "{:?}", at.elapsed());
    assert_eq!(ended(&owner, run)?, RunStatus::Cancelled);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_remote_worker_whose_failures_succeed_elsewhere_is_quarantined() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(Pipeline::new("p").on("p.in").step(Step::new("h").retries(
        Retry::attempts(50).backoff(Duration::from_millis(1), Duration::from_millis(1)),
    )))?;
    // Two workers serve "h": the bad one fails every task, the good one
    // runs each. Each task the bad one failed that then succeeds on the
    // good one marks it; at three it gets no more tasks.
    let bad = worker(&owner, 1)?;
    let bad_runs = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let b = Arc::clone(&bad_runs);
    bad.handler("h", move |_| {
        b.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(StepError::retry("this worker is broken"))
    })?;
    let good = worker(&owner, 1)?;
    good.handler("h", |_| Ok(()))?;
    // Each worker's Serve reaches the engine in its own time, so runs go
    // out one at a time until the quarantine shows: a fixed batch could all
    // run on the good worker before the bad one is serving.
    let quarantined = || {
        owner.monitor().snapshot().is_ok_and(|s| {
            s.retired.iter().any(|r| {
                r.verdict == crate::Verdict::Misbehaving
                    && r.worker & crate::engine::serving::REMOTE_WORKER != 0
            })
        })
    };
    let start = Instant::now();
    let mut i = 0u8;
    while !quarantined() {
        if start.elapsed() > Duration::from_secs(10) {
            return Err(format!(
                "not quarantined after {i} runs: {:?}",
                owner.monitor().snapshot()?.retired
            )
            .into());
        }
        let run = owner.emit("p.in", &[i])?.runs[0];
        assert_eq!(ended(&owner, run)?, RunStatus::Completed);
        i = i.wrapping_add(1);
    }
    // Quarantined for 10 minutes: no more tasks for the bad worker.
    let before = bad_runs.load(std::sync::atomic::Ordering::Relaxed);
    let more: Vec<RunId> = (0..6u8)
        .map(|i| owner.emit("p.in", &[100 + i]).map(|e| e.runs[0]))
        .collect::<Result<_, _>>()?;
    for run in &more {
        assert_eq!(ended(&owner, *run)?, RunStatus::Completed);
    }
    assert_eq!(bad_runs.load(std::sync::atomic::Ordering::Relaxed), before);
    bad.shutdown(Duration::from_secs(1))?;
    good.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_serving_connection_is_reported_joining_and_leaving_and_listed_in_the_snapshot() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s = Arc::clone(&seen);
    let _watch = owner.monitor().watch(move |e: &crate::MonitorEvent| {
        if matches!(
            e,
            crate::MonitorEvent::RemoteWorkerJoined { .. }
                | crate::MonitorEvent::RemoteWorkerLeft { .. }
        ) {
            s.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(e.clone());
        }
    });
    let w = worker(&owner, 3)?;
    w.handler("h", |_| Ok(()))?;
    let listed = || owner.monitor().snapshot().map(|s| s.remote_workers);
    wait("the worker listed", || listed().is_ok_and(|l| l.len() == 1))?;
    let l = listed()?;
    assert_eq!(l[0].key_id, 1);
    assert_eq!(l[0].handlers, ["h"]);
    assert_eq!(l[0].capacity, 3);
    assert_eq!(l[0].instance, std::env::var(crate::INSTANCE_ENV).ok());
    assert!(!l[0].suspect && !l[0].quarantined);
    let id = l[0].worker;
    assert_ne!(id & crate::engine::serving::REMOTE_WORKER, 0);
    // Shown in the snapshot's JSON too.
    let mut json = Vec::new();
    owner.monitor().snapshot()?.write_json(&mut json)?;
    let json = String::from_utf8(json)?;
    assert!(
        json.contains(&format!(
            "\"remote_workers\":[{{\"worker\":{id},\"key_id\":1,"
        )),
        "{json}"
    );
    w.shutdown(Duration::from_secs(1))?;
    wait("the worker gone", || listed().is_ok_and(|l| l.is_empty()))?;
    wait("the leave event", || {
        seen.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|e| matches!(e, crate::MonitorEvent::RemoteWorkerLeft { worker } if *worker == id))
    })?;
    let events = seen
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert!(
        matches!(
            events.first(),
            Some(crate::MonitorEvent::RemoteWorkerJoined { worker, key_id: 1, .. }) if *worker == id
        ),
        "{events:?}"
    );
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------ rooms held by stopped handlers

/// An owner whose `p` pipeline runs `slow` with a 300 ms heartbeat window
/// and `replacements` at most.
/// An owner with the `p` pipeline of a `slow` step (a 300 ms window), and
/// the default 2 s for a probe's answer, so a busy machine does not turn a
/// `Frozen` verdict into `Dead`.
fn slow_owner(
    log: &Arc<SecurityLog>,
    replacements: u32,
) -> Result<Engine, Box<dyn std::error::Error>> {
    slow_owner_probing(log, replacements, Duration::from_secs(2))
}

/// The same with `probe` for a probe's answer: short where `Dead` is what
/// the test expects.
fn slow_owner_probing(
    log: &Arc<SecurityLog>,
    replacements: u32,
    probe: Duration,
) -> Result<Engine, Box<dyn std::error::Error>> {
    let owner = owner_probing(log, worker_key, probe)?;
    owner.pipeline(slow_pipeline(replacements))?;
    Ok(owner)
}

fn slow_pipeline(replacements: u32) -> Pipeline {
    Pipeline::new("p").on("p.in").step(
        Step::new("slow")
            .heartbeat_timeout(Duration::from_millis(300))
            .max_replacements(replacements),
    )
}

/// A `slow` handler whose first `n` calls ignore everything until `for_`
/// has passed or `go` is set; later calls return at once. Counts its calls.
fn stuck_first(
    w: &Engine,
    n: u32,
    for_: Duration,
    go: &Arc<std::sync::atomic::AtomicBool>,
) -> Result<Arc<std::sync::atomic::AtomicU32>, Box<dyn std::error::Error>> {
    use std::sync::atomic::Ordering::SeqCst;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let (c, go) = (Arc::clone(&calls), Arc::clone(go));
    w.handler("slow", move |_| {
        if c.fetch_add(1, SeqCst) < n {
            let start = Instant::now();
            while !go.load(SeqCst) && start.elapsed() < for_ {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        Ok(())
    })?;
    Ok(calls)
}

fn flag() -> Arc<std::sync::atomic::AtomicBool> {
    Arc::new(std::sync::atomic::AtomicBool::new(false))
}

/// A long heartbeat window is normal for a handler that does not heartbeat
/// often. A cancelled run whose handler returned at once must not keep the
/// worker idle for the rest of it.
#[test]
fn test_held_a_cancelled_task_that_returned_gives_its_room_back_soon() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("long").heartbeat_timeout(Duration::from_secs(60))),
    )?;
    let w = worker(&owner, 1)?;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let back = flag();
    let b = Arc::clone(&back);
    w.handler("long", move |ctx| {
        if c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            while ctx.heartbeat().is_ok() {
                std::thread::sleep(Duration::from_millis(10));
            }
            b.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    })?;
    let first = owner.emit("p.in", b"1")?.runs[0];
    wait("the handler", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    owner.cancel(first)?;
    wait("the handler to return", || {
        back.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    let second = owner.emit("p.in", b"2")?.runs[0];
    let end = ended(&owner, second);
    assert!(
        matches!(end, Ok(RunStatus::Completed)),
        "the worker is idle and the next run waits: {end:?}, {:?}",
        owner.monitor().snapshot()?.remote_workers
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The only worker's only thread is held for good. Something an operator
/// reads must say that a step waits and that no room is left.
#[test]
fn test_held_a_step_waiting_for_a_room_held_for_good_is_visible() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 1)?;
    let w = worker(&owner, 1)?;
    let go = flag();
    let _calls = stuck_first(&w, 1, Duration::from_secs(600), &go)?;
    let run = owner.emit("p.in", b"1")?.runs[0];
    assert_eq!(verdicts_of(&owner, run, 1)?, vec![crate::Verdict::Frozen]);
    std::thread::sleep(Duration::from_secs(3));
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    let s = owner.monitor().snapshot()?;
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    println!(
        "run {:?}, step {:?}, queued {}, tasks {:?}, health {:?}, remote {:?}, pipelines {:?}",
        d.status, d.steps[0].state, s.queued, s.tasks, s.health, s.remote_workers, s.pipelines
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        d.status == RunStatus::DeadLettered
            || d.steps[0].state != crate::StepStatus::Running
            || s.queued > 0
            || s.health.iter().any(|h| h.health != crate::Health::Ok),
        "the step is shown as running, nothing is queued and all is healthy"
    );
    // The waiting task is queued, and the rooms' health names the worker,
    // its held rooms and what to do.
    assert_eq!(s.queued, 1);
    let rooms = s
        .health
        .iter()
        .find(|h| h.component == "remote rooms")
        .ok_or("no health for the remote rooms")?;
    assert_eq!(rooms.health, crate::Health::Slow, "{rooms:?}");
    assert!(rooms.detail.contains("1 tasks waiting"), "{}", rooms.detail);
    assert!(
        rooms.detail.contains("1 of 1 rooms held"),
        "{}",
        rooms.detail
    );
    assert!(
        rooms.detail.contains("restart its worker"),
        "{}",
        rooms.detail
    );
    Ok(())
}

/// TCP whose process can be frozen as a whole: while `on`, neither half
/// returns, as in a stopped process (the kernel still takes its bytes).
struct Freezer {
    on: Arc<std::sync::atomic::AtomicBool>,
}

struct Frozen<T> {
    half: T,
    on: Arc<std::sync::atomic::AtomicBool>,
}

impl<T> Frozen<T> {
    fn hold(&self) {
        while self.on.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl super::client::ReadHalf for Frozen<Box<dyn super::client::ReadHalf>> {
    fn read(&mut self, buf: &mut [u8], timeout: Duration) -> std::io::Result<usize> {
        self.hold();
        self.half.read(buf, timeout)
    }
}

impl super::client::WriteHalf for Frozen<Box<dyn super::client::WriteHalf>> {
    fn write_all(&mut self, bytes: &[u8], limit: Duration) -> std::io::Result<()> {
        self.hold();
        self.half.write_all(bytes, limit)
    }
    fn closer(&self) -> std::io::Result<Box<dyn super::outbox::Closer>> {
        self.half.closer()
    }
}

/// The dialer above, to a fixed address.
struct FreezeDial {
    addr: String,
    freezer: Freezer,
}

impl super::client::Dialer for FreezeDial {
    fn dial(
        &self,
        _: &str,
        timeout: Duration,
        wanted: &dyn Fn() -> bool,
    ) -> std::io::Result<super::client::Halves> {
        let (r, w) = super::client::Dialer::dial(&Tcp, &self.addr, timeout, wanted)?;
        let on = &self.freezer.on;
        Ok((
            Box::new(Frozen {
                half: r,
                on: Arc::clone(on),
            }),
            Box::new(Frozen {
                half: w,
                on: Arc::clone(on),
            }),
        ))
    }
}

fn freezable(
    owner: &Engine,
    on: &Arc<std::sync::atomic::AtomicBool>,
) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(Engine::connected_over(
        Arc::new(FreezeDial {
            addr: owner.listening()[0].to_string(),
            freezer: Freezer { on: Arc::clone(on) },
        }),
        &crate::RemoteKey::new(1, &SECRET),
        Duration::from_secs(10),
    )?)
}

/// Both tasks of a worker were taken away, then its whole process stops.
/// It answers no probe, so it must be judged dead: a supervisor restarts it
/// on that verdict, and nothing else frees its rooms.
#[test]
fn test_held_a_worker_that_stops_with_only_stopped_tasks_is_judged_dead() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner_probing(&log, 20, Duration::from_millis(200))?;
    let on = flag();
    let w = freezable(&owner, &on)?;
    let go = flag();
    let _calls = stuck_first(&w, 2, Duration::from_secs(600), &go)?;
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    for r in runs {
        assert_eq!(verdicts_of(&owner, r, 1)?, vec![crate::Verdict::Frozen]);
    }
    on.store(true, std::sync::atomic::Ordering::SeqCst);
    let at = Instant::now();
    let dead = wait("the worker judged dead or gone", || {
        owner
            .monitor()
            .snapshot()
            .is_ok_and(|s| s.remote_workers.is_empty())
    });
    let s = owner.monitor().snapshot()?;
    println!("after {:?}: {:?}", at.elapsed(), s.remote_workers);
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    on.store(false, std::sync::atomic::Ordering::SeqCst);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    dead
}

/// One task was taken away and holds its room; the worker's other task is
/// healthy. Then the whole process stops: the second task's lease lapses
/// and nobody answers, so it is judged dead and runs elsewhere.
#[test]
fn test_held_a_stopped_task_does_not_keep_a_dead_worker_from_being_judged() -> R {
    use std::sync::atomic::Ordering::SeqCst;
    let log = Arc::new(SecurityLog::new());
    // A probe is waited for longer than the step's window, as by default
    // (2 s) for any window under that.
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .memory()
            .workers(2)
            .health_every(Duration::from_millis(20))
            .probe_timeout(Duration::from_secs(1))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    owner.pipeline(slow_pipeline(20))?;
    let on = flag();
    let w = freezable(&owner, &on)?;
    let go = flag();
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let (c, g) = (Arc::clone(&calls), Arc::clone(&go));
    w.handler("slow", move |ctx| {
        let healthy = c.fetch_add(1, SeqCst) == 1;
        while !g.load(SeqCst) {
            if healthy {
                let _ = ctx.heartbeat();
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    })?;
    let first = owner.emit("p.in", b"1")?.runs[0];
    wait("the first", || calls.load(SeqCst) == 1)?;
    let second = owner.emit("p.in", b"2")?.runs[0];
    wait("the second", || calls.load(SeqCst) == 2)?;
    assert_eq!(verdicts_of(&owner, first, 1)?, vec![crate::Verdict::Frozen]);
    // Past the first question about the stopped task, so that probes about
    // it alone are what is out.
    std::thread::sleep(Duration::from_millis(700));
    assert!(
        owner.monitor().run(second)?.ok_or("no run")?.steps[0]
            .verdicts
            .is_empty()
    );
    on.store(true, SeqCst);
    let at = Instant::now();
    let judged = verdicts_of(&owner, second, 1);
    println!("after {:?}: {judged:?}", at.elapsed());
    go.store(true, SeqCst);
    on.store(false, SeqCst);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(judged?, vec![crate::Verdict::Dead]);
    Ok(())
}

/// A step that may run only once: taken away while it runs, and waiting on
/// a worker whose threads are held across a reconnect. Neither starts twice.
#[test]
fn test_held_a_step_that_runs_at_most_once_never_starts_twice() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 20)?;
    owner.pipeline(
        Pipeline::new("q").on("q.in").step(
            Step::new("once")
                .effect(Effect::AtMostOnce)
                .heartbeat_timeout(Duration::from_millis(300))
                .max_replacements(20),
        ),
    )?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let starts = Arc::new(Mutex::new(std::collections::HashMap::<RunId, u32>::new()));
    let s = Arc::clone(&starts);
    w.handler("once", move |ctx| {
        *s.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(ctx.run_id())
            .or_default() += 1;
        if ctx.input() == b"stuck" {
            std::thread::sleep(Duration::from_secs(3));
        }
        Ok(())
    })?;
    let _calls = stuck_first(&w, 1, Duration::from_secs(3), &flag())?;
    let hold = owner.emit("p.in", b"")?.runs[0];
    let stuck = owner.emit("q.in", b"stuck")?.runs[0];
    assert_eq!(ended(&owner, stuck)?, RunStatus::DeadLettered);
    assert_eq!(verdicts_of(&owner, hold, 1)?, vec![crate::Verdict::Frozen]);
    let waiting = owner.emit("q.in", b"waits")?.runs[0];
    std::thread::sleep(Duration::from_millis(200));
    sim.cut();
    let end = ended(&owner, waiting)?;
    std::thread::sleep(Duration::from_millis(500));
    let n = starts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    println!("waiting ended {end:?}; starts {n:?}");
    assert!(n.values().all(|v| *v == 1), "{n:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The first verdict on a frozen handler: `Frozen`, or `Dead` when the
/// worker's answer was late (a slow machine stalls the link).
fn first_judged(v: &[crate::Verdict]) -> bool {
    matches!(v, [crate::Verdict::Frozen | crate::Verdict::Dead])
}

/// A run's verdicts begin with the frozen handler's, and none after it is
/// `Lost`: no task sent after the reconnect was judged lost.
fn no_lost_after(v: &[crate::Verdict]) -> bool {
    v.first()
        .is_some_and(|f| matches!(f, crate::Verdict::Frozen | crate::Verdict::Dead))
        && !v[1..].contains(&crate::Verdict::Lost)
}

/// Both threads of a worker hold frozen handlers for 5 s and it reconnects.
/// No task sent after the reconnect is judged `Lost`, let alone a loop of
/// them. The first verdict may be `Dead` on a slow machine.
#[test]
fn test_a_reconnect_does_not_bring_the_lost_loop_back() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 3)?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let _calls = stuck_first(&w, 2, Duration::from_secs(5), &flag())?;
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    for r in runs {
        let first = verdicts_of(&owner, r, 1)?;
        assert!(first_judged(&first), "{first:?}");
    }
    sim.cut();
    let mut seen = Vec::new();
    for r in runs {
        let end = ended(&owner, r)?;
        let d = owner.monitor().run(r)?.ok_or("no run")?;
        seen.push((end, d.steps[0].verdicts.clone()));
    }
    println!("reconnect: {seen:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        seen.iter()
            .all(|(e, v)| *e == RunStatus::Completed && no_lost_after(v)),
        "{seen:?}"
    );
    Ok(())
}

/// The same over an engine restart.
#[test]
fn test_an_engine_restart_does_not_bring_the_lost_loop_back() -> R {
    let dir = crate::ledger::tests::TempDir::new("worker-restart-loop");
    let log = Arc::new(SecurityLog::new());
    let open = || -> Result<Engine, Box<dyn std::error::Error>> {
        let owner = crate::test_net::listening(|| {
            crate::ledger::tests::reopened(|| {
                Engine::builder()
                    .dir(dir.path())
                    .workers(1)
                    .health_every(Duration::from_millis(20))
                    .listen("127.0.0.1:0")
                    .peer_key(worker_key())
                    .security_sink(log.clone())
                    .build()
            })
        })?;
        owner.pipeline(slow_pipeline(3))?;
        Ok(owner)
    };
    let owner = open()?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    // Both runs are emitted before the worker serves, so both tasks reach
    // its two threads together. Emitted while it serves, a sync as long as
    // the window delays the second emit until the first task was judged,
    // and its replacement takes the second thread.
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    let _calls = stuck_first(&w, 2, Duration::from_secs(6), &flag())?;
    for r in runs {
        let first = verdicts_of(&owner, r, 1)?;
        assert!(first_judged(&first), "{first:?}");
    }
    owner.shutdown(Duration::from_secs(1))?;
    let owner = open()?;
    sim.host(sim_host(&owner, &log));
    let mut seen = Vec::new();
    for r in runs {
        let end = ended(&owner, r)?;
        let d = owner.monitor().run(r)?.ok_or("no run")?;
        seen.push((end, d.steps[0].verdicts.clone()));
    }
    println!("restart: {seen:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        seen.iter()
            .all(|(e, v)| *e == RunStatus::Completed && no_lost_after(v)),
        "{seen:?}"
    );
    Ok(())
}

/// A run is cancelled, its handler returns at once, and another run waits:
/// the worker is healthy, and nothing may tell the operator to restart it.
#[test]
fn test_a_cancelled_task_that_returns_at_once_raises_no_alarm() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("long").heartbeat_timeout(Duration::from_secs(15))),
    )?;
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev = Arc::clone(&events);
    let _watch = owner.monitor().watch(move |e: &crate::MonitorEvent| {
        if let crate::MonitorEvent::Health {
            component,
            health,
            detail,
        } = e
            && *component != "workers"
        {
            ev.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(format!("{component} {health:?}: {detail}"));
        }
    });
    let w = worker(&owner, 1)?;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let back = flag();
    let b = Arc::clone(&back);
    w.handler("long", move |ctx| {
        if c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            while ctx.heartbeat().is_ok() {
                std::thread::sleep(Duration::from_millis(5));
            }
            b.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    })?;
    let first = owner.emit("p.in", b"1")?.runs[0];
    wait("the handler", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    let second = owner.emit("p.in", b"2")?.runs[0];
    owner.cancel(first)?;
    wait("the handler to return", || {
        back.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    let at = Instant::now();
    let mut slow: Option<(Duration, Duration, String)> = None;
    while owner.monitor().run(second)?.ok_or("no run")?.status == RunStatus::Running
        && at.elapsed() < Duration::from_secs(20)
    {
        for h in owner.monitor().snapshot()?.health {
            if h.component == "remote rooms" && h.health != crate::Health::Ok {
                let now = at.elapsed();
                let from = slow.as_ref().map_or(now, |s| s.0);
                slow = Some((from, now, h.detail));
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("second done after {:?}; slow {slow:?}", at.elapsed());
    std::thread::sleep(Duration::from_millis(200));
    println!(
        "events {:?}",
        events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(slow.is_none(), "after the handler had returned: {slow:?}");
    Ok(())
}

/// The worker's process pauses for 3.2 s just after a run was cancelled
/// (the step's window is the default 15 s). It is alive and must not be
/// judged dead: a supervisor kills it on that verdict.
#[test]
fn test_a_short_pause_after_a_cancel_is_not_a_dead_worker() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .memory()
            .workers(2)
            .health_every(Duration::from_millis(20))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    owner.pipeline(Pipeline::new("p").on("p.in").step(Step::new("slow")))?;
    let on = flag();
    let w = freezable(&owner, &on)?;
    let go = flag();
    let calls = stuck_first(&w, 1, Duration::from_secs(600), &go)?;
    let run = owner.emit("p.in", b"1")?.runs[0];
    wait("the handler", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    owner.cancel(run)?;
    on.store(true, std::sync::atomic::Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(3_200));
    on.store(false, std::sync::atomic::Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(500));
    let s = owner.monitor().snapshot()?;
    println!("retired {:?}, remote {:?}", s.retired, s.remote_workers);
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        s.retired.iter().all(|r| r.verdict != crate::Verdict::Dead),
        "{:?}",
        s.retired
    );
    Ok(())
}

/// The alarm goes away, in the snapshot and as an event, once the handler
/// that held the room returns.
#[test]
fn test_the_rooms_part_returns_to_ok() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 3)?;
    let events = Arc::new(Mutex::new(Vec::new()));
    let ev = Arc::clone(&events);
    let _watch = owner.monitor().watch(move |e: &crate::MonitorEvent| {
        if let crate::MonitorEvent::Health {
            component, health, ..
        } = e
            && *component == "remote rooms"
        {
            ev.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(*health);
        }
    });
    let w = worker(&owner, 1)?;
    let go = flag();
    let _calls = stuck_first(&w, 1, Duration::from_secs(600), &go)?;
    let run = owner.emit("p.in", b"1")?.runs[0];
    assert_eq!(verdicts_of(&owner, run, 1)?, vec![crate::Verdict::Frozen]);
    std::thread::sleep(Duration::from_millis(1_500));
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    std::thread::sleep(Duration::from_millis(600));
    let last = events
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    println!("rooms events {last:?}");
    let s = owner.monitor().snapshot()?;
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(s.queued, 0);
    assert!(
        s.health.iter().all(|h| h.health == crate::Health::Ok),
        "{:?}",
        s.health
    );
    assert_eq!(last.last(), Some(&crate::Health::Ok));
    Ok(())
}

/// Both threads of a worker hold frozen handlers and it reconnects. Their
/// replacements never started, so nothing about them may be counted.
#[test]
fn test_held_a_reconnect_while_stopped_handlers_run_loses_no_replacement() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 1)?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let _calls = stuck_first(&w, 2, Duration::from_secs(4), &flag())?;
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    for r in runs {
        assert_eq!(verdicts_of(&owner, r, 1)?, vec![crate::Verdict::Frozen]);
    }
    sim.cut();
    for r in runs {
        let end = ended(&owner, r)?;
        let d = owner.monitor().run(r)?.ok_or("no run")?;
        assert_eq!(end, RunStatus::Completed, "{d:?}");
        assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Frozen], "{d:?}");
    }
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The same with healthy handlers: they heartbeat, the worker reconnects,
/// and the tasks that were waiting are sent to wait behind them.
#[test]
fn test_held_a_reconnect_while_healthy_handlers_run_loses_no_waiting_task() -> R {
    let log = Arc::new(SecurityLog::new());
    // A window of 2 s, so one stall of a busy machine does not judge a
    // handler that beats every 20 ms; the handlers run well past it.
    let owner = owner_probing(&log, worker_key, Duration::from_secs(2))?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("slow")
                .heartbeat_timeout(Duration::from_secs(2))
                .max_replacements(0),
        ),
    )?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let c = Arc::clone(&calls);
    w.handler("slow", move |ctx| {
        if c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(5) {
                ctx.heartbeat()?;
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        Ok(())
    })?;
    let mut runs = vec![
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    wait("both handlers", || {
        calls.load(std::sync::atomic::Ordering::SeqCst) == 2
    })?;
    runs.push(owner.emit("p.in", b"3")?.runs[0]);
    runs.push(owner.emit("p.in", b"4")?.runs[0]);
    sim.cut();
    for r in runs {
        let end = ended(&owner, r)?;
        let d = owner.monitor().run(r)?.ok_or("no run")?;
        assert_eq!(end, RunStatus::Completed, "{d:?}");
    }
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The engine restarts while the worker's threads are held by handlers it
/// had stopped.
#[test]
fn test_held_an_engine_restart_while_stopped_handlers_run_loses_no_replacement() -> R {
    let dir = crate::ledger::tests::TempDir::new("worker-restart-stuck");
    let log = Arc::new(SecurityLog::new());
    let open = || -> Result<Engine, Box<dyn std::error::Error>> {
        let owner = crate::test_net::listening(|| {
            crate::ledger::tests::reopened(|| {
                Engine::builder()
                    .dir(dir.path())
                    .workers(1)
                    .health_every(Duration::from_millis(20))
                    .listen("127.0.0.1:0")
                    .peer_key(worker_key())
                    .security_sink(log.clone())
                    .build()
            })
        })?;
        owner.pipeline(slow_pipeline(1))?;
        Ok(owner)
    };
    let owner = open()?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    // Both runs are emitted before the worker serves, as in the test of
    // the lost loop over a restart.
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    let _calls = stuck_first(&w, 2, Duration::from_secs(5), &flag())?;
    for r in runs {
        assert_eq!(verdicts_of(&owner, r, 1)?, vec![crate::Verdict::Frozen]);
    }
    owner.shutdown(Duration::from_secs(1))?;
    let owner = open()?;
    sim.host(sim_host(&owner, &log));
    for r in runs {
        let end = ended(&owner, r)?;
        let d = owner.monitor().run(r)?.ok_or("no run")?;
        assert_eq!(end, RunStatus::Completed, "{d:?}");
        assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Frozen], "{d:?}");
    }
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------------ links that drop and stall

/// Answers, with `tokens`, every probe `catch` was sent and that is not
/// answered yet.
fn answer_all(c: &Client, catch: &Catch, done: &mut usize, tokens: &[crate::Token]) {
    let probes = catch.probes();
    for nonce in probes.iter().skip(*done) {
        let _ = c.send_now(&Msg::ProbeReply {
            nonce: *nonce,
            tokens: tokens.to_vec(),
        });
    }
    *done = probes.len();
}

fn rooms(owner: &Engine) -> Result<crate::ComponentHealth, Box<dyn std::error::Error>> {
    Ok(owner
        .monitor()
        .snapshot()?
        .health
        .into_iter()
        .find(|h| h.component == "remote rooms")
        .ok_or("no part")?)
}

/// A payload that ends every worker before it asks: the run reaches the dead
/// letters, and health is `Ok` again once it has.
#[test]
fn test_health_is_ok_again_once_a_step_taken_back_too_often_is_dead_lettered() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .heartbeat_timeout(Duration::from_millis(60))
                .max_replacements(3),
        ),
    )?;
    let run = owner.emit("p.in", b"")?.runs[0];
    let mut died = 0;
    let start = Instant::now();
    while owner.monitor().run(run)?.ok_or("no run")?.status == RunStatus::Running {
        let c = raw(&owner, 1)?;
        let catch = Arc::new(Catch::default());
        c.serve(1, vec!["h".to_owned()], catch.clone());
        let mut done = 0;
        while catch.got().is_empty()
            && owner.monitor().run(run)?.ok_or("no run")?.status == RunStatus::Running
        {
            answer_all(&c, &catch, &mut done, &[]);
            std::thread::sleep(Duration::from_millis(2));
        }
        died += usize::from(!catch.got().is_empty());
        c.close();
        if start.elapsed() > Duration::from_secs(60) {
            return Err(format!("still running after {died}").into());
        }
    }
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    std::thread::sleep(Duration::from_millis(500));
    let h = rooms(&owner)?;
    println!(
        "{:?} {:?} after {died} workers ended; health {h:?}",
        d.status, d.steps[0].verdicts
    );
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(h.health, crate::Health::Ok, "{h:?}");
    Ok(())
}

/// One healthy worker with two rooms. One task never gets asked for (its
/// message was lost); the other room is free, and the next run needs it.
#[test]
fn test_one_dropped_task_does_not_idle_the_only_worker() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_secs(3))),
    )?;
    let c = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    c.serve(2, vec!["h".to_owned()], catch.clone());
    let mut done = 0;
    let first = owner.emit("p.in", b"1")?.runs[0];
    while catch.cancels().is_empty() {
        answer_all(&c, &catch, &mut done, &[]);
        std::thread::sleep(Duration::from_millis(2));
    }
    let at = Instant::now();
    let second = owner.emit("p.in", b"2")?.runs[0];
    let took = loop {
        answer_all(&c, &catch, &mut done, &[]);
        if catch.got().iter().any(|t| t.run == second) || at.elapsed() > Duration::from_secs(8) {
            break at.elapsed();
        }
        std::thread::sleep(Duration::from_millis(2));
    };
    println!("the only worker, one of two rooms free, got the next run after {took:?} ({first})");
    c.close();
    owner.shutdown(Duration::from_secs(1))?;
    assert!(took < Duration::from_millis(1_500), "{took:?}");
    Ok(())
}

/// Nothing is recorded when a task is taken back. The engine compacts and
/// restarts then: the step runs once more, under nobody's verdict.
#[test]
fn test_a_take_back_survives_a_compaction_and_a_restart() -> R {
    let dir = crate::ledger::tests::TempDir::new("take-back");
    let log = Arc::new(SecurityLog::new());
    let open = || -> Result<Engine, Box<dyn std::error::Error>> {
        let owner = crate::test_net::listening(|| {
            crate::ledger::tests::reopened(|| {
                Engine::builder()
                    .dir(dir.path())
                    .workers(1)
                    .health_every(Duration::from_millis(20))
                    .listen("127.0.0.1:0")
                    .peer_key(worker_key())
                    .security_sink(log.clone())
                    .build()
            })
        })?;
        owner.pipeline(
            Pipeline::new("p").on("p.in").step(
                Step::new("h")
                    .effect(Effect::AtMostOnce)
                    .heartbeat_timeout(Duration::from_millis(100))
                    .max_replacements(0),
            ),
        )?;
        Ok(owner)
    };
    for compact in [false, true] {
        let owner = open()?;
        let run = owner.emit("p.in", b"")?.runs[0];
        let c = raw(&owner, 1)?;
        let catch = Arc::new(Catch::default());
        c.serve(1, vec!["h".to_owned()], catch.clone());
        let mut done = 0;
        while catch.got().is_empty() {
            answer_all(&c, &catch, &mut done, &[]);
            std::thread::sleep(Duration::from_millis(2));
        }
        c.close();
        // Its lease lapses on the closed connection: taken back, and parked.
        std::thread::sleep(Duration::from_millis(500));
        if compact {
            owner.inner().compact()?;
        }
        owner.shutdown(Duration::from_secs(1))?;
        let owner = open()?;
        let w = worker(&owner, 1)?;
        let n = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = Arc::clone(&n);
        w.handler("h", move |_| {
            c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })?;
        let end = ended(&owner, run)?;
        let d = owner.monitor().run(run)?.ok_or("no run")?;
        let dead: Vec<_> = owner
            .dead_letters()
            .list()?
            .iter()
            .map(|x| (x.kind, x.reason.clone()))
            .collect();
        assert_eq!(
            end,
            RunStatus::Completed,
            "compact {compact}: verdicts {:?}, dead letters {dead:?}",
            d.steps[0].verdicts
        );
        assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
        assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 1);
        w.shutdown(Duration::from_secs(1))?;
        owner.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// A link that is cut every few tens of milliseconds for ten seconds, with
/// steps of both effects: every run ends, no at-most-once handler starts
/// twice, and no at-least-once run is dead-lettered.
#[test]
fn test_a_flapping_link_loses_nothing_and_runs_no_effect_twice() -> R {
    use std::sync::atomic::Ordering::SeqCst;
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    for (name, effect) in [("many", Effect::AtLeastOnce), ("once", Effect::AtMostOnce)] {
        owner.pipeline(
            Pipeline::new(name).on(&format!("{name}.in")).step(
                Step::new(name)
                    .effect(effect)
                    .heartbeat_timeout(Duration::from_millis(250))
                    .max_replacements(20),
            ),
        )?;
    }
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let starts = Arc::new(Mutex::new(std::collections::HashMap::<RunId, u32>::new()));
    for name in ["many", "once"] {
        let s = Arc::clone(&starts);
        w.handler(name, move |ctx| {
            let n = {
                let mut s = s.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let n = s.entry(ctx.run_id()).or_default();
                *n += 1;
                *n
            };
            // Some hold their thread past their window, silent.
            let ms = if n == 1 && ctx.input()[0] % 9 == 0 {
                600
            } else {
                3
            };
            std::thread::sleep(Duration::from_millis(ms));
            Ok(())
        })?;
    }
    let stop = flag();
    let cutter = {
        let (sim, stop) = (Arc::clone(&sim), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut x = 12345u64;
            while !stop.load(SeqCst) {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                std::thread::sleep(Duration::from_millis(15 + (x >> 33) % 60));
                sim.cut();
            }
        })
    };
    let mut runs = Vec::new();
    let start = Instant::now();
    let mut i = 0u8;
    while start.elapsed() < Duration::from_secs(10) {
        let name = if i.is_multiple_of(2) { "many" } else { "once" };
        runs.push((name, owner.emit(&format!("{name}.in"), &[i])?.runs[0]));
        i = i.wrapping_add(1);
        std::thread::sleep(Duration::from_millis(20));
    }
    stop.store(true, SeqCst);
    let _ = cutter.join();
    let mut tally = std::collections::BTreeMap::<String, u32>::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut bad = Vec::new();
    for (name, run) in &runs {
        let d = loop {
            let d = owner.monitor().run(*run)?.ok_or("no run")?;
            if d.status != RunStatus::Running {
                break d;
            }
            if Instant::now() > deadline {
                break d;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        let n = starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(run)
            .copied()
            .unwrap_or(0);
        *tally
            .entry(format!("{name} {:?} started {n}", d.status))
            .or_default() += 1;
        let ok = match *name {
            "many" => d.status == RunStatus::Completed,
            _ => n <= 1 && d.status != RunStatus::Running,
        };
        if !ok {
            bad.push(format!("{name} started {n}: {d:?}"));
        }
    }
    println!(
        "{} runs: {tally:?}; health {:?}",
        runs.len(),
        rooms(&owner)?
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(bad.is_empty(), "{} bad, first {}", bad.len(), bad[0]);
    Ok(())
}

/// A link that stands still twice for a moment after a reconnect, each time
/// over a question, as on a slow machine: the runs still complete.
///
/// The link beats every 150 ms, so the worker drops it after 450 ms of
/// silence: inside each 650 ms stall, but not when a busy machine holds a
/// thread for a moment before the test cuts the link. At 50 ms a 150 ms
/// pause dropped it, and the tasks were judged `Dead` instead of `Frozen`.
#[test]
fn test_two_short_stalls_after_a_reconnect_do_not_dead_letter() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = slow_owner(&log, 3)?;
    let sim = Arc::new(Sim::new(
        sim_host_beating(&owner, &log, Duration::from_millis(150)),
        Script::default(),
    ));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let _calls = stuck_first(&w, 2, Duration::from_secs(8), &flag())?;
    let runs = [
        owner.emit("p.in", b"1")?.runs[0],
        owner.emit("p.in", b"2")?.runs[0],
    ];
    for r in runs {
        assert_eq!(verdicts_of(&owner, r, 1)?, vec![crate::Verdict::Frozen]);
    }
    sim.cut();
    for wait_ms in [700, 450] {
        std::thread::sleep(Duration::from_millis(wait_ms));
        sim.split(true);
        std::thread::sleep(Duration::from_millis(650));
        sim.split(false);
    }
    let mut seen = Vec::new();
    for r in runs {
        let end = ended(&owner, r)?;
        seen.push((
            end,
            owner.monitor().run(r)?.ok_or("no run")?.steps[0]
                .verdicts
                .clone(),
        ));
    }
    println!(
        "stalls: {seen:?}; retired {:?}",
        owner.monitor().snapshot()?.retired.len()
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert!(
        seen.iter().all(|(e, _)| *e == RunStatus::Completed),
        "{seen:?}"
    );
    Ok(())
}

// --------------------------------------------- requests the engine holds

/// What a handler asks of the engine, for the tests of requests the engine
/// holds (D-087).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ask {
    Mark,
    Checkpoint,
    SubtaskDone,
    SubtaskRecorded,
}

/// How one run went: how it ended, the verdicts on its step and its dead
/// letters.
type Outcome = (RunStatus, Vec<crate::Verdict>, Vec<String>);

/// The heartbeat window of the held requests, and three of them: wide
/// enough that a thread which starts late on a busy machine is not taken
/// for a silent one.
const WINDOW: Duration = Duration::from_millis(500);
const THREE_WINDOWS_MS: u64 = 1_500;

/// One run of a step with a [`WINDOW`] to beat in and no replacement
/// allowed, on an owner whose syncs take `sync_ms` once its worker is
/// ready. The handler, on a connected worker, makes `ask`, then stays
/// silent for `hang` and returns. Fails if the request failed or the worker
/// fenced the task while it waited, unless the handler hangs.
fn held_request(
    ask: Ask,
    sync_ms: u64,
    hang: Duration,
) -> Result<Outcome, Box<dyn std::error::Error>> {
    let store = crate::ledger::tests::SharedMem::default();
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .ledger_store(store.clone())
            .workers(1)
            .health_every(Duration::from_millis(20))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    let effect = if ask == Ask::Mark {
        Effect::AtMostOnce
    } else {
        Effect::AtLeastOnce
    };
    owner.pipeline(
        Pipeline::new("p").on("p.in").step(
            Step::new("h")
                .effect(effect)
                .heartbeat_timeout(WINDOW)
                .max_replacements(0),
        ),
    )?;
    let w = worker(&owner, 1)?;
    let inner = Arc::clone(owner.inner());
    let heard = Arc::new(Mutex::new(Vec::<String>::new()));
    let h = Arc::clone(&heard);
    w.handler("h", move |ctx| {
        let asked: Result<(), String> = match ask {
            Ask::Mark => Ok(()),
            Ask::Checkpoint => ctx.checkpoint(b"c").map_err(|e| e.to_string()),
            Ask::SubtaskDone => ctx
                .subtask("a", |_| Ok(b"a".to_vec()))
                .map(|_| ())
                .map_err(|e| e.reason().to_owned()),
            // Recorded by another worker since the task was sent, its sync
            // still under way: the answer waits for it.
            Ask::SubtaskRecorded => match inner.record_subtask_aside("a") {
                Ok(aside) => {
                    let got = ctx.subtask("a", |_| Ok(b"run".to_vec()));
                    let _ = aside.join();
                    match got {
                        Ok(o) if o == b"aside" => Ok(()),
                        Ok(o) => Err(format!("the sub-task ran: {o:?}")),
                        Err(e) => Err(e.reason().to_owned()),
                    }
                }
                Err(e) => Err(e),
            },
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
    std::thread::sleep(Duration::from_millis(300));
    store.slow_syncs(sync_ms);
    let run = owner.emit("p.in", b"")?.runs[0];
    let end = ended(&owner, run);
    store.slow_syncs(0);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    let dead: Vec<String> = owner
        .dead_letters()
        .list()?
        .iter()
        .map(|x| format!("{:?}: {}", x.kind, x.reason))
        .collect();
    let heard = heard
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    let verdicts = d.steps[0].verdicts.clone();
    let end = end.map_err(|e| format!("{ask:?}: {e}; verdicts {verdicts:?}, dead {dead:?}"))?;
    if hang.is_zero() && !heard.is_empty() {
        return Err(format!("{ask:?}: the handler saw {heard:?}; verdicts {verdicts:?}").into());
    }
    Ok((end, verdicts, dead))
}

/// A request whose answer waits three heartbeat windows for a sync: the
/// time is the engine's, so the task completes with no verdict.
fn held_three_windows(ask: Ask) -> R {
    let (end, verdicts, dead) = held_request(ask, THREE_WINDOWS_MS, Duration::ZERO)?;
    assert_eq!(
        (end, verdicts.as_slice(), dead.as_slice()),
        (RunStatus::Completed, &[][..], &[][..]),
        "{ask:?}"
    );
    Ok(())
}

#[test]
fn test_a_mark_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_three_windows(Ask::Mark)
}

#[test]
fn test_a_checkpoint_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_three_windows(Ask::Checkpoint)
}

#[test]
fn test_a_sub_task_record_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_three_windows(Ask::SubtaskDone)
}

#[test]
fn test_a_sub_task_lookup_held_for_a_slow_sync_does_not_count_against_the_window() -> R {
    held_three_windows(Ask::SubtaskRecorded)
}

/// A handler that freezes once its mark is recorded is still judged
/// frozen: the window runs again from the answer.
#[test]
fn test_a_handler_frozen_after_its_slow_mark_is_judged_frozen() -> R {
    let (end, verdicts, _) = held_request(Ask::Mark, THREE_WINDOWS_MS, 8 * WINDOW)?;
    assert_eq!(end, RunStatus::DeadLettered, "{verdicts:?}");
    assert_eq!(
        verdicts.first(),
        Some(&crate::Verdict::Frozen),
        "{verdicts:?}"
    );
    Ok(())
}

/// A worker that dies while the engine holds its request is still
/// replaced: once the answer is ready its window runs again, and with its
/// connection gone the task is judged dead and sent to another worker.
#[test]
fn test_a_worker_that_dies_while_its_request_is_held_is_replaced() -> R {
    let store = crate::ledger::tests::SharedMem::default();
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .ledger_store(store.clone())
            .workers(1)
            .health_every(Duration::from_millis(20))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    let c = Arc::new(raw(&owner, 1)?);
    let catch = Arc::new(Catch::default());
    c.serve(1, vec!["h".to_owned()], catch.clone());
    std::thread::sleep(Duration::from_millis(300));
    store.slow_syncs(300);
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let t = catch.got()[0];
    assert!(hold(&c, t)?);
    let c2 = Arc::clone(&c);
    let asked = std::thread::spawn(move || {
        c2.task_request(|req, out| {
            Msg::Checkpoint {
                req,
                task: t,
                state: b"s",
            }
            .encode(out)
        })
    });
    // The checkpoint waits for its sync, and the worker dies meanwhile.
    std::thread::sleep(Duration::from_millis(50));
    c.close();
    let _ = asked.join();
    let w = worker(&owner, 1)?;
    w.handler("h", |_| Ok(()))?;
    let end = ended(&owner, run)?;
    store.slow_syncs(0);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(end, RunStatus::Completed, "{d:?}");
    assert_eq!(d.steps[0].verdicts, vec![crate::Verdict::Dead], "{d:?}");
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A step taken back twice, then its run dead-lettered by another step
/// while no connection serves the first: nothing is left to take back, so
/// health is `Ok` again.
#[test]
fn test_health_is_ok_again_when_another_step_ends_the_run() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let go = flag();
    let g = Arc::clone(&go);
    owner.handler("b", move |_| {
        while !g.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        Err(crate::StepError::permanent("no"))
    })?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100)))
            .step(Step::new("b"))
            .step(Step::new("last").after(["h", "b"])),
    )?;
    let run = owner.emit("p.in", b"")?.runs[0];
    for round in 0..2 {
        drop_before_asking(&owner, run, round, 0, false)?;
    }
    wait("two takes shown", || {
        rooms(&owner).is_ok_and(|h| h.health == crate::Health::Slow)
    })?;
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(ended(&owner, run)?, RunStatus::DeadLettered);
    wait("health Ok again", || {
        rooms(&owner).is_ok_and(|h| h.health == crate::Health::Ok)
    })?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The engine goes out of reach after the handler's first beat, and gives
/// the step to another worker. The handler works on, asking for a
/// checkpoint each round and ignoring its errors, minding only
/// `is_fenced`: the request that gets no answer renews nothing, so the
/// task is fenced as that request fails (D-087).
#[test]
fn test_a_worker_that_lost_its_engine_stops_its_task() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(500))),
    )?;
    let sim = Arc::new(Sim::new(
        sim_host_beating(&owner, &log, Duration::from_millis(50)),
        Script::default(),
    ));
    let w = Engine::connected_over(
        Arc::clone(&sim) as Arc<dyn super::client::Dialer>,
        &crate::RemoteKey::new(1, &SECRET),
        Duration::from_millis(1_000),
    )?;
    let began = flag();
    let over = Arc::new(Mutex::new(None::<(Duration, bool)>));
    let (b, o) = (Arc::clone(&began), Arc::clone(&over));
    w.handler("h", move |ctx| {
        ctx.heartbeat()?;
        b.store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(50));
        let at = Instant::now();
        while !ctx.is_fenced() && at.elapsed() < Duration::from_secs(8) {
            let _ = ctx.checkpoint(b"x");
            std::thread::sleep(Duration::from_millis(5));
        }
        *o.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((at.elapsed(), ctx.is_fenced()));
        Ok(())
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the handler", || {
        began.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    sim.split(true);
    let second = worker(&owner, 1)?;
    second.handler("h", |_| Ok(()))?;
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    let start = Instant::now();
    let got = loop {
        let g = *over
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.is_some() || start.elapsed() > Duration::from_secs(10) {
            break g;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    sim.split(false);
    second.shutdown(Duration::from_secs(1))?;
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    let (took, fenced) = got.ok_or("the handler never stopped")?;
    // The one request out may use its `remote_timeout` (1 s); no more.
    assert!(fenced && took < Duration::from_millis(2_500), "{got:?}");
    Ok(())
}

/// The engine is gone when the handler returns: the worker gives up the
/// result once its lease lapsed, as the request that got no answer fails,
/// and its thread is free (D-087).
#[test]
fn test_a_result_whose_engine_is_gone_is_given_up() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(500))),
    )?;
    let sim = Arc::new(Sim::new(
        sim_host_beating(&owner, &log, Duration::from_millis(50)),
        Script::default(),
    ));
    let w = Engine::connected_over(
        Arc::clone(&sim) as Arc<dyn super::client::Dialer>,
        &crate::RemoteKey::new(1, &SECRET),
        Duration::from_millis(1_000),
    )?;
    let (began, go) = (flag(), flag());
    let (b, g) = (Arc::clone(&began), Arc::clone(&go));
    w.handler("h", move |_| {
        b.store(true, std::sync::atomic::Ordering::SeqCst);
        while !g.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    })?;
    let _ = owner.emit("p.in", b"")?;
    wait("the handler", || {
        began.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    sim.split(true);
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    // Up to one `remote_timeout` (1 s) for the request out when the lease
    // lapses (500 ms), then one more for the next.
    std::thread::sleep(Duration::from_secs(3));
    let report = w.shutdown(Duration::from_millis(300))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(report.busy_workers, 0, "still reporting the result");
    Ok(())
}

/// A worker of many handlers, all checkpointing on a disk whose syncs take
/// `sync_ms`, and one handler that hangs without a word (or, `dead`, a
/// worker of the same key that holds a task and is gone). How long until
/// that one is judged, with a 500 ms window? Requests about other tasks
/// hold nothing of it (D-087).
fn judged_beside_busy(sync_ms: u64, dead: bool) -> Result<Duration, Box<dyn std::error::Error>> {
    use std::sync::atomic::Ordering::SeqCst;
    let store = crate::ledger::tests::SharedMem::default();
    let log = Arc::new(SecurityLog::new());
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .ledger_store(store.clone())
            .workers(1)
            .health_every(Duration::from_millis(20))
            .listen("127.0.0.1:0")
            .peer_key(worker_key())
            .security_sink(log.clone())
            .build()
    })?;
    for (n, ms) in [("hung", 500), ("busy", 5_000)] {
        owner.pipeline(
            Pipeline::new(n)
                .on(&format!("{n}.in"))
                .step(Step::new(n).heartbeat_timeout(Duration::from_millis(ms))),
        )?;
    }
    let stop = flag();
    let mut gone = None;
    let mut run = None;
    if dead {
        let c = raw(&owner, 1)?;
        let catch = Arc::new(Catch::default());
        c.serve(1, vec!["hung".to_owned()], catch.clone());
        wait("the greeting", || !catch.probes().is_empty())?;
        let _ = c.send_now(&Msg::ProbeReply {
            nonce: catch.probes()[0],
            tokens: Vec::new(),
        });
        run = Some(owner.emit("hung.in", b"")?.runs[0]);
        wait("the task", || !catch.got().is_empty())?;
        assert!(hold(&c, catch.got()[0])?);
        gone = Some(c);
    }
    let w = worker(&owner, 80)?;
    let s = Arc::clone(&stop);
    w.handler("busy", move |ctx| {
        while !s.load(SeqCst) {
            ctx.checkpoint(b"x")?;
        }
        Ok(())
    })?;
    let s = Arc::clone(&stop);
    if !dead {
        w.handler("hung", move |_| {
            while !s.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        })?;
    }
    for _ in 0..64 {
        let _ = owner.emit("busy.in", b"")?;
    }
    std::thread::sleep(Duration::from_millis(100));
    store.slow_syncs(sync_ms);
    let hung = match run {
        Some(run) => run,
        None => owner.emit("hung.in", b"")?.runs[0],
    };
    let at = Instant::now();
    if let Some(c) = gone {
        c.close();
    }
    let mut judged = None;
    while at.elapsed() < Duration::from_secs(20) {
        let d = owner.monitor().run(hung)?.ok_or("no run")?;
        if !d.steps[0].verdicts.is_empty() {
            judged = Some(at.elapsed());
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    stop.store(true, SeqCst);
    store.slow_syncs(0);
    w.shutdown(Duration::from_secs(2))?;
    owner.shutdown(Duration::from_secs(2))?;
    Ok(judged.ok_or("not judged in 20 s")?)
}

#[test]
fn test_a_hung_handler_beside_busy_ones_is_judged_within_its_window() -> R {
    let took = judged_beside_busy(20, false)?;
    assert!(took < Duration::from_secs(5), "{took:?}");
    Ok(())
}

#[test]
fn test_a_dead_worker_beside_a_busy_one_of_its_key_is_judged_within_its_window() -> R {
    let took = judged_beside_busy(20, true)?;
    assert!(took < Duration::from_secs(5), "{took:?}");
    Ok(())
}

/// A handler whose request the engine holds for 1 s, past its 400 ms
/// window, and that then stays silent for most of a window: whether its
/// worker fenced it. `error`: the request is a sub-task over the step's
/// limit, answered with an error; otherwise a checkpoint, recorded.
fn answered_then_silent(error: bool) -> Result<bool, Box<dyn std::error::Error>> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(400))),
    )?;
    let w = worker(&owner, 1)?;
    let inner = Arc::clone(owner.inner());
    let calls = Arc::new(AtomicUsize::new(0));
    let fenced = Arc::new(AtomicBool::new(false));
    let (c, f) = (Arc::clone(&calls), Arc::clone(&fenced));
    w.handler("h", move |ctx| {
        if c.fetch_add(1, SeqCst) > 0 {
            return Ok(());
        }
        let as_expected = if error {
            for n in 0..crate::MAX_SUBTASKS {
                ctx.subtask(&format!("s{n}"), |_| Ok(Vec::new()))?;
            }
            let i = Arc::clone(&inner);
            ctx.subtask("over", move |_| {
                i.hold_next_request(Duration::from_secs(1));
                Ok(Vec::new())
            })
            .is_err()
        } else {
            inner.hold_next_request(Duration::from_secs(1));
            ctx.checkpoint(b"s").is_ok()
        };
        let at = Instant::now();
        while at.elapsed() < Duration::from_millis(250) && !ctx.is_fenced() {
            std::thread::sleep(Duration::from_millis(5));
        }
        f.store(ctx.is_fenced(), SeqCst);
        if as_expected {
            Ok(())
        } else {
            Err(StepError::permanent(
                "the request did not end as the test meant",
            ))
        }
    })?;
    let run = owner.emit("p.in", b"")?.runs[0];
    let end = ended(&owner, run)?;
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(end, RunStatus::Completed, "{d:?}");
    assert!(d.steps[0].verdicts.is_empty(), "{d:?}");
    assert_eq!(calls.load(SeqCst), 1);
    Ok(fenced.load(SeqCst))
}

/// An answer renews the worker's lease: a checkpoint held past the window,
/// then a silent handler, is not fenced before its own window ends.
#[test]
fn test_a_checkpoint_held_past_the_window_renews_the_workers_lease() -> R {
    assert!(!answered_then_silent(false)?, "fenced after the answer");
    Ok(())
}

/// An error answer renews it too: the engine held the request and heard
/// from the task.
#[test]
fn test_an_error_answer_to_a_sub_task_renews_the_workers_lease() -> R {
    assert!(!answered_then_silent(true)?, "fenced after the error");
    Ok(())
}

/// What two attempts of `pay` share: the effects made, the calls, the gate
/// the first call waits behind, and the idempotency key each call had.
#[derive(Clone, Default)]
struct Pay {
    made: Arc<std::sync::atomic::AtomicU32>,
    calls: Arc<std::sync::atomic::AtomicU32>,
    go: Arc<std::sync::atomic::AtomicBool>,
    keys: Arc<Mutex<Vec<String>>>,
}

impl Pay {
    /// Serves `pay` on `w`: the first call holds off its effect until `go`.
    fn serve(&self, w: &Engine) -> R {
        use std::sync::atomic::Ordering::SeqCst;
        let p = self.clone();
        w.handler("pay", move |ctx| {
            p.keys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(ctx.idempotency_key().to_string());
            if p.calls.fetch_add(1, SeqCst) == 0 {
                while !p.go.load(SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            p.made.fetch_add(1, SeqCst);
            Ok(())
        })?;
        Ok(())
    }

    fn made(&self) -> u32 {
        self.made.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn open(&self) {
        self.go.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Waits for `run`'s dead letter, which must be `EffectUnknown`.
fn effect_letter(
    owner: &Engine,
    run: RunId,
) -> Result<crate::DeadLetter, Box<dyn std::error::Error>> {
    wait("the letter", || {
        owner
            .dead_letters()
            .list()
            .is_ok_and(|l| l.iter().any(|d| d.run == run))
    })?;
    let d = owner
        .dead_letters()
        .list()?
        .into_iter()
        .find(|d| d.run == run)
        .ok_or("no letter")?;
    assert_eq!(d.kind, crate::DeadLetterKind::EffectUnknown, "{}", d.reason);
    Ok(d)
}

/// A remote `pay` times out while its handler holds off its effect. The
/// letter says it may have run, and an operator finds it has not; the
/// worker's connection still lists the task, so a replay, which would run
/// it beside the attempt still inside, is refused, naming the step and the
/// worker. Once the handler returned and the worker said so, the effect
/// shows it happened, and the operator discards.
#[test]
fn test_an_effect_letter_is_not_replayed_while_a_remote_worker_still_runs_it() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("q").on("q.in").step(
            Step::new("pay")
                .effect(Effect::AtMostOnce)
                .timeout(Duration::from_millis(150)),
        ),
    )?;
    let w = worker(&owner, 2)?;
    let pay = Pay::default();
    pay.serve(&w)?;
    let run = owner.emit("q.in", b"")?.runs[0];
    let letter = effect_letter(&owner, run)?;
    assert!(
        letter.reason.contains("may still be running"),
        "{}",
        letter.reason
    );
    assert_eq!(pay.made(), 0, "the effect is not made yet");
    let refused = owner.dead_letters().replay(run);
    println!("replay while the remote attempt runs: {refused:?}");
    pay.open();
    match refused {
        Err(crate::DeadLetterError::StillRunning { step, worker, .. }) => {
            assert_eq!(step, "pay");
            assert!(worker.starts_with("remote worker"), "{worker}");
        }
        other => {
            wait("both effects", || pay.made() == 2)?;
            return Err(
                format!("the replay was not refused: {other:?}, effects made twice").into(),
            );
        }
    }
    wait("the effect", || pay.made() == 1)?;
    wait("the worker to say the attempt ended", || {
        !owner.inner().dead_effect_still_runs(run)
    })?;
    owner.dead_letters().discard(run)?;
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(pay.made(), 1);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The limit, as the docs give it: a remote worker cut off from the engine
/// while its at-most-once handler runs. The engine judges the task dead and
/// letters it; it cannot know that the handler still runs, so it takes a
/// replay, and the cut-off worker makes the effect after the replay made
/// it: twice. Both attempts carried the same idempotency key, which an
/// outside service that remembers keys uses to refuse the second.
#[test]
fn test_a_remote_worker_cut_off_inside_an_effect_can_make_it_after_a_replay() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    owner.pipeline(
        Pipeline::new("q").on("q.in").step(
            Step::new("pay")
                .effect(Effect::AtMostOnce)
                .heartbeat_timeout(Duration::from_millis(300)),
        ),
    )?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let cut_off = sim_worker(&sim)?;
    let pay = Pay::default();
    pay.serve(&cut_off)?;
    let run = owner.emit("q.in", b"")?.runs[0];
    wait("the first call", || {
        pay.calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    sim.split(true);
    sim.cut();
    effect_letter(&owner, run)?;
    assert_eq!(pay.made(), 0, "the effect is not made yet");
    let other = worker(&owner, 1)?;
    pay.serve(&other)?;
    owner.dead_letters().replay(run)?;
    wait("the replay's effect", || pay.made() == 1)?;
    pay.open();
    wait("the cut-off worker's effect", || pay.made() == 2)?;
    let keys = pay
        .keys
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    println!("cut off: effects {}, keys {keys:?}", pay.made());
    other.shutdown(Duration::from_secs(1))?;
    cut_off.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1], "the attempts' keys differ");
    Ok(())
}

/// A remote task times out while its handler runs, and the network splits
/// before the worker is asked whether it still runs it: the question goes
/// unanswered for the whole probe timeout, 2 s, past the time to ask again,
/// a second on. The monitor sleeps until the deadline; it does not wake
/// again and again, as it did when the time already passed was taken as
/// the next one due.
#[test]
fn test_the_monitor_sleeps_while_a_question_about_a_task_taken_away_goes_unanswered() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner_probing(&log, worker_key, Duration::from_secs(2))?;
    owner.pipeline(
        Pipeline::new("q").on("q.in").step(
            Step::new("pay")
                .timeout(Duration::from_millis(150))
                .heartbeat_timeout(Duration::from_secs(20)),
        ),
    )?;
    let sim = Arc::new(Sim::new(sim_host(&owner, &log), Script::default()));
    let _dials = Dials(Arc::clone(&sim));
    let w = sim_worker(&sim)?;
    let pay = Pay::default();
    pay.serve(&w)?;
    let run = owner.emit("q.in", b"")?.runs[0];
    wait("the call", || {
        pay.calls.load(std::sync::atomic::Ordering::SeqCst) == 1
    })?;
    // Timed out at 150 ms; asked a second later, into the split.
    std::thread::sleep(Duration::from_millis(400));
    sim.split(true);
    let before = owner.inner().monitor_wakes();
    std::thread::sleep(Duration::from_millis(2_600));
    let after = owner.inner().monitor_wakes();
    let (wakes, past) = (after.0 - before.0, after.1 - before.1);
    println!("in 2.6 s of an unanswered question: {wakes} wake-ups, {past} sweeps due in the past");
    sim.split(false);
    pay.open();
    let _ = ended(&owner, run);
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    assert_eq!(past, 0, "a sweep named a time already passed");
    // The health check runs every 20 ms while work is in flight.
    assert!(wakes < 400, "{wakes} wake-ups");
    Ok(())
}

/// A payment on a remote worker, cancelled while it runs; it succeeds while
/// its run releases the seat. A run that compensates lets its steps on
/// links finish, as in the engine's own process: the success is taken, and
/// refunded with its charge once the seat is released, with no letter.
#[test]
fn test_a_remote_payment_that_succeeds_while_its_cancelled_run_compensates_is_refunded() -> R {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let (go, released, refunds) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(Mutex::new(Vec::<Vec<u8>>::new())),
    );
    owner.handler("reserve", |_| Ok(()))?;
    {
        let released = Arc::clone(&released);
        owner.handler("release", move |_| {
            while !released.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        })?;
    }
    {
        let refunds = Arc::clone(&refunds);
        owner.handler("refund", move |ctx| {
            refunds
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(ctx.input().to_vec());
            Ok(())
        })?;
    }
    owner.pipeline(
        Pipeline::new("trip")
            .on("go")
            .compensate_on_cancel(true)
            .step(Step::new("reserve").compensate("release"))
            .step(
                Step::new("pay")
                    .effect(Effect::AtMostOnce)
                    .compensate("refund"),
            ),
    )?;
    let w = worker(&owner, 1)?;
    let started = Arc::new(AtomicBool::new(false));
    {
        let (started, go) = (Arc::clone(&started), Arc::clone(&go));
        w.handler("pay", move |ctx| {
            started.store(true, SeqCst);
            // It pays, whatever it is told.
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            ctx.set_output(b"charge 9").map_err(StepError::retry)?;
            Ok(())
        })?;
    }
    let run = owner.emit("go", b"")?.runs[0];
    wait("the payment", || started.load(SeqCst))?;
    owner.cancel(run)?;
    go.store(true, SeqCst);
    std::thread::sleep(Duration::from_millis(300));
    // Nothing is refunded while the seat's release is in flight.
    let early = refunds
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .len();
    released.store(true, SeqCst);
    assert_eq!(ended(&owner, run)?, RunStatus::Cancelled);
    std::thread::sleep(Duration::from_millis(200));
    let letters = owner.dead_letters().list()?;
    assert!(letters.is_empty(), "{letters:?}");
    assert_eq!(early, 0);
    assert_eq!(
        *refunds
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![b"charge 9".to_vec()]
    );
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A payment on a remote worker, cancelled while it runs: the worker is
/// told to stop, and the letter says the payment may have run. A person
/// checks and discards it (after a compaction, if `compact`); the payment
/// then answers. Nothing is said again, in this life or the next.
fn remote_letter_discarded(compact: bool) -> R {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let dir = crate::ledger::tests::TempDir::new("remote-discard");
    let log = Arc::new(SecurityLog::new());
    let open = || {
        crate::test_net::listening(|| {
            Engine::builder()
                .dir(dir.path())
                .workers(2)
                .health_every(Duration::from_millis(20))
                .listen("127.0.0.1:0")
                .peer_key(worker_key())
                .security_sink(log.clone())
                .build()
        })
    };
    let owner = open()?;
    owner.pipeline(
        Pipeline::new("buy")
            .on("go")
            .step(Step::new("pay").effect(Effect::AtMostOnce)),
    )?;
    let w = worker(&owner, 1)?;
    let (started, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    {
        let (started, go) = (Arc::clone(&started), Arc::clone(&go));
        w.handler("pay", move |_| {
            started.store(true, SeqCst);
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        })?;
    }
    let run = owner.emit("go", b"")?.runs[0];
    wait("the payment", || started.load(SeqCst))?;
    owner.cancel(run)?;
    wait("the letter", || {
        owner.dead_letters().list().is_ok_and(|l| l.len() == 1)
    })?;
    let said = owner.dead_letters().list()?;
    assert!(said[0].reason.contains("may have run"), "{said:?}");
    if compact {
        owner.inner().compact()?;
    }
    owner.dead_letters().discard(run)?;
    go.store(true, SeqCst);
    std::thread::sleep(Duration::from_millis(300));
    let live = owner.dead_letters().list()?;
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(5))?;
    assert!(live.is_empty(), "in this life: {live:?}");
    let owner = open()?;
    let then = owner.dead_letters().list()?;
    owner.shutdown(Duration::from_secs(5))?;
    assert!(then.is_empty(), "the letter came back: {then:?}");
    Ok(())
}

/// A payment on a remote worker, cancelled while it runs, then answers;
/// nobody discards the letter. The attempt the cancel cut off is fenced in
/// the record, not only in memory: the next life shows the run and its
/// letter as this one did, and the record is in the log; and the letter,
/// discarded there, stays gone in the life after.
#[test]
#[cfg(not(events_io_loom))]
fn test_a_remote_payment_cut_off_by_a_cancel_reads_the_same_after_a_restart() -> R {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let dir = crate::ledger::tests::TempDir::new("remote-cut-off");
    let log = Arc::new(SecurityLog::new());
    let open = || {
        crate::test_net::listening(|| {
            Engine::builder()
                .dir(dir.path())
                .workers(2)
                .health_every(Duration::from_millis(20))
                .listen("127.0.0.1:0")
                .peer_key(worker_key())
                .security_sink(log.clone())
                .build()
        })
    };
    let owner = open()?;
    owner.pipeline(
        Pipeline::new("buy")
            .on("go")
            .step(Step::new("pay").effect(Effect::AtMostOnce)),
    )?;
    let w = worker(&owner, 1)?;
    let (started, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    {
        let (started, go) = (Arc::clone(&started), Arc::clone(&go));
        w.handler("pay", move |_| {
            started.store(true, SeqCst);
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(())
        })?;
    }
    let run = owner.emit("go", b"")?.runs[0];
    wait("the payment", || started.load(SeqCst))?;
    owner.cancel(run)?;
    wait("the letter", || {
        owner.dead_letters().list().is_ok_and(|l| l.len() == 1)
    })?;
    go.store(true, SeqCst);
    std::thread::sleep(Duration::from_millis(300));
    let seen = |e: &Engine| -> Result<_, Box<dyn std::error::Error>> {
        let d = e.monitor().run(run)?.ok_or("no such run")?;
        let letters: Vec<String> = e
            .dead_letters()
            .list()?
            .into_iter()
            .map(|l| l.reason)
            .collect();
        Ok((d.status, d.steps, d.unsettled, letters))
    };
    let now = seen(&owner)?;
    w.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(5))?;
    let fenced = crate::ledger::records_of_dir(dir.path())?.iter().any(|r| {
        crate::ledger::codec::decode_all(r).is_ok_and(|es| {
            es.iter()
                .any(|e| matches!(e, crate::ledger::entry::Entry::TaskFenced { run: r, .. } if *r == run))
        })
    });
    assert!(
        fenced,
        "the attempt the cancel cut off is fenced in memory only"
    );
    let owner = open()?;
    let then = seen(&owner)?;
    // The letter discarded in the next life stays gone in the one after.
    owner.dead_letters().discard(run)?;
    owner.shutdown(Duration::from_secs(5))?;
    assert_eq!(then, now, "the next life reads the run otherwise");
    let owner = open()?;
    let after = owner.dead_letters().list()?;
    owner.shutdown(Duration::from_secs(5))?;
    assert!(after.is_empty(), "the letter came back: {after:?}");
    Ok(())
}

#[test]
fn test_a_discarded_letter_of_a_remote_payment_stays_discarded_after_a_restart() -> R {
    remote_letter_discarded(false)
}

#[test]
fn test_a_discarded_letter_of_a_remote_payment_stays_discarded_after_a_compaction_and_a_restart()
-> R {
    remote_letter_discarded(true)
}

/// A connected engine that serves "slow" with a handler that says it began
/// and then waits for `go`, and a run of it that has begun.
#[allow(clippy::type_complexity)]
fn slow_worker(
    owner: &Engine,
    workers: usize,
) -> Result<(Engine, RunId, mpsc::Sender<()>), Box<dyn std::error::Error>> {
    owner.pipeline(Pipeline::new("slow").on("go").step(Step::new("slow")))?;
    let w = worker(owner, workers)?;
    let (began, begins) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let gone = Mutex::new(gone);
    w.handler("slow", move |_| {
        let _ = began.send(());
        let _ = gone
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recv_timeout(Duration::from_secs(20));
        Ok(())
    })?;
    let run = owner.emit("go", b"")?.runs[0];
    begins.recv_timeout(Duration::from_secs(10))?;
    Ok((w, run, go))
}

/// `shutdown` of a connected engine waits for the running handler, whose
/// result counts, and the engine gives the worker nothing more meanwhile.
#[test]
fn test_a_connected_shutdown_waits_for_the_running_handler() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let (w, run, go) = slow_worker(&owner, 2)?;
    let stop = std::thread::spawn(move || {
        let start = Instant::now();
        let busy = w.shutdown(Duration::from_secs(10)).map(|r| r.busy_workers);
        (busy.ok(), start.elapsed())
    });
    wait("the worker to serve nothing", || {
        owner
            .monitor()
            .snapshot()
            .is_ok_and(|s| s.remote_workers.iter().all(|w| w.handlers.is_empty()))
    })?;
    // Another worker gets what comes now, at once.
    let other = worker(&owner, 1)?;
    other.handler("slow", |_| Ok(()))?;
    let start = Instant::now();
    let next = owner.emit("go", b"")?.runs[0];
    assert_eq!(ended(&owner, next)?, RunStatus::Completed);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    assert!(!stop.is_finished(), "the handler still runs");
    std::thread::sleep(Duration::from_millis(300));
    go.send(())?;
    let (busy, took) = stop.join().map_err(|_| "the shutdown panicked")?;
    assert_eq!(busy, Some(0));
    assert!(took < Duration::from_secs(9), "waited {took:?}");
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Completed, "{d:?}");
    assert_eq!(d.steps[0].attempts, 1);
    other.shutdown(Duration::from_secs(1))?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// A handler that hangs holds a connected engine's `shutdown` no longer
/// than its deadline, and is counted as busy.
#[test]
fn test_a_connected_shutdown_leaves_a_hanging_handler_at_its_deadline() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let (w, run, go) = slow_worker(&owner, 1)?;
    let start = Instant::now();
    let report = w.shutdown(Duration::from_millis(500))?;
    let took = start.elapsed();
    assert_eq!(report.busy_workers, 1);
    assert!(took >= Duration::from_millis(500), "{took:?}");
    assert!(took < Duration::from_secs(5), "{took:?}");
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Running, "{d:?}");
    drop(go);
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// Handlers registered by several threads at once are all served: the last
/// list the engine is told of is the whole one.
#[test]
fn test_handlers_registered_at_once_are_all_served() -> R {
    const THREADS: usize = 6;
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    for round in 0..60 {
        let w = worker(&owner, 1)?;
        let gate = std::sync::Barrier::new(THREADS);
        let registered = std::thread::scope(|s| {
            let threads: Vec<_> = (0..THREADS)
                .map(|n| {
                    let (w, gate) = (&w, &gate);
                    s.spawn(move || {
                        gate.wait();
                        w.handler(&format!("h{n}"), |_| Ok(())).is_ok()
                    })
                })
                .collect();
            threads.into_iter().all(|t| t.join().unwrap_or(false))
        });
        assert!(registered);
        wait(&format!("all handlers of round {round}"), || {
            owner
                .monitor()
                .snapshot()
                .is_ok_and(|s| s.remote_workers.iter().any(|w| w.handlers.len() == THREADS))
        })?;
        w.shutdown(Duration::from_secs(1))?;
        wait("the worker to leave", || {
            owner
                .monitor()
                .snapshot()
                .is_ok_and(|s| s.remote_workers.is_empty())
        })?;
    }
    Ok(())
}

/// The longest deadline there is means "however long it takes", on both
/// kinds of engine.
#[test]
fn test_a_shutdown_takes_the_longest_deadline() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key)?;
    let (w, run, go) = slow_worker(&owner, 1)?;
    let stop = std::thread::spawn(move || w.shutdown(Duration::MAX).map(|r| r.busy_workers));
    std::thread::sleep(Duration::from_millis(200));
    assert!(!stop.is_finished());
    go.send(())?;
    assert_eq!(stop.join().map_err(|_| "the shutdown panicked")??, 0);
    assert_eq!(ended(&owner, run)?, RunStatus::Completed);
    assert_eq!(owner.shutdown(Duration::MAX)?.busy_workers, 0);
    Ok(())
}

// ------------------------------------------- a slow link with much to send

/// What a healthy handler does while the link is slow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Busy {
    /// Beats on time.
    Beats,
    /// Waits for a checkpoint, behind all that is queued.
    Checkpoint,
    /// Returned: its result is behind all that is queued.
    Returns,
}

/// A worker on a link that takes 0.1 s for each write, and events emitted
/// from its process that take about 5 s to go. Slow by the link and not by
/// the bytes: a build that is not optimised can take a second to seal and
/// open 1 MiB on a slow machine, and the heartbeats would then wait for the
/// engine to read.
struct Slow {
    sim: Arc<Sim>,
    worker: Arc<Engine>,
    emitting: Vec<std::thread::JoinHandle<()>>,
}

impl Slow {
    fn new(owner: &Engine, log: &Arc<SecurityLog>) -> Result<Self, Box<dyn std::error::Error>> {
        let sim = Arc::new(Sim::new(sim_host(owner, log), Script::default()));
        let worker = Arc::new(sim_worker(&sim)?);
        Ok(Self {
            sim,
            worker,
            emitting: Vec::new(),
        })
    }

    /// Fills the queue; it takes longer to send than any window here.
    fn fill(&mut self) {
        self.sim.pace(100);
        // Two of them make a write of two pieces.
        for _ in 0..48 {
            let w = Arc::clone(&self.worker);
            self.emitting.push(std::thread::spawn(move || {
                let _ = w.emit("noise", &vec![3; 33 * 1024]);
            }));
        }
        std::thread::sleep(Duration::from_millis(300));
    }

    fn end(self) -> R {
        self.sim.pace(0);
        for t in self.emitting {
            t.join().map_err(|_| "an emitting thread panicked")?;
        }
        let worker = Arc::into_inner(self.worker).ok_or("the worker is still held")?;
        worker.shutdown(Duration::from_secs(5))?;
        Ok(())
    }
}

/// A healthy task keeps its worker while megabytes wait for a slow link: its
/// heartbeats do not wait behind them, and a handler that waits for the
/// engine is no silent one.
#[test]
fn test_a_healthy_task_on_a_slow_link_with_much_to_send_keeps_its_worker() -> R {
    for busy in [Busy::Beats, Busy::Checkpoint, Busy::Returns] {
        let log = Arc::new(SecurityLog::new());
        let owner = owner(&log, worker_key)?;
        owner.pipeline(
            Pipeline::new("p").on("p.in").step(
                Step::new("work")
                    .heartbeat_timeout(Duration::from_secs(3))
                    .max_replacements(0),
            ),
        )?;
        let mut slow = Slow::new(&owner, &log)?;
        let (inside, full) = (flag(), flag());
        let (i, f) = (Arc::clone(&inside), Arc::clone(&full));
        slow.worker.handler("work", move |ctx| {
            use std::sync::atomic::Ordering::SeqCst;
            i.store(true, SeqCst);
            while !f.load(SeqCst) {
                ctx.heartbeat()?;
                std::thread::sleep(Duration::from_millis(5));
            }
            let start = Instant::now();
            while busy == Busy::Beats && start.elapsed() < Duration::from_secs(4) {
                ctx.heartbeat()?;
                std::thread::sleep(Duration::from_millis(20));
            }
            if busy == Busy::Checkpoint {
                ctx.checkpoint(b"half")?;
            }
            Ok(())
        })?;
        let run = owner.emit("p.in", b"")?.runs[0];
        wait("the handler", || {
            inside.load(std::sync::atomic::Ordering::SeqCst)
        })?;
        slow.fill();
        full.store(true, std::sync::atomic::Ordering::SeqCst);
        let end = ended(&owner, run)?;
        let d = owner.monitor().run(run)?.ok_or("no run")?;
        assert_eq!(end, RunStatus::Completed, "{busy:?}: {d:?}");
        assert_eq!(d.steps[0].attempts, 1, "{busy:?}: {d:?}");
        slow.end()?;
        owner.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

/// The engine asks what a worker runs, for a task that went silent, and the
/// answer comes too late over a slow link: the connection is closed, and the
/// healthy task beside the silent one goes on over the next.
#[test]
fn test_a_probe_answer_late_on_a_slow_link_costs_no_healthy_task() -> R {
    let log = Arc::new(SecurityLog::new());
    // Less than one write takes on the slow link: every answer is late.
    let owner = owner_probing(&log, worker_key, Duration::from_millis(5))?;
    for (name, replacements) in [("silent", 3), ("healthy", 0)] {
        owner.pipeline(
            Pipeline::new(name).on(&format!("{name}.in")).step(
                Step::new(name)
                    .heartbeat_timeout(Duration::from_secs(3))
                    .max_replacements(replacements),
            ),
        )?;
    }
    let mut slow = Slow::new(&owner, &log)?;
    let go = flag();
    let _open = Open(Arc::clone(&go));
    let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let g = Arc::clone(&go);
    slow.worker.handler("silent", move |_| {
        use std::sync::atomic::Ordering::SeqCst;
        let hangs = first.swap(false, SeqCst);
        while hangs && !g.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    })?;
    let (inside, over) = (flag(), flag());
    let (i, o) = (Arc::clone(&inside), Arc::clone(&over));
    slow.worker.handler("healthy", move |ctx| {
        i.store(true, std::sync::atomic::Ordering::SeqCst);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(6) {
            ctx.heartbeat()?;
            std::thread::sleep(Duration::from_millis(20));
        }
        o.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    })?;
    let silent = owner.emit("silent.in", b"")?.runs[0];
    let healthy = owner.emit("healthy.in", b"")?.runs[0];
    wait("the healthy handler", || {
        inside.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    slow.fill();
    wait("the healthy handler's end", || {
        over.load(std::sync::atomic::Ordering::SeqCst)
    })?;
    slow.sim.pace(0);
    let end = ended(&owner, healthy)?;
    let d = owner.monitor().run(healthy)?.ok_or("no run")?;
    assert_eq!(end, RunStatus::Completed, "{d:?}");
    assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    let d = owner.monitor().run(silent)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts.first(), Some(&crate::Verdict::Dead));
    assert!(slow.sim.dials() > 1, "the connection was not closed");
    go.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(ended(&owner, silent)?, RunStatus::Completed);
    slow.end()?;
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// Lets a handler go when the test is over, however it ends.
struct Open(Arc<std::sync::atomic::AtomicBool>);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}
