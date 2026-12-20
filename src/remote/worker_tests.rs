//! Remote workers end to end (D-072): a connected engine serving handlers
//! to an engine over TCP, and raw serving clients for the refusals and the
//! leases.

use std::{
    sync::{Arc, Mutex},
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
/// health checked often.
fn owner(log: &Arc<SecurityLog>, key: PeerKey) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(Engine::builder()
        .memory()
        .workers(2)
        .health_every(Duration::from_millis(20))
        .listen("127.0.0.1:0")
        .peer_key(key)
        .security_sink(log.clone())
        .build()?)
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
    let owner = owner(&log, worker_key())?;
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
    let owner = owner(&log, worker_key())?;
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
    let owner = owner(&log, worker_key())?;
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

#[test]
fn test_an_at_most_once_step_runs_after_its_effect_is_recorded() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key())?;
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

/// A serving client that keeps the tasks pushed to it.
#[derive(Default)]
struct Catch {
    tasks: Mutex<Vec<TaskRef>>,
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
}

impl Catch {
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

fn status(r: Result<Reply, super::client::ClientError>) -> Result<Status, String> {
    match r {
        Ok(Reply::Ack { status, .. }) => Ok(status),
        other => Err(format!("{other:?}")),
    }
}

#[test]
fn test_a_result_with_another_secret_is_refused_and_reported() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key())?;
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
    let key = PeerKey::new("web", 1, &SECRET).rights(Rights::EMIT);
    let first = owner(&log, key)?;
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
    let key = PeerKey::new("mail", 1, &SECRET)
        .rights(Rights::SERVE)
        .serve_only(["send_email"]);
    let owner = owner(&log, key)?;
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
fn test_a_silent_remote_task_is_lost_and_its_late_result_refused() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = owner(&log, worker_key())?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_millis(100))),
    )?;
    // A worker that takes the task and never heartbeats.
    let silent = raw(&owner, 1)?;
    let catch = Arc::new(Catch::default());
    silent.serve(1, vec!["h".to_owned()], catch.clone());
    let run = owner.emit("p.in", b"")?.runs[0];
    wait("the task", || !catch.got().is_empty())?;
    let old = catch.got()[0];
    // The engine judges it lost and sends it again, with a new token.
    wait("the second task", || catch.got().len() >= 2)?;
    let new = catch.got()[1];
    assert_ne!(old.token, new.token);
    assert_ne!(old.secret, new.secret);
    let d = owner.monitor().run(run)?.ok_or("no run")?;
    assert!(
        d.steps[0].verdicts.contains(&crate::Verdict::Lost),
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
    let owner = owner(&log, worker_key())?;
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("slow").heartbeat_timeout(Duration::from_millis(150))),
    )?;
    let w = worker(&owner, 1)?;
    w.handler("slow", |ctx| {
        for _ in 0..12 {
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
    let owner = owner(&log, worker_key())?;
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
