//! Remote mode end to end: a client over TCP and over the simulated
//! network to a listening engine, refusals and their signals, and resends
//! across cuts (D-069).

use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

use crypt_io::Zeroizing;

use super::{
    client::{Client, ClientConfig, Dialer, Reply, Tcp},
    door::DoorConfig,
    errors::WireError,
    host::{Host, code},
    keys::{PeerKey, Rights},
    listen::{Config, Hosted},
    sim::{Fault, Script, Sim},
};
use crate::{
    Engine, MonitorEvent, Pipeline, SecurityLog, SecuritySignal, Step, ledger::tests::TempDir,
};

type R = Result<(), Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [7; 32];
const OTHER: [u8; 32] = [8; 32];

fn web(rights: Rights) -> PeerKey {
    PeerKey::new("web", 1, &SECRET).rights(rights)
}

fn config(keys: Vec<PeerKey>, define: bool) -> Config {
    Config {
        addr: "127.0.0.1:0".to_owned(),
        keys: keys.into_iter().map(Arc::new).collect(),
        define,
        heartbeat: Duration::from_millis(50),
        door: DoorConfig::default(),
        jobs: 4,
        hello_timeout: Duration::from_millis(300),
        resend: Duration::from_secs(60),
    }
}

/// An inline engine with an `order.placed` pipeline.
fn engine() -> Result<Engine, Box<dyn std::error::Error>> {
    let engine = Engine::builder().inline().build()?;
    engine.handler("pack", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("orders")
            .on("order.placed")
            .step(Step::new("pack")),
    )?;
    Ok(engine)
}

/// The engine as a host on the simulated network.
fn host(engine: &Engine, config: &Config, log: &Arc<SecurityLog>) -> Arc<dyn Host> {
    Arc::new(Hosted::new(
        Arc::downgrade(engine.inner()),
        config,
        Arc::clone(log) as Arc<dyn crate::SecuritySink>,
    ))
}

fn client(
    dialer: Arc<dyn Dialer>,
    addr: &str,
    id: u32,
    secret: &[u8; 32],
) -> std::io::Result<Client> {
    Client::start(
        ClientConfig {
            addrs: vec![addr.to_owned()],
            key_id: id,
            secret: Zeroizing::new(*secret),
            timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(2),
        },
        dialer,
    )
}

fn paths(log: &SecurityLog) -> Vec<&'static str> {
    log.signals().iter().map(|s| s.path).collect()
}

/// Waits for a signal with `path` in the log.
fn signal(log: &SecurityLog, path: &str) -> Option<SecuritySignal> {
    for _ in 0..200 {
        if let Some(s) = log.signals().into_iter().find(|s| s.path == path) {
            return Some(s);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    None
}

/// A pipeline resolved and encoded as a connected process sends it.
fn spec(client: &Client, p: &Pipeline) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let policy = client.policy().map_err(|e| format!("{e:?}"))?;
    Ok(p.resolve(&policy, &|_| true, &|_| true)?.encode())
}

fn emitted(
    r: Result<Reply, super::client::ClientError>,
) -> Result<(Vec<crate::RunId>, bool), String> {
    match r {
        Ok(Reply::Emitted {
            runs, duplicate, ..
        }) => Ok((runs, duplicate)),
        other => Err(format!("{other:?}")),
    }
}

#[test]
fn test_remote_emit_over_tcp_records_once_and_a_resend_is_a_duplicate() -> R {
    let log = Arc::new(SecurityLog::new());
    let engine = crate::test_net::listening(|| {
        Engine::builder()
            .inline()
            .listen("127.0.0.1:0")
            .peer_key(web(Rights::EMIT))
            .security_sink(log.clone())
            .build()
    })?;
    engine.handler("pack", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("orders")
            .on("order.placed")
            .step(Step::new("pack")),
    )?;
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    let (runs, dup) = emitted(c.emit(
        "order.placed",
        b"{}",
        b"order-1",
        &[("tenant", b"acme")],
        true,
    ))?;
    assert_eq!((runs.len(), dup), (1, false));
    let (again, dup) = emitted(c.emit("order.placed", b"{}", b"order-1", &[], true))?;
    assert_eq!((again, dup), (runs.clone(), true));
    engine.run_until_idle()?;
    let detail = engine.monitor().run(runs[0])?.ok_or("the run is gone")?;
    assert_eq!(detail.status, crate::RunStatus::Completed);
    // Errors keep their meaning across the link.
    match c.emit("bad topic!", b"", b"k", &[], false) {
        Ok(Reply::Error(WireError { code: c, .. })) => assert_eq!(c, code::INVALID_TOPIC),
        other => return Err(format!("{other:?}").into()),
    }
    match c.emit("no.match", b"", b"k2", &[], true) {
        Ok(Reply::Error(WireError { code: c, .. })) => assert_eq!(c, code::NO_PIPELINE),
        other => return Err(format!("{other:?}").into()),
    }
    assert!(paths(&log).is_empty(), "{:?}", paths(&log));
    c.close();
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_remote_define_is_recorded_with_its_key_reported_and_replayed() -> R {
    let dir = TempDir::new("remote-define");
    let log = Arc::new(SecurityLog::new());
    let open = |log: &Arc<SecurityLog>| {
        crate::test_net::listening(|| {
            crate::ledger::tests::reopened(|| {
                Engine::builder()
                    .inline()
                    .dir(dir.path())
                    .listen("127.0.0.1:0")
                    .peer_key(web(Rights::EMIT | Rights::DEFINE))
                    .security_sink(log.clone())
                    .build()
            })
        })
    };
    let engine = open(&log)?;
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    let p = Pipeline::new("audit")
        .on("audit.in")
        .step(Step::new("remote-only"));
    let bytes = spec(&c, &p)?;
    assert_eq!(
        c.define("audit", &bytes),
        Ok(Reply::Defined {
            version: 1,
            new: true
        })
    );
    assert_eq!(
        c.define("audit", &bytes),
        Ok(Reply::Defined {
            version: 1,
            new: false
        })
    );
    let by = engine.inner().defined_by("audit", 1);
    assert_eq!(
        by.map(|(id, n)| (id, n.to_string())),
        Some((1, "web".to_owned()))
    );
    let s = signal(&log, "remote.define").ok_or("no remote.define signal")?;
    assert_eq!(
        (s.key_id, s.key_name.as_deref(), s.pipeline.as_str()),
        (Some(1), Some("web"), "audit")
    );
    assert_eq!(s.category, "audit");
    let seen = loop {
        if let MonitorEvent::RemoteDefine {
            pipeline,
            version,
            new,
            key_name,
            ..
        } = rx.recv_timeout(Duration::from_secs(5))?
        {
            break (pipeline, version, new, key_name);
        }
    };
    assert_eq!(seen, ("audit".to_owned(), 1, true, "web".to_owned()));
    // An emit now starts the remotely defined pipeline; its step parks
    // until a handler for it is served.
    let (runs, _) = emitted(c.emit("audit.in", b"", b"a-1", &[], true))?;
    assert_eq!(runs.len(), 1);
    c.close();
    // Recorded in the ledger: replayed, and restated by a compaction.
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(1))?;
    let engine = open(&Arc::new(SecurityLog::new()))?;
    let by = engine.inner().defined_by("audit", 1);
    assert_eq!(
        by.map(|(id, n)| (id, n.to_string())),
        Some((1, "web".to_owned()))
    );
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

#[test]
fn test_a_request_beyond_the_keys_rights_is_refused_reported_and_the_link_stays() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let c = client(sim, "engine", 1, &SECRET)?;
    let p = Pipeline::new("x").on("x.in").step(Step::new("pack"));
    let bytes = spec(&c, &p)?;
    match c.define("x", &bytes) {
        Ok(Reply::Error(WireError { code: c, .. })) => assert_eq!(c, code::NOT_ALLOWED),
        other => return Err(format!("{other:?}").into()),
    }
    let s = signal(&log, "remote.rights.exceeded").ok_or("no rights signal")?;
    assert_eq!(s.key_id, Some(1));
    let refusal = loop {
        if let MonitorEvent::LinkRefusal { path, key_name, .. } =
            rx.recv_timeout(Duration::from_secs(5))?
        {
            break (path, key_name);
        }
    };
    assert_eq!(refusal, ("remote.rights.exceeded", Some("web".to_owned())));
    // The same connection still emits.
    let (runs, _) = emitted(c.emit("order.placed", b"", b"o", &[], true))?;
    assert_eq!(runs.len(), 1);
    assert_eq!(c.connections(), 1);
    Ok(())
}

#[test]
fn test_remote_define_off_refuses_a_define_from_a_key_that_may_define() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::ALL)], false);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let c = client(sim, "engine", 1, &SECRET)?;
    let bytes = spec(&c, &Pipeline::new("x").on("x.in").step(Step::new("pack")))?;
    match c.define("x", &bytes) {
        Ok(Reply::Error(WireError {
            code: c, reason, ..
        })) => {
            assert_eq!(c, code::NOT_ALLOWED);
            assert!(reason.contains("no definitions from links"), "{reason}");
        }
        other => return Err(format!("{other:?}").into()),
    }
    assert!(signal(&log, "remote.rights.exceeded").is_some());
    match c.emit("x.in", b"", b"k", &[], true) {
        Ok(Reply::Error(WireError { code: c, .. })) => assert_eq!(c, code::NO_PIPELINE),
        other => return Err(format!("{other:?}").into()),
    }
    Ok(())
}

#[test]
fn test_a_define_is_checked_against_the_engines_seams() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::ALL)], true);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let c = client(sim, "engine", 1, &SECRET)?;
    // A named condition runs in the engine, so it must be registered there.
    let p = Pipeline::new("c")
        .on("c.in")
        .step(Step::new("pack").when(crate::Condition::named("vip")));
    let bytes = spec(&c, &p)?;
    match c.define("c", &bytes) {
        Ok(Reply::Error(w)) => {
            assert_eq!(w.code, code::UNKNOWN_CONDITION);
            // Rebuilt as the error a local engine gives.
            assert!(matches!(
                super::errors::define(&w),
                crate::DefineError::UnknownCondition { name } if name == "vip"
            ));
        }
        other => return Err(format!("{other:?}").into()),
    }
    // Bytes that are not a definition.
    match c.define("c", b"\x09nonsense") {
        Ok(Reply::Error(WireError { code: c, .. })) => assert_eq!(c, code::BAD_DEFINITION),
        other => return Err(format!("{other:?}").into()),
    }
    Ok(())
}

#[test]
fn test_a_wrong_secret_fails_the_handshake_and_is_reported_to_sink_and_monitor() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let (tx, rx) = mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let c = client(sim, "engine", 1, &OTHER)?;
    let s = signal(&log, "remote.handshake.failed").ok_or("no handshake signal")?;
    assert_eq!(s.key_id, Some(1));
    let seen = loop {
        if let MonitorEvent::LinkRefusal { path, .. } = rx.recv_timeout(Duration::from_secs(5))? {
            break path;
        }
    };
    assert_eq!(seen, "remote.handshake.failed");
    assert_eq!(c.connections(), 0);
    c.close();
    Ok(())
}

#[test]
fn test_an_unknown_key_id_is_reported() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let c = client(sim, "engine", 99, &SECRET)?;
    let s = signal(&log, "remote.key.unknown").ok_or("no unknown-key signal")?;
    assert_eq!((s.key_id, s.key_name), (Some(99), None));
    c.close();
    Ok(())
}

/// Counts the runs whose event payload is `payload`.
/// An inline engine listening on TCP with `orders` and a `jobs` pipeline
/// whose step fails for good.
fn operated(log: &Arc<SecurityLog>, rights: Rights) -> Result<Engine, Box<dyn std::error::Error>> {
    let engine = crate::test_net::listening(|| {
        Engine::builder()
            .inline()
            .listen("127.0.0.1:0")
            .peer_key(web(rights))
            .security_sink(log.clone())
            .build()
    })?;
    failing(&engine)?;
    Ok(engine)
}

fn failing(engine: &Engine) -> R {
    engine.handler("pack", |_| Ok(()))?;
    engine.handler("fail", |_| Err(crate::StepError::permanent("no stock")))?;
    engine.pipeline(
        Pipeline::new("orders")
            .on("order.placed")
            .step(Step::new("pack")),
    )?;
    engine.pipeline(Pipeline::new("jobs").on("job.bad").step(Step::new("fail")))?;
    Ok(())
}

fn answer(r: Result<Reply, super::client::ClientError>) -> Result<Vec<u8>, String> {
    match r {
        Ok(Reply::Answer(body)) => Ok(body),
        other => Err(format!("{other:?}")),
    }
}

fn refused(r: Result<Reply, super::client::ClientError>) -> Result<u16, String> {
    match r {
        Ok(Reply::Error(e)) => Ok(e.code),
        other => Err(format!("{other:?}")),
    }
}

#[test]
fn test_queries_over_tcp_answer_as_the_engine_does_locally() -> R {
    use super::{view, wire::Query};
    let log = Arc::new(SecurityLog::new());
    let engine = operated(&log, Rights::MONITOR)?;
    let live = engine.emit("order.placed", b"1")?.runs[0];
    let dead = engine.emit("job.bad", b"2")?.runs[0];
    engine.run_until_idle()?;
    let _ = engine.emit("order.placed", b"3")?;
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    let d = |e: crate::ledger::codec::DecodeError| e.describe();

    let run = view::decode_run(&answer(c.query(Query::Run(live)))?).map_err(d)?;
    assert_eq!(
        format!("{run:?}"),
        format!("{:?}", engine.monitor().run(live)?)
    );
    let none = view::decode_run(&answer(
        c.query(Query::Run(crate::RunId::from_bytes([9; 16]))),
    )?)
    .map_err(d)?;
    assert!(none.is_none());
    let letters = view::decode_dead_letters(&answer(c.query(Query::DeadLetters))?).map_err(d)?;
    assert_eq!(
        format!("{letters:?}"),
        format!("{:?}", engine.dead_letters().list()?)
    );
    assert_eq!(letters[0].run, dead);
    let snap = view::decode_snapshot(&answer(c.query(Query::Snapshot))?).map_err(d)?;
    let here = engine.monitor().snapshot()?;
    assert_eq!(
        (
            snap.live_runs,
            snap.dead_letters,
            snap.queued,
            snap.pipelines.len()
        ),
        (
            here.live_runs,
            here.dead_letters,
            here.queued,
            here.pipelines.len()
        )
    );
    let tasks = Query::Tasks {
        pipeline: Some("orders"),
        older_than_ms: 0,
    };
    let tasks = view::decode_tasks(&answer(c.query(tasks))?).map_err(d)?;
    let filter = crate::TaskFilter::new().pipeline("orders");
    assert_eq!(
        format!("{tasks:?}"),
        format!("{:?}", engine.monitor().tasks(&filter)?)
    );
    assert!(paths(&log).is_empty(), "{:?}", paths(&log));

    // A key without the monitor right is refused, reported, and kept.
    let log = Arc::new(SecurityLog::new());
    let other = operated(&log, Rights::EMIT)?;
    let addr = other.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    assert_eq!(refused(c.query(Query::Snapshot))?, code::NOT_ALLOWED);
    assert_eq!(paths(&log), ["remote.rights.exceeded"]);
    assert!(emitted(c.emit("order.placed", b"", b"k", &[], true)).is_ok());
    Ok(())
}

#[test]
fn test_operations_over_tcp_act_as_they_do_locally() -> R {
    use super::wire::Operation;
    let log = Arc::new(SecurityLog::new());
    let engine = operated(&log, Rights::OPERATE)?;
    let live = engine.emit("order.placed", b"1")?.runs[0];
    let dead = engine.emit("job.bad", b"2")?.runs[0];
    let gone = engine.emit("job.bad", b"3")?.runs[0];
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    // The order is still live; the jobs fail when run.
    assert!(matches!(
        c.operate(Operation::Cancel, live),
        Ok(Reply::Done)
    ));
    assert_eq!(
        engine.monitor().run(live)?.map(|d| d.status),
        Some(crate::RunStatus::Cancelled)
    );
    assert_eq!(refused(c.operate(Operation::Cancel, live))?, code::FINISHED);
    engine.run_until_idle()?;
    assert_eq!(engine.dead_letters().list()?.len(), 2);
    assert!(matches!(
        c.operate(Operation::Replay, dead),
        Ok(Reply::Done)
    ));
    assert!(matches!(
        c.operate(Operation::Discard, gone),
        Ok(Reply::Done)
    ));
    let left: Vec<_> = engine
        .dead_letters()
        .list()?
        .iter()
        .map(|d| d.run)
        .collect();
    assert!(left.is_empty(), "{left:?}");
    assert_eq!(
        refused(c.operate(Operation::Discard, gone))?,
        code::UNKNOWN_RUN
    );
    let nobody = crate::RunId::from_bytes([3; 16]);
    assert_eq!(
        refused(c.operate(Operation::Cancel, nobody))?,
        code::UNKNOWN_RUN
    );
    // The replayed run fails again, as it would locally.
    engine.run_until_idle()?;
    assert_eq!(engine.dead_letters().list()?[0].run, dead);
    // Errors come back as the local engine's.
    let w = match c.operate(Operation::Cancel, live) {
        Ok(Reply::Error(w)) => w,
        other => return Err(format!("{other:?}").into()),
    };
    assert!(matches!(
        super::errors::cancel(&w, live),
        crate::CancelError::Finished { run } if run == live
    ));
    assert!(paths(&log).is_empty(), "{:?}", paths(&log));
    Ok(())
}

/// An inline engine on the simulated network with a dead-lettered run, a
/// finished one and a live one.
fn cut_engine() -> Result<(Engine, [crate::RunId; 3]), Box<dyn std::error::Error>> {
    let engine = Engine::builder().inline().build()?;
    failing(&engine)?;
    let dead = engine.emit("job.bad", b"1")?.runs[0];
    let gone = engine.emit("job.bad", b"2")?.runs[0];
    engine.run_until_idle()?;
    let live = engine.emit("order.placed", b"3")?.runs[0];
    Ok((engine, [dead, gone, live]))
}

#[test]
fn test_an_operation_resent_after_a_cut_counts_as_done_once() -> R {
    use super::wire::Operation;
    for op in [Operation::Cancel, Operation::Replay, Operation::Discard] {
        let (engine, [dead, gone, live]) = cut_engine()?;
        let log = Arc::new(SecurityLog::new());
        let cfg = config(vec![web(Rights::OPERATE)], true);
        // The hello, the proving ping, then the operation: the cut comes
        // after the engine did it, before its reply left.
        let sim = Arc::new(Sim::new(
            host(&engine, &cfg, &log),
            Script::new([Fault::CutUp(3)]),
        ));
        let c = client(sim, "engine", 1, &SECRET)?;
        let run = match op {
            Operation::Cancel => live,
            Operation::Replay => dead,
            Operation::Discard => gone,
        };
        let reply = c.operate(op, run);
        assert!(matches!(reply, Ok(Reply::Done)), "{op:?}: {reply:?}");
        assert_eq!(c.connections(), 2, "{op:?}");
        let status = engine.monitor().run(run)?.map(|d| d.status);
        let letters = engine.dead_letters().list()?;
        match op {
            Operation::Cancel => assert_eq!(status, Some(crate::RunStatus::Cancelled)),
            Operation::Replay => {
                assert_eq!(status, Some(crate::RunStatus::Running));
                assert!(letters.iter().all(|d| d.run != dead));
            }
            Operation::Discard => {
                assert!(status.is_none());
                assert!(letters.iter().all(|d| d.run != gone));
            }
        }
        // A first copy that never arrived is not taken as done: a discard
        // of a run the engine never had is refused even after a cut.
        if op == Operation::Discard {
            let (engine, _) = cut_engine()?;
            let sim = Arc::new(Sim::new(
                host(&engine, &cfg, &log),
                Script::new([Fault::CutUp(2), Fault::Refuse]),
            ));
            let c = client(sim, "engine", 1, &SECRET)?;
            let nobody = crate::RunId::from_bytes([4; 16]);
            assert_eq!(refused(c.operate(op, nobody))?, code::UNKNOWN_RUN);
        }
    }
    Ok(())
}

/// Runs an operation job on the host as a link would, and decodes the
/// reply.
fn job(
    host: &Arc<dyn Host>,
    op: super::wire::Operation,
    run: crate::RunId,
    key: u8,
    first_epoch: u32,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut out = Vec::new();
    let peer_key = web(Rights::OPERATE);
    let job = super::host::Job::Operate {
        req: 1,
        op,
        run,
        key: [key; 16],
        first_epoch,
    };
    host.run(job, &peer_key, None, &mut out);
    Ok(
        match super::wire::Msg::decode(&out).map_err(|e| e.describe())? {
            super::wire::Msg::Error { code, .. } => format!("error {code}"),
            other => format!("{other:?}"),
        },
    )
}

#[test]
fn test_every_copy_of_an_operation_gets_the_first_copys_outcome() -> R {
    use super::wire::Operation;
    let (engine, [dead, _gone, live]) = cut_engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::OPERATE)], true);
    let host = host(&engine, &cfg, &log);
    let epoch = engine.inner().ledger_epoch();
    // A copy gets the first one's outcome, refusals included.
    assert_eq!(
        job(&host, Operation::Cancel, live, 1, 0)?,
        "Done { req: 1 }"
    );
    assert_eq!(
        job(&host, Operation::Cancel, live, 1, epoch)?,
        "Done { req: 1 }"
    );
    let finished = format!("error {}", code::FINISHED);
    assert_eq!(job(&host, Operation::Cancel, live, 2, 0)?, finished);
    assert_eq!(job(&host, Operation::Cancel, live, 2, epoch)?, finished);
    // The same run under a new key is a new request.
    assert_eq!(
        job(&host, Operation::Replay, dead, 3, 0)?,
        "Done { req: 1 }"
    );
    let unknown = format!("error {}", code::UNKNOWN_RUN);
    assert_eq!(job(&host, Operation::Replay, dead, 4, 0)?, unknown);
    // A copy resent across a restart (first sent in another epoch) finds no
    // record: the run's state answers for its first copy.
    let before = epoch + 1;
    assert_eq!(
        job(&host, Operation::Cancel, live, 5, before)?,
        "Done { req: 1 }"
    );
    assert_eq!(
        job(&host, Operation::Replay, dead, 6, before)?,
        "Done { req: 1 }"
    );
    let nobody = crate::RunId::from_bytes([4; 16]);
    assert_eq!(
        job(&host, Operation::Discard, nobody, 7, before)?,
        "Done { req: 1 }"
    );
    // But not for a copy from this engine's own epoch.
    assert_eq!(job(&host, Operation::Discard, nobody, 8, epoch)?, unknown);
    Ok(())
}

#[test]
fn test_a_watch_over_tcp_streams_the_engines_events() -> R {
    let log = Arc::new(SecurityLog::new());
    let engine = operated(&log, Rights::MONITOR | Rights::EMIT)?;
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    let (tx, rx) = mpsc::sync_channel(1024);
    let started = c.watch(tx);
    assert!(matches!(started, Ok(Reply::Done)), "{started:?}");
    let (runs, _) = emitted(c.emit("order.placed", b"w", b"w-1", &[], true))?;
    engine.run_until_idle()?;
    let mut seen = Vec::new();
    while !seen
        .iter()
        .any(|e| matches!(e, MonitorEvent::RunFinished { run, .. } if *run == runs[0]))
    {
        seen.push(rx.recv_timeout(Duration::from_secs(5))?);
    }
    assert!(
        matches!(seen[0], MonitorEvent::RunStarted { run, .. } if run == runs[0]),
        "{seen:?}"
    );
    // Stopped: nothing more arrives.
    c.unwatch();
    std::thread::sleep(Duration::from_millis(100));
    while rx.try_recv().is_ok() {}
    let _ = emitted(c.emit("order.placed", b"x", b"w-2", &[], true))?;
    engine.run_until_idle()?;
    std::thread::sleep(Duration::from_millis(200));
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[test]
fn test_a_watch_reports_a_lost_link_and_starts_again_on_the_next() -> R {
    let (engine, _) = cut_engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::MONITOR)], true);
    // The hello reply, the welcome, the pong, then the watch's Done: the
    // cut comes after it.
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new([Fault::CutDown(4)]),
    ));
    let c = client(sim, "engine", 1, &SECRET)?;
    let (tx, rx) = mpsc::sync_channel(64);
    assert!(matches!(c.watch(tx), Ok(Reply::Done)));
    let health =
        |rx: &mpsc::Receiver<MonitorEvent>| -> Result<crate::Health, Box<dyn std::error::Error>> {
            loop {
                if let MonitorEvent::Health {
                    component: "link",
                    health,
                    ..
                } = rx.recv_timeout(Duration::from_secs(5))?
                {
                    return Ok(health);
                }
            }
        };
    assert_eq!(health(&rx)?, crate::Health::Down);
    assert_eq!(health(&rx)?, crate::Health::Ok);
    // The watch is on again: events flow on the new link.
    let _ = engine.emit("order.placed", b"again")?;
    loop {
        if let MonitorEvent::RunStarted { .. } = rx.recv_timeout(Duration::from_secs(5))? {
            break;
        }
    }
    Ok(())
}

/// A host whose second watch is installed `late` after it is asked for:
/// an engine slow to take the watch on a new connection.
struct LateWatch {
    host: Arc<dyn Host>,
    late: Duration,
    watches: std::sync::atomic::AtomicUsize,
}

impl Host for LateWatch {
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
    fn run(
        &self,
        job: super::host::Job,
        key: &PeerKey,
        peer: Option<std::net::SocketAddr>,
        out: &mut Vec<u8>,
    ) {
        self.host.run(job, key, peer, out);
    }
    fn watch(&self, sink: Box<dyn FnMut(&MonitorEvent) + Send>) -> Box<dyn Send> {
        if self
            .watches
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            == 1
        {
            std::thread::sleep(self.late);
        }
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
        task: &super::wire::TaskRef,
        progress: Option<u64>,
        key: &PeerKey,
        peer: Option<std::net::SocketAddr>,
    ) {
        self.host.heartbeat(from, task, progress, key, peer);
    }
    fn probed(&self, from: u64, nonce: u64, tokens: &[crate::Token]) {
        self.host.probed(from, nonce, tokens);
    }

    fn arrivals(
        &self,
        from: u64,
        keep: Option<Arc<crate::engine::lease::Arrivals>>,
    ) -> Option<Arc<crate::engine::lease::Arrivals>> {
        self.host.arrivals(from, keep)
    }
}

/// The link is reported back up only once the engine has the watch again:
/// an event right after the `Ok` health event reaches the watch.
#[test]
fn test_a_watch_reports_the_link_up_only_once_the_engine_has_it_again() -> R {
    let (engine, _) = cut_engine()?;
    let log = Arc::new(SecurityLog::new());
    // The line installs the watch on its own thread, so holding the watch
    // holds its pongs too: the heartbeat is long here, so a slow machine
    // never misses three of them while the watch is held and drops the link
    // a second time.
    let cfg = Config {
        heartbeat: Duration::from_millis(500),
        ..config(vec![web(Rights::MONITOR)], true)
    };
    let host: Arc<dyn Host> = Arc::new(LateWatch {
        host: host(&engine, &cfg, &log),
        late: Duration::from_millis(100),
        watches: std::sync::atomic::AtomicUsize::new(0),
    });
    // The hello reply, the welcome, the pong, then the watch's Done: the
    // cut comes after it.
    let sim = Arc::new(Sim::new(host, Script::new([Fault::CutDown(4)])));
    let c = client(sim, "engine", 1, &SECRET)?;
    let (tx, rx) = mpsc::sync_channel(64);
    assert!(matches!(c.watch(tx), Ok(Reply::Done)));
    let mut healths = Vec::new();
    while healths.len() < 2 {
        if let MonitorEvent::Health {
            component: "link",
            health,
            ..
        } = rx.recv_timeout(Duration::from_secs(5))?
        {
            healths.push(health);
        }
    }
    assert_eq!(healths, [crate::Health::Down, crate::Health::Ok]);
    let _ = engine.emit("order.placed", b"right after")?;
    loop {
        match rx.recv_timeout(Duration::from_secs(2)) {
            Ok(MonitorEvent::RunStarted { .. }) => break,
            Ok(_) => {}
            Err(_) => return Err("an event right after the link was back up was missed".into()),
        }
    }
    Ok(())
}

#[test]
fn test_a_watch_asked_before_the_link_is_up_is_sent_once() -> R {
    let (engine, _) = cut_engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::MONITOR)], true);
    // The first connection is refused, so the watch is still waiting for
    // its answer when the second one comes up.
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new([Fault::Refuse]),
    ));
    let c = client(sim, "engine", 1, &SECRET)?;
    let (tx, rx) = mpsc::sync_channel(64);
    let started = c.watch(tx);
    assert!(matches!(started, Ok(Reply::Done)), "{started:?}");
    let _ = engine.emit("order.placed", b"once")?;
    loop {
        if let MonitorEvent::RunStarted { .. } = rx.recv_timeout(Duration::from_secs(5))? {
            break;
        }
    }
    Ok(())
}

fn runs_of(engine: &Engine, payload: &[u8]) -> usize {
    engine.inner().runs_with_payload(payload)
}

#[test]
fn test_a_cut_after_the_emit_reached_the_engine_resends_with_the_same_key() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    // Client frames: the hello, the proving ping, then the emit. The cut
    // comes after the engine recorded the emit, before its reply leaves.
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new([Fault::CutUp(3)]),
    ));
    let c = client(sim, "engine", 1, &SECRET)?;
    let key = c.generate_key();
    let (runs, dup) = emitted(c.emit("order.placed", b"cut-1", &key, &[], true))?;
    assert_eq!((runs.len(), dup), (1, true));
    assert_eq!(c.connections(), 2);
    assert_eq!(runs_of(&engine, b"cut-1"), 1);
    Ok(())
}

#[test]
fn test_a_cut_before_the_emit_reached_the_engine_records_it_on_the_resend() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new([Fault::CutUp(2), Fault::Refuse, Fault::Refuse]),
    ));
    let c = client(sim, "engine", 1, &SECRET)?;
    let key = c.generate_key();
    let (runs, dup) = emitted(c.emit("order.placed", b"cut-2", &key, &[], true))?;
    assert_eq!((runs.len(), dup), (1, false));
    assert_eq!(runs_of(&engine, b"cut-2"), 1);
    Ok(())
}

#[test]
fn test_a_silent_engine_is_left_after_three_heartbeats_and_the_emit_resent() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    // The engine's replies stop after the hello reply and the welcome: the
    // pong and the emit's reply never arrive, and nothing is closed.
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new([Fault::HoldDown(2)]),
    ));
    let c = client(sim, "engine", 1, &SECRET)?;
    let key = c.generate_key();
    let (runs, dup) = emitted(c.emit("order.placed", b"quiet", &key, &[], true))?;
    assert_eq!((runs.len(), dup), (1, true));
    assert_eq!(c.connections(), 2);
    assert_eq!(runs_of(&engine, b"quiet"), 1);
    Ok(())
}

#[test]
fn test_no_engine_within_the_timeout_is_unavailable() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(
        host(&engine, &cfg, &log),
        Script::new(std::iter::repeat_n(Fault::Refuse, 1000)),
    ));
    let c = Client::start(
        ClientConfig {
            addrs: vec!["engine".to_owned()],
            key_id: 1,
            secret: Zeroizing::new(SECRET),
            timeout: Duration::from_millis(200),
            connect_timeout: Duration::from_millis(100),
        },
        sim,
    )?;
    let key = c.generate_key();
    match c.emit("order.placed", b"", &key, &[], true) {
        Err(super::client::ClientError::Unavailable { after }) => {
            assert!(after >= Duration::from_millis(200));
        }
        other => return Err(format!("{other:?}").into()),
    }
    Ok(())
}

#[test]
fn test_generated_keys_are_unique_and_marked() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    let sim = Arc::new(Sim::new(host(&engine, &cfg, &log), Script::default()));
    let a = client(sim.clone(), "engine", 1, &SECRET)?;
    let b = client(sim, "engine", 1, &SECRET)?;
    let keys = [a.generate_key(), a.generate_key(), b.generate_key()];
    assert!(keys.iter().all(|k| crate::core::is_generated(k)));
    assert_ne!(keys[0], keys[1]);
    assert_ne!(keys[0], keys[2]);
    Ok(())
}

/// A listener on the loopback for `engine`, with the test's settings.
fn listening(
    engine: &Engine,
    cfg: &Config,
    log: &Arc<SecurityLog>,
) -> Result<super::listen::Listening, String> {
    super::listen::Listening::start(
        Arc::downgrade(engine.inner()),
        cfg,
        Arc::clone(log) as Arc<dyn crate::SecuritySink>,
    )
}

#[test]
fn test_slowloris_is_cut_at_the_hello_deadline_and_reported() -> R {
    use std::io::{Read, Write};
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let cfg = config(vec![web(Rights::EMIT)], true);
    let mut l = listening(&engine, &cfg, &log)?;
    // Two bytes of a hello's header, then nothing.
    let mut slow = std::net::TcpStream::connect(l.addrs()[0])?;
    // Set before the engine closes it: macOS refuses socket options on a
    // socket its peer has closed.
    slow.set_read_timeout(Some(Duration::from_secs(5)))?;
    slow.write_all(&[0, 0])?;
    let s = signal(&log, "remote.hello.slow").ok_or("no slow-hello signal")?;
    assert_eq!(s.addr, Some(std::net::IpAddr::from([127, 0, 0, 1])));
    let mut buf = [0u8; 8];
    // Closed by the engine: the end of the stream or a reset.
    assert!(matches!(slow.read(&mut buf), Ok(0) | Err(_)));
    l.stop(Duration::from_secs(1));
    Ok(())
}

#[test]
fn test_repeated_failed_handshakes_ban_the_source_at_the_door() -> R {
    let engine = engine()?;
    let log = Arc::new(SecurityLog::new());
    let mut cfg = config(vec![web(Rights::EMIT)], true);
    cfg.door = DoorConfig {
        strikes: 2,
        window: Duration::from_secs(60),
        ..DoorConfig::default()
    };
    let mut l = listening(&engine, &cfg, &log)?;
    let addr = l.addrs()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &OTHER)?;
    let s = signal(&log, "remote.source.banned").ok_or("no ban signal")?;
    assert_eq!(s.addr, Some(std::net::IpAddr::from([127, 0, 0, 1])));
    assert!(signal(&log, "remote.source.refused").is_some());
    c.close();
    l.stop(Duration::from_secs(1));
    Ok(())
}

/// R-2 and R-5 for the engine's side (D-069), over loopback TCP: a remote
/// emit's round trip against a local emit (B-3 per event: memory ledger, no
/// pipeline, one emitter, a fresh key each time), and a new connection
/// (dial, handshake, the proving ping, the welcome) with one emit on it.
/// The door lets an address open 20 connections a second with a burst of
/// 40 (bouncer-io's default budget), so each round of R-5 opens 20 links
/// after a two-second pause that refills the bucket, outside the timing.
/// Nine rounds alternating; medians. Release build, pinned:
/// `cargo test --release --features remote --lib bench_r2 -- --ignored --nocapture`.
#[test]
#[ignore = "a benchmark: run it in release, pinned"]
fn bench_r2_remote_emit_round_trip() -> R {
    const N: u32 = 20_000;
    const LINKS: u32 = 20;
    let engine = Engine::builder()
        .listen("127.0.0.1:0")
        .peer_key(web(Rights::EMIT))
        .security_sink(Arc::new(SecurityLog::new()))
        .build()?;
    let addr = engine.listening()[0].to_string();
    let c = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
    let (mut local, mut remote, mut link) = (Vec::new(), Vec::new(), Vec::new());
    let mut n = 0u64;
    let mut key = || {
        n += 1;
        format!("bench-{n}").into_bytes()
    };
    for round in 0..9 {
        let mut timed = |which: u8| -> Result<(), Box<dyn std::error::Error>> {
            if which == 2 {
                std::thread::sleep(Duration::from_secs(2));
            }
            let start = std::time::Instant::now();
            match which {
                0 => {
                    for _ in 0..N {
                        engine.emit_with("bench.in", b"{}").key(&key()).send()?;
                    }
                    local.push(start.elapsed().as_nanos() as f64 / f64::from(N));
                }
                1 => {
                    for _ in 0..N {
                        emitted(c.emit("bench.in", b"{}", &key(), &[], false))?;
                    }
                    remote.push(start.elapsed().as_nanos() as f64 / f64::from(N));
                }
                _ => {
                    for _ in 0..LINKS {
                        let one = client(Arc::new(Tcp), &addr, 1, &SECRET)?;
                        emitted(one.emit("bench.in", b"{}", &key(), &[], false))?;
                        one.close();
                    }
                    link.push(start.elapsed().as_nanos() as f64 / f64::from(LINKS));
                }
            }
            Ok(())
        };
        let order: [u8; 3] = if round % 2 == 0 { [0, 1, 2] } else { [2, 1, 0] };
        for w in order {
            timed(w)?;
        }
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        (v[v.len() / 2], v[0], v[v.len() - 1])
    };
    let (l, r, k) = (median(&mut local), median(&mut remote), median(&mut link));
    println!(
        "R-2 local emit:  {:>9.0} ns/event ({:.0} to {:.0})",
        l.0, l.1, l.2
    );
    println!(
        "R-2 remote emit: {:>9.0} ns/event ({:.0} to {:.0}), {:.1}x local",
        r.0,
        r.1,
        r.2,
        r.0 / l.0
    );
    println!(
        "R-5 new link + one emit: {:>9.0} ns ({:.0} to {:.0})",
        k.0, k.1, k.2
    );
    c.close();
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

// ------------------------------------------------- the connected engine

/// An engine that connects to `addr` with key 1.
fn connected(addr: &str) -> Result<Engine, Box<dyn std::error::Error>> {
    Ok(Engine::builder()
        .connect(&[addr], crate::RemoteKey::new(1, &SECRET))
        .remote_timeout(Duration::from_secs(10))
        .build()?)
}

#[test]
fn test_a_connected_engine_does_what_a_local_one_does() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = operated(&log, Rights::ALL)?;
    let addr = owner.listening()[0].to_string();
    let engine = connected(&addr)?;

    // Pipelines: defined over the link, recorded by the owner.
    let v = engine.pipeline(
        Pipeline::new("remote")
            .on("remote.in")
            .step(Step::new("pack")),
    )?;
    assert_eq!((v.name.as_str(), v.version, v.new), ("remote", 1, true));
    let again = engine.pipeline(
        Pipeline::new("remote")
            .on("remote.in")
            .step(Step::new("pack")),
    )?;
    assert!(!again.new);
    let file = "[pipeline.filed]\non = \"filed.in\"\n[[pipeline.filed.step]]\nname = \"pack\"\n";
    assert_eq!(engine.load_str(file)?[0].name, "filed");

    // Emits, with keys, duplicates and the owner's refusals.
    let sent = engine.emit("order.placed", b"1")?;
    assert_eq!(sent.runs.len(), 1);
    let keyed = engine.emit_with("order.placed", b"2").key(b"k-1").send()?;
    let dup = engine.emit_with("order.placed", b"2").key(b"k-1").send()?;
    assert!(dup.duplicate && dup.runs == keyed.runs);
    assert!(matches!(
        engine.emit("bad topic!", b""),
        Err(crate::EmitError::InvalidTopic { .. })
    ));
    assert!(matches!(
        engine.emit_with("no.match", b"").strict().send(),
        Err(crate::EmitError::NoPipeline { .. })
    ));
    assert_eq!(owner.emit("remote.in", b"")?.runs.len(), 1);

    // The monitor answers as the owner's.
    let run = sent.runs[0];
    assert_eq!(
        format!("{:?}", engine.monitor().run(run)?),
        format!("{:?}", owner.monitor().run(run)?)
    );
    assert_eq!(
        engine.monitor().snapshot()?.live_runs,
        owner.monitor().snapshot()?.live_runs
    );
    let all = crate::TaskFilter::new();
    assert_eq!(
        engine.monitor().tasks(&all)?.len(),
        owner.monitor().tasks(&all)?.len()
    );

    // Cancels and dead letters.
    engine.cancel(run)?;
    assert!(matches!(
        engine.cancel(run),
        Err(crate::CancelError::Finished { run: r }) if r == run
    ));
    let dead = engine.emit("job.bad", b"3")?.runs[0];
    owner.run_until_idle()?;
    let list = engine.dead_letters().list()?;
    assert_eq!(
        format!("{list:?}"),
        format!("{:?}", owner.dead_letters().list()?)
    );
    engine.dead_letters().replay(dead)?;
    owner.run_until_idle()?;
    engine.dead_letters().discard(dead)?;
    assert!(matches!(
        engine.dead_letters().discard(dead),
        Err(crate::DeadLetterError::UnknownRun { run: r }) if r == dead
    ));

    // Calls that are the owner's are refused here.
    assert!(matches!(
        engine.condition("x", |_| true),
        Err(crate::DefineError::NotOwner { call: "condition" })
    ));
    assert!(matches!(
        engine.run_until_idle(),
        Err(crate::RunError::NotOwner {
            call: "run_until_idle"
        })
    ));
    assert!(engine.listening().is_empty());
    engine.shutdown(Duration::from_secs(1))?;
    // The owner goes on.
    assert_eq!(owner.emit("order.placed", b"4")?.runs.len(), 1);
    Ok(())
}

#[test]
fn test_a_connected_engines_watches_share_one_link_watch() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = operated(&log, Rights::ALL)?;
    let addr = owner.listening()[0].to_string();
    let engine = connected(&addr)?;
    let (tx, rx) = mpsc::channel();
    let (tx2, rx2) = mpsc::channel();
    let a = engine.monitor().watch(move |e: &MonitorEvent| {
        let _ = tx.send(e.clone());
    });
    let b = engine.monitor().watch(move |e: &MonitorEvent| {
        let _ = tx2.send(e.clone());
    });
    let run = engine.emit("order.placed", b"w")?.runs[0];
    owner.run_until_idle()?;
    for rx in [&rx, &rx2] {
        loop {
            if let MonitorEvent::RunFinished { run: r, .. } =
                rx.recv_timeout(Duration::from_secs(5))?
                && r == run
            {
                break;
            }
        }
    }
    // One handle gone: the other still receives.
    drop(a);
    let run = engine.emit("order.placed", b"w2")?.runs[0];
    owner.run_until_idle()?;
    loop {
        if let MonitorEvent::RunFinished { run: r, .. } =
            rx2.recv_timeout(Duration::from_secs(5))?
            && r == run
        {
            break;
        }
    }
    // Both gone: the link's watch stops.
    b.stop();
    std::thread::sleep(Duration::from_millis(100));
    while rx2.try_recv().is_ok() {}
    let _ = engine.emit("order.placed", b"w3")?;
    owner.run_until_idle()?;
    std::thread::sleep(Duration::from_millis(200));
    assert!(rx2.try_recv().is_err());
    Ok(())
}

#[test]
fn test_a_connected_builder_refuses_the_owners_calls() -> R {
    let dir = TempDir::new("connect-refuses");
    let err = Engine::builder()
        .dir(dir.path())
        .inline()
        .connect(&["127.0.0.1:1"], crate::RemoteKey::new(1, &SECRET))
        .build();
    match err {
        Err(crate::OpenError::InvalidConfig {
            what: "connect",
            reason,
        }) => {
            assert!(reason.contains("dir, inline"), "{reason}");
        }
        other => return Err(format!("{other:?}").into()),
    }
    let none = Engine::builder()
        .connect(&[], crate::RemoteKey::new(1, &SECRET))
        .build();
    assert!(matches!(
        none,
        Err(crate::OpenError::InvalidConfig {
            what: "connect",
            ..
        })
    ));
    Ok(())
}

#[test]
fn test_a_connected_engine_with_no_engine_fails_as_unavailable() -> R {
    // A port bound for the whole test and never accepted on: freed, it
    // could be taken by another test's listener, which would answer.
    let silent = crate::test_net::bind_loopback()?;
    let free = silent.local_addr()?;
    let engine = Engine::builder()
        .connect(&[&free.to_string()], crate::RemoteKey::new(1, &SECRET))
        .remote_timeout(Duration::from_millis(300))
        .build()?;
    assert!(matches!(
        engine.emit("order.placed", b""),
        Err(crate::EmitError::Unavailable { .. })
    ));
    assert!(matches!(
        engine.pipeline(Pipeline::new("p").on("p.in").step(Step::new("a"))),
        Err(crate::DefineError::Unavailable { .. })
    ));
    // The monitor says there was no answer, rather than "nothing there".
    let m = engine.monitor();
    assert!(matches!(
        m.snapshot(),
        Err(crate::MonitorError::Unavailable { .. })
    ));
    assert!(matches!(
        m.run(crate::RunId::from_bytes([1; 16])),
        Err(crate::MonitorError::Unavailable { .. })
    ));
    assert!(matches!(
        m.tasks(&crate::TaskFilter::new()),
        Err(crate::MonitorError::Unavailable { .. })
    ));
    assert!(matches!(
        engine.dead_letters().list(),
        Err(crate::MonitorError::Unavailable { .. })
    ));
    // After shutdown, every call says so.
    let m = engine.monitor();
    engine.shutdown(Duration::from_secs(1))?;
    assert!(matches!(
        m.snapshot(),
        Err(crate::MonitorError::ShuttingDown)
    ));
    drop(silent);
    Ok(())
}

/// A port that refuses: bound, then freed. Another test's listener may take
/// it in between, so either outcome passes: refused, the calls fail as
/// unavailable; answered by something that is not this engine, they fail
/// all the same. Neither hangs.
#[test]
fn test_a_connected_engine_whose_address_refuses_fails_as_unavailable() -> R {
    let free = crate::test_net::bind_loopback()?.local_addr()?;
    let engine = Engine::builder()
        .connect(&[&free.to_string()], crate::RemoteKey::new(1, &SECRET))
        .remote_timeout(Duration::from_millis(300))
        .build()?;
    let start = std::time::Instant::now();
    let emitted = engine.emit("order.placed", b"");
    let snap = engine.monitor().snapshot();
    let took = start.elapsed();
    // Taken by another listener now, it may have been during the calls.
    let refused = std::net::TcpStream::connect_timeout(&free, Duration::from_millis(200)).is_err();
    engine.shutdown(Duration::from_secs(1))?;
    assert!(emitted.is_err(), "{emitted:?}");
    assert!(snap.is_err(), "{snap:?}");
    if refused {
        assert!(
            matches!(emitted, Err(crate::EmitError::Unavailable { .. })),
            "{emitted:?}"
        );
        assert!(
            matches!(snap, Err(crate::MonitorError::Unavailable { .. })),
            "{snap:?}"
        );
    }
    assert!(took < Duration::from_secs(5), "{took:?}");
    Ok(())
}

#[test]
fn test_a_connected_engine_gets_the_owners_refusals_for_its_rights() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = operated(&log, Rights::EMIT)?;
    let addr = owner.listening()[0].to_string();
    let engine = connected(&addr)?;
    assert_eq!(engine.emit("order.placed", b"")?.runs.len(), 1);
    let run = crate::RunId::from_bytes([2; 16]);
    assert!(matches!(
        engine.cancel(run),
        Err(crate::CancelError::NotAllowed { .. })
    ));
    assert!(matches!(
        engine.pipeline(Pipeline::new("p").on("p.in").step(Step::new("pack"))),
        Err(crate::DefineError::NotAllowed { .. })
    ));
    // Reading the engine's state needs MONITOR: each refusal is a
    // MonitorError, and a security signal at the engine naming the key.
    let m = engine.monitor();
    let not_allowed = |r: Result<(), crate::MonitorError>| {
        matches!(r, Err(crate::MonitorError::NotAllowed { .. }))
    };
    assert!(not_allowed(m.snapshot().map(drop)));
    assert!(not_allowed(m.run(run).map(drop)));
    assert!(not_allowed(m.tasks(&crate::TaskFilter::new()).map(drop)));
    assert!(not_allowed(engine.dead_letters().list().map(drop)));
    // A refused watch reaches the sink as the link's health.
    let (tx, rx) = mpsc::channel();
    let _watch = m.watch(move |e: &MonitorEvent| {
        let _ = tx.send(e.clone());
    });
    match rx.recv_timeout(Duration::from_secs(5))? {
        MonitorEvent::Health {
            component: "link",
            health: crate::Health::Down,
            detail,
        } => assert!(detail.contains("may not"), "{detail}"),
        other => return Err(format!("{other:?}").into()),
    }
    // Cancel, define, four queries and the watch: seven refusals, seven
    // signals, each naming the key.
    let signals = log.signals();
    assert_eq!(signals.len(), 7, "{:?}", paths(&log));
    for s in &signals {
        assert_eq!((s.path, s.key_id), ("remote.rights.exceeded", Some(1)));
    }
    Ok(())
}

#[test]
fn test_a_connected_load_with_one_bad_pipeline_defines_none() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = operated(&log, Rights::ALL)?;
    let addr = owner.listening()[0].to_string();
    let engine = connected(&addr)?;
    // The second names a condition the engine does not have: only the
    // engine can tell (a plain handler may be a remote worker's, D-069).
    let bad = "[pipeline.q]\non = \"q.q\"\n[[pipeline.q.step]]\nname = \"pack\"\n[pipeline.r]\non = \"r.r\"\n[[pipeline.r.step]]\nname = \"pack\"\nwhen = \"nope\"\n";
    let got = engine.load_str(bad);
    assert!(
        matches!(&got, Err(crate::DefineError::UnknownCondition { name }) if name == "nope"),
        "{got:?}"
    );
    assert!(owner.emit("q.q", b"")?.runs.is_empty(), "q was not defined");
    assert!(
        !paths(&log).contains(&"remote.define"),
        "a check records nothing: {:?}",
        paths(&log)
    );
    // A good file defines every pipeline in it.
    let good = "[pipeline.q]\non = \"q.q\"\n[[pipeline.q.step]]\nname = \"pack\"\n[pipeline.r]\non = \"r.r\"\n[[pipeline.r.step]]\nname = \"pack\"\n";
    let v = engine.load_str(good)?;
    assert_eq!(
        v.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        ["q", "r"]
    );
    assert_eq!(owner.emit("q.q", b"")?.runs.len(), 1);
    Ok(())
}

#[test]
fn test_a_check_needs_the_define_right_and_the_hosts_switch() -> R {
    let log = Arc::new(SecurityLog::new());
    let owner = operated(&log, Rights::EMIT)?;
    let addr = owner.listening()[0].to_string();
    let engine = connected(&addr)?;
    let file = "[pipeline.q]\non = \"q.q\"\n[[pipeline.q.step]]\nname = \"pack\"\n";
    assert!(matches!(
        engine.load_str(file),
        Err(crate::DefineError::NotAllowed { .. })
    ));
    assert_eq!(paths(&log), ["remote.rights.exceeded"]);

    // A key with every right, on an engine that takes no definitions.
    let log = Arc::new(SecurityLog::new());
    let closed = crate::test_net::listening(|| {
        Engine::builder()
            .inline()
            .listen("127.0.0.1:0")
            .peer_key(web(Rights::ALL))
            .security_sink(log.clone())
            .remote_define(false)
            .build()
    })?;
    failing(&closed)?;
    let engine = connected(&closed.listening()[0].to_string())?;
    assert!(matches!(
        engine.load_str(file),
        Err(crate::DefineError::NotAllowed { reason }) if reason.contains("no definitions")
    ));
    Ok(())
}
