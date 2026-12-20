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
    let engine = Engine::builder()
        .inline()
        .listen("127.0.0.1:0")
        .peer_key(web(Rights::EMIT))
        .security_sink(log.clone())
        .build()?;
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
    let detail = engine.monitor().run(runs[0]).ok_or("the run is gone")?;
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
        Engine::builder()
            .inline()
            .dir(dir.path())
            .listen("127.0.0.1:0")
            .peer_key(web(Rights::EMIT | Rights::DEFINE))
            .security_sink(log.clone())
            .build()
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
