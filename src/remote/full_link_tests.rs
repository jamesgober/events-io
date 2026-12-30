//! A link that takes no more of what the client writes: the client goes on
//! reading, its callers get their answers or an error in their own time,
//! and closing it does not wait for the write.

use std::{
    io,
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    time::{Duration, Instant},
};

use crypt_io::Zeroizing;

use super::{
    client::{Client, ClientConfig, ClientError, Dialer, Reply, Tcp},
    door::DoorConfig,
    keys::{PeerKey, Rights},
    listen::{Config, Hosted},
    outbox::MAX_UNSENT,
    sim::{Script, Sim},
    wire::Msg,
};
use crate::{Engine, MAX_PAYLOAD, MonitorEvent, Pipeline, RemoteKey, RunStatus, SecurityLog, Step};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [7; 32];
const KIB: usize = 1024;
/// Far longer than anything here takes, unless it stands still.
const HANG: Duration = Duration::from_secs(20);

/// An inline engine behind a simulated network, and a client of it.
struct Net {
    engine: Engine,
    sim: Arc<Sim>,
    client: Arc<Client>,
}

fn net(heartbeat: Duration, timeout: Duration) -> Res<Net> {
    let engine = Engine::builder().inline().build()?;
    engine.handler("pack", |_| Ok(()))?;
    engine.pipeline(Pipeline::new("p").on("p.in").step(Step::new("pack")))?;
    let rights = Rights::EMIT | Rights::MONITOR;
    let config = Config {
        addr: "127.0.0.1:0".to_owned(),
        keys: vec![Arc::new(PeerKey::new("web", 1, &SECRET).rights(rights))],
        define: true,
        heartbeat,
        door: DoorConfig::default(),
        jobs: 4,
        hello_timeout: Duration::from_secs(5),
        resend: Duration::from_secs(60),
    };
    let host = Arc::new(Hosted::new(
        Arc::downgrade(engine.inner()),
        &config,
        Arc::new(SecurityLog::new()),
    ));
    let sim = Arc::new(Sim::new(host, Script::default()));
    let client = Arc::new(Client::start(
        ClientConfig {
            addrs: vec!["engine".to_owned()],
            key_id: 1,
            secret: Zeroizing::new(SECRET),
            timeout,
            connect_timeout: Duration::from_secs(5),
        },
        Arc::clone(&sim) as Arc<dyn Dialer>,
    )?);
    client.policy().map_err(|e| format!("{e:?}"))?;
    Ok(Net {
        engine,
        sim,
        client,
    })
}

type Emitted = Result<Reply, ClientError>;

impl Net {
    /// Emits `len` bytes from a thread of its own.
    fn emit(&self, len: usize) -> mpsc::Receiver<Emitted> {
        let (tx, rx) = mpsc::channel();
        let c = Arc::clone(&self.client);
        std::thread::spawn(move || {
            let key = c.generate_key();
            let _ = tx.send(c.emit("p.in", &vec![1; len], &key, &[], true));
        });
        rx
    }

    /// Fills the link: one request is stuck in its write.
    fn stuck(&self) -> (Arc<AtomicBool>, mpsc::Receiver<Emitted>) {
        let full = self.sim.fill();
        let first = self.emit(100 * KIB);
        std::thread::sleep(Duration::from_millis(100));
        (full, first)
    }

    fn runs(&self) -> Res<usize> {
        Ok(self.engine.monitor().snapshot()?.live_runs)
    }
}

fn done(r: &mpsc::Receiver<Emitted>) -> Res<()> {
    match r.recv_timeout(HANG)? {
        Ok(Reply::Emitted { .. }) => Ok(()),
        other => Err(format!("{other:?}").into()),
    }
}

#[test]
fn test_a_client_stuck_in_a_write_goes_on_reading() -> Res<()> {
    let n = net(Duration::from_secs(5), HANG)?;
    let (tx, events) = mpsc::sync_channel(64);
    assert!(matches!(n.client.watch(tx), Ok(Reply::Done)));
    let (full, first) = n.stuck();
    // More of everything that is sent, none of which may wait.
    let second = n.emit(10);
    let start = Instant::now();
    for nonce in 0..100 {
        assert!(n.client.send_now(&Msg::Ping { nonce }));
    }
    let _ = n.engine.emit("p.in", b"at home")?;
    let event = events.recv_timeout(Duration::from_secs(3))?;
    assert!(
        matches!(event, MonitorEvent::RunStarted { .. }),
        "{event:?}"
    );
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(first.try_recv().is_err() && second.try_recv().is_err());
    full.store(false, SeqCst);
    done(&first)?;
    done(&second)?;
    assert_eq!(n.runs()?, 3);
    assert_eq!(n.client.connections(), 1);
    Ok(())
}

/// A small request that finds nothing in its way is written by its caller.
/// What is queued meanwhile is written once that one is out: the caller
/// tells the thread that writes, which nobody else would.
#[test]
fn test_what_is_queued_while_a_caller_writes_goes_out_after_it() -> Res<()> {
    let n = net(Duration::from_secs(10), HANG)?;
    let full = n.sim.fill();
    let first = n.emit(10);
    std::thread::sleep(Duration::from_millis(100));
    let second = n.emit(10);
    std::thread::sleep(Duration::from_millis(100));
    assert!(first.try_recv().is_err() && second.try_recv().is_err());
    let start = Instant::now();
    full.store(false, SeqCst);
    done(&first)?;
    done(&second)?;
    assert!(start.elapsed() < Duration::from_secs(5), "left behind");
    Ok(())
}

/// The caller hears that the link is full, and a request it was told was
/// not sent is not sent later either.
#[test]
fn test_a_request_a_full_link_did_not_take_says_so_and_is_never_sent() -> Res<()> {
    let n = net(Duration::from_secs(5), Duration::from_millis(600))?;
    let (full, first) = n.stuck();
    let second = n.emit(10);
    // It was given to the link: whether it arrived is not known.
    let first = first.recv_timeout(HANG)?;
    assert!(
        matches!(first, Err(ClientError::Unavailable { .. })),
        "{first:?}"
    );
    let second = second.recv_timeout(HANG)?;
    assert!(
        matches!(second, Err(ClientError::Full { .. })),
        "{second:?}"
    );
    full.store(false, SeqCst);
    done(&n.emit(10))?;
    assert_eq!(n.runs()?, 2, "the first and the last");
    Ok(())
}

/// More than fits the queue: the callers wait for room, and all get in.
#[test]
fn test_requests_past_the_room_wait_for_it() -> Res<()> {
    let n = net(Duration::from_secs(10), HANG * 3)?;
    let full = n.sim.fill();
    let many = MAX_UNSENT / MAX_PAYLOAD + 6;
    let large: Vec<_> = (0..many).map(|_| n.emit(MAX_PAYLOAD)).collect();
    std::thread::sleep(Duration::from_secs(1));
    let small = n.emit(10);
    std::thread::sleep(Duration::from_millis(100));
    assert!(small.try_recv().is_err());
    full.store(false, SeqCst);
    for r in large.iter().chain([&small]) {
        match r.recv_timeout(HANG * 3)? {
            Ok(Reply::Emitted { .. }) => {}
            other => return Err(format!("{other:?}").into()),
        }
    }
    assert_eq!(n.runs()?, many + 1);
    Ok(())
}

#[test]
fn test_closing_a_client_does_not_wait_for_a_stuck_write() -> Res<()> {
    let n = net(Duration::from_secs(5), HANG)?;
    let (full, first) = n.stuck();
    let second = n.emit(10);
    let start = Instant::now();
    n.client.close();
    let took = start.elapsed();
    assert!(took < Duration::from_secs(2), "{took:?}");
    for r in [first, second] {
        let r = r.recv_timeout(HANG)?;
        assert!(matches!(r, Err(ClientError::Closed)), "{r:?}");
    }
    full.store(false, SeqCst);
    Ok(())
}

/// What is queued goes out before the goodbye, and closing does not wait
/// longer than that takes.
#[test]
fn test_closing_a_client_writes_what_is_queued() -> Res<()> {
    let n = net(Duration::from_secs(5), HANG)?;
    done(&n.emit(10))?;
    let start = Instant::now();
    n.client.close();
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(!n.client.send_now(&Msg::Ping { nonce: 1 }));
    let late = n.emit(10).recv_timeout(HANG)?;
    assert!(matches!(late, Err(ClientError::Closed)), "{late:?}");
    Ok(())
}

/// A thread stuck in a write on the last connection has no part in the next.
#[test]
fn test_a_new_connection_does_not_wait_for_a_write_on_the_last_one() -> Res<()> {
    let n = net(Duration::from_secs(5), HANG)?;
    let (full, first) = n.stuck();
    let second = n.emit(10);
    n.sim.cut();
    done(&first)?;
    done(&second)?;
    assert!(full.load(SeqCst), "the last connection is still full");
    assert_eq!(n.client.connections(), 2);
    // It comes back from its write now, to a connection that is over.
    full.store(false, SeqCst);
    std::thread::sleep(Duration::from_millis(50));
    done(&n.emit(100 * KIB))?;
    assert_eq!(n.client.connections(), 2);
    assert_eq!(n.runs()?, 3);
    Ok(())
}

/// A large request on a slow link takes longer than an engine may be
/// silent, which it is until it has read all of it.
#[test]
fn test_a_slow_link_that_moves_is_not_given_up_on() -> Res<()> {
    let n = net(Duration::from_millis(200), HANG)?;
    n.sim.pace(50);
    let start = Instant::now();
    done(&n.emit(MAX_PAYLOAD))?;
    assert!(start.elapsed() > Duration::from_millis(750));
    assert_eq!(n.client.connections(), 1);
    Ok(())
}

/// A link that takes nothing for as long as the engine may be silent is
/// given up on, and what it did not take goes over the next one.
#[test]
fn test_a_link_that_takes_nothing_is_given_up_on() -> Res<()> {
    let n = net(Duration::from_millis(200), HANG)?;
    let (_full, first) = n.stuck();
    done(&first)?;
    assert!(n.client.connections() >= 2);
    assert_eq!(n.runs()?, 1);
    Ok(())
}

/// On every platform a write to a socket nobody reads ends by its limit,
/// and one that goes on in time does not.
#[test]
fn test_a_write_to_a_socket_nobody_reads_ends_by_its_limit() -> Res<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let (_r, mut w) = Tcp.dial(&addr, Duration::from_secs(5))?;
    let (_peer, _) = listener.accept()?;
    let limit = Duration::from_millis(500);
    w.write_all(b"a little", limit)?;
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let piece = vec![0; 64 * KIB];
        let ended = loop {
            let start = Instant::now();
            if let Err(e) = w.write_all(&piece, limit) {
                break (e.kind(), start.elapsed());
            }
        };
        let _ = tx.send(ended);
    });
    let (kind, took) = rx.recv_timeout(HANG)?;
    assert!(
        matches!(kind, io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock),
        "{kind:?}"
    );
    assert!(took >= limit / 2 && took < HANG / 2, "{took:?}");
    Ok(())
}

/// Tasks of 1 MiB to the worker and events of 1 MiB from it, more than the
/// buffers of the link hold in either direction.
#[test]
fn test_a_link_full_in_both_directions_goes_on() -> Res<()> {
    const RUNS: usize = 16;
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .memory()
            .workers(2)
            .listen("127.0.0.1:0")
            .security_sink(Arc::new(SecurityLog::new()))
            .peer_key(PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL))
            .build()
    })?;
    let joined = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&joined);
    let _watch = owner.monitor().watch(move |e: &MonitorEvent| {
        if matches!(e, MonitorEvent::RemoteWorkerJoined { .. }) {
            seen.fetch_add(1, SeqCst);
        }
    });
    owner.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("large").timeout(HANG * 3)),
    )?;
    let worker = Engine::builder()
        .connect(
            &[&owner.listening()[0].to_string()],
            RemoteKey::new(1, &SECRET),
        )
        .workers(8)
        .remote_timeout(HANG * 3)
        .build()?;
    worker.handler("large", |ctx| {
        let back = ctx.input().to_vec();
        ctx.emit("p.out", &back)?;
        Ok(())
    })?;
    let runs = std::thread::scope(|s| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| -> Result<Vec<_>, String> {
                    (0..RUNS / 8)
                        .map(|_| match worker.emit("p.in", &vec![2; MAX_PAYLOAD]) {
                            Ok(e) => Ok(e.runs[0]),
                            Err(e) => Err(e.to_string()),
                        })
                        .collect()
                })
            })
            .collect();
        let mut runs = Vec::new();
        for t in threads {
            runs.extend(t.join().map_err(|_| "a thread panicked")??);
        }
        Ok::<_, String>(runs)
    })?;
    assert_eq!(runs.len(), RUNS);
    let start = Instant::now();
    for run in runs {
        loop {
            let d = owner.monitor().run(run)?.ok_or("no such run")?;
            if d.status == RunStatus::Completed {
                break;
            }
            if start.elapsed() > HANG * 3 {
                return Err(format!("still {:?}: {d:?}", d.status).into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    // One connection carried it all: a link given up on and made again
    // hides the stall.
    assert_eq!(joined.load(SeqCst), 1, "connections");
    worker.shutdown(Duration::from_secs(5))?;
    owner.shutdown(Duration::from_secs(5))?;
    Ok(())
}
