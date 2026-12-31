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
    client::{
        Client, ClientConfig, ClientError, Dialer, Halves, MAX_LEFT, Reply, Served, Tcp, first_of,
    },
    door::DoorConfig,
    keys::{PeerKey, Rights},
    listen::{Config, Hosted},
    outbox::{MAX_UNSENT, Outbox},
    sim::{Fault, Script, Sim},
    wire::{Msg, TaskRef},
};
use crate::{Engine, MAX_PAYLOAD, MonitorEvent, Pipeline, RemoteKey, RunStatus, SecurityLog, Step};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [7; 32];
const KIB: usize = 1024;
/// So many of the largest payloads fit the queue, and one more does not.
const FIT: usize = MAX_UNSENT / MAX_PAYLOAD - 1;
/// Far longer than anything here takes, unless it stands still.
const HANG: Duration = Duration::from_secs(20);

/// An inline engine behind a simulated network, and a client of it.
struct Net {
    engine: Engine,
    sim: Arc<Sim>,
    client: Arc<Client>,
    log: Arc<SecurityLog>,
}

fn net(heartbeat: Duration, timeout: Duration) -> Res<Net> {
    let rights = Rights::EMIT | Rights::MONITOR | Rights::SERVE;
    net_with(rights, Script::default(), heartbeat, timeout)
}

/// The client's settings, for an engine called `addr`.
fn config(addr: &str, timeout: Duration) -> ClientConfig {
    ClientConfig {
        addrs: vec![addr.to_owned()],
        key_id: 1,
        secret: Zeroizing::new(SECRET),
        timeout,
        connect_timeout: Duration::from_secs(5),
    }
}

fn net_with(rights: Rights, script: Script, heartbeat: Duration, timeout: Duration) -> Res<Net> {
    let engine = Engine::builder().inline().build()?;
    engine.handler("pack", |_| Ok(()))?;
    engine.pipeline(Pipeline::new("p").on("p.in").step(Step::new("pack")))?;
    let listens = Config {
        addr: "127.0.0.1:0".to_owned(),
        keys: vec![Arc::new(PeerKey::new("web", 1, &SECRET).rights(rights))],
        define: true,
        heartbeat,
        door: DoorConfig::default(),
        jobs: 4,
        hello_timeout: Duration::from_secs(5),
        resend: Duration::from_secs(60),
    };
    let log = Arc::new(SecurityLog::new());
    let host = Arc::new(Hosted::new(
        Arc::downgrade(engine.inner()),
        &listens,
        log.clone(),
    ));
    let sim = Arc::new(Sim::new(host, script));
    let client = Arc::new(Client::start(
        config("engine", timeout),
        Arc::clone(&sim) as Arc<dyn Dialer>,
    )?);
    client.policy().map_err(|e| format!("{e:?}"))?;
    Ok(Net {
        engine,
        sim,
        client,
        log,
    })
}

/// A worker that does nothing.
struct Nothing;

impl Served for Nothing {
    fn task(&self, _: &Msg<'_>) {}
    fn pong(&self, _: u64) {}
    fn probe(&self, _: u64) {}
    fn cancel(&self, _: &TaskRef) {}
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
        self.writing();
        (full, first)
    }

    /// Waits until a thread writes the last there is to write.
    fn writing(&self) {
        while !self.client.out(Outbox::writing_the_last) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Waits until `is` holds of the bytes not written yet and the number
    /// of callers waiting for room, and returns those bytes.
    fn unsent(&self, what: &str, is: impl Fn(usize, usize) -> bool) -> Res<usize> {
        let start = Instant::now();
        while start.elapsed() < HANG {
            let (bytes, line) = self.client.out(Outbox::unsent);
            if is(bytes, line) {
                return Ok(bytes);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Err(format!(
            "timed out waiting for {what}: {:?}",
            self.client.out(Outbox::unsent)
        )
        .into())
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
    n.writing();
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

/// Each answer says that the engine read the request, so on a link that
/// keeps up a caller goes on writing its small requests itself.
#[test]
fn test_what_was_answered_does_not_count_as_unread() -> Res<()> {
    let n = net(Duration::from_secs(60), HANG)?;
    for _ in 0..40 {
        done(&n.emit(KIB))?;
        assert_eq!(n.client.out(Outbox::unread), 0);
    }
    Ok(())
}

/// A request that gave up leaves its room to those that wait, at once, and
/// all of them that fit get in, however they wake.
#[test]
fn test_the_room_of_a_request_that_gave_up_goes_to_those_that_wait() -> Res<()> {
    let n = net(Duration::from_secs(60), Duration::from_secs(4))?;
    let (full, _first) = n.stuck();
    let _one = n.emit(MAX_PAYLOAD);
    n.unsent("the first", |bytes, _| bytes >= MAX_PAYLOAD)?;
    std::thread::sleep(Duration::from_secs(1));
    let _more: Vec<_> = (1..FIT).map(|_| n.emit(MAX_PAYLOAD)).collect();
    n.unsent("the others", |bytes, _| bytes >= FIT * MAX_PAYLOAD)?;
    std::thread::sleep(Duration::from_secs(1));
    let large = n.emit(MAX_PAYLOAD);
    n.unsent("the large one in line", |_, line| line == 1)?;
    let _small: Vec<_> = (0..8).map(|_| n.emit(10)).collect();
    n.unsent("the small ones in line", |_, line| line == 9)?;
    let bytes = n.unsent("the line to move", |_, line| line == 0)?;
    assert!(
        bytes >= FIT * MAX_PAYLOAD,
        "only the first gave up yet: {bytes}"
    );
    assert!(large.try_recv().is_err(), "it got in, and did not give up");
    full.store(false, SeqCst);
    Ok(())
}

/// A caller that waits for room has it once a request before it is being
/// written, not when that one is answered.
#[test]
fn test_the_room_of_a_request_being_written_is_free() -> Res<()> {
    let n = net(Duration::from_secs(60), HANG * 3)?;
    let full = n.sim.fill();
    // Nothing in the way has an answer that would wake the one that waits.
    assert!(n.client.send_now(&Msg::Ping { nonce: 1 }));
    n.writing();
    let mut all: Vec<_> = (0..FIT).map(|_| n.emit(MAX_PAYLOAD)).collect();
    n.unsent("the queue", |bytes, _| bytes >= FIT * MAX_PAYLOAD)?;
    all.push(n.emit(MAX_PAYLOAD));
    n.unsent("the last one in line", |_, line| line == 1)?;
    n.sim.pace(200);
    full.store(false, SeqCst);
    let _ = n.unsent("the line to move", |_, line| line == 0)?;
    assert_eq!(n.runs()?, 0, "the first is still being written");
    n.sim.pace(0);
    for r in &all {
        done(r)?;
    }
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

/// The same on a link that is slow: the engine hears what was queued just
/// before the client closed.
#[test]
fn test_closing_a_client_waits_for_a_slow_write() -> Res<()> {
    let n = net(Duration::from_secs(5), HANG)?;
    let (tx, events) = mpsc::channel();
    let _watch = n.engine.monitor().watch(tx);
    // Well within what a close waits, on a slow machine too.
    n.sim.pace(20);
    n.client
        .serve(1, vec!["late".to_owned()], Arc::new(Nothing));
    n.client.close();
    loop {
        if let MonitorEvent::RemoteWorkerJoined { .. } = events.recv_timeout(HANG)? {
            return Ok(());
        }
    }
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
    let n = net(Duration::from_secs(1), HANG)?;
    n.sim.pace(400);
    let start = Instant::now();
    // Nine writes; an engine may be silent for three heartbeats.
    done(&n.emit(512 * KIB))?;
    assert!(start.elapsed() > Duration::from_millis(3_200));
    assert_eq!(n.client.connections(), 1);
    Ok(())
}

/// A link that takes nothing for as long as the engine may be silent is
/// given up on, and what it did not take goes over the next one.
#[test]
fn test_a_link_that_takes_nothing_is_given_up_on() -> Res<()> {
    let n = net(Duration::from_millis(200), HANG)?;
    let (full, first) = n.stuck();
    done(&first)?;
    assert!(n.client.connections() >= 2);
    // The thread stuck in the write on the last link has left it too.
    let start = Instant::now();
    while Arc::strong_count(&full) > 1 {
        assert!(start.elapsed() < HANG, "a thread is still in its write");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(n.runs()?, 1);
    Ok(())
}

/// On every platform a write to a socket nobody reads ends by its limit,
/// and one that goes on in time does not.
#[test]
fn test_a_write_to_a_socket_nobody_reads_ends_by_its_limit() -> Res<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?.to_string();
    let (_r, mut w) = Tcp.dial(&addr, Duration::from_secs(5), &|| true)?;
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

// ----------------------------------------------- a watch with no answer

/// A watch the engine answers too late is on there all the same. It is
/// ended, so the next one on the connection is taken and gets the events.
#[test]
fn test_a_watch_after_one_answered_too_late_gets_the_events() -> Res<()> {
    let slow = Duration::from_secs(3);
    let n = net_with(
        Rights::EMIT | Rights::MONITOR,
        Script::new([Fault::Slow(slow)]),
        Duration::from_secs(20),
        Duration::from_secs(1),
    )?;
    let asked = Instant::now();
    let (late, _first) = mpsc::sync_channel(64);
    let answer = n.client.watch(late);
    assert!(
        matches!(answer, Err(ClientError::Unavailable { .. })),
        "{answer:?}"
    );
    // The engine starts the first watch now.
    std::thread::sleep((slow + Duration::from_millis(300)).saturating_sub(asked.elapsed()));
    let (to, events) = mpsc::sync_channel(64);
    assert_eq!(n.client.watch(to), Ok(Reply::Done));
    let key = n.client.generate_key();
    n.client
        .emit("p.in", b"", &key, &[], true)
        .map_err(|e| format!("{e:?}"))?;
    n.engine.run_until_idle()?;
    let event = events.recv_timeout(HANG)?;
    assert!(!matches!(event, MonitorEvent::Health { .. }), "{event:?}");
    assert_eq!(n.sim.dials(), 1, "on the same connection");
    n.client.close();
    Ok(())
}

/// A watch the engine refuses is not on there: nothing more is sent about
/// it, and the refusal is reported once.
#[test]
fn test_a_refused_watch_is_refused_once() -> Res<()> {
    let n = net_with(
        Rights::EMIT,
        Script::default(),
        Duration::from_secs(20),
        HANG,
    )?;
    let (to, _events) = mpsc::sync_channel(64);
    let answer = n.client.watch(to);
    assert!(matches!(answer, Ok(Reply::Error(_))), "{answer:?}");
    // Answered after whatever was sent before it.
    let key = n.client.generate_key();
    n.client
        .emit("p.in", b"", &key, &[], true)
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(n.log.signals().len(), 1, "{:?}", n.log.signals());
    n.client.close();
    Ok(())
}

// --------------------------------------------- closed while it connects

/// Dials that take until the test lets them go, or [`HANG`], and then
/// connect.
struct Stuck {
    sim: Arc<Sim>,
    dials: AtomicUsize,
    go: AtomicBool,
}

impl Dialer for Stuck {
    fn dial(&self, addr: &str, timeout: Duration, wanted: &dyn Fn() -> bool) -> io::Result<Halves> {
        self.dials.fetch_add(1, SeqCst);
        let start = Instant::now();
        while !self.go.load(SeqCst) && start.elapsed() < HANG {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.sim.dial(addr, timeout, wanted)
    }
}

/// Clients that connect for as long as the test wants, counted in `left`.
fn stuck_dials(
    n: &Net,
    count: usize,
    left: &'static AtomicUsize,
) -> Res<(Arc<Stuck>, Vec<Client>)> {
    let dialer = Arc::new(Stuck {
        sim: Arc::clone(&n.sim),
        dials: AtomicUsize::new(0),
        go: AtomicBool::new(false),
    });
    let mut clients = Vec::new();
    for _ in 0..count {
        let d = Arc::clone(&dialer) as Arc<dyn Dialer>;
        clients.push(Client::start_counted(config("engine", HANG), d, left)?);
    }
    until("the dials", || dialer.dials.load(SeqCst) == count)?;
    Ok((dialer, clients))
}

fn until(what: &str, is: impl Fn() -> bool) -> Res<()> {
    let start = Instant::now();
    while !is() {
        if start.elapsed() > HANG {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

/// Closing a client does not wait for the connection it is making. The
/// thread that makes it ends once the dial does, with nothing connected.
#[test]
fn test_closing_a_client_does_not_wait_for_a_dial() -> Res<()> {
    static LEFT: AtomicUsize = AtomicUsize::new(0);
    let n = net(Duration::from_secs(20), HANG)?;
    let (dialer, clients) = stuck_dials(&n, 1, &LEFT)?;
    let start = Instant::now();
    clients[0].close();
    assert!(start.elapsed() < HANG / 4, "{:?}", start.elapsed());
    assert_eq!(LEFT.load(SeqCst), 1);
    // Closed again as its handle goes: counted once.
    drop(clients);
    assert_eq!(LEFT.load(SeqCst), 1);
    dialer.go.store(true, SeqCst);
    until("the thread to end", || LEFT.load(SeqCst) == 0)?;
    assert_eq!(dialer.dials.load(SeqCst), 1, "it dialled again");
    n.client.close();
    Ok(())
}

/// Clients closed again and again while they connect leave [`MAX_LEFT`]
/// threads at most: the next close waits for its own.
#[test]
fn test_closed_clients_leave_so_many_threads_at_most() -> Res<()> {
    static LEFT: AtomicUsize = AtomicUsize::new(0);
    let n = net(Duration::from_secs(20), HANG)?;
    let (dialer, mut clients) = stuck_dials(&n, MAX_LEFT + 1, &LEFT)?;
    let last = clients.pop().ok_or("no client")?;
    drop(clients);
    assert_eq!(LEFT.load(SeqCst), MAX_LEFT);
    let (tx, closed) = mpsc::channel();
    let waits = std::thread::spawn(move || {
        last.close();
        let _ = tx.send(());
    });
    let early = closed.recv_timeout(Duration::from_millis(300));
    assert!(early.is_err(), "one more thread was left");
    assert_eq!(LEFT.load(SeqCst), MAX_LEFT);
    dialer.go.store(true, SeqCst);
    closed.recv_timeout(HANG)?;
    waits.join().map_err(|_| "the close panicked")?;
    until("the threads to end", || LEFT.load(SeqCst) == 0)?;
    n.client.close();
    Ok(())
}

/// A name can have several addresses, each of which can take the whole
/// timeout: once the client is closed no other is tried.
#[test]
fn test_no_other_address_is_tried_once_the_client_is_closed() -> Res<()> {
    let engine = TcpListener::bind("127.0.0.1:0")?;
    let nobody = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let addrs = [nobody, engine.local_addr()?];
    let limit = Duration::from_secs(5);
    assert!(first_of(addrs.into_iter(), limit, &|| true).is_ok());
    let asked = AtomicUsize::new(0);
    let tried = first_of(addrs.into_iter(), limit, &|| {
        asked.fetch_add(1, SeqCst) == 0
    });
    let e = tried.err().ok_or("it went on to the next address")?;
    assert_eq!(e.kind(), io::ErrorKind::ConnectionAborted);
    Ok(())
}

/// Nor for the handshake, with an engine that takes the connection and says
/// nothing.
#[test]
fn test_closing_a_client_does_not_wait_for_a_handshake() -> Res<()> {
    static LEFT: AtomicUsize = AtomicUsize::new(0);
    let engine = TcpListener::bind("127.0.0.1:0")?;
    let addr = engine.local_addr()?.to_string();
    let client = Client::start_counted(config(&addr, HANG), Arc::new(Tcp), &LEFT)?;
    let _silent = engine.accept()?;
    let start = Instant::now();
    client.close();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(LEFT.load(SeqCst), 1);
    until("the thread to end", || LEFT.load(SeqCst) == 0)?;
    Ok(())
}
