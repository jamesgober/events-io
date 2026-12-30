//! The connecting side of a link (D-069): one reader thread per client,
//! which dials the engine's addresses in turn, runs the handshake, reads
//! the replies and keeps the link alive with pings; callers seal and write
//! their own requests under one writer lock, so a request goes out at once.
//!
//! Every request stays pending until its reply arrives. After a reconnect
//! the pending ones are sent again, byte for byte: an emit carries the
//! same dedupe key (the caller's, or one generated for it once), so the
//! engine records it once however often it arrives. A request with no
//! reply within the client's timeout fails as unavailable; nothing is
//! buffered past it. An operation (a cancel, a replay, a discard) carries
//! a key unique to it, so the engine does it once however many copies
//! arrive, and the epoch of the connection it was first sent on (D-070).
//!
//! A watch is a standing request: sent again on every new connection, its
//! events go to a bounded channel, and the loss and return of the link
//! reach it as health events for the `link` component, since events may be
//! missed in between.
//!
//! Serving is standing too (D-072): `Serve` goes out first on every new
//! connection, before the pending requests, and the tasks the engine pushes
//! go to the worker as they arrive.

use std::{
    collections::BTreeMap,
    io,
    net::{TcpStream, ToSocketAddrs},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
        mpsc::{SyncSender, TrySendError},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crypt_io::Zeroizing;

use super::{
    channel::{Dialing, Opener, PSK_LEN, Sealer},
    errors::WireError,
    host::MAX_REQUESTS,
    view,
    wire::{self, MAX_FRAME, Msg, Operation, Query, Status},
};
use crate::{
    MonitorEvent,
    core::GENERATED_KEY,
    engine::{monitor::Health, sinks::Waiting},
    id::{EventId, RunId},
    pipeline::Policy,
};

/// A hello reply's frame: magic, version and public key.
const REPLY_LEN: usize = 4 + 1 + wire::PUBLIC_LEN;

/// The longest wait between two connection attempts.
const BACKOFF_MAX: Duration = Duration::from_secs(1);

/// The reading half of a connection. `Ok(0)` is the end of the stream; a
/// read that times out is `ErrorKind::TimedOut` or `WouldBlock`.
pub(crate) trait ReadHalf: Send {
    fn read(&mut self, buf: &mut [u8], timeout: Duration) -> io::Result<usize>;
}

/// The writing half of a connection.
pub(crate) trait WriteHalf: Send {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()>;
    /// Closes both directions.
    fn close(&mut self);
}

/// The halves of one connection.
pub(crate) type Halves = (Box<dyn ReadHalf>, Box<dyn WriteHalf>);

/// Opens connections.
pub(crate) trait Dialer: Send + Sync + 'static {
    fn dial(&self, addr: &str, timeout: Duration) -> io::Result<Halves>;
}

/// TCP, with Nagle's algorithm off.
pub(crate) struct Tcp;

struct TcpRead {
    stream: TcpStream,
    timeout: Option<Duration>,
}

impl ReadHalf for TcpRead {
    fn read(&mut self, buf: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let t = Some(timeout.max(Duration::from_millis(1)));
        if self.timeout != t {
            self.stream.set_read_timeout(t)?;
            self.timeout = t;
        }
        io::Read::read(&mut self.stream, buf)
    }
}

impl WriteHalf for TcpStream {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        io::Write::write_all(self, bytes)
    }

    fn close(&mut self) {
        let _ = self.shutdown(std::net::Shutdown::Both);
    }
}

impl Dialer for Tcp {
    fn dial(&self, addr: &str, timeout: Duration) -> io::Result<Halves> {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "the address resolves to nothing");
        for a in addr.to_socket_addrs()? {
            match TcpStream::connect_timeout(&a, timeout) {
                Ok(s) => {
                    s.set_nodelay(true)?;
                    let w = s.try_clone()?;
                    return Ok((
                        Box::new(TcpRead {
                            stream: s,
                            timeout: None,
                        }),
                        Box::new(w),
                    ));
                }
                Err(e) => last = e,
            }
        }
        Err(last)
    }
}

/// A request's reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Reply {
    Emitted {
        event: EventId,
        runs: Vec<RunId>,
        duplicate: bool,
    },
    Defined {
        version: u32,
        new: bool,
    },
    /// A query's answer, encoded as `remote::view` says.
    Answer(Vec<u8>),
    /// An operation that was done.
    Done,
    /// A worker's hold: whether the task holds its step, and whether its
    /// run is live.
    Held {
        holds: bool,
        live: bool,
    },
    /// The answer to a worker's request about a task.
    Ack {
        status: Status,
        seq: Option<u64>,
        value: Option<Vec<u8>>,
    },
    Error(WireError),
}

/// The high bit of a worker's ping nonces, so their pongs are told from
/// the keep-alive's.
pub(crate) const WORKER_PING: u64 = 1 << 63;

/// Where a serving client hands what the engine sends its worker. Called
/// on the reader thread: neither may wait.
pub(crate) trait Served: Send + Sync {
    /// A task the engine pushed (`Msg::Task`).
    fn task(&self, task: &Msg<'_>);
    /// The answer to a worker ping: every message sent before it reached
    /// the engine.
    fn pong(&self, nonce: u64);
    /// The engine asks which tasks the worker runs (`Msg::Probe`).
    fn probe(&self, nonce: u64);
    /// The engine took a task away, or its run ended (`Msg::Cancel`).
    fn cancel(&self, task: &crate::remote::wire::TaskRef);
}

/// What the client serves: sent on every new connection.
struct Serving {
    capacity: u32,
    handlers: Vec<String>,
    instance: Option<String>,
    to: Arc<dyn Served>,
}

impl Serving {
    fn message(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let _ = Msg::Serve {
            capacity: self.capacity,
            handlers: self.handlers.iter().map(String::as_str).collect(),
            instance: self.instance.as_deref(),
        }
        .encode(&mut out);
        out
    }
}

/// Why a request got no reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientError {
    /// No reply within the client's timeout.
    Unavailable { after: Duration },
    /// The client is closed.
    Closed,
    /// The request could not be encoded.
    Invalid(&'static str),
}

/// A client's settings.
pub(crate) struct ClientConfig {
    pub(crate) addrs: Vec<String>,
    pub(crate) key_id: u32,
    pub(crate) secret: Zeroizing<[u8; PSK_LEN]>,
    /// How long a request waits for its reply, reconnects included.
    pub(crate) timeout: Duration,
    /// How long one connection attempt may take.
    pub(crate) connect_timeout: Duration,
}

struct Pending {
    /// The encoded request, sent again after a reconnect.
    request: Vec<u8>,
    /// An operation's request, encoded again for each send: its key, and
    /// the epoch of the connection it was first sent on (0 until then).
    op: Option<(Operation, RunId, [u8; 16], u32)>,
    reply: Option<Reply>,
}

impl Pending {
    /// Takes `reply` as the answer unless one is already waiting: the
    /// first answer to a request is its answer. A copy of a request (sent
    /// again on a new connection) can be answered twice, and the second
    /// answer must not replace the first before the caller has taken it.
    fn answer(&mut self, reply: Reply) {
        if self.reply.is_none() {
            self.reply = Some(reply);
        }
    }

    /// An operation's bytes, for request `req`, on a connection welcomed
    /// with `epoch`; `None` for any other request, sent as it was encoded.
    fn bytes(&mut self, req: u64, epoch: u32) -> Option<Vec<u8>> {
        let (op, run, key, first) = self.op.as_mut()?;
        let first_epoch = *first;
        if *first == 0 {
            *first = epoch;
        }
        let mut out = Vec::new();
        let msg = Msg::Operate {
            req,
            op: *op,
            run: *run,
            key: *key,
            first_epoch,
        };
        let _ = msg.encode(&mut out);
        Some(out)
    }
}

/// Where a watch's events go: a bounded channel, and the count of those on
/// their way through it.
#[derive(Clone)]
pub(crate) struct Events {
    to: SyncSender<MonitorEvent>,
    waiting: Waiting,
}

impl Events {
    pub(crate) fn new(to: SyncSender<MonitorEvent>, waiting: Waiting) -> Self {
        Self { to, waiting }
    }

    /// Puts `event` in the channel, or says why not: the event is gone then.
    pub(crate) fn try_send(&self, event: MonitorEvent) -> Result<(), TrySendError<()>> {
        self.waiting.queued();
        self.to.try_send(event).map_err(|e| {
            self.waiting.done();
            match e {
                TrySendError::Full(_) => TrySendError::Full(()),
                TrySendError::Disconnected(_) => TrySendError::Disconnected(()),
            }
        })
    }
}

impl From<SyncSender<MonitorEvent>> for Events {
    fn from(to: SyncSender<MonitorEvent>) -> Self {
        Self::new(to, Waiting::default())
    }
}

/// The watch on the link: its request and where its events go.
struct Watching {
    req: u64,
    to: Events,
    /// Events the channel had no room for since the last one it took.
    dropped: u64,
    /// Sent again on a new connection and not answered yet: its answer
    /// says whether the link is back up for it.
    again: bool,
}

impl Watching {
    fn send(&mut self, event: MonitorEvent) {
        if self.dropped > 0 {
            match self.to.try_send(MonitorEvent::Dropped {
                events: self.dropped,
            }) {
                Ok(()) => self.dropped = 0,
                Err(_) => {
                    self.dropped = self.dropped.saturating_add(1);
                    return;
                }
            }
        }
        if let Err(TrySendError::Full(_)) = self.to.try_send(event) {
            self.dropped = self.dropped.saturating_add(1);
        }
    }

    fn link(&mut self, health: Health, detail: &str) {
        self.send(MonitorEvent::Health {
            component: "link",
            health,
            detail: detail.to_owned(),
        });
    }
}

struct State {
    pending: BTreeMap<u64, Pending>,
    /// Requests waiting for room under the in-flight limit, or registered.
    held: usize,
    next_req: u64,
    welcome: Option<(u32, u32, Policy)>,
    watch: Option<Watching>,
    serving: Option<Serving>,
    stopped: bool,
    /// Connections made, for the tests.
    connections: u64,
}

struct Writer {
    sealer: Sealer,
    half: Box<dyn WriteHalf>,
    out: Vec<u8>,
    last: Instant,
}

impl Writer {
    fn send(&mut self, msg: &[u8]) -> io::Result<()> {
        self.out.clear();
        self.sealer
            .seal(msg, &mut self.out)
            .map_err(|e| io::Error::other(e.describe()))?;
        self.half.write_all(&self.out)?;
        self.last = Instant::now();
        Ok(())
    }
}

struct Shared {
    config: ClientConfig,
    dialer: Arc<dyn Dialer>,
    /// Lock order: `writer`, then `state`.
    writer: Mutex<Option<Writer>>,
    state: Mutex<State>,
    changed: Condvar,
    prefix: [u8; 8],
    count: AtomicU64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A connected client.
pub(crate) struct Client {
    shared: Arc<Shared>,
    reader: Mutex<Option<JoinHandle<()>>>,
}

impl Client {
    /// Starts the client; it connects in the background.
    pub(crate) fn start(config: ClientConfig, dialer: Arc<dyn Dialer>) -> io::Result<Self> {
        let mut prefix = [0u8; 8];
        mod_rand::tier3::fill_bytes(&mut prefix)?;
        let shared = Arc::new(Shared {
            config,
            dialer,
            writer: Mutex::new(None),
            state: Mutex::new(State {
                pending: BTreeMap::new(),
                held: 0,
                next_req: 1,
                welcome: None,
                watch: None,
                serving: None,
                stopped: false,
                connections: 0,
            }),
            changed: Condvar::new(),
            prefix,
            count: AtomicU64::new(0),
        });
        let s = Arc::clone(&shared);
        let reader = std::thread::Builder::new()
            .name("events-io-client".to_owned())
            .spawn(move || s.run())?;
        Ok(Self {
            shared,
            reader: Mutex::new(Some(reader)),
        })
    }

    /// A dedupe key for an emit that has none: unique to this client and
    /// call, and marked as generated so the engine keeps it only for the
    /// resend window.
    pub(crate) fn generate_key(&self) -> Vec<u8> {
        let n = self.shared.count.fetch_add(1, Ordering::Relaxed);
        let mut k = Vec::with_capacity(GENERATED_KEY.len() + 16);
        k.extend_from_slice(GENERATED_KEY);
        k.extend_from_slice(&self.shared.prefix);
        k.extend_from_slice(&n.to_be_bytes());
        k
    }

    /// The engine's default policy, once a connection was welcomed;
    /// waits up to the timeout for the first one.
    pub(crate) fn policy(&self) -> Result<Policy, ClientError> {
        let s = &self.shared;
        let start = Instant::now();
        let mut st = lock(&s.state);
        loop {
            if let Some((_, _, p)) = st.welcome {
                return Ok(p);
            }
            if st.stopped {
                return Err(ClientError::Closed);
            }
            let left = s.config.timeout.saturating_sub(start.elapsed());
            if left.is_zero() {
                return Err(ClientError::Unavailable {
                    after: start.elapsed(),
                });
            }
            st = s
                .changed
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// How many connections the client has made.
    #[cfg(test)]
    pub(crate) fn connections(&self) -> u64 {
        lock(&self.shared.state).connections
    }

    /// Emits; `key` is the caller's or a generated one.
    pub(crate) fn emit(
        &self,
        topic: &str,
        payload: &[u8],
        key: &[u8],
        headers: &[(&str, &[u8])],
        strict: bool,
    ) -> Result<Reply, ClientError> {
        self.request(|req, out| {
            Msg::Emit {
                req,
                topic,
                key: Some(key),
                headers: headers.to_vec(),
                payload,
                strict,
            }
            .encode(out)
        })
    }

    /// Checks a pipeline from its resolved, encoded form as a define would,
    /// recording nothing (D-071).
    pub(crate) fn check(&self, name: &str, spec: &[u8]) -> Result<Reply, ClientError> {
        self.request(|req, out| Msg::Check { req, name, spec }.encode(out))
    }

    /// Defines a pipeline from its resolved, encoded form.
    pub(crate) fn define(&self, name: &str, spec: &[u8]) -> Result<Reply, ClientError> {
        self.request(|req, out| Msg::Define { req, name, spec }.encode(out))
    }

    /// Asks for part of the engine's state; the answer is encoded as
    /// `remote::view` says.
    pub(crate) fn query(&self, query: Query<'_>) -> Result<Reply, ClientError> {
        self.request(|req, out| Msg::Query { req, query }.encode(out))
    }

    /// Operates on a run.
    pub(crate) fn operate(&self, op: Operation, run: RunId) -> Result<Reply, ClientError> {
        let n = self.shared.count.fetch_add(1, Ordering::Relaxed);
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&self.shared.prefix);
        key[8..].copy_from_slice(&n.to_be_bytes());
        self.send_request(
            |req, out| {
                Msg::Operate {
                    req,
                    op,
                    run,
                    key,
                    first_epoch: 0,
                }
                .encode(out)
            },
            Some((op, run, key)),
            None,
        )
    }

    /// Watches the engine's monitor events into `to`, replacing any watch
    /// already on; `Done` once the engine started it.
    pub(crate) fn watch(&self, to: impl Into<Events>) -> Result<Reply, ClientError> {
        let to = to.into();
        let reply = self.send_request(|req, out| Msg::Watch { req }.encode(out), None, Some(to));
        if !matches!(reply, Ok(Reply::Done)) {
            lock(&self.shared.state).watch = None;
        }
        reply
    }

    /// Stops the watch. Nothing waits for the engine: events still on
    /// their way are dropped here.
    pub(crate) fn unwatch(&self) {
        let w = lock(&self.shared.writer);
        let watching = lock(&self.shared.state).watch.take();
        drop(w);
        if let Some(watching) = watching {
            let mut msg = Vec::new();
            let unwatch = Msg::Unwatch { req: watching.req };
            if unwatch.encode(&mut msg).is_ok() {
                let mut w = lock(&self.shared.writer);
                if let Some(writer) = w.as_mut()
                    && writer.send(&msg).is_err()
                {
                    writer.half.close();
                    *w = None;
                }
            }
        }
    }

    fn request(
        &self,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
    ) -> Result<Reply, ClientError> {
        self.send_request(encode, None, None)
    }

    /// Sends a request and waits for its reply. `op` makes it an
    /// operation, whose copies carry its first epoch; `watch` installs a
    /// watch under the request's id before it goes out, so no event that
    /// follows its `Done` is missed.
    fn send_request(
        &self,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
        op: Option<(Operation, RunId, [u8; 16])>,
        watch: Option<Events>,
    ) -> Result<Reply, ClientError> {
        let s = &self.shared;
        let start = Instant::now();
        let timeout = s.config.timeout;
        let unavailable = || ClientError::Unavailable {
            after: start.elapsed(),
        };
        // Room under the engine's in-flight limit.
        {
            let mut st = lock(&s.state);
            while st.held >= MAX_REQUESTS && !st.stopped {
                let left = timeout.saturating_sub(start.elapsed());
                if left.is_zero() {
                    return Err(unavailable());
                }
                st = s
                    .changed
                    .wait_timeout(st, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
            if st.stopped {
                return Err(ClientError::Closed);
            }
            st.held += 1;
        }
        // Registered and sent under the writer lock, so a reconnect sends
        // it either before (with the others) or not at all.
        let req = {
            let mut w = lock(&s.writer);
            let mut st = lock(&s.state);
            let req = st.next_req;
            let mut request = Vec::new();
            if let Err(e) = encode(req, &mut request) {
                st.held -= 1;
                drop(st);
                s.changed.notify_all();
                return Err(ClientError::Invalid(e.reason));
            }
            st.next_req += 1;
            if let Some(to) = watch {
                st.watch = Some(Watching {
                    req,
                    to,
                    dropped: 0,
                    again: false,
                });
            }
            let mut pending = Pending {
                request,
                op: op.map(|(op, run, key)| (op, run, key, 0)),
                reply: None,
            };
            if let Some(writer) = w.as_mut() {
                let epoch = st.welcome.map_or(0, |(e, _, _)| e);
                let bytes = pending.bytes(req, epoch);
                let bytes = bytes.as_deref().unwrap_or(&pending.request);
                if writer.send(bytes).is_err() {
                    writer.half.close();
                    *w = None;
                }
            }
            st.pending.insert(req, pending);
            req
        };
        let mut st = lock(&s.state);
        let result = loop {
            if let Some(reply) = st.pending.get_mut(&req).and_then(|p| p.reply.take()) {
                break Ok(reply);
            }
            if st.stopped {
                break Err(ClientError::Closed);
            }
            let left = timeout.saturating_sub(start.elapsed());
            if left.is_zero() {
                break Err(unavailable());
            }
            st = s
                .changed
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        };
        st.pending.remove(&req);
        st.held -= 1;
        drop(st);
        s.changed.notify_all();
        result
    }

    /// Serves `handlers`, up to `capacity` tasks at once, from now on and on
    /// every new connection; the engine's tasks go to `to`. A second call
    /// replaces the first.
    pub(crate) fn serve(&self, capacity: u32, handlers: Vec<String>, to: Arc<dyn Served>) {
        self.serve_as(capacity, handlers, None, to);
    }

    /// As [`serve`](Self::serve), naming the instance a supervisor started
    /// this process as.
    pub(crate) fn serve_as(
        &self,
        capacity: u32,
        handlers: Vec<String>,
        instance: Option<String>,
        to: Arc<dyn Served>,
    ) {
        let mut w = lock(&self.shared.writer);
        let mut st = lock(&self.shared.state);
        let serving = Serving {
            capacity,
            handlers,
            instance,
            to,
        };
        if let Some(writer) = w.as_mut()
            && writer.send(&serving.message()).is_err()
        {
            writer.half.close();
            *w = None;
        }
        st.serving = Some(serving);
    }

    /// Sends a message that has no reply now, if the link is up; `false`
    /// if it is not (nothing is kept to send later).
    pub(crate) fn send_now(&self, msg: &Msg<'_>) -> bool {
        let mut bytes = Vec::new();
        if msg.encode(&mut bytes).is_err() {
            return false;
        }
        let mut w = lock(&self.shared.writer);
        let Some(writer) = w.as_mut() else {
            return false;
        };
        if writer.send(&bytes).is_err() {
            writer.half.close();
            *w = None;
            return false;
        }
        true
    }

    /// Sends a worker's request about a task and waits for its answer, as
    /// any request: sent again on each new connection until answered.
    pub(crate) fn task_request(
        &self,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
    ) -> Result<Reply, ClientError> {
        self.request(encode)
    }

    /// Closes the link and stops the reader; pending requests fail as
    /// closed.
    pub(crate) fn close(&self) {
        {
            let mut w = lock(&self.shared.writer);
            if let Some(writer) = w.as_mut() {
                let mut bye = Vec::new();
                let _ = Msg::Bye { reason: "closing" }.encode(&mut bye);
                let _ = writer.send(&bye);
                writer.half.close();
            }
            *w = None;
            lock(&self.shared.state).stopped = true;
        }
        self.shared.changed.notify_all();
        if let Some(t) = lock(&self.reader).take() {
            let _ = t.join();
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close();
    }
}

/// Reads one whole frame of at most `max` bytes into `buf` (which may hold
/// the start of it already), giving up at `deadline`.
fn read_frame(
    r: &mut dyn ReadHalf,
    buf: &mut Vec<u8>,
    max: usize,
    deadline: Instant,
) -> io::Result<([u8; 4], Vec<u8>)> {
    let mut chunk = [0u8; 4096];
    loop {
        match wire::split(buf, max) {
            Ok(Some((body, _))) => {
                let mut h = [0u8; 4];
                h.copy_from_slice(&buf[..4]);
                let body = body.to_vec();
                buf.drain(..4 + body.len());
                return Ok((h, body));
            }
            Ok(None) => {}
            Err(e) => return Err(io::Error::other(e.describe())),
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "no frame in time"));
        }
        match r.read(&mut chunk, left) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if timed_out(&e) => {}
            Err(e) => return Err(e),
        }
    }
}

fn timed_out(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}

impl Shared {
    fn stopped(&self) -> bool {
        lock(&self.state).stopped
    }

    fn run(&self) {
        let mut backoff = Duration::from_millis(10);
        let mut at = 0usize;
        while !self.stopped() {
            let addr = &self.config.addrs[at % self.config.addrs.len().max(1)];
            at = at.wrapping_add(1);
            match self.connect(addr) {
                Ok((reader, opener, buf, heartbeat)) => {
                    backoff = Duration::from_millis(10);
                    self.serve(reader, opener, buf, heartbeat);
                }
                Err(_) => {
                    let st = lock(&self.state);
                    if st.stopped {
                        return;
                    }
                    let _ = self
                        .changed
                        .wait_timeout(st, backoff)
                        .unwrap_or_else(PoisonError::into_inner);
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
            }
        }
    }

    /// Dials, runs the handshake, reads the welcome, then installs the
    /// writer and sends every pending request again.
    #[allow(clippy::type_complexity)]
    fn connect(&self, addr: &str) -> io::Result<(Box<dyn ReadHalf>, Opener, Vec<u8>, Duration)> {
        let c = &self.config;
        let (mut reader, mut half) = self.dialer.dial(addr, c.connect_timeout)?;
        let deadline = Instant::now() + c.connect_timeout;
        let (dialing, hello) =
            Dialing::start(c.key_id).map_err(|e| io::Error::other(e.describe()))?;
        let mut out = Vec::new();
        wire::frame(&hello, &mut out).map_err(|e| io::Error::other(e.reason))?;
        half.write_all(&out)?;
        let mut buf = Vec::new();
        let (_, reply) = read_frame(&mut *reader, &mut buf, REPLY_LEN, deadline)?;
        let channel = dialing
            .finish(&reply, &c.secret)
            .map_err(|e| io::Error::other(e.describe()))?;
        let mut sealer = channel.sealer;
        // The first sealed frame proves the key to the engine at once, so
        // a wrong key is refused and reported there, not just dropped here.
        let mut ping = Vec::new();
        let _ = Msg::Ping { nonce: 0 }.encode(&mut ping);
        out.clear();
        sealer
            .seal(&ping, &mut out)
            .map_err(|e| io::Error::other(e.describe()))?;
        half.write_all(&out)?;
        let mut opener = channel.opener;
        let (h, body) = read_frame(&mut *reader, &mut buf, MAX_FRAME, deadline)?;
        let opened = opener
            .open(h, &body)
            .map_err(|e| io::Error::other(e.describe()))?;
        let Ok(Msg::Welcome {
            epoch,
            heartbeat_ms,
            policy,
        }) = Msg::decode(&opened)
        else {
            half.close();
            return Err(io::Error::other("the first message is not a welcome"));
        };
        let heartbeat = Duration::from_millis(u64::from(heartbeat_ms.max(1)));
        {
            let mut w = lock(&self.writer);
            let mut st = lock(&self.state);
            if st.stopped {
                half.close();
                return Err(io::Error::other("closed"));
            }
            let mut writer = Writer {
                sealer,
                half,
                out: Vec::new(),
                last: Instant::now(),
            };
            // Serving first, so the results resent below arrive on a
            // connection that serves (their leases move to it).
            if let Some(serving) = &st.serving
                && let Err(e) = writer.send(&serving.message())
            {
                writer.half.close();
                return Err(e);
            }
            for (req, p) in st.pending.iter_mut().filter(|(_, p)| p.reply.is_none()) {
                let bytes = p.bytes(*req, epoch);
                if let Err(e) = writer.send(bytes.as_deref().unwrap_or(&p.request)) {
                    writer.half.close();
                    return Err(e);
                }
            }
            // The watch again, once it was answered; its Done is for no
            // pending request. A watch still waiting for its first answer
            // was just resent with the pending requests, and a second copy
            // on one connection would be refused as a second watch.
            let again = st.connections > 0;
            let unanswered = |req: u64| st.pending.get(&req).is_some_and(|p| p.reply.is_none());
            let resend = st.watch.as_ref().is_some_and(|w| !unanswered(w.req));
            if let Some(watching) = st.watch.as_mut().filter(|_| resend) {
                let mut msg = Vec::new();
                let _ = Msg::Watch { req: watching.req }.encode(&mut msg);
                if let Err(e) = writer.send(&msg) {
                    writer.half.close();
                    return Err(e);
                }
                // Reported back up on the engine's answer: until the engine
                // has the watch again, its events are still missed.
                watching.again = again;
            }
            st.welcome = Some((epoch, heartbeat_ms, policy));
            st.connections += 1;
            *w = Some(writer);
        }
        self.changed.notify_all();
        Ok((reader, opener, buf, heartbeat))
    }

    /// Reads replies until the link fails or goes quiet for three
    /// heartbeats, pinging whenever nothing was sent for one.
    fn serve(
        &self,
        mut reader: Box<dyn ReadHalf>,
        mut opener: Opener,
        mut buf: Vec<u8>,
        heartbeat: Duration,
    ) {
        let mut last_heard = Instant::now();
        let mut chunk = vec![0u8; 64 * 1024];
        let mut nonce = 0u64;
        'link: loop {
            // Every whole frame read so far.
            loop {
                let (h, body) = match wire::split(&buf, MAX_FRAME) {
                    Ok(Some((body, _))) => {
                        let mut h = [0u8; 4];
                        h.copy_from_slice(&buf[..4]);
                        (h, body.to_vec())
                    }
                    Ok(None) => break,
                    Err(_) => break 'link,
                };
                buf.drain(..4 + body.len());
                let Ok(opened) = opener.open(h, &body) else {
                    break 'link;
                };
                last_heard = Instant::now();
                match Msg::decode(&opened) {
                    Ok(msg) => {
                        if !self.reply(&msg) {
                            break 'link;
                        }
                    }
                    Err(_) => break 'link,
                }
            }
            if self.stopped() {
                break;
            }
            if last_heard.elapsed() > heartbeat * 3 {
                break;
            }
            {
                let mut w = lock(&self.writer);
                let Some(writer) = w.as_mut() else {
                    break;
                };
                if writer.last.elapsed() >= heartbeat {
                    nonce += 1;
                    let mut ping = Vec::new();
                    let _ = Msg::Ping { nonce }.encode(&mut ping);
                    if writer.send(&ping).is_err() {
                        break;
                    }
                }
            }
            match reader.read(&mut chunk, heartbeat / 2) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(e) if timed_out(&e) => {}
                Err(_) => break,
            }
        }
        let mut w = lock(&self.writer);
        if let Some(writer) = w.as_mut() {
            writer.half.close();
        }
        *w = None;
        let mut st = lock(&self.state);
        if !st.stopped
            && let Some(watching) = st.watch.as_mut()
        {
            watching.link(
                Health::Down,
                "lost the link to the engine; events until it is back are missed",
            );
        }
    }

    /// Hands a reply to its request; `false` ends the link.
    fn reply(&self, msg: &Msg<'_>) -> bool {
        let (req, reply) = match msg {
            Msg::Emitted {
                req,
                event,
                runs,
                duplicate,
            } => (
                *req,
                Reply::Emitted {
                    event: *event,
                    runs: runs.clone(),
                    duplicate: *duplicate,
                },
            ),
            Msg::Defined { req, version, new } => (
                *req,
                Reply::Defined {
                    version: *version,
                    new: *new,
                },
            ),
            Msg::Error {
                req,
                code,
                value,
                subject,
                reason,
            } => (
                *req,
                Reply::Error(WireError {
                    code: *code,
                    value: *value,
                    subject: (*subject).to_owned(),
                    reason: (*reason).to_owned(),
                }),
            ),
            Msg::Answer { req, body } => (*req, Reply::Answer(body.to_vec())),
            Msg::Done { req } => (*req, Reply::Done),
            Msg::Held { req, holds, live } => (
                *req,
                Reply::Held {
                    holds: *holds,
                    live: *live,
                },
            ),
            Msg::Ack {
                req,
                status,
                seq,
                value,
            } => (
                *req,
                Reply::Ack {
                    status: *status,
                    seq: *seq,
                    value: value.map(<[u8]>::to_vec),
                },
            ),
            Msg::Task { .. } => {
                // A task for a client that does not serve ends the link.
                let to = lock(&self.state)
                    .serving
                    .as_ref()
                    .map(|s| Arc::clone(&s.to));
                let Some(to) = to else {
                    return false;
                };
                to.task(msg);
                return true;
            }
            // Asked of a worker; a client that does not serve ignores them.
            Msg::Probe { .. } | Msg::Cancel { .. } => {
                let to = lock(&self.state)
                    .serving
                    .as_ref()
                    .map(|s| Arc::clone(&s.to));
                if let Some(to) = to {
                    match msg {
                        Msg::Probe { nonce } => to.probe(*nonce),
                        Msg::Cancel { task } => to.cancel(task),
                        _ => {}
                    }
                }
                return true;
            }
            Msg::Pong { nonce } if nonce & WORKER_PING != 0 => {
                let to = lock(&self.state)
                    .serving
                    .as_ref()
                    .map(|s| Arc::clone(&s.to));
                if let Some(to) = to {
                    to.pong(*nonce);
                }
                return true;
            }
            Msg::Event { req, body } => {
                // An event the engine cannot encode readably ends the link,
                // as any malformed message does.
                let Ok(event) = view::decode_event(body) else {
                    return false;
                };
                let mut st = lock(&self.state);
                if let Some(watching) = st.watch.as_mut().filter(|w| w.req == *req) {
                    watching.send(event);
                }
                return true;
            }
            Msg::Pong { .. } => return true,
            _ => return false,
        };
        let mut st = lock(&self.state);
        if let Some(watching) = st.watch.as_mut().filter(|w| w.req == req && w.again) {
            watching.again = false;
            match &reply {
                Reply::Done => watching.link(Health::Ok, "linked to the engine again"),
                Reply::Error(e) => watching.link(
                    Health::Down,
                    &format!("the engine refused the watch again: {}", e.reason),
                ),
                _ => {}
            }
        }
        if let Some(p) = st.pending.get_mut(&req) {
            p.answer(reply);
            drop(st);
            self.changed.notify_all();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::{Pending, Reply, WireError};

    #[test]
    fn test_the_first_answer_to_a_request_is_its_answer() {
        let mut p = Pending {
            request: Vec::new(),
            op: None,
            reply: None,
        };
        p.answer(Reply::Done);
        p.answer(Reply::Error(WireError::new(
            12,
            "a connection holds one watch",
        )));
        assert!(matches!(p.reply.take(), Some(Reply::Done)));
        // Taken: the next answer is waited for again.
        p.answer(Reply::Done);
        assert!(p.reply.is_some());
    }
}
