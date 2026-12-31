//! The connecting side of a link (D-069): one reader thread per client,
//! which dials the engine's addresses in turn, runs the handshake, reads
//! the replies and keeps the link alive with pings. It never writes on a
//! link that is up, nor waits for a write: what is to go out is queued, and
//! written by a second thread the connection has, or, a small request with
//! nothing before it, by its caller (see [`outbox`](super::outbox)). So a
//! link full in both directions goes on: the engine is read, and then reads.
//!
//! Every request stays pending until its reply arrives. After a reconnect
//! the pending ones are sent again, byte for byte: an emit carries the
//! same dedupe key (the caller's, or one generated for it once), so the
//! engine records it once however often it arrives. A request with no
//! reply within the client's timeout fails as unavailable, or, when the
//! link had no room for it all that time, as full; nothing is buffered past
//! it, and what was not written by then is not written any more. An operation (a cancel, a replay, a discard) carries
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
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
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
    outbox::{Closer, Item, Kind, Outbox},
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

/// The most bytes given to a connection at once. Each piece has the whole
/// limit, and each one of a larger write that is taken says that the other
/// side is there, so a slow link that moves is not taken for a stuck one.
const PIECE: usize = 64 * 1024;

/// How many bytes of messages the writing thread seals into one write, more
/// only for a larger message.
const BATCH: usize = 64 * 1024;

/// How long closing a client waits for what is still to be written, its
/// goodbye the last of it.
const CLOSE_WAIT: Duration = Duration::from_millis(200);

/// The most threads of closed clients that may still be connecting, in the
/// whole process. Past it, closing a client waits for its thread.
pub(crate) const MAX_LEFT: usize = 8;

/// How many there are.
static LEFT: AtomicUsize = AtomicUsize::new(0);

/// The writing half of a connection.
pub(crate) trait WriteHalf: Send {
    /// Writes `bytes`, all of them. An error if the other side takes
    /// nothing for `limit`: the connection is of no more use then.
    fn write_all(&mut self, bytes: &[u8], limit: Duration) -> io::Result<()>;
    /// What ends the connection from another thread.
    fn closer(&self) -> io::Result<Box<dyn Closer>>;
}

/// The halves of one connection.
pub(crate) type Halves = (Box<dyn ReadHalf>, Box<dyn WriteHalf>);

/// Opens connections.
pub(crate) trait Dialer: Send + Sync + 'static {
    /// Connects to `addr`, for as long as the connection is `wanted`: asked
    /// before each address of a name, of which each may take `timeout`.
    fn dial(&self, addr: &str, timeout: Duration, wanted: &dyn Fn() -> bool) -> io::Result<Halves>;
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

struct TcpWrite {
    stream: TcpStream,
    limit: Option<Duration>,
}

impl WriteHalf for TcpWrite {
    fn write_all(&mut self, bytes: &[u8], limit: Duration) -> io::Result<()> {
        // On Windows a write under way does not end when the socket is shut
        // down, only by this limit.
        let t = Some(limit.max(Duration::from_millis(1)));
        if self.limit != t {
            self.stream.set_write_timeout(t)?;
            self.limit = t;
        }
        io::Write::write_all(&mut self.stream, bytes)
    }

    fn closer(&self) -> io::Result<Box<dyn Closer>> {
        Ok(Box::new(TcpClose(self.stream.try_clone()?)))
    }
}

struct TcpClose(TcpStream);

impl Closer for TcpClose {
    fn close(&self) {
        let _ = self.0.shutdown(std::net::Shutdown::Both);
    }
}

impl Dialer for Tcp {
    fn dial(&self, addr: &str, timeout: Duration, wanted: &dyn Fn() -> bool) -> io::Result<Halves> {
        let s = first_of(addr.to_socket_addrs()?, timeout, wanted)?;
        s.set_nodelay(true)?;
        let w = s.try_clone()?;
        Ok((
            Box::new(TcpRead {
                stream: s,
                timeout: None,
            }),
            Box::new(TcpWrite {
                stream: w,
                limit: None,
            }),
        ))
    }
}

/// Connects to the first of `addrs` that takes it, while it is `wanted`.
pub(crate) fn first_of(
    addrs: impl Iterator<Item = SocketAddr>,
    timeout: Duration,
    wanted: &dyn Fn() -> bool,
) -> io::Result<TcpStream> {
    let mut last = io::Error::new(io::ErrorKind::NotFound, "the address resolves to nothing");
    for a in addrs {
        if !wanted() {
            return Err(closed());
        }
        match TcpStream::connect_timeout(&a, timeout) {
            Ok(s) => return Ok(s),
            Err(e) => last = e,
        }
    }
    Err(last)
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "the client is closed")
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
    /// The link was up and had no room for the request within the client's
    /// timeout: it was never sent.
    Full { after: Duration },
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
    /// The encoded request, sent again after a reconnect. Shared with the
    /// thread that writes it.
    request: Arc<Vec<u8>>,
    /// Whether it was given out to be written, on any connection.
    sent: bool,
    /// Where it ended among what was written on this connection.
    at: u64,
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

    /// The bytes to write for request `req` on a connection welcomed with
    /// `epoch`: an operation's are encoded for it.
    fn bytes(&mut self, req: u64, epoch: u32) -> Arc<Vec<u8>> {
        let Some((op, run, key, first)) = self.op.as_mut() else {
            return Arc::clone(&self.request);
        };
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
        Arc::new(out)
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
    /// The requests in flight, or queued for it.
    pending: BTreeMap<u64, Pending>,
    /// What is to be written, and the connection that is up.
    out: Outbox<Writer>,
    welcome: Option<(u32, u32, Policy)>,
    watch: Option<Watching>,
    serving: Option<Serving>,
    stopped: bool,
    /// The reading thread is making a connection. It looks at `stopped`
    /// before it puts the connection in place.
    connecting: bool,
    /// The client was closed meanwhile and did not wait for the thread,
    /// which counts among those left until it ends.
    left: bool,
    /// Connections made, for the tests.
    connections: u64,
}

impl State {
    /// The next messages to write, about [`BATCH`] bytes of them.
    fn batch(&mut self) -> Vec<Arc<Vec<u8>>> {
        let epoch = self.welcome.map_or(0, |(e, _, _)| e);
        let mut batch = Vec::new();
        let mut size = 0;
        while size < BATCH
            && let Some(item) = self.out.next()
        {
            let req = match &item {
                Item::Request { req, .. } => Some(*req),
                _ => None,
            };
            let bytes = match item {
                Item::Serve => match &self.serving {
                    Some(s) => Arc::new(s.message()),
                    None => continue,
                },
                Item::Message { bytes, .. } => Arc::new(bytes),
                Item::Request { req, .. } => match self.pending.get_mut(&req) {
                    Some(p) => p.bytes(req, epoch),
                    None => continue,
                },
            };
            let at = self.out.written(bytes.len());
            if let Some(p) = req.and_then(|req| self.pending.get_mut(&req)) {
                p.sent = true;
                p.at = at;
            }
            size += bytes.len();
            batch.push(bytes);
        }
        batch
    }
}

pub(crate) struct Writer {
    sealer: Sealer,
    half: Box<dyn WriteHalf>,
    out: Vec<u8>,
    /// How long the engine may take none of a write.
    limit: Duration,
}

impl Writer {
    /// Writes `batch`; `moved` is called after each piece of a write of more
    /// than one. A single piece says nothing: the buffers take it, whether
    /// anybody reads or not.
    fn send(&mut self, batch: &[Arc<Vec<u8>>], moved: impl Fn()) -> io::Result<()> {
        self.out.clear();
        for msg in batch {
            self.sealer
                .seal(msg, &mut self.out)
                .map_err(|e| io::Error::other(e.describe()))?;
        }
        for piece in self.out.chunks(PIECE) {
            self.half.write_all(piece, self.limit)?;
            if self.out.len() > PIECE {
                moved();
            }
        }
        Ok(())
    }
}

struct Shared {
    config: ClientConfig,
    dialer: Arc<dyn Dialer>,
    /// Held for work in memory alone, never over a read or a write: the
    /// thread that reads the link takes it.
    state: Mutex<State>,
    /// A reply came, there is room, or the link or the client changed.
    changed: Condvar,
    /// There is something to write, or the connection is over.
    work: Condvar,
    prefix: [u8; 8],
    next_req: AtomicU64,
    start: Instant,
    /// The client's age when the engine's side last took a piece of a large
    /// write, in milliseconds.
    moved: AtomicU64,
    count: AtomicU64,
    /// The threads left connecting: [`LEFT`], or a test's own.
    all_left: &'static AtomicUsize,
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
        Self::start_counted(config, dialer, &LEFT)
    }

    /// As [`start`](Self::start), counted in `all_left` if it is closed
    /// while it connects.
    pub(crate) fn start_counted(
        config: ClientConfig,
        dialer: Arc<dyn Dialer>,
        all_left: &'static AtomicUsize,
    ) -> io::Result<Self> {
        let mut prefix = [0u8; 8];
        mod_rand::tier3::fill_bytes(&mut prefix)?;
        let shared = Arc::new(Shared {
            config,
            dialer,
            state: Mutex::new(State {
                pending: BTreeMap::new(),
                out: Outbox::new(),
                welcome: None,
                watch: None,
                serving: None,
                stopped: false,
                connecting: false,
                left: false,
                connections: 0,
            }),
            changed: Condvar::new(),
            work: Condvar::new(),
            prefix,
            next_req: AtomicU64::new(1),
            start: Instant::now(),
            moved: AtomicU64::new(0),
            count: AtomicU64::new(0),
            all_left,
        });
        let s = Arc::clone(&shared);
        let reader = std::thread::Builder::new()
            .name("events-io-client".to_owned())
            .spawn(move || {
                s.run();
                if lock(&s.state).left {
                    s.all_left.fetch_sub(1, Ordering::AcqRel);
                }
            })?;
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

    /// What `f` says of the queue of what is still to be written.
    #[cfg(test)]
    pub(crate) fn out<R>(&self, f: impl FnOnce(&Outbox<Writer>) -> R) -> R {
        f(&lock(&self.shared.state).out)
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
        match &reply {
            Ok(Reply::Done) => {}
            // Refused, or never sent: the engine has no watch of this
            // request.
            Ok(_) | Err(ClientError::Full { .. }) => {
                lock(&self.shared.state).watch = None;
            }
            // The engine may have it all the same, and holds one watch for
            // a connection: ended there too, or it would refuse the next.
            Err(_) => self.unwatch(),
        }
        reply
    }

    /// Stops the watch. Nothing waits for the engine: events still on
    /// their way are dropped here.
    pub(crate) fn unwatch(&self) {
        let watching = lock(&self.shared.state).watch.take();
        if let Some(watching) = watching {
            let _ = self.send_now(&Msg::Unwatch { req: watching.req });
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
        let req = s.next_req.fetch_add(1, Ordering::Relaxed);
        let mut request = Vec::new();
        encode(req, &mut request).map_err(|e| ClientError::Invalid(e.reason))?;
        let len = request.len();
        let mut st = lock(&s.state);
        // Room, under the engine's limit of requests in flight and this
        // client's of bytes to write.
        loop {
            if st.stopped {
                st.out.leave_line(req);
                return Err(ClientError::Closed);
            }
            let few = st.pending.len() < MAX_REQUESTS;
            if few && st.out.admits(req, len) {
                break;
            }
            st.out.line_up(req);
            let after = start.elapsed();
            let left = timeout.saturating_sub(after);
            if left.is_zero() {
                let full = few && st.out.up();
                st.out.leave_line(req);
                drop(st);
                s.changed.notify_all();
                return Err(if full {
                    ClientError::Full { after }
                } else {
                    ClientError::Unavailable { after }
                });
            }
            st = s
                .changed
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        st.out.leave_line(req);
        if st.out.waited_for() {
            // The next in line may have its room too.
            s.changed.notify_all();
        }
        if let Some(to) = watch {
            st.watch = Some(Watching {
                req,
                to,
                dropped: 0,
                again: false,
            });
        }
        // Registered and queued in one: a reconnect sends it with the
        // others, and no thread sends it before its caller waits for it.
        st.pending.insert(
            req,
            Pending {
                request: Arc::new(request),
                sent: false,
                at: 0,
                op: op.map(|(op, run, key)| (op, run, key, 0)),
                reply: None,
            },
        );
        st.out.request(req, len);
        if st.out.direct(len) {
            st = s.write_next(st).0;
        } else {
            s.wake_writer(&st);
        }
        let result = loop {
            if let Some(reply) = st.pending.get_mut(&req).and_then(|p| p.reply.take()) {
                break Ok(reply);
            }
            if st.stopped {
                break Err(ClientError::Closed);
            }
            let after = start.elapsed();
            let left = timeout.saturating_sub(after);
            if left.is_zero() {
                // Never sent on a link that is up: the link is full. Sent
                // on an earlier one, it may have been done.
                let sent = st.pending.get(&req).is_none_or(|p| p.sent);
                break Err(if sent || !st.out.up() {
                    ClientError::Unavailable { after }
                } else {
                    ClientError::Full { after }
                });
            }
            st = s
                .changed
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        };
        st.pending.remove(&req);
        // Nobody waits for it any more: it is not written if it was not yet.
        let _ = st.out.withdraw(req);
        let waited_for = st.out.waited_for() || st.stopped;
        drop(st);
        if waited_for {
            s.changed.notify_all();
        }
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
        let mut st = lock(&self.shared.state);
        st.serving = Some(Serving {
            capacity,
            handlers,
            instance,
            to,
        });
        st.out.serve();
        self.shared.wake_writer(&st);
    }

    /// Queues a message that has no reply, if the link is up; `false` if it
    /// is not (nothing is kept to send later). It waits for nothing. What a
    /// worker says of its running tasks goes before the requests that wait,
    /// and a heartbeat, or an answer to a probe, that was not written yet
    /// gives way to the new one.
    pub(crate) fn send_now(&self, msg: &Msg<'_>) -> bool {
        self.send_all_now(std::slice::from_ref(msg))
    }

    /// As [`send_now`](Self::send_now), for messages that belong together:
    /// all of them are queued on one connection, or none is. A ping says
    /// that the heartbeats before it arrived, so it is not to go out on a
    /// connection they were not sent on.
    pub(crate) fn send_all_now(&self, msgs: &[Msg<'_>]) -> bool {
        let mut items = Vec::with_capacity(msgs.len());
        for msg in msgs {
            let mut bytes = Vec::new();
            if msg.encode(&mut bytes).is_err() {
                return false;
            }
            let kind = match msg {
                Msg::Heartbeat { task, .. } => Some(Kind::Heartbeat(task.token.get())),
                Msg::ProbeReply { .. } => Some(Kind::ProbeReply),
                Msg::Ping { nonce } if nonce & WORKER_PING != 0 => Some(Kind::Beaten),
                _ => None,
            };
            items.push((kind, bytes));
        }
        let mut st = lock(&self.shared.state);
        let queued = !st.stopped && st.out.messages(items);
        if queued {
            self.shared.wake_writer(&st);
        }
        queued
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
    /// closed. What is queued is written first, for [`CLOSE_WAIT`] at most.
    /// A reader that is making a connection is not waited for, unless
    /// [`MAX_LEFT`] are left that way already.
    pub(crate) fn close(&self) {
        let s = &self.shared;
        let left = {
            let mut st = lock(&s.state);
            if !st.stopped {
                st.stopped = true;
                let mut bye = Vec::new();
                let _ = Msg::Bye { reason: "closing" }.encode(&mut bye);
                let _ = st.out.message(None, bye);
                s.wake_writer(&st);
                s.changed.notify_all();
            }
            let start = Instant::now();
            while st.out.up() && !st.out.idle() {
                let left = CLOSE_WAIT.saturating_sub(start.elapsed());
                if left.is_zero() {
                    break;
                }
                st = s
                    .changed
                    .wait_timeout(st, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
            // A thread stuck in its write is left behind: it ends by the
            // write's limit, and touches nothing then.
            st.out.cut();
            // So is one that is connecting: it may be for seconds, and ends
            // without a connection once that is over.
            if st.connecting && !st.left {
                st.left = s
                    .all_left
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        (n < MAX_LEFT).then_some(n + 1)
                    })
                    .is_ok();
            }
            st.left
        };
        s.work.notify_all();
        s.changed.notify_all();
        if let Some(t) = lock(&self.reader).take()
            && !left
        {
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

/// A connection that is up, for the thread that reads it.
struct Up {
    number: u64,
    reader: Box<dyn ReadHalf>,
    opener: Opener,
    buf: Vec<u8>,
    heartbeat: Duration,
}

impl Shared {
    fn age(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn stopped(&self) -> bool {
        lock(&self.state).stopped
    }

    /// The reading thread is about to connect; `false` once the client is
    /// closed.
    fn begins_connecting(&self) -> bool {
        let mut st = lock(&self.state);
        st.connecting = !st.stopped;
        st.connecting
    }

    /// Tells the connection's writing thread that there is something to
    /// write, unless somebody writes: whoever does looks again.
    fn wake_writer(&self, st: &State) {
        if st.out.wants_writer() {
            self.work.notify_all();
        }
    }

    /// Writes the next messages, without the lock, unless nothing is to be
    /// written or another thread writes; whether it did.
    fn write_next<'a>(&'a self, mut st: MutexGuard<'a, State>) -> (MutexGuard<'a, State>, bool) {
        let Some((number, mut writer)) = st.out.begin() else {
            return (st, false);
        };
        let batch = st.batch();
        if st.out.waited_for() {
            self.changed.notify_all();
        }
        drop(st);
        let moved = || self.moved.store(self.age(), Ordering::Relaxed);
        let wrote = writer.send(&batch, moved).is_ok();
        let mut st = lock(&self.state);
        let more = st.out.end(number, writer, wrote, Instant::now());
        if more || !wrote {
            self.work.notify_all();
        }
        if st.stopped {
            // The one that closes the client waits for this.
            self.changed.notify_all();
        }
        (st, true)
    }

    /// Writes what is queued on connection `number` for as long as it is up.
    fn write_loop(&self, number: u64) {
        let mut st = lock(&self.state);
        while st.out.is_up(number) {
            let wrote;
            (st, wrote) = self.write_next(st);
            if !wrote {
                st = self.work.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
        }
    }

    /// Ends connection `number`, if it is still up.
    fn cut(&self, number: u64) {
        let mut st = lock(&self.state);
        if st.out.is_up(number) {
            st.out.cut();
        }
        drop(st);
        self.work.notify_all();
    }

    fn run(self: &Arc<Self>) {
        let mut backoff = Duration::from_millis(10);
        let mut at = 0usize;
        while self.begins_connecting() {
            let addr = &self.config.addrs[at % self.config.addrs.len().max(1)];
            at = at.wrapping_add(1);
            match self.connect(addr) {
                Ok(up) => {
                    backoff = Duration::from_millis(10);
                    self.serve(up);
                }
                Err(_) => {
                    let mut st = lock(&self.state);
                    st.connecting = false;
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

    /// Dials, runs the handshake, reads the welcome, then queues every
    /// pending request again and starts the thread that writes them. This
    /// one goes back to reading: an engine with much to say may not read
    /// before it is read.
    fn connect(self: &Arc<Self>, addr: &str) -> io::Result<Up> {
        let c = &self.config;
        let (mut reader, mut half) = self
            .dialer
            .dial(addr, c.connect_timeout, &|| !self.stopped())?;
        if self.stopped() {
            return Err(closed());
        }
        let closer = half.closer()?;
        let deadline = Instant::now() + c.connect_timeout;
        let (dialing, hello) =
            Dialing::start(c.key_id).map_err(|e| io::Error::other(e.describe()))?;
        let mut out = Vec::new();
        wire::frame(&hello, &mut out).map_err(|e| io::Error::other(e.reason))?;
        half.write_all(&out, c.connect_timeout)?;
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
        half.write_all(&out, c.connect_timeout)?;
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
            closer.close();
            return Err(io::Error::other("the first message is not a welcome"));
        };
        let heartbeat = Duration::from_millis(u64::from(heartbeat_ms.max(1)));
        let number = {
            let mut st = lock(&self.state);
            if st.stopped {
                closer.close();
                return Err(io::Error::other("closed"));
            }
            let mut items = Vec::new();
            // Serving first, so the results sent again below arrive on a
            // connection that serves (their leases move to it).
            if st.serving.is_some() {
                items.push(Item::Serve);
            }
            for (req, p) in st.pending.iter_mut().filter(|(_, p)| p.reply.is_none()) {
                p.at = 0;
                items.push(Item::Request {
                    req: *req,
                    len: p.request.len(),
                });
            }
            // The watch again, once it was answered; its Done is for no
            // pending request. A watch still waiting for its first answer
            // is sent again with the pending requests, and a second copy
            // on one connection would be refused as a second watch.
            let again = st.connections > 0;
            let unanswered = |req: u64| st.pending.get(&req).is_some_and(|p| p.reply.is_none());
            let resend = st.watch.as_ref().is_some_and(|w| !unanswered(w.req));
            if let Some(watching) = st.watch.as_mut().filter(|_| resend) {
                let mut bytes = Vec::new();
                let _ = Msg::Watch { req: watching.req }.encode(&mut bytes);
                items.push(Item::Message { kind: None, bytes });
                // Reported back up on the engine's answer: until the engine
                // has the watch again, its events are still missed.
                watching.again = again;
            }
            st.welcome = Some((epoch, heartbeat_ms, policy));
            st.connecting = false;
            st.connections += 1;
            let number = st.connections;
            // An engine that takes nothing for as long as it may be silent
            // is given up on, as a silent one is.
            let writer = Writer {
                sealer,
                half,
                out: Vec::new(),
                limit: heartbeat * 3,
            };
            st.out
                .connected(number, writer, closer, items, Instant::now());
            number
        };
        let s = Arc::clone(self);
        let writes = std::thread::Builder::new()
            .name("events-io-send".to_owned())
            .spawn(move || s.write_loop(number));
        if let Err(e) = writes {
            self.cut(number);
            return Err(e);
        }
        self.changed.notify_all();
        Ok(Up {
            number,
            reader,
            opener,
            buf,
            heartbeat,
        })
    }

    /// Reads replies until the link fails or goes quiet for three
    /// heartbeats, pinging whenever nothing was sent for one.
    fn serve(&self, up: Up) {
        let Up {
            number,
            mut reader,
            mut opener,
            mut buf,
            heartbeat,
        } = up;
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
            // While a large write moves, the engine answers nothing sent
            // behind it, and is there all the same.
            let still = self
                .age()
                .saturating_sub(self.moved.load(Ordering::Relaxed));
            let silent = last_heard.elapsed().min(Duration::from_millis(still));
            if silent > heartbeat * 3 {
                break;
            }
            {
                let mut st = lock(&self.state);
                // Over: a write failed, or the client was closed.
                if !st.out.is_up(number) {
                    break;
                }
                if st.out.quiet_for(heartbeat, Instant::now()) {
                    nonce += 1;
                    let mut ping = Vec::new();
                    let _ = Msg::Ping { nonce }.encode(&mut ping);
                    let _ = st.out.message(None, ping);
                    self.wake_writer(&st);
                }
            }
            match reader.read(&mut chunk, heartbeat / 2) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(e) if timed_out(&e) => {}
                Err(_) => break,
            }
        }
        self.cut(number);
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
            let at = p.at;
            st.out.read(at);
            drop(st);
            self.changed.notify_all();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, Pending, Reply, WireError};

    #[test]
    fn test_the_first_answer_to_a_request_is_its_answer() {
        let mut p = Pending {
            request: Arc::default(),
            sent: true,
            at: 0,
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
