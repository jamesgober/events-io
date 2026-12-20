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
//! buffered past it.

use std::{
    collections::BTreeMap,
    io,
    net::{TcpStream, ToSocketAddrs},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crypt_io::Zeroizing;

use super::{
    channel::{Dialing, Opener, PSK_LEN, Sealer},
    errors::WireError,
    host::MAX_REQUESTS,
    wire::{self, MAX_FRAME, Msg},
};
use crate::{
    core::GENERATED_KEY,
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
    Error(WireError),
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
    reply: Option<Reply>,
}

struct State {
    pending: BTreeMap<u64, Pending>,
    /// Requests waiting for room under the in-flight limit, or registered.
    held: usize,
    next_req: u64,
    welcome: Option<(u32, u32, Policy)>,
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

    /// Defines a pipeline from its resolved, encoded form.
    pub(crate) fn define(&self, name: &str, spec: &[u8]) -> Result<Reply, ClientError> {
        self.request(|req, out| Msg::Define { req, name, spec }.encode(out))
    }

    fn request(
        &self,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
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
            if let Some(writer) = w.as_mut()
                && writer.send(&request).is_err()
            {
                writer.half.close();
                *w = None;
            }
            st.pending.insert(
                req,
                Pending {
                    request,
                    reply: None,
                },
            );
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
            for p in st.pending.values().filter(|p| p.reply.is_none()) {
                if let Err(e) = writer.send(&p.request) {
                    writer.half.close();
                    return Err(e);
                }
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
            Msg::Pong { .. } => return true,
            _ => return false,
        };
        let mut st = lock(&self.state);
        if let Some(p) = st.pending.get_mut(&req) {
            p.reply = Some(reply);
            drop(st);
            self.changed.notify_all();
        }
        true
    }
}
