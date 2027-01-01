//! The simulated network (D-069, PLAN-0.6 section 7): the client's code
//! over memory to a [`Line`] driven by a pump thread, with a fault script
//! that says what happens to each connection: cut after so many frames in
//! either direction, hold traffic one way (a split), or refuse the dial.
//! Requests run inline on the pump thread, so a run is deterministic.
//!
//! A test can also split the network when it chooses ([`Sim::split`]: the
//! engine's frames stop reaching any client and dials fail until it heals),
//! and put a new engine behind it ([`Sim::host`], which cuts every open
//! connection, as a restart does).

use crate::locks::{Condvar, Mutex, MutexGuard};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use super::{
    client::{Dialer, Halves, ReadHalf, WriteHalf},
    host::Host,
    line::{Line, Next, Replies, Spawn},
    outbox::Closer,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What happens to one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Nothing.
    None,
    /// Cut once this many frames from the client reached the engine.
    CutUp(usize),
    /// Cut once this many frames from the engine reached the client.
    CutDown(usize),
    /// Stop delivering the engine's frames after this many, without
    /// closing: the client must notice the silence.
    HoldDown(usize),
    /// The engine takes this long before it runs the client's request (its
    /// third frame), sending nothing meanwhile: the client gives up on the
    /// silence and resends on the next connection while this one still has
    /// the request to run.
    Slow(Duration),
    /// The dial fails.
    Refuse,
}

/// The faults of the connections to come, one per dial in order; once
/// they run out, connections are clean.
#[derive(Clone, Default)]
pub(crate) struct Script(Arc<Mutex<VecDeque<Fault>>>);

impl Script {
    pub(crate) fn new(faults: impl IntoIterator<Item = Fault>) -> Self {
        Self(Arc::new(Mutex::new(faults.into_iter().collect())))
    }

    fn next(&self) -> Fault {
        lock(&self.0).pop_front().unwrap_or(Fault::None)
    }
}

/// Runs requests where they are made.
pub(crate) struct Inline;

impl Spawn for Inline {
    fn spawn(&self, job: Box<dyn FnOnce() + Send>) {
        job();
    }
}

#[derive(Default)]
struct PipeState {
    bytes: VecDeque<u8>,
    closed: bool,
}

/// One direction of a connection.
#[derive(Default)]
struct Pipe {
    state: Mutex<PipeState>,
    ready: Condvar,
}

impl Pipe {
    fn write(&self, bytes: &[u8]) -> io::Result<()> {
        let mut st = lock(&self.state);
        if st.closed {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        st.bytes.extend(bytes);
        drop(st);
        self.ready.notify_all();
        Ok(())
    }

    fn close(&self) {
        lock(&self.state).closed = true;
        self.ready.notify_all();
    }

    fn read(&self, buf: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let deadline = Instant::now() + timeout;
        let mut st = lock(&self.state);
        loop {
            if !st.bytes.is_empty() {
                let n = buf.len().min(st.bytes.len());
                for (b, v) in buf.iter_mut().zip(st.bytes.drain(..n)) {
                    *b = v;
                }
                return Ok(n);
            }
            if st.closed {
                return Ok(0);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            st = self
                .ready
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

struct ClientRead(Arc<Pipe>);

impl ReadHalf for ClientRead {
    fn read(&mut self, buf: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.0.read(buf, timeout)
    }
}

struct ClientWrite {
    ends: Ends,
    full: Arc<AtomicBool>,
    /// How long each write takes, in milliseconds.
    pace: Arc<AtomicUsize>,
}

impl WriteHalf for ClientWrite {
    fn write_all(&mut self, bytes: &[u8], limit: Duration) -> io::Result<()> {
        // As a socket on Windows: closing it does not end the write.
        let start = Instant::now();
        while self.full.load(Ordering::Acquire) {
            if start.elapsed() >= limit {
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let pace = self.pace.load(Ordering::Acquire);
        if pace > 0 {
            std::thread::sleep(Duration::from_millis(pace as u64));
        }
        self.ends.0.write(bytes)
    }

    fn closer(&self) -> io::Result<Box<dyn Closer>> {
        Ok(Box::new(self.ends.clone()))
    }
}

/// Both directions of a connection: the client's, then the engine's.
#[derive(Clone)]
struct Ends(Arc<Pipe>, Arc<Pipe>);

impl Closer for Ends {
    fn close(&self) {
        self.0.close();
        self.1.close();
    }
}

/// Splits whole frames off the front of a byte stream.
fn frames(buf: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while buf.len() >= 4 {
        let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if buf.len() < 4 + len {
            break;
        }
        out.push(buf.drain(..4 + len).collect());
    }
    out
}

/// The simulated network's dialer: every dial makes a connection to a new
/// [`Line`] on `host`.
pub(crate) struct Sim {
    host: Mutex<Arc<dyn Host>>,
    script: Script,
    /// The address the engine sees connections from.
    peer: SocketAddr,
    /// Split: the engine's frames are held and dials fail.
    split: Arc<AtomicBool>,
    /// Whether the open connections take no more of what the client writes.
    full: Mutex<Arc<AtomicBool>>,
    pace: Arc<AtomicUsize>,
    /// The open connections' pipes, to cut on a restart.
    open: Mutex<Vec<(Arc<Pipe>, Arc<Pipe>)>>,
    /// How many connections carried a frame past the handshake.
    carried: Arc<AtomicUsize>,
    /// How many dials were made, refused ones included.
    dials: AtomicUsize,
    /// The threads carrying the connections, to wait for in [`Sim::finish`].
    pumps: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Sim {
    pub(crate) fn new(host: Arc<dyn Host>, script: Script) -> Self {
        Self {
            host: Mutex::new(host),
            script,
            peer: SocketAddr::from(([10, 0, 0, 9], 40_000)),
            split: Arc::new(AtomicBool::new(false)),
            full: Mutex::default(),
            pace: Arc::default(),
            open: Mutex::new(Vec::new()),
            carried: Arc::new(AtomicUsize::new(0)),
            dials: AtomicUsize::new(0),
            pumps: Mutex::new(Vec::new()),
        }
    }

    /// How many times a client dialled, refused dials included.
    pub(crate) fn dials(&self) -> usize {
        self.dials.load(Ordering::Acquire)
    }

    /// How many connections have carried a frame past the handshake (the
    /// hello and the proving ping) to the engine. For a client that sends
    /// one request, more than one means the engine may have seen it twice,
    /// whether a fault cut the first connection after it or the client gave
    /// up on a link that went quiet. A heartbeat ping counts too, so this
    /// can say twice when it was once, never the other way.
    pub(crate) fn carried(&self) -> usize {
        self.carried.load(Ordering::Acquire)
    }

    /// How many connections are still being carried.
    pub(crate) fn running(&self) -> usize {
        lock(&self.pumps)
            .iter()
            .filter(|p| !p.is_finished())
            .count()
    }

    /// Closes every connection and waits until none is carried any more.
    /// A client that has its answer may have given up on a connection that
    /// still runs its request in the engine; once this returns, that request
    /// is over too, and the engine's state no longer changes on its account.
    pub(crate) fn finish(&self) {
        for (up, down) in lock(&self.open).drain(..) {
            up.close();
            down.close();
        }
        let pumps = std::mem::take(&mut *lock(&self.pumps));
        for p in pumps {
            let _ = p.join();
        }
    }

    /// Cuts every open connection; the next dial reaches the same host.
    pub(crate) fn cut(&self) {
        for (up, down) in lock(&self.open).drain(..) {
            up.close();
            down.close();
        }
    }

    /// The connections open now take no more of what the client writes,
    /// until the flag returned is off; what the engine writes still arrives.
    /// Connections made later are not full.
    pub(crate) fn fill(&self) -> Arc<AtomicBool> {
        let full = std::mem::take(&mut *lock(&self.full));
        full.store(true, Ordering::Release);
        full
    }

    /// From now on each write of a client takes `ms` milliseconds.
    pub(crate) fn pace(&self, ms: usize) {
        self.pace.store(ms, Ordering::Release);
    }

    /// Splits the network (`true`) or heals it.
    pub(crate) fn split(&self, on: bool) {
        self.split.store(on, Ordering::Release);
    }

    /// Puts `host` behind the network: every open connection is cut, and
    /// the next dial reaches the new host.
    pub(crate) fn host(&self, host: Arc<dyn Host>) {
        *lock(&self.host) = host;
        for (up, down) in lock(&self.open).drain(..) {
            up.close();
            down.close();
        }
    }
}

impl Dialer for Sim {
    fn dial(&self, _: &str, _: Duration, _: &dyn Fn() -> bool) -> io::Result<Halves> {
        self.dials.fetch_add(1, Ordering::AcqRel);
        let fault = self.script.next();
        if fault == Fault::Refuse || self.split.load(Ordering::Acquire) {
            return Err(io::ErrorKind::ConnectionRefused.into());
        }
        let up = Arc::new(Pipe::default());
        let down = Arc::new(Pipe::default());
        let full = Arc::clone(&lock(&self.full));
        let woken = Arc::new(AtomicBool::new(false));
        let w = Arc::clone(&woken);
        let wake_up = Arc::clone(&up);
        let replies = Arc::new(Replies::new(Box::new(move || {
            w.store(true, Ordering::Release);
            // Nudge the pump, which waits on the client's pipe.
            wake_up.ready.notify_all();
            true
        })));
        let line = Line::new(
            Arc::clone(&lock(&self.host)),
            Arc::new(Inline),
            replies,
            Some(self.peer),
        );
        {
            let mut open = lock(&self.open);
            open.retain(|(u, _)| !lock(&u.state).closed);
            open.push((Arc::clone(&up), Arc::clone(&down)));
        }
        let (u, d) = (Arc::clone(&up), Arc::clone(&down));
        let split = Arc::clone(&self.split);
        let carried = Arc::clone(&self.carried);
        let pump = std::thread::Builder::new()
            .name("events-io-sim".to_owned())
            .spawn(move || pump(line, &u, &d, &woken, fault, &split, &carried))?;
        lock(&self.pumps).push(pump);
        Ok((
            Box::new(ClientRead(Arc::clone(&down))),
            Box::new(ClientWrite {
                ends: Ends(up, down),
                full,
                pace: Arc::clone(&self.pace),
            }),
        ))
    }
}

/// Carries one connection: the client's frames into the line, the line's
/// out to the client, with the connection's fault.
fn pump(
    mut line: Line,
    up: &Pipe,
    down: &Pipe,
    woken: &AtomicBool,
    fault: Fault,
    split: &AtomicBool,
    carried: &AtomicUsize,
) {
    let (mut sent_up, mut sent_down) = (0usize, 0usize);
    let mut inbound = Vec::new();
    let mut outbound = Vec::new();
    let cut = || {
        up.close();
        down.close();
    };
    loop {
        // Wait for bytes from the client, a wake, or the end.
        let (bytes, closed) = {
            let mut st = lock(&up.state);
            while st.bytes.is_empty() && !st.closed && !woken.load(Ordering::Acquire) {
                st = up
                    .ready
                    .wait_timeout(st, Duration::from_millis(50))
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
            (st.bytes.drain(..).collect::<Vec<u8>>(), st.closed)
        };
        inbound.extend_from_slice(&bytes);
        let mut next = Next::Go;
        for f in frames(&mut inbound) {
            sent_up += 1;
            // Counted as it goes in, not after: the line runs the request
            // there, and a slow write keeps it there while the client gives
            // up and its copy is answered on the next connection.
            if sent_up == 3 {
                let _ = carried.fetch_add(1, Ordering::AcqRel);
                if let Fault::Slow(d) = fault {
                    std::thread::sleep(d);
                }
            }
            next = line.input(&f);
            if next != Next::Go {
                break;
            }
            if fault == Fault::CutUp(sent_up) {
                return cut();
            }
        }
        if next == Next::Go && woken.swap(false, Ordering::AcqRel) {
            next = line.wake();
        }
        outbound.append(line.output());
        for f in frames(&mut outbound) {
            if let Fault::HoldDown(n) = fault
                && sent_down >= n
            {
                continue;
            }
            if split.load(Ordering::Acquire) {
                continue;
            }
            if down.write(&f).is_err() {
                return cut();
            }
            sent_down += 1;
            if fault == Fault::CutDown(sent_down) {
                return cut();
            }
        }
        if next != Next::Go || (closed && lock(&up.state).bytes.is_empty()) {
            return cut();
        }
    }
}
