//! One listening connection, sans-IO (D-069): bytes in, bytes out, no
//! sockets. The net-io session and the simulated network both drive it.
//!
//! A connection reads the hello (one frame at its exact size), answers it,
//! sends the sealed welcome, then opens one sealed frame at a time. Every
//! message is checked against the key's rights before anything acts on it.
//! A request (an emit, a define) runs on the job pool, since it waits for
//! its record to be durable; its reply comes back through [`Replies`],
//! which wakes the connection to seal and send it. Pings are answered at
//! once. A refusal is reported to the security sink and the monitor before
//! the connection is closed.

use std::{collections::VecDeque, net::SocketAddr, sync::Arc};

// loom is a dev-dependency: only the test build of the models uses it.
#[cfg(not(all(test, events_io_loom)))]
use crate::locks::Mutex;
#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::atomic::{AtomicBool, Ordering};

use crypt_io::Zeroizing;

use crate::engine::{lease::Arrivals, serving::TaskSink};

use super::{
    channel::{self, Channel, ChannelError},
    door::{LinkRefusal, Offence, Who},
    errors::WireError,
    host::{Host, Job, MAX_REQUESTS, code, error_reply},
    keys::{PeerKey, allows},
    view,
    wire::{self, MAX_FRAME, Msg},
};

/// A hello's frame: magic, version, role, key id and public key.
pub(crate) const HELLO_LEN: usize = 4 + 1 + 1 + 4 + wire::PUBLIC_LEN;

/// Runs a job off the network thread.
pub(crate) trait Spawn: Send + Sync + 'static {
    fn spawn(&self, job: Box<dyn FnOnce() + Send>);
}

/// The replies waiting for one connection, with merged wakes: a reply
/// wakes the connection only if no wake is already pending, and the
/// connection clears the flag before it takes, so no reply is left behind
/// without a wake after it.
/// The wake returns `false` when it could not be delivered; the flag is
/// then cleared, so the next reply tries again (and the connection's next
/// read takes what is waiting).
pub(crate) struct Replies {
    queue: Mutex<VecDeque<Vec<u8>>>,
    /// A watch's events, bounded: the engine's watch thread never waits on
    /// a slow link (D-070).
    events: Mutex<Events>,
    /// Tasks for a serving connection, bounded by the capacity it declared
    /// (D-072).
    tasks: Mutex<VecDeque<Vec<u8>>>,
    /// The connection ended: tasks are no longer taken.
    closed: AtomicBool,
    /// The engine ends the connection: its worker was judged dead.
    ended: AtomicBool,
    woken: AtomicBool,
    wake: Box<dyn Fn() -> bool + Send + Sync>,
}

/// The most events a connection holds unsent.
pub(crate) const EVENT_QUEUE: usize = 4096;

/// The most bytes of events a connection holds unsent.
pub(crate) const EVENT_BYTES: usize = 8 << 20;

#[derive(Default)]
struct Events {
    queue: VecDeque<Vec<u8>>,
    bytes: usize,
    /// Events dropped since the last take, for the queue being full.
    dropped: u64,
}

impl Replies {
    pub(crate) fn new(wake: Box<dyn Fn() -> bool + Send + Sync>) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            events: Mutex::new(Events::default()),
            tasks: Mutex::new(VecDeque::new()),
            closed: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            woken: AtomicBool::new(false),
            wake,
        }
    }

    /// Queues an encoded reply and wakes the connection if no wake is
    /// pending.
    pub(crate) fn push(&self, reply: Vec<u8>) {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(reply);
        if !self.woken.swap(true, Ordering::AcqRel) && !(self.wake)() {
            self.woken.store(false, Ordering::Release);
        }
    }

    /// Queues an encoded event, or counts it dropped when the connection
    /// already holds as many as it may; wakes as [`Replies::push`] does.
    pub(crate) fn event(&self, event: Vec<u8>) {
        {
            let mut ev = self
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if ev.queue.len() < EVENT_QUEUE && ev.bytes.saturating_add(event.len()) <= EVENT_BYTES {
                ev.bytes += event.len();
                ev.queue.push_back(event);
            } else {
                ev.dropped = ev.dropped.saturating_add(1);
            }
        }
        if !self.woken.swap(true, Ordering::AcqRel) && !(self.wake)() {
            self.woken.store(false, Ordering::Release);
        }
    }

    /// Queues an encoded task and wakes as [`Replies::push`] does; `false`
    /// when the connection has ended.
    pub(crate) fn task(&self, task: Vec<u8>) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        self.tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(task);
        if !self.woken.swap(true, Ordering::AcqRel) && !(self.wake)() {
            self.woken.store(false, Ordering::Release);
        }
        true
    }

    /// The connection ended: tasks pushed from now on are refused.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Ends the connection from the engine's side: tasks are refused from
    /// now on, and the connection closes at its next wake.
    pub(crate) fn end(&self) {
        self.closed.store(true, Ordering::Release);
        self.ended.store(true, Ordering::Release);
        if !self.woken.swap(true, Ordering::AcqRel) && !(self.wake)() {
            self.woken.store(false, Ordering::Release);
        }
    }

    /// Whether the engine ended the connection.
    pub(crate) fn ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Takes every queued task into `out`. Call after [`Replies::take`].
    pub(crate) fn take_tasks(&self, out: &mut Vec<Vec<u8>>) {
        out.extend(
            self.tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .drain(..),
        );
    }

    /// Takes every queued reply into `out`.
    pub(crate) fn take(&self, out: &mut Vec<Vec<u8>>) {
        // Cleared before taking: a reply pushed after this wakes again.
        self.woken.store(false, Ordering::Release);
        out.extend(
            self.queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .drain(..),
        );
    }

    /// Takes every queued event into `out`; returns how many were dropped
    /// since the last take. Call after [`Replies::take`], which clears the
    /// wake flag.
    pub(crate) fn take_events(&self, out: &mut Vec<Vec<u8>>) -> u64 {
        let mut ev = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        out.extend(ev.queue.drain(..));
        ev.bytes = 0;
        std::mem::take(&mut ev.dropped)
    }
}

/// Where the engine queues a serving connection's tasks.
struct LinkTasks(Arc<Replies>);

impl TaskSink for LinkTasks {
    fn push(&self, frame: Vec<u8>) -> bool {
        self.0.task(frame)
    }

    fn close(&self) {
        self.0.end();
    }
}

/// What the driver does after a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// Send what is in [`Line::output`] and keep reading.
    Go,
    /// Send what is in [`Line::output`], then close.
    Close,
    /// Kill the connection for the peer's offence; nothing more is sent.
    Kill(Offence),
}

enum State {
    Hello,
    Open {
        // Boxed: a channel holds two ciphers' key schedules.
        channel: Box<Channel>,
        key: Arc<PeerKey>,
        /// Whether a frame from the peer has opened.
        proved: bool,
    },
    Done,
}

/// A task request counted on its connection, by the lease it names, from
/// its arrival until its answer is ready; dropped with the job, run or not
/// (D-087).
struct Arrived(Arc<Arrivals>, (u64, u64));

impl Arrived {
    fn new(a: Arc<Arrivals>, task: (u64, u64)) -> Self {
        a.arrived(task);
        Self(a, task)
    }
}

impl Drop for Arrived {
    fn drop(&mut self) {
        self.0.answered(self.1);
    }
}

/// One listening connection.
pub(crate) struct Line {
    host: Arc<dyn Host>,
    pool: Arc<dyn Spawn>,
    replies: Arc<Replies>,
    peer: Option<SocketAddr>,
    max_frame: usize,
    state: State,
    input: Vec<u8>,
    /// Where unread input starts.
    at: usize,
    output: Vec<u8>,
    /// Requests sent to the pool whose replies are not sealed yet.
    in_flight: usize,
    /// The last opened message (wiped when dropped).
    opened: Zeroizing<Vec<u8>>,
    taken: Vec<Vec<u8>>,
    /// The watch on this connection (at most one): its request and the
    /// guard that stops it when dropped.
    watch: Option<(u64, Box<dyn Send>)>,
    /// The connection's serving id and the guard that ends its serving when
    /// dropped, once it sent `Serve`.
    serving: Option<(u64, Box<dyn Send>)>,
    /// The serving's count of task requests not answered yet (D-087).
    arrivals: Option<Arc<Arrivals>>,
}

impl Drop for Line {
    fn drop(&mut self) {
        self.replies.close();
    }
}

impl Line {
    pub(crate) fn new(
        host: Arc<dyn Host>,
        pool: Arc<dyn Spawn>,
        replies: Arc<Replies>,
        peer: Option<SocketAddr>,
    ) -> Self {
        Self {
            host,
            pool,
            replies,
            peer,
            max_frame: MAX_FRAME,
            state: State::Hello,
            input: Vec::new(),
            at: 0,
            output: Vec::new(),
            in_flight: 0,
            opened: Zeroizing::new(Vec::new()),
            taken: Vec::new(),
            watch: None,
            serving: None,
            arrivals: None,
        }
    }

    /// The bytes waiting to be sent. The driver takes from the front.
    pub(crate) fn output(&mut self) -> &mut Vec<u8> {
        &mut self.output
    }

    /// Whether the handshake is done and the connection is open.
    pub(crate) fn is_open(&self) -> bool {
        matches!(self.state, State::Open { .. })
    }

    /// The requests in flight.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }

    fn who(&self) -> Who<'_> {
        match &self.state {
            State::Open { key, .. } => Who {
                peer: self.peer,
                key_id: Some(key.id()),
                key: Some(key),
            },
            _ => Who {
                peer: self.peer,
                key_id: None,
                key: None,
            },
        }
    }

    /// Reports a refusal and ends the connection with its offence.
    fn refuse(&mut self, refusal: &LinkRefusal, offence: Offence) -> Next {
        self.host.report(refusal);
        self.state = State::Done;
        Next::Kill(offence)
    }

    fn channel_error(&mut self, err: &ChannelError, proved: bool) -> Next {
        match LinkRefusal::channel(self.who(), err, proved) {
            Some((refusal, offence)) => self.refuse(&refusal, offence),
            None => {
                self.state = State::Done;
                Next::Close
            }
        }
    }

    /// Takes bytes read from the peer.
    pub(crate) fn input(&mut self, data: &[u8]) -> Next {
        self.input.extend_from_slice(data);
        let next = self.read();
        // Keep the unread tail at the front.
        self.input.drain(..self.at);
        self.at = 0;
        next
    }

    fn read(&mut self) -> Next {
        loop {
            let unread = &self.input[self.at..];
            match &mut self.state {
                State::Done => return Next::Close,
                State::Hello => {
                    let body = match wire::split(unread, HELLO_LEN) {
                        Ok(Some((body, _))) => body,
                        Ok(None) => return Next::Go,
                        Err(e) => {
                            return self
                                .channel_error(&ChannelError::Malformed(e.describe()), false);
                        }
                    };
                    let keys = self.host.keys();
                    let accepted = channel::accept(body, |id| keys.get(&id).map(|k| k.secret()));
                    self.at += 4 + body.len();
                    let accepted = match accepted {
                        Ok(a) => a,
                        Err(e) => return self.channel_error(&e, false),
                    };
                    let Some(key) = keys.get(&accepted.key_id).cloned() else {
                        return self
                            .channel_error(&ChannelError::UnknownKey(accepted.key_id), false);
                    };
                    if wire::frame(&accepted.reply, &mut self.output).is_err() {
                        self.state = State::Done;
                        return Next::Close;
                    }
                    self.state = State::Open {
                        channel: Box::new(accepted.channel),
                        key,
                        proved: false,
                    };
                    let (epoch, heartbeat_ms, policy) = self.host.welcome();
                    let welcome = Msg::Welcome {
                        epoch,
                        heartbeat_ms,
                        policy,
                    };
                    if let Some(next) = self.send(&welcome) {
                        return next;
                    }
                }
                State::Open {
                    channel, proved, ..
                } => {
                    let (header, body) = match wire::split(unread, self.max_frame) {
                        Ok(Some((body, _))) => {
                            let mut h = [0u8; 4];
                            h.copy_from_slice(&unread[..4]);
                            (h, body)
                        }
                        Ok(None) => return Next::Go,
                        Err(_) => {
                            let len =
                                u32::from_be_bytes([unread[0], unread[1], unread[2], unread[3]])
                                    as usize;
                            let was = *proved;
                            return self.channel_error(&ChannelError::Oversize(len), was);
                        }
                    };
                    let opened = channel.opener.open_into(header, body, &mut self.opened);
                    self.at += 4 + body.len();
                    if let Err(e) = opened {
                        let was = *proved;
                        return self.channel_error(&e, was);
                    }
                    *proved = true;
                    let message = std::mem::take(&mut *self.opened);
                    let next = self.message(&message);
                    *self.opened = message;
                    if let Some(next) = next {
                        return next;
                    }
                }
            }
        }
    }

    /// Acts on one opened message; `Some` ends the read.
    fn message(&mut self, bytes: &[u8]) -> Option<Next> {
        let msg = match Msg::decode(bytes) {
            Ok(m) => m,
            Err(e) => {
                let (refusal, offence) = LinkRefusal::undecodable(self.who(), &e.describe());
                return Some(self.refuse(&refusal, offence));
            }
        };
        let State::Open { key, .. } = &self.state else {
            return Some(Next::Close);
        };
        let key = Arc::clone(key);
        if let Err(denied) = allows(&key, &msg, self.host.remote_define()) {
            let (refusal, offence) = LinkRefusal::denied(self.who(), &denied);
            let req = match &msg {
                Msg::Watch { req } | Msg::Unwatch { req } => Some(*req),
                other => Job::of(other).map(|job| job.req()),
            };
            return match req {
                // A request the key may not make is answered and reported;
                // the connection stays, since its other requests are fine.
                Some(req) => {
                    self.host.report(&refusal);
                    let mut reply = Vec::new();
                    error_reply(
                        req,
                        &WireError::new(code::NOT_ALLOWED, refusal.reason.clone()),
                        &mut reply,
                    );
                    self.send_encoded(&reply)
                }
                None => Some(self.refuse(&refusal, offence)),
            };
        }
        match msg {
            Msg::Ping { nonce } => self.send(&Msg::Pong { nonce }),
            Msg::Bye { .. } => {
                self.state = State::Done;
                Some(Next::Close)
            }
            Msg::Watch { req } => self.watch(req),
            Msg::Unwatch { req } => self.unwatch(req),
            Msg::Serve {
                capacity,
                handlers,
                instance,
            } => {
                self.serve(&key, capacity, &handlers, instance);
                None
            }
            Msg::Heartbeat { task, progress } => {
                let from = self.serving.as_ref().map_or(0, |(id, _)| *id);
                self.host.heartbeat(from, &task, progress, &key, self.peer);
                None
            }
            // A connection that does not serve was sent no probe.
            Msg::ProbeReply { nonce, tokens } => {
                if let Some((id, _)) = &self.serving {
                    self.host.probed(*id, nonce, &tokens);
                }
                None
            }
            other => match Job::of(&other) {
                Some(mut job) => {
                    if let Job::Task { from, .. } = &mut job {
                        *from = self.serving.as_ref().map_or(0, |(id, _)| *id);
                    }
                    if self.in_flight >= MAX_REQUESTS {
                        let mut reply = Vec::new();
                        error_reply(
                            job.req(),
                            &WireError::new(
                                code::TOO_MANY_REQUESTS,
                                "the connection has as many requests in flight as it may",
                            ),
                            &mut reply,
                        );
                        return self.send_encoded(&reply);
                    }
                    self.in_flight += 1;
                    // A task request counts from here, waiting for a job
                    // thread included: the engine's time (D-087).
                    let arrived = match &job {
                        Job::Task { task, .. } => self
                            .arrivals
                            .clone()
                            .map(|a| Arrived::new(a, (task.token.get(), task.secret))),
                        _ => None,
                    };
                    let host = Arc::clone(&self.host);
                    let replies = Arc::clone(&self.replies);
                    let peer = self.peer;
                    self.pool.spawn(Box::new(move || {
                        let mut reply = Vec::new();
                        host.run(job, &key, peer, &mut reply);
                        drop(arrived);
                        replies.push(reply);
                    }));
                    None
                }
                // Probes come with the rest of item 5.
                None => {
                    let bye = Msg::Bye {
                        reason: "this engine does not take that message yet",
                    };
                    let _ = self.send(&bye);
                    self.state = State::Done;
                    Some(Next::Close)
                }
            },
        }
    }

    /// Starts (or restates) what the connection serves. A second `Serve`
    /// replaces the first.
    fn serve(&mut self, key: &PeerKey, capacity: u32, handlers: &[&str], instance: Option<&str>) {
        // The old serving ends first, so its handlers are not counted twice.
        self.serving = None;
        let sink: Arc<dyn TaskSink> = Arc::new(LinkTasks(Arc::clone(&self.replies)));
        self.serving = self.host.serve(key, capacity, handlers, instance, sink);
        // One list for the line: requests still queued from the old serving
        // are on it, and go on counting for the new one.
        let keep = self.arrivals.take();
        self.arrivals = self
            .serving
            .as_ref()
            .and_then(|(id, _)| self.host.arrivals(*id, keep));
    }

    /// Starts the connection's watch: answered `Done`, then its events.
    fn watch(&mut self, req: u64) -> Option<Next> {
        if self.watch.is_some() {
            let mut reply = Vec::new();
            let e = WireError::new(code::TOO_MANY_REQUESTS, "a connection holds one watch");
            error_reply(req, &e, &mut reply);
            return self.send_encoded(&reply);
        }
        let replies = Arc::clone(&self.replies);
        let sink = Box::new(move |event: &crate::MonitorEvent| {
            let mut bytes = Vec::new();
            let Ok(body) = view::encode_event(event) else {
                return;
            };
            let msg = Msg::Event { req, body: &body };
            if msg.encode(&mut bytes).is_ok() {
                replies.event(bytes);
            }
        });
        let guard = self.host.watch(sink);
        self.watch = Some((req, guard));
        self.send(&Msg::Done { req })
    }

    /// Stops the watch `req`: its events already queued are sent, then
    /// `Done`, after which no event for it follows.
    fn unwatch(&mut self, req: u64) -> Option<Next> {
        match self.watch.take() {
            Some((on, guard)) if on == req => {
                // Dropped first: once it returns no event is queued.
                drop(guard);
                if let Some(next) = self.flush(Some(req)) {
                    return Some(next);
                }
            }
            other => self.watch = other,
        }
        self.send(&Msg::Done { req })
    }

    fn send(&mut self, msg: &Msg<'_>) -> Option<Next> {
        let mut bytes = Vec::new();
        if msg.encode(&mut bytes).is_err() {
            self.state = State::Done;
            return Some(Next::Close);
        }
        self.send_encoded(&bytes)
    }

    /// Seals an encoded message into the output; `Some` when the
    /// connection must end (its keys are used up).
    fn send_encoded(&mut self, bytes: &[u8]) -> Option<Next> {
        let State::Open { channel, .. } = &mut self.state else {
            return Some(Next::Close);
        };
        match channel.sealer.seal(bytes, &mut self.output) {
            Ok(()) => None,
            Err(_) => {
                // A new connection makes new keys.
                self.state = State::Done;
                Some(Next::Close)
            }
        }
    }

    /// Seals the replies the pool finished and the watch's events. Called
    /// on a wake.
    pub(crate) fn wake(&mut self) -> Next {
        if self.replies.ended() && !matches!(self.state, State::Done) {
            self.serving = None;
            let bye = Msg::Bye {
                reason: "no answer to a probe: the worker was judged dead",
            };
            let _ = self.send(&bye);
            self.state = State::Done;
            return Next::Close;
        }
        let req = self.watch.as_ref().map(|(req, _)| *req);
        let next = self.flush(req).unwrap_or(Next::Go);
        if matches!(self.state, State::Done) && next == Next::Go {
            return Next::Close;
        }
        next
    }

    /// Seals what is queued: replies, then events, then a `Dropped` event
    /// (for the watch `req`) when the queue was full; `Some` when the
    /// connection must end.
    fn flush(&mut self, req: Option<u64>) -> Option<Next> {
        let mut taken = std::mem::take(&mut self.taken);
        self.replies.take(&mut taken);
        let mut next = None;
        for reply in taken.drain(..) {
            self.in_flight = self.in_flight.saturating_sub(1);
            if next.is_none() {
                next = self.send_encoded(&reply);
            }
        }
        self.replies.take_tasks(&mut taken);
        for task in taken.drain(..) {
            if next.is_none() {
                next = self.send_encoded(&task);
            }
        }
        let dropped = self.replies.take_events(&mut taken);
        for event in taken.drain(..) {
            if next.is_none() {
                next = self.send_encoded(&event);
            }
        }
        self.taken = taken;
        if let (Some(req), true, None) = (req, dropped > 0, next) {
            let body = view::encode_event(&crate::MonitorEvent::Dropped { events: dropped });
            if let Ok(body) = body {
                next = self.send(&Msg::Event { req, body: &body });
            }
        }
        next
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use crate::locks::Mutex;
    use std::{collections::HashMap, sync::Arc};

    use super::*;
    use crate::{
        id::EventId,
        pipeline::Policy,
        remote::{
            channel::{Channel, Dialing},
            keys::Rights,
            wire::TaskRef,
        },
    };

    type R = Result<(), Box<dyn std::error::Error>>;

    const SECRET: [u8; 32] = [7; 32];

    type Sink = Box<dyn FnMut(&crate::MonitorEvent) + Send>;

    /// A host that answers every emit and records refusals; its watch
    /// hands events to whatever sink is on.
    struct TestHost {
        keys: HashMap<u32, Arc<PeerKey>>,
        seen: Mutex<Vec<LinkRefusal>>,
        sink: Arc<Mutex<Option<Sink>>>,
        /// The serving connection's task sink, and the heartbeats it sent.
        tasks: Mutex<Option<Arc<dyn TaskSink>>>,
        beats: Mutex<Vec<(u64, u64)>>,
        /// The probe answers it got: connection, nonce, tokens.
        probes: Mutex<Vec<(u64, u64, Vec<u64>)>>,
        /// Each serving's list of requests not answered, by serving id; the
        /// next id, from 7.
        lists: Mutex<HashMap<u64, Arc<Arrivals>>>,
        next: std::sync::atomic::AtomicU64,
    }

    impl TestHost {
        /// Sends an event to the watch, as the engine's watch thread does.
        fn publish(&self, event: &crate::MonitorEvent) {
            if let Some(sink) = self
                .sink
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_mut()
            {
                sink(event);
            }
        }
    }

    /// Stops the test host's watch when dropped.
    struct Unsink(Arc<Mutex<Option<Sink>>>);

    impl Drop for Unsink {
        fn drop(&mut self) {
            *self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
    }

    impl Host for TestHost {
        fn welcome(&self) -> (u32, u32, Policy) {
            (1, 1000, Policy::new())
        }
        fn keys(&self) -> &HashMap<u32, Arc<PeerKey>> {
            &self.keys
        }
        fn remote_define(&self) -> bool {
            true
        }
        fn report(&self, refusal: &LinkRefusal) {
            self.seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(refusal.clone());
        }
        fn run(&self, job: Job, _key: &PeerKey, _peer: Option<SocketAddr>, out: &mut Vec<u8>) {
            let _ = Msg::Emitted {
                req: job.req(),
                event: EventId::from_bytes([1; 16]),
                runs: Vec::new(),
                duplicate: false,
            }
            .encode(out);
        }
        fn watch(&self, sink: Sink) -> Box<dyn Send> {
            *self
                .sink
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(sink);
            Box::new(Unsink(Arc::clone(&self.sink)))
        }
        fn serve(
            &self,
            _key: &PeerKey,
            _capacity: u32,
            _handlers: &[&str],
            _instance: Option<&str>,
            sink: Arc<dyn TaskSink>,
        ) -> Option<(u64, Box<dyn Send>)> {
            *self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(sink);
            let id = self.next.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.lists
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(id, Arc::default());
            Some((id, Box::new(())))
        }
        fn heartbeat(
            &self,
            from: u64,
            task: &TaskRef,
            _progress: Option<u64>,
            _key: &PeerKey,
            _peer: Option<SocketAddr>,
        ) {
            self.beats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((from, task.token.get()));
        }
        fn probed(&self, from: u64, nonce: u64, tokens: &[crate::Token]) {
            self.probes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((from, nonce, tokens.iter().map(|t| t.get()).collect()));
        }
        fn arrivals(&self, from: u64, keep: Option<Arc<Arrivals>>) -> Option<Arc<Arrivals>> {
            let mut lists = self
                .lists
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let list = lists.get_mut(&from)?;
            if let Some(k) = keep {
                *list = k;
            }
            Some(Arc::clone(list))
        }
    }

    /// Runs jobs at once, or holds them.
    struct Jobs {
        hold: bool,
        held: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    }

    impl Spawn for Jobs {
        fn spawn(&self, job: Box<dyn FnOnce() + Send>) {
            if self.hold {
                self.held
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(job);
            } else {
                job();
            }
        }
    }

    fn new_line(rights: Rights, hold: bool) -> (Line, Arc<TestHost>) {
        let key = Arc::new(PeerKey::new("web", 1, &SECRET).rights(rights));
        let host = Arc::new(TestHost {
            keys: HashMap::from([(1, key)]),
            seen: Mutex::new(Vec::new()),
            sink: Arc::new(Mutex::new(None)),
            tasks: Mutex::new(None),
            beats: Mutex::new(Vec::new()),
            probes: Mutex::new(Vec::new()),
            lists: Mutex::new(HashMap::new()),
            next: std::sync::atomic::AtomicU64::new(7),
        });
        let replies = Arc::new(Replies::new(Box::new(|| true)));
        let jobs = Arc::new(Jobs {
            hold,
            held: Mutex::new(Vec::new()),
        });
        let peer = Some(SocketAddr::from(([10, 0, 0, 1], 5000)));
        (Line::new(host.clone(), jobs, replies, peer), host)
    }

    fn paths(host: &TestHost) -> Vec<&'static str> {
        host.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|r| r.path)
            .collect()
    }

    /// The client's half of a handshake with `line`: the channel, after
    /// the welcome was read.
    fn handshake(
        line: &mut Line,
        secret: &[u8; 32],
    ) -> Result<Channel, Box<dyn std::error::Error>> {
        let (dialing, hello) = Dialing::start(1)?;
        let mut f = Vec::new();
        wire::frame(&hello, &mut f).map_err(|e| e.reason)?;
        assert_eq!(line.input(&f), Next::Go);
        let out = std::mem::take(line.output());
        let (reply, rest) = wire::split(&out, 64)
            .map_err(|e| e.describe())?
            .ok_or("no hello reply")?;
        let mut channel = dialing.finish(reply, secret)?;
        let (body, _) = wire::split(rest, MAX_FRAME)
            .map_err(|e| e.describe())?
            .ok_or("no welcome")?;
        let mut h = [0u8; 4];
        h.copy_from_slice(&rest[..4]);
        let opened = channel.opener.open(h, body)?;
        assert!(matches!(
            Msg::decode(&opened),
            Ok(Msg::Welcome { epoch: 1, .. })
        ));
        Ok(channel)
    }

    fn sealed(channel: &mut Channel, msg: &Msg<'_>) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut m = Vec::new();
        msg.encode(&mut m).map_err(|e| e.reason)?;
        let mut out = Vec::new();
        channel.sealer.seal(&m, &mut out)?;
        Ok(out)
    }

    /// Opens every frame in the line's output.
    fn replies(
        line: &mut Line,
        channel: &mut Channel,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let out = std::mem::take(line.output());
        let mut rest = &out[..];
        let mut got = Vec::new();
        while let Some((body, next)) = wire::split(rest, MAX_FRAME).map_err(|e| e.describe())? {
            let mut h = [0u8; 4];
            h.copy_from_slice(&rest[..4]);
            let opened = channel.opener.open(h, body)?;
            got.push(format!(
                "{:?}",
                Msg::decode(&opened).map_err(|e| e.describe())?
            ));
            rest = next;
        }
        Ok(got)
    }

    fn ping(n: u64) -> Msg<'static> {
        Msg::Ping { nonce: n }
    }

    /// A worker that registers another handler serves again on the same
    /// link: a request still waiting for a job thread goes on counting for
    /// the new serving, so its lease stays held (D-087).
    #[test]
    fn test_a_request_queued_when_the_link_serves_again_still_counts() -> R {
        let (mut line, host) = new_line(Rights::ALL, true);
        let mut ch = handshake(&mut line, &SECRET)?;
        let serve = |handlers: Vec<&'static str>| Msg::Serve {
            capacity: 2,
            handlers,
            instance: None,
        };
        assert_eq!(line.input(&sealed(&mut ch, &serve(vec!["h"]))?), Next::Go);
        let task = TaskRef {
            run: crate::RunId::from_bytes([1; 16]),
            step: 0,
            token: crate::Token::from_u64(5),
            secret: 55,
        };
        let checkpoint = Msg::Checkpoint {
            req: 3,
            task,
            state: b"s",
        };
        assert_eq!(line.input(&sealed(&mut ch, &checkpoint)?), Next::Go);
        assert_eq!(line.in_flight(), 1, "the request waits for a job thread");
        assert_eq!(
            line.input(&sealed(&mut ch, &serve(vec!["h", "g"]))?),
            Next::Go
        );
        let lists = host
            .lists
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let new = lists.get(&8).ok_or("no second serving")?;
        let mut asked = std::collections::HashSet::new();
        new.add_to(&mut asked);
        assert!(asked.contains(&(5, 55)), "{asked:?}");
        Ok(())
    }

    #[test]
    fn test_a_ping_is_answered_and_an_emit_runs_and_replies() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(line.input(&sealed(&mut ch, &ping(5))?), Next::Go);
        assert_eq!(replies(&mut line, &mut ch)?, ["Pong { nonce: 5 }"]);
        let emit = Msg::Emit {
            req: 9,
            topic: "t",
            key: Some(b"k"),
            headers: Vec::new(),
            payload: b"",
            strict: false,
        };
        assert_eq!(line.input(&sealed(&mut ch, &emit)?), Next::Go);
        assert_eq!(line.in_flight(), 1);
        assert_eq!(line.wake(), Next::Go);
        assert_eq!(line.in_flight(), 0);
        let got = replies(&mut line, &mut ch)?;
        assert!(got[0].starts_with("Emitted { req: 9"), "{got:?}");
        assert!(paths(&host).is_empty());
        // Bytes may come in any pieces.
        let f = sealed(&mut ch, &ping(6))?;
        for b in &f {
            assert_eq!(line.input(std::slice::from_ref(b)), Next::Go);
        }
        assert_eq!(replies(&mut line, &mut ch)?, ["Pong { nonce: 6 }"]);
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Bye { reason: "" })?),
            Next::Close
        );
        Ok(())
    }

    fn worker(n: u32) -> crate::MonitorEvent {
        crate::MonitorEvent::WorkerStarted { worker: n }
    }

    /// The events in a line's replies, decoded; other replies as text.
    fn events(
        line: &mut Line,
        ch: &mut Channel,
    ) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let out = std::mem::take(line.output());
        let mut rest = &out[..];
        let mut got = Vec::new();
        while let Some((body, next)) = wire::split(rest, MAX_FRAME).map_err(|e| e.describe())? {
            let mut h = [0u8; 4];
            h.copy_from_slice(&rest[..4]);
            let opened = ch.opener.open(h, body)?;
            got.push(match Msg::decode(&opened).map_err(|e| e.describe())? {
                Msg::Event { req, body } => {
                    let e = view::decode_event(body).map_err(|e| e.describe())?;
                    format!("{req}: {e:?}")
                }
                other => format!("{other:?}"),
            });
            rest = next;
        }
        Ok(got)
    }

    #[test]
    fn test_a_watch_streams_events_until_unwatched() -> R {
        let (mut line, host) = new_line(Rights::MONITOR, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Watch { req: 3 })?),
            Next::Go
        );
        assert_eq!(events(&mut line, &mut ch)?, ["Done { req: 3 }"]);
        host.publish(&worker(1));
        host.publish(&worker(2));
        assert_eq!(line.wake(), Next::Go);
        assert_eq!(
            events(&mut line, &mut ch)?,
            [
                "3: WorkerStarted { worker: 1 }",
                "3: WorkerStarted { worker: 2 }"
            ]
        );
        // One watch to a connection.
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Watch { req: 4 })?),
            Next::Go
        );
        let got = events(&mut line, &mut ch)?;
        assert!(got[0].starts_with("Error { req: 4, code: 12,"), "{got:?}");
        // Unwatching sends what is queued, then Done, then nothing more.
        host.publish(&worker(3));
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Unwatch { req: 3 })?),
            Next::Go
        );
        assert_eq!(
            events(&mut line, &mut ch)?,
            ["3: WorkerStarted { worker: 3 }", "Done { req: 3 }"]
        );
        host.publish(&worker(4));
        assert_eq!(line.wake(), Next::Go);
        assert!(events(&mut line, &mut ch)?.is_empty());
        // A watch can start again; one already stopped is just Done.
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Unwatch { req: 3 })?),
            Next::Go
        );
        assert_eq!(events(&mut line, &mut ch)?, ["Done { req: 3 }"]);
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Watch { req: 5 })?),
            Next::Go
        );
        assert_eq!(events(&mut line, &mut ch)?, ["Done { req: 5 }"]);
        Ok(())
    }

    #[test]
    fn test_a_slow_watcher_loses_events_counted_not_the_engine_time() -> R {
        let (mut line, host) = new_line(Rights::MONITOR, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Watch { req: 1 })?),
            Next::Go
        );
        let _ = events(&mut line, &mut ch)?;
        let over = 25u32;
        let total = u32::try_from(EVENT_QUEUE)? + over;
        for n in 0..total {
            host.publish(&worker(n));
        }
        assert_eq!(line.wake(), Next::Go);
        let got = events(&mut line, &mut ch)?;
        assert_eq!(got.len(), EVENT_QUEUE + 1);
        assert_eq!(got[0], "1: WorkerStarted { worker: 0 }");
        assert_eq!(got[EVENT_QUEUE], format!("1: Dropped {{ events: {over} }}"));
        // The count starts again.
        host.publish(&worker(1));
        assert_eq!(line.wake(), Next::Go);
        assert_eq!(
            events(&mut line, &mut ch)?,
            ["1: WorkerStarted { worker: 1 }"]
        );
        Ok(())
    }

    #[test]
    fn test_a_watch_needs_the_monitor_right() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(
            line.input(&sealed(&mut ch, &Msg::Watch { req: 2 })?),
            Next::Go
        );
        let got = events(&mut line, &mut ch)?;
        assert!(got[0].starts_with("Error { req: 2, code: 11,"), "{got:?}");
        assert_eq!(paths(&host), ["remote.rights.exceeded"]);
        // Nothing is watched.
        host.publish(&worker(1));
        assert_eq!(line.wake(), Next::Go);
        assert!(events(&mut line, &mut ch)?.is_empty());
        Ok(())
    }

    #[test]
    fn test_a_replayed_frame_is_refused_and_reported() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        let f = sealed(&mut ch, &ping(1))?;
        assert_eq!(line.input(&f), Next::Go);
        assert_eq!(line.input(&f), Next::Kill(Offence::Malformed));
        assert_eq!(paths(&host), ["remote.frame.refused"]);
        // Nothing more is read from a refused link.
        assert_eq!(line.input(&f), Next::Close);
        Ok(())
    }

    #[test]
    fn test_reordered_frames_are_refused_and_reported() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(line.input(&sealed(&mut ch, &ping(1))?), Next::Go);
        let first = sealed(&mut ch, &ping(2))?;
        let second = sealed(&mut ch, &ping(3))?;
        drop(first);
        assert_eq!(line.input(&second), Next::Kill(Offence::Malformed));
        assert_eq!(paths(&host), ["remote.frame.refused"]);
        Ok(())
    }

    #[test]
    fn test_a_frame_spliced_from_another_link_is_refused_and_reported() -> R {
        let (mut a, _) = new_line(Rights::EMIT, false);
        let (mut b, host) = new_line(Rights::EMIT, false);
        let mut ca = handshake(&mut a, &SECRET)?;
        let mut cb = handshake(&mut b, &SECRET)?;
        assert_eq!(b.input(&sealed(&mut cb, &ping(1))?), Next::Go);
        // Same key, same counter, other link: other keys.
        let _ = sealed(&mut ca, &ping(1))?;
        let from_a = sealed(&mut ca, &ping(2))?;
        assert_eq!(b.input(&from_a), Next::Kill(Offence::Malformed));
        assert_eq!(paths(&host), ["remote.frame.refused"]);
        Ok(())
    }

    #[test]
    fn test_a_flipped_bit_is_refused_and_reported() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        let mut f = sealed(&mut ch, &ping(1))?;
        let last = f.len() - 1;
        f[last] ^= 1;
        // The peer had not proved its key yet: a failed handshake.
        assert_eq!(line.input(&f), Next::Kill(Offence::Handshake));
        assert_eq!(paths(&host), ["remote.handshake.failed"]);
        Ok(())
    }

    #[test]
    fn test_an_oversize_frame_is_refused_from_its_header_and_reported() -> R {
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        assert_eq!(line.input(&sealed(&mut ch, &ping(1))?), Next::Go);
        let header = u32::try_from(MAX_FRAME + 1)?.to_be_bytes();
        assert_eq!(line.input(&header), Next::Kill(Offence::Malformed));
        assert_eq!(paths(&host), ["remote.frame.oversize"]);
        Ok(())
    }

    #[test]
    fn test_a_bad_hello_is_refused_and_reported() -> R {
        // Over a hello's size, from the header alone.
        let (mut line, host) = new_line(Rights::EMIT, false);
        assert_eq!(line.input(&[0, 0, 1, 0]), Next::Kill(Offence::Handshake));
        assert_eq!(paths(&host), ["remote.hello.malformed"]);
        // Its size, but not a hello.
        let (mut line, host) = new_line(Rights::EMIT, false);
        let mut f = Vec::new();
        wire::frame(&[0u8; HELLO_LEN], &mut f).map_err(|e| e.reason)?;
        assert_eq!(line.input(&f), Next::Kill(Offence::Handshake));
        assert_eq!(paths(&host), ["remote.hello.malformed"]);
        Ok(())
    }

    #[test]
    fn test_a_message_only_the_engine_sends_is_refused_and_reported() -> R {
        let (mut line, host) = new_line(Rights::ALL, false);
        let mut ch = handshake(&mut line, &SECRET)?;
        let welcome = Msg::Welcome {
            epoch: 1,
            heartbeat_ms: 1,
            policy: Policy::new(),
        };
        assert_eq!(
            line.input(&sealed(&mut ch, &welcome)?),
            Next::Kill(Offence::Rights)
        );
        assert_eq!(paths(&host), ["remote.message.refused"]);
        Ok(())
    }

    #[test]
    fn test_requests_past_the_in_flight_limit_are_answered_at_once() -> R {
        let (mut line, host) = new_line(Rights::EMIT, true);
        let mut ch = handshake(&mut line, &SECRET)?;
        for req in 0..=u64::try_from(MAX_REQUESTS)? {
            let emit = Msg::Emit {
                req,
                topic: "t",
                key: None,
                headers: Vec::new(),
                payload: b"",
                strict: false,
            };
            assert_eq!(line.input(&sealed(&mut ch, &emit)?), Next::Go);
        }
        assert_eq!(line.in_flight(), MAX_REQUESTS);
        let got = replies(&mut line, &mut ch)?;
        assert_eq!(got.len(), 1);
        assert!(got[0].contains("code: 12"), "{got:?}");
        assert!(paths(&host).is_empty());
        Ok(())
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release
    //! --features remote --lib loom`.

    use loom::{sync::Arc, sync::atomic::AtomicUsize, thread};

    use super::*;

    /// Two pool threads push while the connection takes on each wake:
    /// every reply is taken, and every take follows a wake.
    #[test]
    fn loom_every_reply_is_taken_after_a_wake() {
        loom::model(|| {
            let wakes = Arc::new(AtomicUsize::new(0));
            let w = Arc::clone(&wakes);
            let replies = Arc::new(Replies::new(Box::new(move || {
                w.fetch_add(1, Ordering::AcqRel);
                true
            })));
            let pushers: Vec<_> = (0..2u8)
                .map(|i| {
                    let r = Arc::clone(&replies);
                    thread::spawn(move || r.push(vec![i]))
                })
                .collect();
            let mut got = Vec::new();
            // The connection handles one wake while the pushes run.
            if wakes.load(Ordering::Acquire) > 0 {
                replies.take(&mut got);
            }
            for p in pushers {
                let _ = p.join();
            }
            // Then the wakes that are due: a pending wake means a take.
            if replies.woken.load(Ordering::Acquire) {
                replies.take(&mut got);
            }
            got.sort();
            assert_eq!(got, vec![vec![0], vec![1]]);
        });
    }

    /// A reply and an event pushed while the connection takes: both are
    /// taken, since they share the wake.
    #[test]
    fn loom_an_event_and_a_reply_share_the_wake() {
        loom::model(|| {
            let wakes = Arc::new(AtomicUsize::new(0));
            let w = Arc::clone(&wakes);
            let replies = Arc::new(Replies::new(Box::new(move || {
                w.fetch_add(1, Ordering::AcqRel);
                true
            })));
            let r = Arc::clone(&replies);
            let reply = thread::spawn(move || r.push(vec![0]));
            let r = Arc::clone(&replies);
            let event = thread::spawn(move || r.event(vec![1]));
            let mut got = Vec::new();
            if wakes.load(Ordering::Acquire) > 0 {
                replies.take(&mut got);
                let _ = replies.take_events(&mut got);
            }
            let _ = reply.join();
            let _ = event.join();
            if replies.woken.load(Ordering::Acquire) {
                replies.take(&mut got);
                let _ = replies.take_events(&mut got);
            }
            got.sort();
            assert_eq!(got, vec![vec![0], vec![1]]);
        });
    }

    /// A task and a reply pushed while the connection takes: both are
    /// sent, since tasks share the wake (D-072).
    #[test]
    fn loom_a_task_and_a_reply_share_the_wake() {
        loom::model(|| {
            let wakes = Arc::new(AtomicUsize::new(0));
            let w = Arc::clone(&wakes);
            let replies = Arc::new(Replies::new(Box::new(move || {
                w.fetch_add(1, Ordering::AcqRel);
                true
            })));
            let r = Arc::clone(&replies);
            let reply = thread::spawn(move || r.push(vec![0]));
            let r = Arc::clone(&replies);
            let task = thread::spawn(move || assert!(r.task(vec![1])));
            let mut got = Vec::new();
            if wakes.load(Ordering::Acquire) > 0 {
                replies.take(&mut got);
                replies.take_tasks(&mut got);
            }
            let _ = reply.join();
            let _ = task.join();
            if replies.woken.load(Ordering::Acquire) {
                replies.take(&mut got);
                replies.take_tasks(&mut got);
            }
            got.sort();
            assert_eq!(got, vec![vec![0], vec![1]]);
        });
    }

    /// A task pushed while the connection ends is refused, sent by the
    /// last take, or left queued on the closed connection, where its lease
    /// lapses (the engine then judges it lost); a push that starts after
    /// the close is always refused.
    #[test]
    fn loom_a_task_pushed_as_the_connection_ends_is_never_lost_silently() {
        loom::model(|| {
            let replies = Arc::new(Replies::new(Box::new(|| true)));
            let r = Arc::clone(&replies);
            let task = thread::spawn(move || r.task(vec![1]));
            replies.close();
            let mut got = Vec::new();
            replies.take(&mut got);
            replies.take_tasks(&mut got);
            let accepted = task.join().unwrap_or(false);
            let mut left = Vec::new();
            replies.take_tasks(&mut left);
            if accepted {
                assert_eq!(got.len() + left.len(), 1);
            } else {
                assert!(got.is_empty() && left.is_empty());
            }
            assert!(!replies.task(vec![2]));
        });
    }
}
