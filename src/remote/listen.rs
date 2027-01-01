//! The listening engine (D-069): a net-io server whose sessions drive a
//! [`Line`] each, a pool that runs the requests (which wait for their
//! records to be durable), and the host that answers them from the engine.
//!
//! The host holds the engine weakly, so a listener never keeps an engine
//! alive; the engine stops the listener first when it shuts down.

use crate::locks::{Condvar, Mutex};
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{Arc, PoisonError, Weak},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use net_io::{
    ConnectionInfo, Input, LimitsBuilder, Server, ServerBuilder, Session, SessionContext, Step,
};

use super::{
    door::{Door, DoorConfig, LinkRefusal, Report, Who},
    errors::{self, WireError},
    host::{Host, Job, OwnedQuery, code, error_reply},
    keys::PeerKey,
    line::{Line, Next, Replies, Spawn},
    view,
    wire::Msg,
    wire::{Operation, TaskRef},
};
use crate::{
    CancelError, DeadLetterError, RunId,
    engine::{Inner, Monitor, MonitorEvent, TaskAnswer, lease::Arrivals, serving::TaskSink},
    pipeline::{Policy, Spec},
    steps::security::{SecuritySignal, SecuritySink},
};

/// The security signal id of a define over a link.
pub(crate) const SIGNAL_REMOTE_DEFINE: u32 = 11;

/// How long a new connection has, by default, to finish its hello.
pub(crate) const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// The default heartbeat interval of links.
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(1);

/// The default number of pool threads that run link requests.
pub(crate) const JOBS: usize = 32;

/// A listening engine's settings, from the builder.
#[derive(Debug, Clone)]
pub(crate) struct Config {
    pub(crate) addr: String,
    pub(crate) keys: Vec<Arc<PeerKey>>,
    pub(crate) define: bool,
    pub(crate) heartbeat: Duration,
    pub(crate) door: DoorConfig,
    pub(crate) jobs: usize,
    /// How long a new connection has to finish its hello.
    pub(crate) hello_timeout: Duration,
    /// How long a request's copies are recognised (an operation's outcome
    /// kept for them).
    pub(crate) resend: Duration,
}

impl Config {
    /// Checks the keys: at least one, each valid, no id twice.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.keys.is_empty() {
            return Err("listen needs at least one peer key".to_owned());
        }
        let mut ids = Vec::new();
        for k in &self.keys {
            k.check()?;
            if ids.contains(&k.id()) {
                return Err(format!("two peer keys have the id {}", k.id()));
            }
            ids.push(k.id());
        }
        if self.heartbeat.is_zero() {
            return Err("the link heartbeat interval is zero".to_owned());
        }
        Ok(())
    }
}

// ------------------------------------------------------------------- pool

type Work = Box<dyn FnOnce() + Send>;

struct PoolState {
    jobs: VecDeque<Work>,
    stopped: bool,
}

/// Threads that run link requests.
pub(crate) struct Pool {
    state: Mutex<PoolState>,
    ready: Condvar,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Pool {
    pub(crate) fn start(n: usize) -> Result<Arc<Self>, std::io::Error> {
        let pool = Arc::new(Self {
            state: Mutex::new(PoolState {
                jobs: VecDeque::new(),
                stopped: false,
            }),
            ready: Condvar::new(),
            threads: Mutex::new(Vec::new()),
        });
        for i in 0..n.max(1) {
            let p = Arc::clone(&pool);
            let t = std::thread::Builder::new()
                .name(format!("events-io-link-{i}"))
                .spawn(move || p.run())?;
            pool.threads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(t);
        }
        Ok(pool)
    }

    fn run(&self) {
        loop {
            let job = {
                let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                loop {
                    if let Some(j) = st.jobs.pop_front() {
                        break j;
                    }
                    if st.stopped {
                        return;
                    }
                    st = self.ready.wait(st).unwrap_or_else(PoisonError::into_inner);
                }
            };
            job();
        }
    }

    /// Runs what is queued, then stops the threads.
    pub(crate) fn stop(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stopped = true;
        self.ready.notify_all();
        let threads =
            std::mem::take(&mut *self.threads.lock().unwrap_or_else(PoisonError::into_inner));
        let me = std::thread::current().id();
        for t in threads {
            if t.thread().id() != me {
                let _ = t.join();
            }
        }
    }
}

impl Spawn for Pool {
    fn spawn(&self, job: Box<dyn FnOnce() + Send>) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if st.stopped {
            // The engine is stopping: the connection closes without the
            // reply, and the client resends to the next engine.
            return;
        }
        st.jobs.push_back(job);
        drop(st);
        self.ready.notify_one();
    }
}

// ------------------------------------------------------------------- host

/// The engine as a link's host.
pub(crate) struct Hosted {
    inner: Weak<Inner>,
    keys: HashMap<u32, Arc<PeerKey>>,
    define: bool,
    heartbeat_ms: u32,
    sink: Arc<dyn SecuritySink>,
    ops: Ops,
}

impl Hosted {
    pub(crate) fn new(inner: Weak<Inner>, config: &Config, sink: Arc<dyn SecuritySink>) -> Self {
        Self {
            inner,
            keys: config
                .keys
                .iter()
                .map(|k| (k.id(), Arc::clone(k)))
                .collect(),
            define: config.define,
            heartbeat_ms: u32::try_from(config.heartbeat.as_millis()).unwrap_or(u32::MAX),
            sink,
            ops: Ops::new(config.resend),
        }
    }

    fn defined(
        &self,
        inner: &Inner,
        key: &PeerKey,
        peer: Option<SocketAddr>,
        pipeline: &str,
        version: u32,
        new: bool,
    ) {
        let reason = if new {
            format!("defined version {version}")
        } else {
            format!("redefined unchanged at version {version}")
        };
        self.sink.report(&SecuritySignal {
            generator: "events-io",
            id: SIGNAL_REMOTE_DEFINE,
            revision: 1,
            category: "audit",
            path: "remote.define",
            severity: 20,
            confidence: 100,
            run: None,
            pipeline: pipeline.to_owned(),
            step: String::new(),
            host: peer.map(|p| p.ip().to_string()).unwrap_or_default(),
            port: peer.map_or(0, |p| p.port()),
            addr: peer.map(|p| p.ip()),
            key_id: Some(key.id()),
            key_name: Some(key.name().to_owned()),
            reason,
        });
        inner.publish(|| MonitorEvent::RemoteDefine {
            pipeline: pipeline.to_owned(),
            version,
            new,
            peer,
            key_id: key.id(),
            key_name: key.name().to_owned(),
        });
    }
}

/// Ends a connection's serving when the connection goes.
struct Unserve {
    inner: Weak<Inner>,
    id: u64,
}

impl Drop for Unserve {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.serve_close(self.id);
        }
    }
}

impl Hosted {
    /// Reports a message about a task whose secret is not the task's.
    fn forged(&self, inner: &Inner, key: &PeerKey, peer: Option<SocketAddr>, task: &TaskRef) {
        let who = Who {
            peer,
            key_id: Some(key.id()),
            key: Some(key),
        };
        let refusal = LinkRefusal::task_forged(who, task.run, task.step);
        self.sink.report(&refusal.signal());
        inner.publish(|| refusal.event());
    }
}

impl Host for Hosted {
    fn serve(
        &self,
        key: &PeerKey,
        capacity: u32,
        handlers: &[&str],
        instance: Option<&str>,
        sink: Arc<dyn TaskSink>,
    ) -> Option<(u64, Box<dyn Send>)> {
        let inner = self.inner.upgrade()?;
        let id = inner.serve_open(key.id(), capacity, handlers, instance, sink);
        let guard = Unserve {
            inner: Arc::downgrade(&inner),
            id,
        };
        Some((id, Box::new(guard)))
    }

    fn heartbeat(
        &self,
        from: u64,
        task: &TaskRef,
        progress: Option<u64>,
        key: &PeerKey,
        peer: Option<SocketAddr>,
    ) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        if inner.link_heartbeat(from, task, progress).is_some() {
            self.forged(&inner, key, peer, task);
        }
    }

    fn probed(&self, from: u64, nonce: u64, tokens: &[crate::Token]) {
        if let Some(inner) = self.inner.upgrade() {
            inner.link_probed(from, nonce, tokens);
        }
    }

    fn arrivals(&self, from: u64, keep: Option<Arc<Arrivals>>) -> Option<Arc<Arrivals>> {
        self.inner.upgrade()?.link_arrivals(from, keep)
    }

    fn welcome(&self) -> (u32, u32, Policy) {
        match self.inner.upgrade() {
            Some(inner) => (
                inner.ledger_epoch(),
                self.heartbeat_ms,
                inner.default_policy(),
            ),
            None => (0, self.heartbeat_ms, Policy::new()),
        }
    }

    fn keys(&self) -> &HashMap<u32, Arc<PeerKey>> {
        &self.keys
    }

    fn remote_define(&self) -> bool {
        self.define
    }

    fn report(&self, refusal: &LinkRefusal) {
        self.sink.report(&refusal.signal());
        if let Some(inner) = self.inner.upgrade() {
            inner.publish(|| refusal.event());
        }
    }

    fn watch(&self, sink: Box<dyn FnMut(&crate::MonitorEvent) + Send>) -> Box<dyn Send> {
        match self.inner.upgrade() {
            Some(inner) => Box::new(crate::Monitor::local(inner).watch(sink)),
            // Shutting down: nothing more will happen to watch.
            None => Box::new(()),
        }
    }

    fn run(&self, job: Job, key: &PeerKey, peer: Option<SocketAddr>, out: &mut Vec<u8>) {
        let Some(inner) = self.inner.upgrade() else {
            error_reply(
                job.req(),
                &WireError::new(code::SHUTTING_DOWN, "the engine is shutting down"),
                out,
            );
            return;
        };
        match job {
            Job::Emit {
                req,
                topic,
                key: k,
                headers,
                payload,
                strict,
            } => match inner.link_emit(&topic, k.as_deref(), &headers, &payload, strict) {
                Ok(e) => {
                    let _ = Msg::Emitted {
                        req,
                        event: e.event,
                        runs: e.runs,
                        duplicate: e.duplicate,
                    }
                    .encode(out);
                }
                Err(e) => error_reply(req, &errors::of_emit(&e), out),
            },
            Job::Define {
                req,
                name,
                spec,
                check,
            } => {
                let spec = match Spec::decode(&name, &spec) {
                    Ok(s) => s,
                    Err(e) => {
                        error_reply(
                            req,
                            &WireError::new(code::BAD_DEFINITION, e.describe()),
                            out,
                        );
                        return;
                    }
                };
                if check {
                    match inner.link_check(&spec) {
                        Ok(()) => {
                            let _ = Msg::Done { req }.encode(out);
                        }
                        Err(e) => error_reply(req, &errors::of_define(&e), out),
                    }
                    return;
                }
                match inner.link_define(spec, key.id(), key.name()) {
                    Ok(v) => {
                        self.defined(&inner, key, peer, &v.name, v.version, v.new);
                        let _ = Msg::Defined {
                            req,
                            version: v.version,
                            new: v.new,
                        }
                        .encode(out);
                    }
                    Err(e) => error_reply(req, &errors::of_define(&e), out),
                }
            }
            Job::Query { req, query } => {
                let body = match query {
                    OwnedQuery::Snapshot => view::encode_snapshot(&Monitor::snapshot_of(&inner)),
                    OwnedQuery::Run(run) => view::encode_run(Monitor::run_of(&inner, run).as_ref()),
                    OwnedQuery::Tasks {
                        pipeline,
                        older_than_ms,
                    } => {
                        let mut filter = crate::TaskFilter::new()
                            .older_than(Duration::from_millis(older_than_ms));
                        if let Some(p) = &pipeline {
                            filter = filter.pipeline(p);
                        }
                        view::encode_tasks(&Monitor::tasks_of(&inner, &filter))
                    }
                    OwnedQuery::DeadLetters => view::encode_dead_letters(&inner.dead_list()),
                };
                let sent = body.and_then(|body| Msg::Answer { req, body: &body }.encode(out));
                if let Err(e) = sent {
                    out.clear();
                    error_reply(
                        req,
                        &WireError::new(code::TOO_LARGE, format!("the answer: {}", e.reason)),
                        out,
                    );
                }
            }
            Job::Operate {
                req,
                op,
                run,
                key,
                first_epoch,
            } => {
                let done = operate(&inner, &self.ops, op, run, key, first_epoch);
                match done {
                    Ok(()) => {
                        let _ = Msg::Done { req }.encode(out);
                    }
                    Err(e) => error_reply(req, &e, out),
                }
            }
            Job::Task {
                req,
                from,
                task,
                ask,
            } => {
                let (answer, forged) = inner.link_task(from, &task, &ask);
                if forged.is_some() {
                    self.forged(&inner, key, peer, &task);
                }
                match answer {
                    TaskAnswer::Held { holds, live } => {
                        let _ = Msg::Held { req, holds, live }.encode(out);
                    }
                    TaskAnswer::Ack { status, seq, value } => {
                        let msg = Msg::Ack {
                            req,
                            status,
                            seq,
                            value: value.as_deref(),
                        };
                        if let Err(e) = msg.encode(out) {
                            out.clear();
                            error_reply(req, &WireError::new(code::TOO_LARGE, e.reason), out);
                        }
                    }
                    TaskAnswer::Failed(reason) => {
                        error_reply(req, &WireError::new(code::LEDGER, reason), out);
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------- session

/// One connection, as net-io's session.
struct NetLine {
    host: Arc<dyn Host>,
    pool: Arc<dyn Spawn>,
    idle: Duration,
    hello_timeout: Duration,
    line: Option<Line>,
    /// Sealed bytes net-io's output did not take yet.
    pending: Vec<u8>,
    sent: usize,
    closing: bool,
}

impl NetLine {
    /// Moves the line's output to net-io's and says what to do next.
    fn flush(&mut self, cx: &mut SessionContext<'_>, next: Next) -> Step {
        if let Next::Kill(offence) = next {
            cx.kill_handle().kill(offence.kill());
            return Step::Abort;
        }
        if let Some(line) = &mut self.line {
            let out = line.output();
            if !out.is_empty() {
                if self.sent == self.pending.len() {
                    self.pending.clear();
                    self.sent = 0;
                }
                self.pending.append(out);
            }
        }
        if next == Next::Close {
            self.closing = true;
        }
        self.push(cx)
    }

    fn push(&mut self, cx: &mut SessionContext<'_>) -> Step {
        if self.sent < self.pending.len() {
            self.sent += cx.output().push_partial(&self.pending[self.sent..]);
        }
        if self.sent < self.pending.len() {
            return Step::Write;
        }
        self.pending.clear();
        self.sent = 0;
        if self.closing {
            Step::Close
        } else if cx.output().pending() > 0 {
            Step::Write
        } else {
            Step::Read
        }
    }
}

impl Session for NetLine {
    fn on_open(&mut self, cx: &mut SessionContext<'_>) -> Step {
        let completer = cx.completer();
        let id = cx.info().id;
        let replies = Arc::new(Replies::new(Box::new(move || {
            completer.post(id, 0, 0).is_ok()
        })));
        let peer = cx.info().socket_peer();
        self.line = Some(Line::new(
            Arc::clone(&self.host),
            Arc::clone(&self.pool),
            replies,
            peer,
        ));
        cx.set_idle_timeout(Some(self.idle));
        cx.set_exchange_deadline(Some(cx.now() + self.hello_timeout));
        Step::Read
    }

    fn on_timeout(&mut self, cx: &mut SessionContext<'_>, _which: net_io::TimeoutKind) -> Step {
        let open = self.line.as_ref().is_some_and(Line::is_open);
        if !open {
            // A connection held open without a hello: a strike, as a failed
            // handshake is.
            self.host.report(&LinkRefusal::hello_slow(
                cx.info().socket_peer(),
                self.hello_timeout,
            ));
            cx.kill_handle()
                .kill(super::door::Offence::Handshake.kill());
            return Step::Abort;
        }
        // A link quiet past its heartbeats is gone; the client reconnects.
        Step::Close
    }

    fn on_data(&mut self, cx: &mut SessionContext<'_>, input: &mut Input) -> Step {
        let Some(line) = &mut self.line else {
            return Step::Abort;
        };
        let was_open = line.is_open();
        let n = input.bytes().len();
        let mut next = line.input(input.bytes());
        input.consume(n);
        if !was_open && line.is_open() {
            cx.set_exchange_deadline(None);
        }
        // A wake that could not be posted is made up for here.
        if next == Next::Go {
            next = line.wake();
        }
        self.flush(cx, next)
    }

    fn on_wake(&mut self, cx: &mut SessionContext<'_>, _token: u32, _value: u64) -> Step {
        let next = match &mut self.line {
            Some(line) => line.wake(),
            None => Next::Close,
        };
        self.flush(cx, next)
    }

    fn on_writable(&mut self, cx: &mut SessionContext<'_>) -> Step {
        self.push(cx)
    }
}

// --------------------------------------------------------------- listener

/// A running listener.
pub(crate) struct Listening {
    server: Option<Server>,
    pool: Arc<Pool>,
}

impl Listening {
    /// Binds `config.addr` and starts serving links for the engine.
    pub(crate) fn start(
        inner: Weak<Inner>,
        config: &Config,
        sink: Arc<dyn SecuritySink>,
    ) -> Result<Self, String> {
        config.check()?;
        let hosted = Arc::new(Hosted::new(inner, config, Arc::clone(&sink)));
        let host: Arc<dyn Host> = hosted.clone();
        let reporter = Arc::clone(&hosted);
        let report: Report = Arc::new(move |r: &LinkRefusal| reporter.report(r));
        let door = Door::new(config.door, report)?;
        let pool = Pool::start(config.jobs).map_err(|e| format!("start the link pool: {e}"))?;
        let spawn: Arc<dyn Spawn> = pool.clone();
        let idle = config.heartbeat.saturating_mul(4);
        let limits = LimitsBuilder::default()
            .idle_timeout(idle)
            .build()
            .map_err(|e| format!("the link limits: {e}"))?;
        let hello_timeout = config.hello_timeout;
        let factory = move |_info: &ConnectionInfo| NetLine {
            host: Arc::clone(&host),
            pool: Arc::clone(&spawn),
            idle,
            hello_timeout,
            line: None,
            pending: Vec::new(),
            sent: 0,
            closing: false,
        };
        let server = ServerBuilder::new()
            .listener(net_io::ListenerSpec::tcp(config.addr.as_str()))
            .limits(limits)
            .gate(door)
            .sessions(factory)
            .build()
            .map_err(|e| format!("listen on {}: {e}", config.addr))?;
        server
            .open_door()
            .map_err(|e| format!("listen on {}: {e}", config.addr))?;
        Ok(Self {
            server: Some(server),
            pool,
        })
    }

    /// The bound addresses.
    pub(crate) fn addrs(&self) -> Vec<SocketAddr> {
        self.server
            .iter()
            .flat_map(|s| s.listeners())
            .filter_map(|l| match &l.local {
                net_io::Endpoint::Ip(a) => Some(*a),
                _ => None,
            })
            .collect()
    }

    /// Stops accepting, closes every link within `deadline`, then lets the
    /// pool finish what it holds.
    pub(crate) fn stop(&mut self, deadline: Duration) {
        if let Some(server) = self.server.take() {
            let _ = server.shutdown(Instant::now() + deadline);
        }
        self.pool.stop();
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        self.stop(Duration::ZERO);
    }
}

/// The operations links asked for, by request key, kept for the resend
/// window (D-070): whichever copy of a request arrives first does it, and
/// every other copy waits for and returns its outcome. At most
/// [`OPS_KEPT`] finished ones are kept, the oldest dropped first.
pub(crate) struct Ops {
    table: Mutex<OpTable>,
    done: Condvar,
    window: Duration,
}

/// The most finished operations kept for their copies.
pub(crate) const OPS_KEPT: usize = 1 << 16;

#[derive(Default)]
struct OpTable {
    by_key: HashMap<[u8; 16], Option<Result<(), WireError>>>,
    /// Finished keys in the order they finished.
    finished: VecDeque<([u8; 16], Instant)>,
}

impl Ops {
    pub(crate) fn new(window: Duration) -> Self {
        Self {
            table: Mutex::new(OpTable::default()),
            done: Condvar::new(),
            window,
        }
    }

    /// Runs `op` for `key` unless a copy did or is doing it, in which case
    /// that copy's outcome is returned.
    fn once(
        &self,
        key: [u8; 16],
        op: impl FnOnce() -> Result<(), WireError>,
    ) -> Result<(), WireError> {
        {
            let mut t = self.table.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                match t.by_key.get(&key) {
                    None => break,
                    Some(Some(outcome)) => return outcome.clone(),
                    Some(None) => {
                        t = self.done.wait(t).unwrap_or_else(PoisonError::into_inner);
                    }
                }
            }
            t.by_key.insert(key, None);
        }
        let outcome = op();
        let mut t = self.table.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        while let Some((old, at)) = t.finished.front().copied() {
            if t.finished.len() < OPS_KEPT && now.duration_since(at) < self.window {
                break;
            }
            t.finished.pop_front();
            t.by_key.remove(&old);
        }
        t.by_key.insert(key, Some(outcome.clone()));
        t.finished.push_back((key, now));
        drop(t);
        self.done.notify_all();
        outcome
    }
}

/// Runs an operation from a link, once for every copy of its request.
///
/// A copy resent across an engine restart finds no record of its first
/// copy, which may have been done before the restart. It counts as done
/// when the run is already where the first copy would have put it
/// (cancelled, replayed, discarded), once that is durable. That can be
/// wrong both ways, only for such a copy: a replay is done again if the run
/// was replayed, failed and dead-lettered again before the copy arrived,
/// and an operation whose first copy would have been refused (a discard of
/// a run the engine never had) is answered done. D-070 accepts that, as
/// D-069 accepts the duplicate a client crash can cause.
fn operate(
    inner: &Arc<Inner>,
    ops: &Ops,
    op: Operation,
    run: RunId,
    key: [u8; 16],
    first_epoch: u32,
) -> Result<(), WireError> {
    let restarted = first_epoch != 0 && first_epoch != inner.ledger_epoch();
    ops.once(key, || {
        let status = || Monitor::run_of(inner, run).map(|d| d.status);
        match op {
            Operation::Cancel => match inner.cancel(run) {
                Err(CancelError::Finished { .. })
                    if restarted && status() == Some(crate::RunStatus::Cancelled) =>
                {
                    inner
                        .settle()
                        .map_err(|e| errors::of_cancel(&CancelError::Ledger(e)))
                }
                r => r.map_err(|e| errors::of_cancel(&e)),
            },
            Operation::Replay => match inner.dead_replay(run) {
                Err(DeadLetterError::UnknownRun { .. }) if restarted && status().is_some() => inner
                    .settle()
                    .map_err(|e| errors::of_dead(&DeadLetterError::Ledger(e))),
                r => r.map_err(|e| errors::of_dead(&e)),
            },
            Operation::Discard => match inner.dead_discard(run) {
                Err(DeadLetterError::UnknownRun { .. }) if restarted && status().is_none() => inner
                    .settle()
                    .map_err(|e| errors::of_dead(&DeadLetterError::Ledger(e))),
                r => r.map_err(|e| errors::of_dead(&e)),
            },
        }
    })
}
