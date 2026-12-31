//! A connected engine (D-071, feature `remote`): an [`Engine`] whose core
//! is another process, the engine that owns the ledger, reached over a
//! link.
//!
//! Every call becomes one request on the link and waits for its reply, up
//! to the builder's `remote_timeout`; a request with no reply in time fails
//! as unavailable, and nothing is buffered past it. What can be checked
//! here is checked before anything is sent (an emit's topic, headers and
//! sizes; a pipeline's resolution), so those errors are the local engine's
//! own; the engine checks everything again. The engine's refusals come back
//! as the same error kinds with their fields (D-070).
//!
//! Handlers registered here are served to the engine (D-072): its tasks
//! come over the link and run on this process's worker threads, as many as
//! the builder's `workers` (see `engine::worker`).
//!
//! The monitor's events reach the process through one watch on the link,
//! started by the first `Monitor::watch` and stopped when the last handle
//! drops; a thread of their own hands them to every sink, so a slow sink
//! never holds up the link.
//!
//! [`Engine`]: crate::Engine

use crate::locks::{Mutex, MutexGuard};
use std::{
    sync::{
        Arc, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver},
    },
    time::Duration,
};

use super::{
    DeadLetter, Emitted, MonitorEvent, PipelineVersion,
    ctx::HandlerFn,
    monitor::{Health, MonitorSink, RunDetail, Snapshot, TaskFilter, TaskInfo},
    sinks::{Delivery, Waiting},
    watches::{LinkWatch, Watches},
    worker::Worker,
};
use crate::{
    CancelError, DeadLetterError, DefineError, EmitError, MonitorError, RunId,
    pipeline::Pipeline,
    remote::{
        client::{Client, ClientConfig, ClientError, Dialer, Events, Reply, Tcp},
        errors::{self, WireError},
        keys::RemoteKey,
        view,
        wire::{Operation, Query},
    },
    topic::check_topic,
};

/// The default `remote_timeout`.
pub(crate) const REMOTE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long one connection attempt may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The most events waiting for the sinks; past it, events are dropped and
/// counted (a `Dropped` event follows).
const EVENTS: usize = 4096;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A connected engine's watches.
type Sinks = Watches<Box<dyn MonitorSink>>;

impl Connected {
    /// Moves its worker's clock on by `ms`, for the tests.
    #[cfg(test)]
    pub(crate) fn jump_worker(&self, ms: u64) {
        if let Some(w) = self.worker.get() {
            w.jump(ms);
        }
    }
}

/// An engine reached over a link.
pub(crate) struct Connected {
    client: Arc<Client>,
    /// How many tasks the worker runs at once.
    capacity: u32,
    /// The worker, once a handler is registered.
    worker: OnceLock<Arc<Worker>>,
    sinks: Arc<Sinks>,
    /// Where the link's watch sends its events; `None` once closed.
    events: Mutex<Option<Events>>,
    delivery: Arc<Delivery>,
    thread: std::thread::ThreadId,
    /// Set by the first stop: a handle dropped after a shutdown, and then
    /// this, have nothing left to stop or to wait for.
    stopped: AtomicBool,
}

/// The one watch a connected engine keeps on its link.
struct OnLink<'a> {
    client: &'a Client,
    events: &'a Mutex<Option<Events>>,
}

impl LinkWatch for OnLink<'_> {
    fn start(&self) -> Result<(), String> {
        let Some(tx) = lock(self.events).clone() else {
            return Err("the engine is closed".to_owned());
        };
        match self.client.watch(tx) {
            Ok(Reply::Done) => Ok(()),
            Ok(Reply::Error(w)) => Err(w.reason),
            Ok(other) => Err(format!("an unexpected reply from the engine: {other:?}")),
            Err(e) => Err(no_answer(e)),
        }
    }

    fn stop(&self) {
        self.client.unwatch();
    }
}

/// Why a request got no answer, in words.
fn no_answer(e: ClientError) -> String {
    match e {
        ClientError::Unavailable { after } => {
            format!("no reply from the engine within {} ms", after.as_millis())
        }
        ClientError::Full { after } => format!(
            "the link to the engine is full: the request was not sent within {} ms",
            after.as_millis()
        ),
        ClientError::Closed => "the engine is closed".to_owned(),
        ClientError::Invalid(r) => r.to_owned(),
    }
}

/// What a request's failure to get a reply becomes in each error type.
trait NoReply: Sized {
    fn unavailable(after: Duration) -> Self;
    fn full(after: Duration) -> Self;
    fn closed() -> Self;
    fn remote(reason: String) -> Self;

    fn of(e: ClientError) -> Self {
        match e {
            ClientError::Unavailable { after } => Self::unavailable(after),
            ClientError::Full { after } => Self::full(after),
            ClientError::Closed => Self::closed(),
            ClientError::Invalid(reason) => Self::remote(reason.to_owned()),
        }
    }

    fn unexpected(reply: &Reply) -> Self {
        Self::remote(format!("an unexpected reply from the engine: {reply:?}"))
    }
}

macro_rules! no_reply {
    ($t:ty) => {
        impl NoReply for $t {
            fn unavailable(after: Duration) -> Self {
                Self::Unavailable { after }
            }
            fn full(after: Duration) -> Self {
                Self::LinkFull { after }
            }
            fn closed() -> Self {
                Self::ShuttingDown
            }
            fn remote(reason: String) -> Self {
                Self::Remote { code: 0, reason }
            }
        }
    };
}

no_reply!(EmitError);
no_reply!(DefineError);
no_reply!(CancelError);
no_reply!(DeadLetterError);
no_reply!(MonitorError);

impl Connected {
    /// Starts the client and the thread that hands events to sinks; the
    /// link connects in the background.
    pub(crate) fn start(
        addrs: Vec<String>,
        key: &RemoteKey,
        timeout: Duration,
        capacity: u32,
    ) -> std::io::Result<Arc<Self>> {
        Self::start_with(addrs, key, timeout, capacity, Arc::new(Tcp))
    }

    /// As [`Connected::start`], dialing with `dialer` (the simulated
    /// network, in tests).
    pub(crate) fn start_with(
        addrs: Vec<String>,
        key: &RemoteKey,
        timeout: Duration,
        capacity: u32,
        dialer: Arc<dyn Dialer>,
    ) -> std::io::Result<Arc<Self>> {
        let client = Client::start(
            ClientConfig {
                addrs,
                key_id: key.id(),
                secret: crypt_io::Zeroizing::new(*key.secret()),
                timeout,
                connect_timeout: CONNECT_TIMEOUT.min(timeout),
            },
            dialer,
        )?;
        let (tx, rx) = mpsc::sync_channel(EVENTS);
        let sinks = Arc::new(Sinks::new());
        let to = Arc::clone(&sinks);
        let delivery = Arc::new(Delivery::default());
        let waiting = delivery.waiting().clone();
        let d = Arc::clone(&delivery);
        let thread = std::thread::Builder::new()
            .name("events-io-watch".to_owned())
            .spawn(move || {
                let _delivers = d.begin();
                deliver(&rx, &to, d.waiting());
            })?
            .thread()
            .id();
        Ok(Arc::new(Self {
            client: Arc::new(client),
            capacity: capacity.max(1),
            worker: OnceLock::new(),
            sinks,
            events: Mutex::new(Some(Events::new(tx, waiting))),
            delivery,
            thread,
            stopped: AtomicBool::new(false),
        }))
    }

    /// Emits, after the checks a local engine makes before recording.
    pub(crate) fn emit(
        &self,
        topic: &str,
        payload: &[u8],
        key: Option<&[u8]>,
        headers: &[(&str, &[u8])],
        strict: bool,
    ) -> Result<Emitted, EmitError> {
        check_topic(topic).map_err(|f| EmitError::InvalidTopic {
            topic: topic.to_owned(),
            reason: f.describe(),
        })?;
        let generated;
        let key = match key {
            Some(k) => k,
            None => {
                generated = self.client.generate_key();
                &generated
            }
        };
        match self.client.emit(topic, payload, key, headers, strict) {
            Ok(Reply::Emitted {
                event,
                runs,
                duplicate,
            }) => Ok(Emitted {
                event,
                runs,
                duplicate,
            }),
            Ok(Reply::Error(w)) => Err(errors::emit(&w)),
            Ok(other) => Err(EmitError::unexpected(&other)),
            Err(e) => Err(EmitError::of(e)),
        }
    }

    /// Serves handler `name` to the engine: its tasks run here.
    pub(crate) fn handler(&self, name: &str, f: HandlerFn) -> Result<(), DefineError> {
        let worker = self
            .worker
            .get_or_init(|| Worker::new(Arc::clone(&self.client), self.capacity));
        match worker.add(name, f) {
            Ok(true) => Ok(()),
            Ok(false) => Err(DefineError::DuplicateHandler {
                name: name.to_owned(),
            }),
            Err(e) => Err(DefineError::Remote {
                code: 0,
                reason: format!("could not start the worker threads: {e}"),
            }),
        }
    }

    /// Defines a pipeline: resolved here under the engine's default policy,
    /// checked again there against what the engine has.
    pub(crate) fn define(&self, pipeline: &Pipeline) -> Result<PipelineVersion, DefineError> {
        let policy = self.client.policy().map_err(DefineError::of)?;
        // Handlers and conditions are the engine's to know.
        let spec = pipeline.resolve(&policy, &|_| true, &|_| true)?;
        self.define_encoded(&spec.name, &spec.encode())
    }

    fn define_encoded(&self, name: &str, spec: &[u8]) -> Result<PipelineVersion, DefineError> {
        match self.client.define(name, spec) {
            Ok(Reply::Defined { version, new }) => Ok(PipelineVersion {
                name: name.to_owned(),
                version,
                new,
            }),
            Ok(Reply::Error(w)) => Err(errors::define(&w)),
            Ok(other) => Err(DefineError::unexpected(&other)),
            Err(e) => Err(DefineError::of(e)),
        }
    }

    /// Defines every pipeline in a pipeline file, after resolving them all.
    /// Every pipeline is checked by the engine before any is defined, so
    /// a file with one bad pipeline defines none, as a local `load` does.
    pub(crate) fn load(&self, text: &str) -> Result<Vec<PipelineVersion>, DefineError> {
        let loaded = crate::pipeline::file::read(text)?;
        loaded.check_mode(crate::pipeline::file::Mode::Connect)?;
        let policy = self.client.policy().map_err(DefineError::of)?;
        let mut specs = Vec::with_capacity(loaded.pipelines.len());
        for p in &loaded.pipelines {
            let spec = p.resolve(&policy, &|_| true, &|_| true)?;
            specs.push((spec.name.to_string(), spec.encode()));
        }
        for (name, spec) in &specs {
            match self.client.check(name, spec) {
                Ok(Reply::Done) => {}
                Ok(Reply::Error(w)) => return Err(errors::define(&w)),
                Ok(other) => return Err(DefineError::unexpected(&other)),
                Err(e) => return Err(DefineError::of(e)),
            }
        }
        specs
            .iter()
            .map(|(name, spec)| self.define_encoded(name, spec))
            .collect()
    }

    fn operate(&self, op: Operation, run: RunId) -> Result<(), WireOutcome> {
        match self.client.operate(op, run) {
            Ok(Reply::Done) => Ok(()),
            Ok(Reply::Error(w)) => Err(WireOutcome::Refused(w)),
            Ok(other) => Err(WireOutcome::Unexpected(other)),
            Err(e) => Err(WireOutcome::NoReply(e)),
        }
    }

    pub(crate) fn cancel(&self, run: RunId) -> Result<(), CancelError> {
        self.operate(Operation::Cancel, run).map_err(|o| match o {
            WireOutcome::Refused(w) => errors::cancel(&w, run),
            WireOutcome::Unexpected(r) => CancelError::unexpected(&r),
            WireOutcome::NoReply(e) => CancelError::of(e),
        })
    }

    pub(crate) fn dead_replay(&self, run: RunId) -> Result<(), DeadLetterError> {
        self.dead(Operation::Replay, run)
    }

    pub(crate) fn dead_discard(&self, run: RunId) -> Result<(), DeadLetterError> {
        self.dead(Operation::Discard, run)
    }

    fn dead(&self, op: Operation, run: RunId) -> Result<(), DeadLetterError> {
        self.operate(op, run).map_err(|o| match o {
            WireOutcome::Refused(w) => errors::dead(&w, run),
            WireOutcome::Unexpected(r) => DeadLetterError::unexpected(&r),
            WireOutcome::NoReply(e) => DeadLetterError::of(e),
        })
    }

    /// A query's answer.
    fn query(&self, query: Query<'_>) -> Result<Vec<u8>, MonitorError> {
        match self.client.query(query) {
            Ok(Reply::Answer(body)) => Ok(body),
            Ok(Reply::Error(w)) => Err(errors::monitor(&w)),
            Ok(other) => Err(MonitorError::unexpected(&other)),
            Err(e) => Err(MonitorError::of(e)),
        }
    }

    /// The engine's snapshot.
    pub(crate) fn snapshot(&self) -> Result<Snapshot, MonitorError> {
        view::decode_snapshot(&self.query(Query::Snapshot)?).map_err(undecoded)
    }

    /// A run of the engine's; `None` when it has none.
    pub(crate) fn run(&self, run: RunId) -> Result<Option<RunDetail>, MonitorError> {
        view::decode_run(&self.query(Query::Run(run))?).map_err(undecoded)
    }

    /// The engine's tasks under `filter`.
    pub(crate) fn tasks(&self, filter: &TaskFilter) -> Result<Vec<TaskInfo>, MonitorError> {
        let q = Query::Tasks {
            pipeline: filter.pipeline.as_deref(),
            older_than_ms: filter.older_than_ms,
        };
        view::decode_tasks(&self.query(q)?).map_err(undecoded)
    }

    /// The engine's dead letters.
    pub(crate) fn dead_list(&self) -> Result<Vec<DeadLetter>, MonitorError> {
        view::decode_dead_letters(&self.query(Query::DeadLetters)?).map_err(undecoded)
    }

    fn link(&self) -> OnLink<'_> {
        OnLink {
            client: &self.client,
            events: &self.events,
        }
    }

    /// Adds a sink, starting the link's watch for the first one; the id to
    /// remove it by. A watch the engine will not start is said to the
    /// sinks, as a lost link is.
    pub(crate) fn watch(&self, sink: Box<dyn MonitorSink>) -> u64 {
        let (watch, refused) = self.sinks.add(sink, &self.link());
        if let Some(reason) = refused {
            let event = MonitorEvent::Health {
                component: "link",
                health: Health::Down,
                detail: format!("the engine did not start the watch: {reason}"),
            };
            // By the delivery thread, as any event: this one may be in a
            // sink's call itself. With no room there, or once closed, the
            // new sink is told here.
            let to = lock(&self.events).clone();
            if to.is_none_or(|to| to.try_send(event.clone()).is_err())
                && !watch.call(|s| s.event(&event))
            {
                self.unwatch(watch.id());
            }
        }
        watch.id()
    }

    /// Removes a sink, stopping the link's watch with the last one.
    pub(crate) fn unwatch(&self, id: u64) {
        // Ended here, with no lock held.
        drop(self.sinks.remove(id, &self.link()));
    }

    /// Closes the link; calls made after fail as shutting down.
    pub(crate) fn close(&self) {
        let _ = self.stop(Duration::ZERO, super::DROP_WATCH_WAIT);
    }

    /// Stops the worker, waiting up to `deadline` for its running tasks to
    /// report, then closes the link; the tasks still running, and how many
    /// events were not delivered to the sinks.
    pub(crate) fn shutdown(&self, deadline: Duration) -> (usize, usize) {
        self.stop(deadline, Duration::ZERO)
    }

    /// As [`shutdown`](Self::shutdown), waiting at least `watches` for the
    /// events on their way to the sinks.
    fn stop(&self, deadline: Duration, watches: Duration) -> (usize, usize) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return (0, 0);
        }
        let start = std::time::Instant::now();
        let busy = self.worker.get().map_or(0, |w| w.stop(deadline));
        self.client.close();
        lock(&self.events).take();
        // The client holds the other sender while watching: with both
        // gone the thread ends.
        self.client.unwatch();
        self.sinks.closed();
        // Closed from a sink (its handle on the engine dropped there): the
        // thread ends by itself once this call returns, as it does when a
        // sink takes longer than this waits.
        let undelivered = if self.thread == std::thread::current().id() {
            self.delivery.waiting().count()
        } else {
            let left = deadline.saturating_sub(start.elapsed());
            self.delivery.wait(left.max(watches))
        };
        (busy, undelivered)
    }
}

impl Drop for Connected {
    fn drop(&mut self) {
        self.close();
    }
}

enum WireOutcome {
    Refused(WireError),
    Unexpected(Reply),
    NoReply(ClientError),
}

/// Hands each event to every sink until both senders are gone.
fn deliver(rx: &Receiver<MonitorEvent>, sinks: &Sinks, waiting: &Waiting) {
    while let Ok(event) = rx.recv() {
        sinks.deliver(&[event], |sink, event| sink.event(event), || waiting.done());
    }
}

/// An answer that did not decode.
fn undecoded(e: crate::ledger::codec::DecodeError) -> MonitorError {
    MonitorError::Remote {
        code: 0,
        reason: format!("the engine's answer did not decode: {}", e.describe()),
    }
}
