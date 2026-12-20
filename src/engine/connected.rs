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
//! The monitor's events reach the process through one watch on the link,
//! started by the first `Monitor::watch` and stopped when the last handle
//! drops; a thread of their own hands them to every sink, so a slow sink
//! never holds up the link.
//!
//! [`Engine`]: crate::Engine

use std::{
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        mpsc::{self, Receiver, SyncSender},
    },
    thread::JoinHandle,
    time::Duration,
};

use super::{
    DeadLetter, Emitted, MonitorEvent, PipelineVersion,
    monitor::{
        ComponentHealth, Health, LedgerInfo, MonitorSink, RunDetail, Snapshot, TaskFilter, TaskInfo,
    },
};
use crate::{
    CancelError, DeadLetterError, DefineError, EmitError, RunId,
    pipeline::Pipeline,
    remote::{
        client::{Client, ClientConfig, ClientError, Dialer, Reply, Tcp},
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

/// The sinks of a connected engine's watches.
#[derive(Default)]
struct Sinks {
    list: Vec<(u64, Box<dyn MonitorSink>)>,
    next: u64,
}

/// An engine reached over a link.
pub(crate) struct Connected {
    client: Client,
    sinks: Arc<Mutex<Sinks>>,
    /// Where the link's watch sends its events; `None` once closed.
    events: Mutex<Option<SyncSender<MonitorEvent>>>,
    /// Whether the link's watch is on.
    watching: Mutex<bool>,
    delivery: Mutex<Option<JoinHandle<()>>>,
}

/// What a request's failure to get a reply becomes in each error type.
trait NoReply: Sized {
    fn unavailable(after: Duration) -> Self;
    fn closed() -> Self;
    fn remote(reason: String) -> Self;

    fn of(e: ClientError) -> Self {
        match e {
            ClientError::Unavailable { after } => Self::unavailable(after),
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

impl Connected {
    /// Starts the client and the thread that hands events to sinks; the
    /// link connects in the background.
    pub(crate) fn start(
        addrs: Vec<String>,
        key: &RemoteKey,
        timeout: Duration,
    ) -> std::io::Result<Arc<Self>> {
        Self::start_with(addrs, key, timeout, Arc::new(Tcp))
    }

    /// As [`Connected::start`], dialing with `dialer` (the simulated
    /// network, in tests).
    pub(crate) fn start_with(
        addrs: Vec<String>,
        key: &RemoteKey,
        timeout: Duration,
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
        let sinks = Arc::new(Mutex::new(Sinks::default()));
        let to = Arc::clone(&sinks);
        let delivery = std::thread::Builder::new()
            .name("events-io-watch".to_owned())
            .spawn(move || deliver(&rx, &to))?;
        Ok(Arc::new(Self {
            client,
            sinks,
            events: Mutex::new(Some(tx)),
            watching: Mutex::new(false),
            delivery: Mutex::new(Some(delivery)),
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

    /// Defines a pipeline: resolved here under the engine's default policy,
    /// checked again there against what the engine has.
    pub(crate) fn define(&self, pipeline: &Pipeline) -> Result<PipelineVersion, DefineError> {
        let policy = self.client.policy().map_err(DefineError::of)?;
        // Handlers and conditions are the engine's to know.
        let spec = pipeline.resolve(&policy, &|_| true, &|_| true)?;
        let name = spec.name.to_string();
        match self.client.define(&name, &spec.encode()) {
            Ok(Reply::Defined { version, new }) => Ok(PipelineVersion { name, version, new }),
            Ok(Reply::Error(w)) => Err(errors::define(&w)),
            Ok(other) => Err(DefineError::unexpected(&other)),
            Err(e) => Err(DefineError::of(e)),
        }
    }

    /// Defines every pipeline in a pipeline file, after resolving them all.
    pub(crate) fn load(&self, text: &str) -> Result<Vec<PipelineVersion>, DefineError> {
        let loaded = crate::pipeline::file::read(text)?;
        let policy = self.client.policy().map_err(DefineError::of)?;
        for p in &loaded.pipelines {
            let _ = p.resolve(&policy, &|_| true, &|_| true)?;
        }
        loaded.pipelines.iter().map(|p| self.define(p)).collect()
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

    /// A query's answer, or why there is none.
    fn query(&self, query: Query<'_>) -> Result<Vec<u8>, String> {
        match self.client.query(query) {
            Ok(Reply::Answer(body)) => Ok(body),
            Ok(Reply::Error(w)) => Err(w.reason),
            Ok(other) => Err(format!("an unexpected reply from the engine: {other:?}")),
            Err(ClientError::Unavailable { after }) => Err(format!(
                "no reply from the engine within {} ms",
                after.as_millis()
            )),
            Err(ClientError::Closed) => Err("the engine is closed".to_owned()),
            Err(ClientError::Invalid(r)) => Err(r.to_owned()),
        }
    }

    /// The engine's snapshot. Without one, a snapshot that says why in its
    /// `link` health entry, with nothing else in it.
    pub(crate) fn snapshot(&self) -> Snapshot {
        let got = self
            .query(Query::Snapshot)
            .and_then(|b| view::decode_snapshot(&b).map_err(|e| e.describe()));
        got.unwrap_or_else(blank)
    }

    /// A run of the engine's; `None` when it has none, or when no answer
    /// came.
    pub(crate) fn run(&self, run: RunId) -> Option<RunDetail> {
        self.query(Query::Run(run))
            .ok()
            .and_then(|b| view::decode_run(&b).ok())
            .flatten()
    }

    /// The engine's tasks under `filter`; empty when no answer came.
    pub(crate) fn tasks(&self, filter: &TaskFilter) -> Vec<TaskInfo> {
        let q = Query::Tasks {
            pipeline: filter.pipeline.as_deref(),
            older_than_ms: filter.older_than_ms,
        };
        self.query(q)
            .ok()
            .and_then(|b| view::decode_tasks(&b).ok())
            .unwrap_or_default()
    }

    /// The engine's dead letters; empty when no answer came.
    pub(crate) fn dead_list(&self) -> Vec<DeadLetter> {
        self.query(Query::DeadLetters)
            .ok()
            .and_then(|b| view::decode_dead_letters(&b).ok())
            .unwrap_or_default()
    }

    /// Adds a sink, starting the link's watch for the first one; the id to
    /// remove it by.
    pub(crate) fn watch(&self, sink: Box<dyn MonitorSink>) -> u64 {
        let id = {
            let mut s = lock(&self.sinks);
            let id = s.next;
            s.next += 1;
            s.list.push((id, sink));
            id
        };
        let mut on = lock(&self.watching);
        if !*on && let Some(tx) = lock(&self.events).clone() {
            match self.client.watch(tx) {
                Ok(Reply::Done) => *on = true,
                other => {
                    // Said to the sinks, as a lost link is.
                    let detail = match other {
                        Ok(Reply::Error(w)) => w.reason,
                        other => format!("{other:?}"),
                    };
                    let event = MonitorEvent::Health {
                        component: "link",
                        health: Health::Down,
                        detail: format!("the engine did not start the watch: {detail}"),
                    };
                    for (_, sink) in &mut lock(&self.sinks).list {
                        sink.event(&event);
                    }
                }
            }
        }
        id
    }

    /// Removes a sink, stopping the link's watch with the last one.
    pub(crate) fn unwatch(&self, id: u64) {
        // Lock order: `watching`, then `sinks`. Checked under `watching`, so
        // a watch added meanwhile is never left without the link's watch.
        let mut on = lock(&self.watching);
        let empty = {
            let mut s = lock(&self.sinks);
            s.list.retain(|(i, _)| *i != id);
            s.list.is_empty()
        };
        if empty && *on {
            self.client.unwatch();
            *on = false;
        }
    }

    /// Closes the link; calls made after fail as shutting down.
    pub(crate) fn close(&self) {
        self.client.close();
        lock(&self.events).take();
        // The client holds the other sender while watching: with both
        // gone the thread ends.
        self.client.unwatch();
        if let Some(t) = lock(&self.delivery).take() {
            // Closed from a sink (its handle on the engine dropped there):
            // the thread ends by itself once this call returns.
            if t.thread().id() != std::thread::current().id() {
                let _ = t.join();
            }
        }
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
fn deliver(rx: &Receiver<MonitorEvent>, sinks: &Mutex<Sinks>) {
    while let Ok(event) = rx.recv() {
        for (_, sink) in &mut lock(sinks).list {
            sink.event(&event);
        }
    }
}

/// A snapshot with nothing in it but the reason there is none.
fn blank(reason: String) -> Snapshot {
    Snapshot {
        at_ms: super::now_ms(),
        live_runs: 0,
        dead_letters: 0,
        queued: 0,
        pipelines: Vec::new(),
        tasks: Vec::new(),
        stuck: Vec::new(),
        workers: Vec::new(),
        retired: Vec::new(),
        zombies: 0,
        ledger: LedgerInfo {
            size: 0,
            compacted_size: 0,
            compaction_wanted: false,
            failure: None,
        },
        health: vec![ComponentHealth {
            component: "link",
            health: Health::Down,
            detail: reason,
        }],
        monitor_restarts: 0,
        watch_dropped: 0,
        latency: Vec::new(),
    }
}
