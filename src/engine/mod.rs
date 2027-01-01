//! The engine: emit, dispatch, completion, failure, retries, the outbox,
//! dead letters, recovery, compaction and shutdown.
//!
//! Every command follows one path (dev/PLAN.md 6.3): lock the state it
//! touches, decide, submit its entries to the ledger as one unit, apply them,
//! unlock, wait for durability, and only then act on it (answer the caller,
//! dispatch, arm a timer, send follow-ups). Because entries are submitted
//! while the lock of the state they change is held, the log order matches
//! the order of the changes, and a snapshot that restates that state under
//! the same lock sees each change either before it or after it.

mod alone;
mod clock;
#[cfg(feature = "remote")]
mod connected;
mod ctx;
pub(crate) mod lease;
mod link;
pub(crate) mod monitor;
mod queue;
mod quota;
#[cfg(feature = "remote")]
mod remote;
pub(crate) mod rules;
mod slots;
#[cfg(feature = "remote")]
pub(crate) use remote::TaskAnswer;
#[cfg(feature = "remote")]
mod rounds;
#[cfg(feature = "remote")]
pub(crate) mod serving;
pub(crate) mod sinks;
#[cfg(feature = "remote")]
mod watches;
#[cfg(feature = "remote")]
mod worker;

use crate::locks::{Mutex, MutexGuard, RwLock};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub use ctx::{
    Check, Ctx, MAX_CHECKPOINT, MAX_EMIT_BYTES, MAX_EMITS, MAX_OUTPUT, MAX_REASON,
    MAX_SUBTASK_BYTES, MAX_SUBTASKS, StepError,
};
use ctx::{CondFn, ErrorKind, FollowUp, HandlerFn, Task};
use link::{ToCore, ToPeer};
use mod_rand::tier1::Xoshiro256;
pub use monitor::{
    AttemptFailure, ComponentHealth, Health, LedgerInfo, Monitor, MonitorEvent, MonitorSink,
    PipelineRuns, RemoteWorker, RetiredWorker, RunDetail, RunStatus, Snapshot, StepDetail,
    StepLatency, StepStatus, Stuck, TaskFilter, TaskInfo, Verdict, WatchHandle, WorkerInfo,
    WorkerState,
};
use monitor::{Monitoring, SETTLE, WorkerSlot};
use queue::{Queue, Timers};
pub use quota::NO_TENANT;
pub(crate) use quota::TENANT_HEADER;
use quota::{Quotas, TENANT_MAX};
use wal_db::WalStore;

use crate::{
    core::{self, Dedupe, Delta, Event, FenceCtx, Keep, Kept, Registry, Shard, StepState, run_of},
    error::{
        CancelError, DeadLetterError, DefineError, EmitError, LedgerError, MonitorError, OpenError,
        RunError, ShutdownError,
    },
    id::{EventId, IdSource, IdempotencyKey, RunId, Token},
    ledger::{
        Ledger, LedgerConfig, Recovered, Ticket,
        codec::{KEY_MAX, RUNS_MAX},
        entry::{Entry, Header, Outbox, OutboxKind, RunEnd},
    },
    pipeline::{CatchUp, CondSpec, Effect, Pipeline, Policy, Spec, Step, header_name_ok, name_ok},
    topic::check_topic,
};

/// The largest event payload: 1 MiB.
pub const MAX_PAYLOAD: usize = 1024 * 1024;
/// The most headers one event may carry.
pub const MAX_HEADERS: usize = 64;
/// The largest header value: 4 KiB.
pub const MAX_HEADER_VALUE: usize = 4 * 1024;
/// The largest dedupe key: 256 bytes.
pub const MAX_KEY: usize = KEY_MAX;

const SHARDS: usize = 16;
const DEDUPE_LIMIT: usize = 1_000_000;

const RUNNING: u8 = 0;
const STOPPING: u8 = 1;
const STOPPED: u8 = 2;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(all(test, not(events_io_loom)))]
thread_local! {
    /// What the letter said that this thread discarded last, read under the
    /// lock the discard took.
    static DISCARDED: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// The reason of the letter this thread's last discard was for, as it stood
/// then; empty if there was none.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn last_discarded() -> String {
    DISCARDED.take()
}

/// The letter of run `r`, ended by intent with at-most-once steps left
/// unsettled, once one of them settled with a letter: each such step, what
/// happened to it, and what to do. `None` while none has.
fn unsettled_letter(r: &core::Run) -> Option<DeadLetter> {
    use crate::core::Late;
    let end = r.end.as_ref()?;
    let how = match end.kind {
        RunEnd::Cancelled => "cancelled".to_owned(),
        _ if end.reason.is_empty() => "compensated".to_owned(),
        _ => format!("compensated ({})", end.reason),
    };
    let mut first = None;
    let mut said = Vec::new();
    for (i, late) in r.unsettled() {
        let spec = &r.spec.steps[usize::from(i)];
        let name = &*spec.name;
        let line = match late {
            Late::Ran => format!("step {name:?} ran, and was not undone, after its run was {how}"),
            Late::Unknown => format!(
                "step {name:?} runs at most once and may have run before its run was {how}{}",
                if spec.undo.is_some() {
                    "; its compensation did not run"
                } else {
                    ""
                }
            ),
            _ => continue,
        };
        first.get_or_insert(i);
        said.push(line);
    }
    let step = first?;
    Some(DeadLetter {
        run: r.id,
        event: r.event.id,
        pipeline: r.spec.name.to_string(),
        version: r.version,
        step: r.spec.steps[usize::from(step)].name.to_string(),
        reason: format!(
            "{}. Check whether the effect happened and undo it if needed, then discard this \
             letter: a replay would undo the run's end.",
            said.join("; ")
        ),
        attempts: r.steps[usize::from(step)].attempt().saturating_sub(1),
        at_ms: end.at_ms,
        kind: DeadLetterKind::EffectUnsettled,
    })
}

/// The reason of the dead letter of run `r`, for its step `failed`, with
/// each other at-most-once step whose effect is unsettled: a discard would
/// drop it, and a replay brings it back as one that may have run. Also
/// each step that succeeded after its run began to end, and whose
/// compensation has not run: a replay runs it, a discard drops it.
fn with_marks(r: &core::Run, failed: usize, reason: &str) -> String {
    use crate::core::Late;
    let how = if r.cancelled() { "cancelled" } else { "ended" };
    let mut out = reason.to_owned();
    // The compensations still to come that a reader would not expect: of
    // steps that succeeded late, while the walk ran.
    for c in r.joined_late() {
        let Some(f) = r.spec.steps[usize::from(c)].undoes else {
            continue;
        };
        if !out.is_empty() {
            out.push_str("; ");
        }
        out.push_str(&format!(
            "step {:?} succeeded after its run was {how}, and its compensation has not run: a \
             replay runs it",
            &*r.spec.steps[usize::from(f)].name
        ));
    }
    for (i, late) in r.marks() {
        if usize::from(i) == failed {
            continue;
        }
        let name = &*r.spec.steps[usize::from(i)].name;
        let line = match late {
            Late::Running(_) => format!(
                "step {name:?} runs at most once and is still running: its effect may still happen"
            ),
            Late::Unknown => format!("step {name:?} runs at most once and may have run"),
            Late::Ran => format!("step {name:?} ran, and was not undone, after its run was {how}"),
        };
        if !out.is_empty() {
            out.push_str("; ");
        }
        out.push_str(&line);
    }
    out
}

/// What tells one dead letter of a run from the next: when the run ended,
/// and how many failures and verdicts its steps had. A run replayed that
/// dies again gets a later end, and one more failure or verdict at least.
fn letter_of(r: &core::Run) -> (u64, usize) {
    let marks = r
        .steps
        .iter()
        .map(|s| s.failures.len() + s.fences.len())
        .sum();
    (r.end.as_ref().map_or(0, |e| e.at_ms), marks)
}

/// Applies `f` to `a` atomically; `false` (and no change) when `f` refuses.
/// (`fetch_update` is deprecated from Rust 1.100 and its replacement is
/// newer than the MSRV.)
fn update(a: &AtomicUsize, f: impl Fn(usize) -> Option<usize>) -> bool {
    let mut cur = a.load(Ordering::Acquire);
    loop {
        let Some(next) = f(cur) else {
            return false;
        };
        match a.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(seen) => cur = seen,
        }
    }
}

/// Whether `task` still holds its step: it was not fenced, and its run,
/// live or in the dead-letter queue, was not discarded.
fn task_holds(sh: &core::Shard, task: &Task) -> bool {
    sh.run(&task.run)
        .and_then(|r| r.steps.get(usize::from(task.step)))
        .is_some_and(|s| s.state == StepState::Running { token: task.token })
}

/// What the engine answers a task that asks to go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    /// It holds its step, in a live run.
    Yes,
    /// It does not: it is dropped, with nothing recorded.
    No,
    /// It held its step in a run that went to the dead-letter queue: this
    /// look recorded it as not run, and it is dropped.
    NotRun,
}

/// What a failure for good does to its run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Then {
    Nothing,
    Compensate,
    Dead(RunEnd),
}

/// A failure recorded under the shard lock, for what follows once the lock
/// is let go.
enum Failure {
    /// Of an at-most-once attempt that was in flight when its run was
    /// cancelled or ended by intent.
    Late { ticket: Ticket, ready: Vec<u16> },
    Recorded {
        ticket: Ticket,
        /// When the step is tried again, if it is.
        retry_at: Option<u64>,
        then: Then,
        attempt: u32,
        /// The steps it made ready.
        ready: Vec<u16>,
    },
}

fn shard_of(run: &RunId) -> usize {
    let b = run.to_bytes();
    usize::from(b[15] ^ b[7]) % SHARDS
}

/// What `emit` did.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::builder().inline().build()?;
/// engine.on("user.signed_up", |_ctx| Ok(()))?;
/// let emitted = engine.emit("user.signed_up", b"{}")?;
/// assert_eq!(emitted.runs.len(), 1);
/// assert!(!emitted.duplicate);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Emitted {
    /// The event's id.
    pub event: EventId,
    /// The runs the event started (empty when no pipeline matched).
    pub runs: Vec<RunId>,
    /// `true` when a dedupe key matched an earlier event inside the window:
    /// nothing new was started, and `event` and `runs` are the first one's.
    pub duplicate: bool,
}

/// The pipeline version a definition produced.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use events_io::{Engine, Pipeline, Step};
/// let engine = Engine::builder().inline().build()?;
/// engine.handler("work", |_ctx| Ok(()))?;
/// let p = Pipeline::new("p").on("x").step(Step::new("a").run("work"));
/// let v1 = engine.pipeline(p.clone())?;
/// assert_eq!((v1.version, v1.new), (1, true));
/// // The same definition again (as at every start) is the same version.
/// let again = engine.pipeline(p)?;
/// assert_eq!((again.version, again.new), (1, false));
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineVersion {
    /// The pipeline's name.
    pub name: String,
    /// Its version, from 1.
    pub version: u32,
    /// `false` when the definition was identical to the latest version, so
    /// nothing new was recorded.
    pub new: bool,
}

/// A run in the dead-letter queue.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use events_io::{Engine, StepError};
/// let engine = Engine::builder().inline().build()?;
/// engine.on("job", |_ctx| Err(StepError::permanent("bad input")))?;
/// engine.emit("job", b"")?;
/// engine.run_until_idle()?;
/// let dead = engine.dead_letters().list()?;
/// assert_eq!(dead.len(), 1);
/// assert!(dead[0].reason.contains("bad input"));
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetter {
    /// The run.
    pub run: RunId,
    /// The event that started it.
    pub event: EventId,
    /// Its pipeline.
    pub pipeline: String,
    /// The pipeline version it runs on.
    pub version: u32,
    /// The step that failed.
    pub step: String,
    /// Why.
    pub reason: String,
    /// The failed step's attempts in its last series.
    pub attempts: u32,
    /// When the run was dead-lettered (milliseconds since the Unix epoch).
    pub at_ms: u64,
    /// Why it is here, in short.
    pub kind: DeadLetterKind,
}

/// Why a run is in the dead-letter queue.
///
/// # Examples
///
/// ```
/// use events_io::{DeadLetterKind, Effect, Engine, Step, StepError};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = Engine::builder().inline().build()?;
/// engine.handler("send", |_ctx| Err(StepError::unknown("timed out after sending")))?;
/// engine.pipeline(
///     events_io::Pipeline::new("mail")
///         .on("mail.send")
///         .step(Step::new("send").effect(Effect::AtMostOnce)),
/// )?;
/// engine.emit("mail.send", b"")?;
/// engine.run_until_idle()?;
/// assert_eq!(engine.dead_letters().list()?[0].kind, DeadLetterKind::EffectUnknown);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DeadLetterKind {
    /// A step failed for good, with nothing to compensate: a permanent
    /// error, its attempts used up, a poison task or the zombie cap. A
    /// started at-most-once step that is a poison task or meets the zombie
    /// cap is [`EffectUnknown`](Self::EffectUnknown) instead.
    StepFailed,
    /// A compensation failed for good. A replay runs the compensations left.
    CompensationFailed,
    /// An [`Effect::AtMostOnce`](crate::Effect::AtMostOnce) step may have
    /// run, and its outcome is unknown: the engine stopped or its worker was
    /// replaced before its result was recorded, its last replacement made it
    /// a poison task or met the zombie cap, or its handler panicked or
    /// returned [`StepError::unknown`]. Its effect record was written, so it
    /// may also never have started. The attempt that started may still be
    /// running, and make the effect after the letter was written: a handler
    /// taken away at its timeout keeps running, and so does a remote worker
    /// cut off from the engine or outliving it. Once that worker has
    /// stopped, find out whether the effect happened, then replay the run
    /// (the step runs again) or discard it. A replay is refused with
    /// [`DeadLetterError::StillRunning`] while the engine knows the attempt
    /// runs: in this process, or on a remote worker's open connection. It
    /// does not know of one on a connection that was lost, or from before a
    /// restart. The letter names this step even when another step's failure
    /// ended the run.
    EffectUnknown,
    /// An [`Effect::AtMostOnce`](crate::Effect::AtMostOnce) step's effect
    /// record was written, and its run ended by intent before a result was
    /// recorded: it was cancelled, or compensated for another step's
    /// failure. The run keeps its end, `Cancelled` or `Compensated`, and
    /// this letter is listed beside it. It is written once the step
    /// settles: its attempt succeeded after the end (the effect happened,
    /// and was not undone), or it was taken away, its handler said it does
    /// not know, or the process ended (the effect may have happened). An
    /// attempt that failed cleanly leaves no letter. The step's
    /// compensation, if it has one, did not run.
    ///
    /// One case gets no letter: a success while the cancelled run still
    /// runs its compensations, when the pipeline compensates on cancel
    /// ([`Pipeline::compensate_on_cancel`](crate::Pipeline::compensate_on_cancel))
    /// and gives the step a compensation. The success is recorded with the
    /// step's output, wherever the step ran; the step counts as done, and
    /// its compensation runs once the compensation in flight has ended,
    /// given that output. The walk does not wait for the step: if its last
    /// compensation ends first, the step gets this letter, so the outcome
    /// depends on which comes first. A run already in the dead letters
    /// keeps its letter, and this version's replay of it does not
    /// compensate the step. Settle such letters before going back to 0.7.2
    /// or older: there a replay of the run takes the step as done and
    /// compensates it, and a compaction there can have the same effect
    /// here. A compensation an older version recorded for the step settles
    /// it.
    ///
    /// Check whether the effect
    /// happened and undo it if needed, then discard the letter; a replay
    /// is refused with [`DeadLetterError::EndedByIntent`], since running
    /// the step again would undo the run's end. The letter names each such
    /// step of the run that has settled;
    /// [`RunDetail::unsettled`](crate::RunDetail::unsettled) lists those and
    /// the ones still in flight. A discard settles the steps the letter
    /// names, for good, and one still in flight gets a letter of its own.
    /// Its run is
    /// kept, with its steps' records, until every such step is settled. A
    /// remote step in flight when a cancel ends its run at once is told to
    /// stop and its result is refused from then on: its letter says it may
    /// have run, even if its handler then fails cleanly or had not started.
    /// A connected engine (feature `remote`) sees such a letter as
    /// `EffectUnknown`, which older connected processes can read; its
    /// reason and the refused replay say which it is. Since 0.7.3.
    EffectUnsettled,
}

/// What shutdown left behind.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::memory()?;
/// let report = engine.shutdown(std::time::Duration::from_secs(1))?;
/// assert_eq!(report.busy_workers, 0);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShutdownReport {
    /// Workers still inside a handler when the deadline passed. Their tasks
    /// resume at the next open; whatever they return now is not recorded.
    pub busy_workers: usize,
    /// Workers the monitor had abandoned (frozen, stalled or timed out)
    /// whose handlers were still running. They are left to end on their
    /// own; whatever they return is refused.
    pub abandoned_workers: usize,
    /// Monitor events on their way to the watchers that were not delivered
    /// when the deadline passed, the one a sink was still busy with
    /// included. They are delivered while the program runs on, and lost if
    /// it exits.
    pub undelivered_events: usize,
}

type OpenFn = Box<
    dyn FnOnce(
            LedgerConfig,
            Option<Arc<crate::seal::Sealer>>,
            &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
        ) -> Result<(Ledger, Recovered), OpenError>
        + Send,
>;

enum Backend {
    Memory,
    Dir(PathBuf),
    Store(OpenFn),
}

/// Configures an engine.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use events_io::{Engine, Policy, Retry};
///
/// let engine = Engine::builder()
///     .memory()
///     .workers(4)
///     .max_in_flight(10_000)
///     .dedupe_window(Duration::from_secs(3600))
///     .policy(Policy::new().retries(Retry::attempts(3)))
///     .build()?;
/// engine.shutdown(Duration::from_secs(1))?;
/// # Ok(()) }
/// ```
pub struct Builder {
    backend: Backend,
    standby: bool,
    workers: Option<usize>,
    inline: bool,
    max_in_flight: usize,
    /// The default per-tenant limit, and the tenants with limits of their
    /// own (D-065).
    tenant_quota: Option<usize>,
    tenant_quotas: Vec<(String, usize)>,
    dedupe_window: Duration,
    compact_after: u64,
    policy: Policy,
    ledger: LedgerConfig,
    health_every: Duration,
    zombie_cap: usize,
    crash_window: Duration,
    /// The inline runner marks suspects as the workers do, for the tests
    /// that drive the marks by hand.
    #[cfg(test)]
    inline_marks: bool,
    /// The open stops after the ledger wrote its epoch and before the
    /// slot file is read, as when the process dies there.
    #[cfg(test)]
    dies_before_slots: bool,
    retention: Duration,
    history: usize,
    database: Option<Arc<dyn crate::Database>>,
    notify: Option<crate::steps::notify::Target>,
    /// The SMTP server of email steps, and the `Message-ID` domain.
    #[cfg(feature = "email")]
    smtp: Option<(smtp_net::Server, Box<str>)>,
    /// The seal keys, by id (D-062).
    #[cfg(feature = "seal")]
    seal_keys: Vec<(u32, crypt_io::Zeroizing<[u8; crate::seal::SEAL_KEY_LEN]>)>,
    /// The key of the ids sent to third parties (D-058).
    #[cfg(any(feature = "email", feature = "http"))]
    wire_key: Option<crate::steps::wire::WireKey>,
    /// How HTTP steps send.
    #[cfg(feature = "http")]
    http: Option<crate::steps::http_send::HttpConfig>,
    /// Where security events go.
    #[cfg(any(feature = "http", feature = "remote"))]
    security: Option<Arc<dyn crate::steps::security::SecuritySink>>,
    /// The address to listen for links on (remote mode, D-069).
    #[cfg(feature = "remote")]
    listen: Option<String>,
    /// The keys links may use.
    #[cfg(feature = "remote")]
    peer_keys: Vec<Arc<crate::remote::keys::PeerKey>>,
    /// Whether links may define pipelines.
    #[cfg(feature = "remote")]
    remote_define: bool,
    /// How long generated dedupe keys are kept.
    #[cfg(feature = "remote")]
    resend_window: Duration,
    /// How long a remote worker has to answer a probe.
    #[cfg(feature = "remote")]
    probe_timeout: Duration,
    /// How long a misbehaving remote worker is given no tasks.
    #[cfg(feature = "remote")]
    quarantine_for: Duration,
    /// The door's budget per source address: connections open at once, and
    /// new ones per second.
    #[cfg(feature = "remote")]
    door_budget: (u32, u32),
    /// Tests: any handler may be named before a link serves it, without
    /// listening.
    #[cfg(all(test, feature = "remote"))]
    serve_any: bool,
    /// The engine to connect to instead of owning a ledger (D-071).
    #[cfg(feature = "remote")]
    connect: Option<(Vec<String>, crate::remote::keys::RemoteKey)>,
    /// How long a connected engine's call waits for its reply.
    #[cfg(feature = "remote")]
    remote_timeout: Duration,
    /// The calls made that belong to the engine that owns the ledger, which
    /// a connected engine refuses.
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    owned: Vec<&'static str>,
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let backend = match &self.backend {
            Backend::Memory => "memory".to_owned(),
            Backend::Dir(d) => d.display().to_string(),
            Backend::Store(_) => "store".to_owned(),
        };
        f.debug_struct("Builder")
            .field("backend", &backend)
            .field("standby", &self.standby)
            .field("workers", &self.workers)
            .field("inline", &self.inline)
            .field("max_in_flight", &self.max_in_flight)
            .field("database", &self.database.is_some())
            .field("notify", &self.notify.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            backend: Backend::Memory,
            standby: false,
            workers: None,
            inline: false,
            max_in_flight: 100_000,
            tenant_quota: None,
            tenant_quotas: Vec::new(),
            dedupe_window: Duration::from_secs(24 * 3600),
            compact_after: 256 * 1024 * 1024,
            ledger: LedgerConfig::default(),
            policy: Policy::new(),
            health_every: Duration::from_secs(5),
            zombie_cap: 16,
            crash_window: Duration::from_secs(10),
            #[cfg(test)]
            inline_marks: false,
            #[cfg(test)]
            dies_before_slots: false,
            retention: Duration::from_secs(7 * 24 * 3600),
            history: 10_000,
            database: None,
            notify: None,
            #[cfg(feature = "email")]
            smtp: None,
            #[cfg(any(feature = "email", feature = "http"))]
            wire_key: None,
            #[cfg(feature = "seal")]
            seal_keys: Vec::new(),
            #[cfg(feature = "http")]
            http: None,
            #[cfg(any(feature = "http", feature = "remote"))]
            security: None,
            #[cfg(feature = "remote")]
            listen: None,
            #[cfg(feature = "remote")]
            peer_keys: Vec::new(),
            #[cfg(feature = "remote")]
            remote_define: true,
            #[cfg(feature = "remote")]
            resend_window: Duration::from_secs(15 * 60),
            #[cfg(feature = "remote")]
            probe_timeout: Duration::from_secs(2),
            #[cfg(feature = "remote")]
            quarantine_for: Duration::from_secs(600),
            #[cfg(feature = "remote")]
            door_budget: (
                crate::remote::door::CONNECTIONS,
                crate::remote::door::PER_SECOND,
            ),
            #[cfg(all(test, feature = "remote"))]
            serve_any: false,
            #[cfg(feature = "remote")]
            connect: None,
            #[cfg(feature = "remote")]
            remote_timeout: connected::REMOTE_TIMEOUT,
            owned: Vec::new(),
        }
    }
}

impl Builder {
    /// A durable engine in directory `dir` (created if needed). The default
    /// is memory.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().dir("data/events");
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn dir(mut self, dir: impl AsRef<Path>) -> Self {
        self.owned.push("dir");
        self.backend = Backend::Dir(dir.as_ref().to_path_buf());
        self
    }

    /// Opens [`dir`](Self::dir) in standby mode (D-076): for engines that
    /// take over from one another on shared storage. `build` waits for the
    /// directory's lock, then takes the next term, which fences an engine
    /// still writing the directory after losing its lock (paused, or cut off
    /// from the lock): that engine acknowledges nothing more and fails closed
    /// at its next write, and the new owner replays everything it
    /// acknowledged. Every engine must see the directory at the same path,
    /// on storage where a flushed write is seen by the next open from any
    /// machine (a local disk, or NFS under its close-to-open rule). Off by
    /// default; a directory opened in standby mode is refused without it.
    ///
    /// An engine in standby mode keeps no slot file, so it does not count a
    /// step that ends its own process ([`crash_window`](Self::crash_window)): a
    /// new owner, often on another machine, cannot tell such a death from
    /// the old owner's machine going down.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use std::time::Duration;
    /// let dir = std::env::temp_dir().join(format!("events-io-standby-{}", std::process::id()));
    /// let engine = events_io::Engine::builder()
    ///     .dir(&dir)
    ///     .standby(true)
    ///     .build()?;
    /// engine.shutdown(Duration::from_secs(1))?;
    /// # std::fs::remove_dir_all(&dir)?;
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn standby(mut self, on: bool) -> Self {
        self.owned.push("standby");
        self.standby = on;
        self
    }

    /// An engine whose ledger lives in memory: nothing survives the process.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().memory();
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn memory(mut self) -> Self {
        self.owned.push("memory");
        self.backend = Backend::Memory;
        self
    }

    /// An engine whose ledger lives in any wal-db store (a custom backend, a
    /// replicated log). No directory lock is taken: the store must not be
    /// shared with another engine.
    ///
    /// Compaction frees the log's head only in a store that can drop a
    /// prefix (`WalStore::truncate_before`). wal-db's `MemStore` cannot, so
    /// an engine on it keeps every record it ever wrote in memory; a memory
    /// engine ([`Builder::memory`], the default) uses a store that can.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().ledger_store(wal_db::MemStore::new());
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn ledger_store<S: WalStore + Send + 'static>(mut self, store: S) -> Self {
        self.backend = Backend::Store(Box::new(move |cfg, sealer, apply| {
            Ledger::open_store_sealed(store, cfg, sealer, apply)
        }));
        self
    }

    /// The number of worker threads (default: available parallelism, at
    /// least 2). For a connected engine (feature `remote`), how many tasks
    /// of the handlers it serves it runs at once: the engine sends it no
    /// more than that.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().workers(8);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn workers(mut self, n: usize) -> Self {
        self.workers = Some(n.max(1));
        self
    }

    /// No worker threads: steps run on the caller's thread inside
    /// [`Engine::run_until_idle`], in a deterministic order. For tests and
    /// simulations. A durable inline engine counts no step that ends the
    /// process: it marks no suspect (see [`crash_window`](Self::crash_window)).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().inline();
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn inline(mut self) -> Self {
        self.owned.push("inline");
        self.inline = true;
        self
    }

    /// The most runs in flight at once (default 100,000). Past it, `emit`
    /// returns [`EmitError::Busy`].
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().max_in_flight(1_000);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn max_in_flight(mut self, n: usize) -> Self {
        self.owned.push("max_in_flight");
        self.max_in_flight = n.max(1);
        self
    }

    /// The most runs one tenant may have in flight (no limit by default).
    /// The tenant is the event's `tenant` header; events without one share
    /// the bucket [`NO_TENANT`](crate::NO_TENANT). An emit that would pass
    /// its tenant's limit fails with
    /// [`EmitError::TenantBusy`](crate::EmitError::TenantBusy), checked with
    /// `max_in_flight` before anything is written. Runs no emit asked for
    /// (follow-ups, cron ticks, dead-letter replays) count under their own
    /// event's tenant but are never refused. A limit below 1 is 1.
    ///
    /// # Examples
    ///
    /// ```
    /// let engine = events_io::Engine::builder().inline().tenant_quota(2).build()?;
    /// engine.on("job.queued", |_ctx| Ok(()))?;
    /// for _ in 0..2 {
    ///     engine.emit_with("job.queued", b"").header("tenant", b"acme").send()?;
    /// }
    /// let third = engine.emit_with("job.queued", b"").header("tenant", b"acme").send();
    /// assert!(matches!(third, Err(events_io::EmitError::TenantBusy { .. })));
    /// engine.run_until_idle()?;
    /// engine.emit_with("job.queued", b"").header("tenant", b"acme").send()?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn tenant_quota(mut self, n: usize) -> Self {
        self.owned.push("tenant_quota");
        self.tenant_quota = Some(n.max(1));
        self
    }

    /// A limit of its own for one tenant, over
    /// [`tenant_quota`](Self::tenant_quota) (which need not be set: other
    /// tenants then have no limit). `name` is the `tenant` header's value,
    /// at most 128 bytes, or [`NO_TENANT`](crate::NO_TENANT) for events
    /// without one. A limit below 1 is 1.
    ///
    /// # Errors
    ///
    /// [`build`](Self::build) fails with [`OpenError::InvalidConfig`] for a
    /// name over 128 bytes or one given twice.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder()
    ///     .tenant_quota(1_000)
    ///     .tenant_quota_for("acme", 10_000)
    ///     .tenant_quota_for(events_io::NO_TENANT, 100);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn tenant_quota_for(mut self, name: &str, n: usize) -> Self {
        self.owned.push("tenant_quota_for");
        self.tenant_quotas.push((name.to_owned(), n.max(1)));
        self
    }

    /// How long a dedupe key is remembered (default 24 hours).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().dedupe_window(std::time::Duration::from_secs(60));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn dedupe_window(mut self, window: Duration) -> Self {
        self.owned.push("dedupe_window");
        self.dedupe_window = window;
        self
    }

    /// The ledger size that starts a compaction (default 256 MiB). A
    /// compaction also waits until the ledger has doubled since the last
    /// one, so at least half of what it drops is history.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().compact_after(64 * 1024 * 1024);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn compact_after(mut self, bytes: u64) -> Self {
        self.owned.push("compact_after");
        self.compact_after = bytes.max(4096);
        self
    }

    /// Step settings for every pipeline (a pipeline's policy and a step's
    /// own settings override it).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Policy, Retry};
    /// let b = events_io::Engine::builder().policy(Policy::new().retries(Retry::attempts(2)));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn policy(mut self, policy: Policy) -> Self {
        self.owned.push("policy");
        self.policy = policy.over(&self.policy);
        self
    }

    /// The default step timeout ([`Policy::timeout`], default 5 minutes).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().step_timeout(std::time::Duration::from_secs(60));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn step_timeout(mut self, d: Duration) -> Self {
        self.owned.push("step_timeout");
        self.policy = self.policy.timeout(d);
        self
    }

    /// The default heartbeat timeout ([`Policy::heartbeat_timeout`],
    /// default 15 seconds).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().heartbeat_timeout(std::time::Duration::from_secs(30));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn heartbeat_timeout(mut self, d: Duration) -> Self {
        self.owned.push("heartbeat_timeout");
        self.policy = self.policy.heartbeat_timeout(d);
        self
    }

    /// The default stall timeout ([`Policy::stall_timeout`], default 60
    /// seconds).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().stall_timeout(std::time::Duration::from_secs(120));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn stall_timeout(mut self, d: Duration) -> Self {
        self.owned.push("stall_timeout");
        self.policy = self.policy.stall_timeout(d);
        self
    }

    /// The default replacement limit ([`Policy::max_replacements`], default
    /// 3).
    ///
    /// A step that ends the engine's own process early in its run, every
    /// time, is dead-lettered after twice this many deaths plus 3: 3 with
    /// 0, 5 with 1, 9 with the default 3. Only a death while it holds the
    /// alone mark counts ([`crash_window`](Self::crash_window)), and a
    /// life without the mark follows each one.
    ///
    /// This is also the control for a step that causes its own memory
    /// shortage: if the process is killed for it while the step holds the
    /// mark, the death counts, and the step can be dead-lettered. Raise
    /// this to give such a step more lives. A dead letter can always be
    /// replayed ([`DeadLetters::replay`]).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().max_replacements(5);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn max_replacements(mut self, n: u32) -> Self {
        self.owned.push("max_replacements");
        self.policy = self.policy.max_replacements(n);
        self
    }

    /// How often the monitor checks the engine's health while work is in
    /// flight (default 5 seconds; at least 10 ms): steps the ledger says run
    /// but no worker holds, the health of the engine's parts. An idle
    /// engine makes no checks.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().health_every(std::time::Duration::from_secs(1));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn health_every(mut self, d: Duration) -> Self {
        self.owned.push("health_every");
        self.health_every = d.max(Duration::from_millis(10));
        self
    }

    /// The most abandoned workers left running at once (default 16). A
    /// worker frozen, stalled or timed out inside its handler cannot be
    /// stopped, only left behind; past this many, a step fenced that way
    /// goes to the dead-letter queue instead of a new worker, and no new
    /// worker starts until abandoned ones end.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().zombie_cap(4);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn zombie_cap(mut self, n: usize) -> Self {
        self.owned.push("zombie_cap");
        self.zombie_cap = n;
        self
    }

    /// How long a suspect step holds the alone mark at most, from its
    /// handler's start (default 10 seconds; at least 1 second).
    ///
    /// Only the time in the condition and the handler is watched. An
    /// at-most-once step is not watched while its effect record is written
    /// to the disk, between its condition and its handler, so a death in
    /// that wait is not counted against it; a marked step keeps its mark,
    /// and its window starts with its handler.
    ///
    /// **A crash later in a step's run than this less 2 seconds is not
    /// counted.** With the default, a step that ends the process after
    /// about 8 s, such as one whose memory runs out after 30 s, runs again
    /// at every start, as on 0.7.1. The `local alone` health part names it,
    /// with the age of its last death, while it runs. It does so too while
    /// the step waits beside a suspect that can be marked. A larger window
    /// catches it. A step that itself causes the memory shortage can be
    /// dead-lettered, if the kill lands while it holds the mark:
    /// [`max_replacements`](Self::max_replacements) is the control for that.
    ///
    /// A durable engine notes the step each local worker runs in a small
    /// file in its ledger directory, `slots`, with how long the process had
    /// lived when the step started. When the process ends without
    /// [`Engine::shutdown`] or a drop, each step that was running gains a
    /// suspicion, however soon after its start the process ended; a step
    /// with two is a suspect. A return, or progress (a checkpoint with new
    /// data, or a sub-task recorded for the first time), takes all its
    /// suspicions away. Back up and restore `slots` together with the
    /// ledger's `log/`, or delete it, which only forgets suspicions.
    ///
    /// An engine built with [`inline`](Self::inline) marks no suspect: it
    /// has no monitor to end a window, so its suspects run at once and its
    /// crashes are not counted, as on 0.7.1.
    ///
    /// Each life of the process marks suspects or is free. A life with no
    /// suspect is free. A life that marked is followed by one free life if
    /// it ended uncleanly, and by two if no suspect got the mark; two
    /// marking lives in a row that each left a suspect waiting, or stopped
    /// cleanly after a suspect got the mark, are followed by one. In a free life suspects run at once, unmarked, and
    /// nothing is counted. A short clean life, such as a check, that marked
    /// nobody and left nobody waiting changes nothing: it uses up no free
    /// life, and does not restart the row of lives that left a suspect
    /// waiting.
    ///
    /// In a marking life, suspects wait until this process has lived
    /// longer than the last four that ended uncleanly (the longest, plus a
    /// tenth, plus 2 seconds; 10 seconds to 10 minutes). After a clean stop
    /// they wait for nothing, if that life lasted at least 2 seconds longer
    /// than the longest of those four, whose ages are saved once a second;
    /// a shorter clean life, such as a check or a migration that opens the
    /// directory and shuts down, keeps the wait. A longer one waives it even
    /// if the application then dies on its own in a suspect's window, and
    /// that death counts. When no suspect could get the mark in a life,
    /// there is no wait: a step whose last crash came late is started at
    /// once and not counted. Nothing else waits. Then each suspect whose
    /// last death came no later in its run than this window less 2 seconds
    /// gets the mark in turn, the least recently marked first: it runs
    /// beside the other handlers, its slot marked, for this window at most.
    /// The next gets the mark when it returns, makes progress, a verdict
    /// takes it away, or its window ends. The rest then start together,
    /// unmarked.
    ///
    /// A death while a suspect holds the mark is counted, as a
    /// [`Verdict::Crashed`], against [`Policy::max_replacements`]: an
    /// abort, and also a kill from outside that lands then. An application
    /// that dies by itself at every start can get a healthy step
    /// dead-lettered; a replay after the repair brings it back. No suspect gets
    /// the mark while an abandoned handler still runs, while another
    /// durable engine is open in the same process, on a worker that has no
    /// slot in the file, with counting off, or once `shutdown` has begun;
    /// suspects then run at once. A second durable engine opened even for a
    /// moment while suspects wait ends marking for that whole life.
    ///
    /// A crasher that arrives in a life after its marks are over is not
    /// counted, as on 0.7.1. The marks end before it arrives only when a
    /// waiting suspect is too late for the window, and only where no quiet
    /// wait holds them open: after a clean stop of a life at least 2 seconds
    /// longer than the last unclean ones, or more than 10 minutes in. Nor
    /// is a crasher in an application that never outlives the quiet wait,
    /// dying on its own or stopping cleanly before it ends.
    ///
    /// Compared with 0.7.1, which counts no such death, a healthy step is
    /// very rarely worse off, and then it can be replayed from the dead
    /// letters. In a model of an application killed at random about every
    /// 60 seconds, about 3 in 1,000 healthy steps of 300 seconds were
    /// dead-lettered, and none of 30 or 120 seconds.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().crash_window(std::time::Duration::from_secs(60));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn crash_window(mut self, d: Duration) -> Self {
        self.owned.push("crash_window");
        self.crash_window = d.max(Duration::from_secs(1));
        self
    }

    /// How long completed runs stay readable through
    /// [`Monitor::run`] (default 7 days), up to [`history`](Self::history)
    /// runs. They are kept without their outputs and payloads, and carried
    /// across compactions and restarts.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().retention(std::time::Duration::from_secs(3600));
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn retention(mut self, d: Duration) -> Self {
        self.owned.push("retention");
        self.retention = d;
        self
    }

    /// The most completed runs kept for [`Monitor::run`] (default 10,000;
    /// 0 keeps none).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().history(100_000);
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn history(mut self, runs: usize) -> Self {
        self.owned.push("history");
        self.history = runs;
        self
    }

    /// The inline runner marks suspects, as the workers do, for the tests
    /// that drive the marks by hand. Its windows never end early and the
    /// header's age stands still while a step runs, so outside the tests
    /// an inline engine marks no one.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn inline_marks(mut self) -> Self {
        self.owned.push("inline_marks");
        self.inline_marks = true;
        self
    }

    /// The open fails after the ledger wrote its epoch and before the slot
    /// file is read or rewritten, as when the process dies there.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn dies_before_slots(mut self) -> Self {
        self.dies_before_slots = true;
        self
    }

    /// Segments of `bytes` for a directory ledger, so a test reaches
    /// segment boundaries and drops whole segments at compaction.
    #[cfg(all(test, any(outage, not(events_io_loom))))]
    pub(crate) fn segment_size(mut self, bytes: u64) -> Self {
        self.owned.push("segment_size");
        self.ledger.segment_size = bytes;
        self
    }

    /// Sets where [`Step::db_write`](crate::Step::db_write) steps apply
    /// their writes. Without it, defining such a step is refused.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Engine, MemoryDatabase};
    /// let engine = Engine::builder().inline().database(MemoryDatabase::new()).build()?;
    /// # Ok::<(), events_io::OpenError>(())
    /// ```
    #[must_use]
    pub fn database(mut self, db: impl crate::Database) -> Self {
        self.owned.push("database");
        self.database = Some(Arc::new(db));
        self
    }

    /// Sets where [`Step::notify`](crate::Step::notify) steps hand their
    /// notifications. Replaces an earlier
    /// [`notify_topic`](Self::notify_topic). Without either, defining such
    /// a step is refused.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, Notification, Notifier, NotifyError};
    /// struct Quiet;
    /// impl Notifier for Quiet {
    ///     fn notify(&self, _: &Notification, _: &IdempotencyKey) -> Result<(), NotifyError> {
    ///         Ok(())
    ///     }
    /// }
    /// let engine = events_io::Engine::builder().inline().notifier(Quiet).build()?;
    /// # Ok::<(), events_io::OpenError>(())
    /// ```
    #[must_use]
    pub fn notifier(mut self, notifier: impl crate::Notifier) -> Self {
        self.owned.push("notifier");
        self.notify = Some(crate::steps::notify::Target::Notifier(Arc::new(notifier)));
        self
    }

    /// Makes [`Step::notify`](crate::Step::notify) steps send their
    /// notifications as events on `topic`, through the step's outbox:
    /// exactly once, for pipelines of this engine to deliver. The event's
    /// payload is the encoded [`Notification`](crate::Notification).
    /// Replaces an earlier [`notifier`](Self::notifier).
    ///
    /// # Errors
    ///
    /// [`build`](Self::build) fails with [`OpenError::InvalidConfig`] if
    /// `topic` is not a valid topic.
    ///
    /// # Examples
    ///
    /// ```
    /// let engine = events_io::Engine::builder().inline().notify_topic("notify.out").build()?;
    /// # Ok::<(), events_io::OpenError>(())
    /// ```
    #[must_use]
    pub fn notify_topic(mut self, topic: &str) -> Self {
        self.owned.push("notify_topic");
        self.notify = Some(crate::steps::notify::Target::Topic(topic.into()));
        self
    }

    /// Sets the SMTP server [`Step::email`](crate::Step::email) steps send
    /// through (feature `email`), and the domain on the right of every
    /// `Message-ID` they send. The server comes from code, never from a
    /// pipeline file, so its credentials stay with the application.
    ///
    /// The engine keeps one connection pool for the server, with up to one
    /// connection per worker (at most 64). A server whose timeouts set no
    /// total gets a total of 60 seconds per send; keep the total under the
    /// step's timeout (five minutes by default), so a slow server fails the
    /// send before the step is fenced. Email steps also need
    /// [`wire_key`](Self::wire_key).
    ///
    /// # Errors
    ///
    /// [`build`](Self::build) fails with [`OpenError::InvalidConfig`] if the
    /// domain is not a domain name, or the server's settings are not valid.
    ///
    /// # Examples
    ///
    /// ```
    /// let relay = smtp_net::Server::starttls("smtp.example.com").login("no-reply@example.com", "app-password");
    /// let engine = events_io::Engine::builder()
    ///     .inline()
    ///     .smtp(relay, "example.com")
    ///     .wire_key(&[7; events_io::WIRE_KEY_LEN])
    ///     .build()?;
    /// # Ok::<(), events_io::OpenError>(())
    /// ```
    #[cfg(feature = "email")]
    #[must_use]
    pub fn smtp(mut self, server: smtp_net::Server, message_id_domain: &str) -> Self {
        self.owned.push("smtp");
        self.smtp = Some((server, message_id_domain.into()));
        self
    }

    /// Sets the wire key (feature `email` or `http`): the secret the ids
    /// sent to third parties are derived under, such as an email's
    /// `Message-ID` or an HTTP request's `Idempotency-Key`, so the raw
    /// idempotency key, which holds the run id, never leaves the process. Each id is keyed BLAKE3 over the key and the destination:
    /// the same on every retry, and different at each destination.
    ///
    /// The engine keeps a copy that is wiped when the engine is dropped;
    /// wipe the caller's copy once it is set. Load it from the
    /// application's secret store; events-io never reads it from a file and
    /// never makes one up. Steps that send ids are refused at definition
    /// without it.
    ///
    /// Changing the wire key changes the ids of runs still in flight, so
    /// their retries may arrive as new messages at a target that honours
    /// the id. Change it only with no runs in flight.
    ///
    /// # Examples
    ///
    /// ```
    /// let key = [7u8; events_io::WIRE_KEY_LEN]; // from the secret store
    /// let builder = events_io::Engine::builder().wire_key(&key);
    /// ```
    #[cfg(any(feature = "email", feature = "http"))]
    #[must_use]
    pub fn wire_key(mut self, key: &[u8; crate::steps::wire::WIRE_KEY_LEN]) -> Self {
        self.owned.push("wire_key");
        self.wire_key = Some(crate::steps::wire::WireKey::new(key));
        self
    }

    /// Adds a seal key (feature `seal`): 32 bytes from the application's
    /// secret store, under a numeric id of the application's choice. The
    /// key with the highest id seals; every key given opens, so a ledger
    /// sealed under an older key still opens after a new one is added. A
    /// compaction restates everything under the newest key, after which an
    /// older key can be dropped. Keys are held in crypt-io's wiping types
    /// and never read from a pipeline file (D-062).
    ///
    /// # Errors
    ///
    /// [`build`](Self::build) fails with [`OpenError::InvalidConfig`] when
    /// one id is given twice, and with [`OpenError::UnknownSealKey`] when
    /// the ledger holds an entry sealed under a key not given.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Engine, Pipeline, Step};
    /// let key = [7u8; events_io::SEAL_KEY_LEN]; // from the secret store
    /// let engine = Engine::builder().inline().seal_key(1, &key).build()?;
    /// engine.handler("pay", |_ctx| Ok(()))?;
    /// engine.pipeline(Pipeline::new("payroll").on("salary.paid").sealed(true).step(Step::new("pay")))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[cfg(feature = "seal")]
    #[must_use]
    pub fn seal_key(mut self, id: u32, key: &[u8; crate::seal::SEAL_KEY_LEN]) -> Self {
        self.owned.push("seal_key");
        self.seal_keys.push((id, crypt_io::Zeroizing::new(*key)));
        self
    }

    /// Sets how [`Step::http`](crate::Step::http) steps send (feature
    /// `http`): the destination check, the total timeout, the response cap,
    /// trust anchors and credentials. HTTP steps also need
    /// [`security_sink`](Self::security_sink) and
    /// [`wire_key`](Self::wire_key).
    ///
    /// # Errors
    ///
    /// [`build`](Self::build) fails with [`OpenError::InvalidConfig`] when a
    /// setting is out of range (see [`HttpConfig`](crate::HttpConfig)).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use events_io::{HttpConfig, SecurityLog};
    /// let engine = events_io::Engine::builder()
    ///     .inline()
    ///     .http(HttpConfig::new())
    ///     .security_sink(Arc::new(SecurityLog::new()))
    ///     .wire_key(&[7; events_io::WIRE_KEY_LEN])
    ///     .build()?;
    /// # Ok::<(), events_io::OpenError>(())
    /// ```
    #[cfg(feature = "http")]
    #[must_use]
    pub fn http(mut self, config: crate::steps::http_send::HttpConfig) -> Self {
        self.owned.push("http");
        self.http = Some(config);
        self
    }

    /// Sets where security events go (feature `http` or `remote`): each
    /// destination an HTTP step refuses, each link refused, and each
    /// pipeline a link defines is reported here as a
    /// [`SecuritySignal`](crate::SecuritySignal), as well as to the
    /// monitor. HTTP steps cannot be defined, and an engine cannot listen,
    /// without one, so a refusal is never only a local record (PLAN-0.5
    /// D-h).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// let log = Arc::new(events_io::SecurityLog::new());
    /// let builder = events_io::Engine::builder().security_sink(log.clone());
    /// # let _ = builder;
    /// ```
    #[cfg(any(feature = "http", feature = "remote"))]
    #[must_use]
    pub fn security_sink(mut self, sink: Arc<dyn crate::steps::security::SecuritySink>) -> Self {
        self.owned.push("security_sink");
        self.security = Some(sink);
        self
    }

    /// Listens for links on `addr` (feature `remote`): processes holding
    /// one of the [`peer_key`](Self::peer_key)s connect, prove their key,
    /// and emit or define over a sealed link, within the key's rights. It
    /// needs at least one peer key and a
    /// [`security_sink`](Self::security_sink), since every refused link is
    /// reported there. The listener starts once the engine has recovered,
    /// and stops first when it shuts down.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use events_io::{Engine, PeerKey, Rights, SecurityLog};
    /// let secret = [7u8; 32];
    /// let engine = Engine::builder()
    ///     .listen("127.0.0.1:0")
    ///     .peer_key(PeerKey::new("web", 1, &secret).rights(Rights::EMIT))
    ///     .security_sink(Arc::new(SecurityLog::new()))
    ///     .build()?;
    /// assert_eq!(engine.listening().len(), 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn listen(mut self, addr: &str) -> Self {
        self.owned.push("listen");
        self.listen = Some(addr.to_owned());
        self
    }

    /// Adds a key links may connect with (feature `remote`); its rights say
    /// what a link holding it may do. Key ids are unique.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Engine, PeerKey, Rights};
    /// let b = Engine::builder()
    ///     .peer_key(PeerKey::new("web", 1, &[7u8; 32]).rights(Rights::EMIT | Rights::DEFINE));
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn peer_key(mut self, key: crate::remote::keys::PeerKey) -> Self {
        self.owned.push("peer_key");
        self.peer_keys.push(Arc::new(key));
        self
    }

    /// Whether links may define pipelines (feature `remote`; default
    /// `true`). A key needs [`Rights::DEFINE`](crate::Rights::DEFINE) as
    /// well, and every define from a link is recorded with its key and
    /// reported as a `remote.define` security signal. With `false`, a
    /// define from a link is refused and reported.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().remote_define(false);
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn remote_define(mut self, on: bool) -> Self {
        self.owned.push("remote_define");
        self.remote_define = on;
        self
    }

    /// How long the dedupe keys a connected process generates for unkeyed
    /// emits are kept (feature `remote`; default 15 minutes, never longer
    /// than [`dedupe_window`](Self::dedupe_window)). A resend after a lost
    /// reply must arrive inside it to be recognized; the keys have a window
    /// of their own so unkeyed remote emits do not fill the dedupe table for
    /// the whole dedupe window.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder()
    ///     .remote_resend_window(std::time::Duration::from_secs(300));
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn remote_resend_window(mut self, window: Duration) -> Self {
        self.owned.push("remote_resend_window");
        self.resend_window = window;
        self
    }

    /// How long a remote worker has to answer a probe (feature `remote`;
    /// default 2 seconds). When a task's lease lapses (its worker sent
    /// nothing for the step's heartbeat timeout), the engine asks the
    /// worker's connection which tasks it runs: a task it runs is judged
    /// `Frozen`, one it does not `Lost`, and no answer in time `Dead`, which
    /// also closes the connection. Each verdict sends the step again.
    ///
    /// A worker whose process stands still for longer than this just after a
    /// handler's window lapsed is judged `Dead` though it is alive: on a
    /// slow or overcommitted machine (a shared virtual machine, a container
    /// with a small CPU share, a laptop under load), a pause of a few
    /// seconds is enough at the default. A supervisor then kills that
    /// worker. On such machines, raise this to well above the longest pause
    /// the workers see (5 to 10 seconds), and give steps heartbeat windows
    /// that leave room for it too.
    ///
    /// A short break in the network is judged by the window, not by this: a
    /// worker gives up on a link after 3 heartbeats of silence (3 s at the
    /// default 1 s) and dials again, and a lease that lapses while its
    /// connection is closed is judged `Dead` without a probe. So a step
    /// whose heartbeat window is shorter than about 3 link heartbeats plus
    /// a reconnect is judged `Dead` by a short network break, whatever this
    /// is set to.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().probe_timeout(std::time::Duration::from_secs(5));
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn probe_timeout(mut self, d: Duration) -> Self {
        self.owned.push("probe_timeout");
        self.probe_timeout = d.max(Duration::from_millis(1));
        self
    }

    /// How long a misbehaving remote worker is given no tasks (feature
    /// `remote`; default 10 minutes). A worker misbehaves when three of its
    /// failed attempts were followed by a success on another worker before
    /// it succeeded itself, as a local worker is retired for (it is
    /// reported as `MonitorEvent::WorkerRetired` with `Verdict::Misbehaving`).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().quarantine_for(std::time::Duration::from_secs(60));
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn quarantine_for(mut self, d: Duration) -> Self {
        self.owned.push("quarantine_for");
        self.quarantine_for = d;
        self
    }

    /// The door's budget per source address (feature `remote`): at most
    /// `connections` open at once and `per_second` new ones each second, in
    /// bursts of up to `connections` (default 256 and 50, so a fleet of 256
    /// workers on one host reconnects at once). An address prefix (an IPv4
    /// /24, an IPv6 /48) gets four times the connections and ten times the
    /// rate. A connection over budget is refused before any byte is read.
    /// Zero counts as one.
    ///
    /// # Examples
    ///
    /// ```
    /// // Up to 1,000 workers behind one address.
    /// let b = events_io::Engine::builder().door_budget(1_000, 100);
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn door_budget(mut self, connections: u32, per_second: u32) -> Self {
        self.owned.push("door_budget");
        self.door_budget = (connections.max(1), per_second.max(1));
        self
    }

    /// The link settings, checked before the ledger opens.
    #[cfg(feature = "remote")]
    #[allow(clippy::type_complexity)]
    fn link(
        &self,
    ) -> Result<
        Option<(
            crate::remote::listen::Config,
            Arc<dyn crate::steps::security::SecuritySink>,
        )>,
        OpenError,
    > {
        let Some(addr) = &self.listen else {
            return Ok(None);
        };
        let invalid = |reason: String| OpenError::InvalidConfig {
            what: "listen",
            reason,
        };
        let Some(sink) = self.security.clone() else {
            return Err(invalid(
                "an engine that listens needs a security sink: refused links are reported there"
                    .to_owned(),
            ));
        };
        let config = crate::remote::listen::Config {
            addr: addr.clone(),
            keys: self.peer_keys.clone(),
            define: self.remote_define,
            heartbeat: crate::remote::listen::HEARTBEAT,
            door: crate::remote::door::DoorConfig {
                connections: self.door_budget.0,
                per_second: self.door_budget.1,
                ..crate::remote::door::DoorConfig::default()
            },
            jobs: crate::remote::listen::JOBS,
            hello_timeout: crate::remote::listen::HELLO_TIMEOUT,
            resend: self.resend_window,
        };
        config.check().map_err(invalid)?;
        Ok(Some((config, sink)))
    }

    /// Tests: pipelines may name any handler for a link to serve, without
    /// listening (the model test drives links on the simulated network).
    #[cfg(all(test, feature = "remote"))]
    #[must_use]
    pub(crate) fn serve_any(mut self) -> Self {
        self.serve_any = true;
        self
    }

    /// Connects to the engine at `addrs` (tried in turn) with `key`,
    /// instead of owning a ledger (feature `remote`, D-071). The engine built
    /// is the same type, and every call goes over the link: emits, pipeline
    /// definitions, the monitor, cancels and dead letters. Handlers it
    /// registers are served to the engine that owns the ledger, which pushes
    /// their tasks here to run on [`workers`](Self::workers) threads (D-072),
    /// so a local application goes remote by changing this one builder line.
    ///
    /// Calls that belong to the engine that owns the ledger are refused: at
    /// build for the builder's (`InvalidConfig { what: "connect" }`), and at
    /// the call for the engine's (`NotOwner`). `build` does not wait for the
    /// link: the first call does, up to
    /// [`remote_timeout`](Self::remote_timeout).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use events_io::{Engine, PeerKey, RemoteKey, Rights, SecurityLog};
    /// let secret = [7u8; 32];
    /// // The engine that owns the ledger.
    /// let owner = Engine::builder()
    ///     .memory()
    ///     .listen("127.0.0.1:0")
    ///     .peer_key(PeerKey::new("app", 1, &secret).rights(Rights::ALL))
    ///     .security_sink(Arc::new(SecurityLog::new()))
    ///     .build()?;
    /// let addr = owner.listening()[0].to_string();
    /// // Another process: the same calls, over the link.
    /// let app = Engine::builder()
    ///     .connect(&[&addr], RemoteKey::new(1, &secret))
    ///     .build()?;
    /// app.handler("greet", |ctx| {
    ///     ctx.set_output(b"hello")?;
    ///     Ok(())
    /// })?;
    /// app.pipeline(
    ///     events_io::Pipeline::new("hi")
    ///         .on("user.joined")
    ///         .step(events_io::Step::new("greet")),
    /// )?;
    /// let run = app.emit("user.joined", b"ada")?.runs[0];
    /// # let start = std::time::Instant::now();
    /// # while app.monitor().run(run)?.ok_or("no run")?.status == events_io::RunStatus::Running
    /// #     && start.elapsed() < std::time::Duration::from_secs(10)
    /// # {
    /// #     std::thread::sleep(std::time::Duration::from_millis(5));
    /// # }
    /// assert_eq!(
    ///     app.monitor().run(run)?.ok_or("no run")?.status,
    ///     events_io::RunStatus::Completed
    /// );
    /// app.shutdown(std::time::Duration::from_secs(1))?;
    /// owner.shutdown(std::time::Duration::from_secs(1))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn connect(mut self, addrs: &[&str], key: crate::remote::keys::RemoteKey) -> Self {
        self.connect = Some((addrs.iter().map(|a| (*a).to_owned()).collect(), key));
        self
    }

    /// How long a connected engine's call waits for its reply, reconnects
    /// included (feature `remote`; default 30 seconds); past it the call
    /// fails as unavailable, for an emit `EmitError::Unavailable`. Only for
    /// an engine built with [`connect`](Self::connect).
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder().remote_timeout(std::time::Duration::from_secs(5));
    /// # let _ = b;
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn remote_timeout(mut self, timeout: Duration) -> Self {
        self.remote_timeout = timeout;
        self
    }

    /// Opens the ledger, recovers every run that was in flight, and starts
    /// the engine.
    ///
    /// # Errors
    ///
    /// [`OpenError`]: the directory is held by another engine, the ledger is
    /// damaged or newer than this version, or an operating-system call
    /// failed.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().memory().build()?;
    /// # drop(engine);
    /// # Ok(()) }
    /// ```
    pub fn build(self) -> Result<Engine, OpenError> {
        #[cfg(feature = "remote")]
        if let Some((addrs, key)) = &self.connect {
            if !self.owned.is_empty() {
                return Err(OpenError::InvalidConfig {
                    what: "connect",
                    reason: format!(
                        "{} belong to the engine that owns the ledger, not a connected process",
                        self.owned.join(", ")
                    ),
                });
            }
            if addrs.is_empty() {
                return Err(OpenError::InvalidConfig {
                    what: "connect",
                    reason: "connect needs at least one address".to_owned(),
                });
            }
            let capacity = self.workers.unwrap_or_else(default_workers);
            let capacity = u32::try_from(capacity).unwrap_or(u32::MAX);
            let c = connected::Connected::start(addrs.clone(), key, self.remote_timeout, capacity)
                .map_err(|source| OpenError::Io {
                    context: "start the connected engine's link",
                    source,
                })?;
            return Ok(Engine {
                side: Side::Connected(c),
            });
        }
        #[cfg(feature = "remote")]
        let link = self.link()?;
        #[cfg(feature = "remote")]
        let standby = self.standby;
        let hook = crate::ledger::FailureHook::default();
        let inner = Inner::open(self, hook.clone())?;
        let engine = Engine {
            side: Side::Local(Arc::clone(&inner)),
        };
        #[cfg(feature = "remote")]
        if let Some((config, sink)) = link {
            // On failure the engine is dropped, which shuts it down.
            let listening =
                crate::remote::listen::Listening::start(Arc::downgrade(&inner), &config, sink)
                    .map_err(|reason| OpenError::InvalidConfig {
                        what: "listen",
                        reason,
                    })?;
            *lock(&inner.listening) = Some(listening);
            if standby {
                inner.stop_listening_on_failure(&hook);
            }
        }
        Ok(engine)
    }
}

#[cfg(feature = "remote")]
impl Inner {
    /// In standby mode a failed ledger (most often: another engine took the
    /// directory over) stops the listener, so links fail over to the next
    /// address, the new owner's (D-076).
    fn stop_listening_on_failure(self: &Arc<Self>, hook: &crate::ledger::FailureHook) {
        let weak = Arc::downgrade(self);
        let stop: Box<dyn FnOnce() + Send> = Box::new(move || {
            // Not on the committer thread: the engine may be dropped here,
            // and dropping it joins that thread.
            let _ = std::thread::Builder::new()
                .name("events-io-fenced".into())
                .spawn(move || {
                    if let Some(inner) = weak.upgrade() {
                        let listening = lock(&inner.listening).take();
                        if let Some(mut l) = listening {
                            l.stop(Duration::from_secs(1));
                        }
                    }
                });
        });
        *lock(hook) = Some(stop);
        // Failed before the slot was filled: the committer found it empty.
        // Taking it from the slot keeps it to one run either way.
        if self.ledger.failure().is_some() {
            let stop = lock(hook).take();
            if let Some(f) = stop {
                f();
            }
        }
    }
}

/// Handlers by name, and ready steps waiting for a handler that is not
/// registered yet (after a restart, before the application registers it).
#[derive(Default)]
struct Handlers {
    map: HashMap<Arc<str>, HandlerFn>,
    /// Condition predicates, by name.
    conds: HashMap<Arc<str>, CondFn>,
    /// Ordered by run id, which follows creation order within one open.
    parked: HashMap<Arc<str>, BTreeSet<(RunId, u16)>>,
}

impl Handlers {
    /// The handlers of the built-in steps whose seams are configured.
    fn builtin(b: &mut Builder) -> Result<Self, OpenError> {
        let (database, notify) = (b.database.take(), b.notify.take());
        let mut h = Self::default();
        #[cfg(feature = "http")]
        if let (Some(config), Some(sink), Some(wire)) =
            (b.http.take(), b.security.clone(), b.wire_key.clone())
        {
            let client = crate::steps::http_send::open(config, sink)?;
            h.map.insert(
                Arc::from(crate::steps::HTTP),
                Arc::new(crate::steps::http_send::handler(Arc::new(client), wire)),
            );
        }
        #[cfg(feature = "email")]
        if let (Some((server, domain)), Some(wire)) = (b.smtp.take(), b.wire_key.clone()) {
            let workers = b.workers.unwrap_or(8);
            let smtp = crate::steps::email::open(server, domain, workers)?;
            h.map.insert(
                Arc::from(crate::steps::EMAIL),
                Arc::new(crate::steps::email::handler(Arc::new(smtp), wire)),
            );
        }
        if let Some(db) = database {
            h.map.insert(
                Arc::from(crate::steps::DB_WRITE),
                Arc::new(crate::steps::db::handler(db)),
            );
        }
        if let Some(target) = notify {
            h.map.insert(
                Arc::from(crate::steps::NOTIFY),
                Arc::new(crate::steps::notify::handler(target)),
            );
        }
        Ok(h)
    }
}

// The lock order. A thread takes a lock only while it holds locks of the
// rows above it, or none:
//
//  1. `compacting`, `cron_pass`: each held over waits for the ledger.
//  2. `registry`: never read twice by one thread, since a writer that waits
//     between the two stops the second.
//  3. The ledger's snapshot, held to the end of a compaction.
//  4. `crons`, `dedupe`: never both.
//  5. The shards, several only in `accept`, by index.
//  6. `handlers`: under a shard in a dispatch, under the registry in a load.
//  7. The serving table (feature `remote`), then a connection's arrivals.
//  8. `sealed`, the quota counts, `rng`, `timers`, the queues, and the
//     monitor's `stuck`: nothing is taken under them but a clock's lock.
//  9. The ledger's own: a change of epoch, its state, the stripes by index,
//     the waiters. Its committer takes none of the engine's locks, so an
//     append may wait for it with any of them held.
//
// Taken with none of these held, and none of these taken under them: the
// monitor's `retired`, `workers` (then a slot's lease), `handles` and
// `health` (then the watch queue), and the list of watches. `COUNTING` in
// `alone` comes before that module's other locks, a queue and the monitor's
// wake-up. A watch's callback runs under its own lock alone, and may take any
// of these: that lock is never waited for with one of them held, nor by a
// thread that delivers events.
//
// A guard made inside an expression lives to the end of its statement: to
// the end of the block after `if let` and `match`, and of the whole value in
// a struct expression.
pub(crate) struct Inner {
    ledger: Ledger,
    inline: bool,
    max_in_flight: usize,
    compact_after: u64,
    policy: Policy,
    shards: Box<[Mutex<Shard>]>,
    registry: RwLock<Registry>,
    dedupe: Mutex<Dedupe>,
    handlers: Mutex<Handlers>,
    /// The connections serving handlers, and the tasks out on them (D-072).
    #[cfg(feature = "remote")]
    serving: serving::Serving,
    /// The handler of a task served on a link: never called here.
    #[cfg(feature = "remote")]
    served: HandlerFn,
    /// The handlers a link key may serve, which a pipeline may name before
    /// any worker serves them (D-072).
    #[cfg(feature = "remote")]
    servable: serving::Servable,
    queue: Queue<Task>,
    /// Completions and failures waiting for durability before their acts.
    acts: Queue<Act>,
    /// Shared with the ledger's growth signal, which pokes it.
    timers: Arc<Timers>,
    /// Where each cron-triggered pipeline stands (D-052).
    crons: Mutex<BTreeMap<Arc<str>, CronSlot>>,
    /// One cron pass at a time, so the next deadline set is the latest.
    cron_pass: Mutex<()>,
    ids: IdSource,
    rng: Mutex<Xoshiro256>,
    live: AtomicUsize,
    dead: AtomicUsize,
    state: AtomicU8,
    /// Ledger size after the last compaction.
    compacted_size: AtomicU64,
    /// The letters of at-most-once effects left unsettled by a run's end
    /// by intent that the open found ([`DeadLetterKind::EffectUnsettled`]).
    unsettled_at_open: usize,
    /// How many runs were live when a compaction was last put off because
    /// the ledger was mostly their state; `usize::MAX` for none. Once half
    /// of them have ended, the threshold goes back to `compact_after`.
    deferred_live: AtomicUsize,
    compact_wanted: AtomicBool,
    compacting: Mutex<()>,
    /// How many times compaction was considered, for the tests.
    #[cfg(test)]
    compact_passes: AtomicU64,
    /// How many compactions held emits off, and how long each waits with
    /// them held off after its definitions, for the tests.
    #[cfg(test)]
    held_off: (AtomicU64, AtomicU64),
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// The start of the monotonic clock the monitor and the timers use.
    epoch: Instant,
    /// The monotonic clock less the stretches the whole engine stood still:
    /// what heartbeats, judgments and leases are measured on (D-085).
    running: clock::Running,
    /// Added to the monotonic clock, as Windows adds a sleep, for the tests.
    #[cfg(test)]
    raw_skew: AtomicU64,
    /// The time the machine spent suspended, added to the monotonic clock
    /// for delays and retries (D-084).
    suspended: clock::Suspended,
    /// Added to the wall clock, so a test can set it back or forward.
    #[cfg(test)]
    wall_skew: std::sync::atomic::AtomicI64,
    /// Steps dispatched before the entry that made them ready was durable,
    /// for the tests: dropping the engine fails the test that did it.
    #[cfg(test)]
    pub(crate) early: Mutex<Vec<String>>,
    /// The seal keys, when any are configured (D-062).
    sealer: Option<Arc<crate::seal::Sealer>>,
    /// Per-tenant limits and counts, when any limit is set (D-065).
    quotas: Option<Quotas>,
    /// The pipelines whose latest version is sealed. A leaf lock: nothing
    /// else is locked while it is held.
    sealed: Mutex<std::collections::HashSet<Arc<str>>>,
    /// Whether `sealed` holds any name: the fast path for engines that seal
    /// nothing.
    any_sealed: AtomicBool,
    mon: Monitoring,
    /// The slot file, the suspects and the alone mark (D-088).
    alone: alone::Alone,
    /// The link listener, while the engine listens (D-069).
    #[cfg(feature = "remote")]
    listening: Mutex<Option<crate::remote::listen::Listening>>,
}

/// Where a cron-triggered pipeline stands.
#[derive(Debug, Clone, Copy)]
struct CronSlot {
    /// The last tick recorded, or when the trigger was defined: no tick at
    /// or before it starts a run.
    cursor: u64,
    /// When the engine opened: with [`CatchUp::None`], no tick before it
    /// starts a run.
    floor: u64,
}

/// The event and pipeline engine.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::time::Duration;
/// use events_io::Engine;
///
/// let engine = Engine::memory()?;
/// engine.on("user.signed_up", |ctx| {
///     let _user = ctx.input();
///     Ok(())
/// })?;
/// engine.emit("user.signed_up", br#"{"id":42}"#)?;
/// engine.shutdown(Duration::from_secs(10))?;
/// # Ok(()) }
/// ```
pub struct Engine {
    side: Side,
}

/// The worker threads an engine runs when the builder does not say:
/// available parallelism, at least 2.
fn default_workers() -> usize {
    std::thread::available_parallelism().map_or(2, |n| n.get().max(2))
}

/// Where an engine's core is: in this process, which owns the ledger, or
/// in another one reached over a link (D-071).
#[derive(Clone)]
pub(crate) enum Side {
    Local(Arc<Inner>),
    #[cfg(feature = "remote")]
    Connected(Arc<connected::Connected>),
}

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.side {
            Side::Local(inner) => f
                .debug_struct("Engine")
                .field("inline", &inner.inline)
                .field("live_runs", &inner.live.load(Ordering::Relaxed))
                .field("dead_letters", &inner.dead.load(Ordering::Relaxed))
                .finish_non_exhaustive(),
            #[cfg(feature = "remote")]
            Side::Connected(_) => f
                .debug_struct("Engine")
                .field("connected", &true)
                .finish_non_exhaustive(),
        }
    }
}

impl Engine {
    /// A durable single-node engine in directory `dir`, created if needed.
    /// Takes the directory's lock, recovers every run that was in flight,
    /// and starts dispatching.
    ///
    /// # Errors
    ///
    /// [`OpenError::Locked`] when another engine holds the directory; other
    /// [`OpenError`] variants for damage and I/O failures.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # fn main() -> Result<(), events_io::OpenError> {
    /// let engine = events_io::Engine::open("data/events")?;
    /// # drop(engine);
    /// # Ok(()) }
    /// ```
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, OpenError> {
        Builder::default().dir(dir).build()
    }

    /// An engine over an in-memory ledger: the same engine, but nothing
    /// survives the process. For tests and for work that may be lost.
    ///
    /// # Errors
    ///
    /// [`OpenError::Io`] if a thread cannot be started.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), events_io::OpenError> {
    /// let engine = events_io::Engine::memory()?;
    /// # drop(engine);
    /// # Ok(()) }
    /// ```
    pub fn memory() -> Result<Self, OpenError> {
        Builder::default().build()
    }

    /// A builder for every setting.
    ///
    /// # Examples
    ///
    /// ```
    /// let b = events_io::Engine::builder();
    /// # let _ = b;
    /// ```
    #[must_use]
    pub fn builder() -> Builder {
        Builder::default()
    }

    /// Runs `handler` for every event whose topic matches `pattern`: a
    /// one-step pipeline named `on:<pattern>`. In a connected process
    /// (feature `remote`), the pipeline is defined at the engine and the
    /// handler served from here, as [`Engine::handler`] says.
    ///
    /// # Errors
    ///
    /// [`DefineError`]: the pattern is not valid, `on` was already called
    /// for it in this process, or the definition may not have been
    /// recorded.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.on("user.*", |ctx| {
    ///     println!("{} happened", ctx.topic());
    ///     Ok(())
    /// })?;
    /// # Ok(()) }
    /// ```
    pub fn on<F>(&self, pattern: &str, handler: F) -> Result<(), DefineError>
    where
        F: Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static,
    {
        crate::topic::Pattern::parse(pattern).map_err(|f| DefineError::InvalidPattern {
            pattern: pattern.to_owned(),
            reason: f.describe(),
        })?;
        let name = format!("on:{pattern}");
        self.handler(&name, handler)?;
        let p = Pipeline::new(&name)
            .on(pattern)
            .step(Step::new("run").run(&name));
        match &self.side {
            Side::Local(inner) => inner.define(&p, false).map(|_| ()),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.define(&p).map(|_| ()),
        }
    }

    /// Registers a handler under `name`, for pipeline steps to run. Register
    /// every handler at start, before defining the pipelines that use it:
    /// steps of recovered runs wait for their handler to be registered.
    ///
    /// In a connected process (feature `remote`), the handler is served to
    /// the engine: its steps run here, up to [`Builder::workers`] at once,
    /// and their results, checkpoints and sub-tasks are recorded there. A
    /// handler the engine also has runs on the engine's own workers.
    ///
    /// # Errors
    ///
    /// [`DefineError::InvalidName`], or [`DefineError::DuplicateHandler`] if
    /// the name is taken.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.handler("media.thumbnails", |ctx| {
    ///     ctx.set_output(b"3 sizes")?;
    ///     Ok(())
    /// })?;
    /// # Ok(()) }
    /// ```
    pub fn handler<F>(&self, name: &str, handler: F) -> Result<(), DefineError>
    where
        F: Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static,
    {
        match &self.side {
            Side::Local(inner) => inner.register(name, Arc::new(handler)),
            #[cfg(feature = "remote")]
            Side::Connected(c) => {
                if !name_ok(name) {
                    return Err(DefineError::InvalidName {
                        name: name.to_owned(),
                    });
                }
                c.handler(name, Arc::new(handler))
            }
        }
    }

    /// Registers the condition predicate `name`, for steps defined with
    /// [`Condition::named`](crate::Condition::named). Register it before
    /// defining a pipeline that names it, and at every start: a step whose
    /// predicate is not registered waits for it, as for a missing handler.
    ///
    /// A predicate runs on a worker just before the step would; when it
    /// returns `false`, the step is skipped. It should be quick and decide
    /// only from what [`Check`] shows it. One that panics counts as a
    /// temporary failure of its step, which is retried.
    ///
    /// # Errors
    ///
    /// [`DefineError::InvalidName`], or [`DefineError::DuplicateCondition`]
    /// if the name is taken.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use events_io::{Condition, Pipeline, Step};
    ///
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.condition("is_premium", |c| c.header("tier") == Some(&b"gold"[..]))?;
    /// engine.handler("gift", |_ctx| Ok(()))?;
    /// engine.pipeline(
    ///     Pipeline::new("welcome")
    ///         .on("user.created")
    ///         .step(Step::new("gift").when(Condition::named("is_premium"))),
    /// )?;
    /// # Ok(()) }
    /// ```
    pub fn condition<F>(&self, name: &str, predicate: F) -> Result<(), DefineError>
    where
        F: Fn(&Check<'_>) -> bool + Send + Sync + 'static,
    {
        self.owner("condition")
            .map_err(|call| DefineError::NotOwner { call })?
            .register_condition(name, Arc::new(predicate))
    }

    /// Defines a pipeline, or a new version of one. An identical definition
    /// (as at every start) returns the latest version and records nothing;
    /// a changed one records the next version, and runs in flight finish on
    /// the version they started on.
    ///
    /// # Errors
    ///
    /// [`DefineError`] for an invalid pipeline (names, cycles, unknown steps
    /// or handlers, policy out of range) or a ledger failure.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use events_io::{Engine, Pipeline, Step};
    /// let engine = Engine::builder().inline().build()?;
    /// engine.handler("thumbs", |_ctx| Ok(()))?;
    /// engine.handler("index", |_ctx| Ok(()))?;
    /// let v = engine.pipeline(
    ///     Pipeline::new("listing")
    ///         .on("listing.published")
    ///         .step(Step::new("thumbnails").run("thumbs"))
    ///         .step(Step::new("index").run("index").after(["thumbnails"])),
    /// )?;
    /// assert_eq!(v.version, 1);
    /// # Ok(()) }
    /// ```
    pub fn pipeline(&self, pipeline: Pipeline) -> Result<PipelineVersion, DefineError> {
        match &self.side {
            Side::Local(inner) => inner.define(&pipeline, false),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.define(&pipeline),
        }
    }

    /// Redefines a sealed pipeline as unsealed, which
    /// [`pipeline`](Self::pipeline) refuses, then compacts the ledger, so
    /// its runs are restated in plaintext and nothing of it stays sealed
    /// (a dedupe key stays sealed while any pipeline is). `pipeline` must
    /// not be sealed.
    ///
    /// # Errors
    ///
    /// [`DefineError`] as for [`pipeline`](Self::pipeline), and
    /// [`DefineError::Sealing`] when `pipeline` is sealed.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Engine, Pipeline, Step};
    /// let key = [7u8; events_io::SEAL_KEY_LEN];
    /// let engine = Engine::builder().inline().seal_key(1, &key).build()?;
    /// engine.handler("pay", |_ctx| Ok(()))?;
    /// let payroll = |sealed| Pipeline::new("payroll").on("salary.paid").sealed(sealed).step(Step::new("pay"));
    /// engine.pipeline(payroll(true))?;
    /// assert!(engine.pipeline(payroll(false)).is_err());
    /// engine.unseal(payroll(false))?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[cfg(feature = "seal")]
    pub fn unseal(&self, pipeline: Pipeline) -> Result<PipelineVersion, DefineError> {
        if pipeline.is_sealed() {
            return Err(DefineError::Sealing {
                pipeline: pipeline.name().to_owned(),
                reason: "unseal takes the pipeline as it is to be defined: unsealed",
            });
        }
        let inner = self
            .owner("unseal")
            .map_err(|call| DefineError::NotOwner { call })?;
        let v = inner.define(&pipeline, true)?;
        inner.compact().map_err(DefineError::Ledger)?;
        Ok(v)
    }

    /// Defines every pipeline in the pipeline file at `path`
    /// (`docs/PIPELINE-FILES.md`), in the order the file names them. A file
    /// may also hold the deployment tables (`[node]`).
    ///
    /// Every pipeline is checked before any is defined, so a file with one
    /// mistake defines nothing. Defining a pipeline again with the same
    /// definition records nothing new, so loading a file twice is safe.
    ///
    /// # Errors
    ///
    /// [`DefineError::File`] if the file cannot be read or is not valid, with
    /// the line and column; any other [`DefineError`] a pipeline would give
    /// [`pipeline`](Self::pipeline).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let engine = events_io::Engine::open("./data/events")?;
    /// engine.handler("media.thumbnails", |_ctx| Ok(()))?;
    /// engine.load("pipelines/listing.toml")?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn load(&self, path: impl AsRef<Path>) -> Result<Vec<PipelineVersion>, DefineError> {
        let text = crate::pipeline::file::read_path(path.as_ref())?;
        self.load_str(&text)
    }

    /// [`load`](Self::load) from text instead of a file.
    ///
    /// # Errors
    ///
    /// As [`load`](Self::load).
    ///
    /// # Examples
    ///
    /// ```
    /// let engine = events_io::Engine::memory()?;
    /// engine.handler("greet", |_ctx| Ok(()))?;
    /// let defined = engine.load_str(r#"
    /// [pipeline.welcome]
    /// on = "user.created"
    ///
    /// [[pipeline.welcome.step]]
    /// name = "greet"
    /// attempts = 3
    /// "#)?;
    /// assert_eq!(defined[0].version, 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn load_str(&self, text: &str) -> Result<Vec<PipelineVersion>, DefineError> {
        match &self.side {
            Side::Local(inner) => inner.load(text),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.load(text),
        }
    }

    /// Records the event and starts every pipeline whose trigger matches its
    /// topic. Returns once the event and its runs are durable: an `Ok` emit
    /// is never lost.
    ///
    /// # Errors
    ///
    /// [`EmitError`]: an invalid topic, a payload over 1 MiB, the in-flight
    /// limit, shutdown, or a ledger failure.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// let e = engine.emit("nothing.listens", b"")?;
    /// assert!(e.runs.is_empty());
    /// # Ok(()) }
    /// ```
    pub fn emit(&self, topic: &str, payload: &[u8]) -> Result<Emitted, EmitError> {
        self.emit_with(topic, payload).send()
    }

    /// An emit with options: a dedupe key, headers, strict matching.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.on("payment.cleared", |_ctx| Ok(()))?;
    /// let first = engine.emit_with("payment.cleared", b"{}").key(b"pay_123").header("tenant", b"acme").send()?;
    /// let again = engine.emit_with("payment.cleared", b"{}").key(b"pay_123").send()?;
    /// assert!(again.duplicate);
    /// assert_eq!(again.runs, first.runs);
    /// # Ok(()) }
    /// ```
    pub fn emit_with<'a>(&'a self, topic: &'a str, payload: &'a [u8]) -> EmitBuilder<'a> {
        EmitBuilder {
            engine: self,
            topic,
            payload,
            key: None,
            headers: Vec::new(),
            strict: false,
        }
    }

    /// The dead-letter queue.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// assert!(engine.dead_letters().list()?.is_empty());
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn dead_letters(&self) -> DeadLetters<'_> {
        DeadLetters { engine: self }
    }

    /// Cancels a run: no step of it starts any more, and the results of
    /// the attempts in flight are refused (a checkpoint or sub-task in one
    /// returns [`CtxError::Fenced`](crate::CtxError::Fenced)). If its pipeline compensates on cancel
    /// ([`Pipeline::compensate_on_cancel`](crate::Pipeline::compensate_on_cancel)),
    /// its completed steps' compensations run first, one at a time. An
    /// at-most-once step past its effect record that succeeds while they
    /// run is taken as done, and its compensation runs too, after the one
    /// in flight ([`DeadLetterKind::EffectUnsettled`] says when it is not).
    /// The run ends [`RunStatus::Cancelled`] once they have run and its
    /// follow-ups are sent. Cancelling a run that is already ending
    /// (compensating) changes nothing.
    ///
    /// # Errors
    ///
    /// [`CancelError::UnknownRun`], [`CancelError::Finished`] for a run
    /// that finished or is in the dead-letter queue,
    /// [`CancelError::ShuttingDown`], or [`CancelError::Ledger`].
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.on("a.b", |_| Ok(()))?;
    /// let sent = engine.emit("a.b", b"")?;
    /// engine.cancel(sent.runs[0])?;
    /// engine.run_until_idle()?;
    /// let run = engine.monitor().run(sent.runs[0])?.ok_or("no run")?;
    /// assert_eq!(run.status, events_io::RunStatus::Cancelled);
    /// # Ok(()) }
    /// ```
    pub fn cancel(&self, run: RunId) -> Result<(), CancelError> {
        match &self.side {
            Side::Local(inner) => inner.cancel(run),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.cancel(run),
        }
    }

    /// The task monitor's view of this engine: a snapshot, one run in
    /// detail, the tasks in hand, and a push-based watch.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// assert_eq!(engine.monitor().snapshot()?.dead_letters, 0);
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn monitor(&self) -> Monitor {
        Monitor {
            side: self.side.clone(),
        }
    }

    /// Runs ready steps, due retries and due timers on this thread until
    /// nothing is ready and no timer is due. Only for an engine built with
    /// [`Builder::inline`]. Returns the number of steps run.
    ///
    /// The inline runner has no monitor, so no window can end while a step
    /// runs: it marks no suspect, and a step that ends the process is not
    /// counted, as on 0.7.1. Its suspects run at once.
    ///
    /// # Errors
    ///
    /// [`RunError::NotInline`] for an engine with workers, or
    /// [`RunError::Ledger`] once the ledger has failed.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.on("a", |_ctx| Ok(()))?;
    /// engine.emit("a", b"")?;
    /// assert_eq!(engine.run_until_idle()?, 1);
    /// assert_eq!(engine.run_until_idle()?, 0);
    /// # Ok(()) }
    /// ```
    pub fn run_until_idle(&self) -> Result<usize, RunError> {
        let inner = self
            .owner("run_until_idle")
            .map_err(|call| RunError::NotOwner { call })?;
        if !inner.inline {
            return Err(RunError::NotInline);
        }
        inner.run_until_idle()
    }

    /// Stops taking events, waits up to `deadline` for running steps, and
    /// closes the ledger. Steps that did not finish resume at the next open.
    /// In a connected process (feature `remote`), stops taking tasks, waits
    /// up to `deadline` for the running ones and closes the link; the
    /// engine sends a task that did not finish again. A connection being
    /// made at that moment is not waited for: its thread ends by itself, up
    /// to about 10 seconds later, or once the system's name lookup returns.
    ///
    /// Shut the engine down (or drop it) before the process exits. A
    /// durable engine notes then that it stopped cleanly, and counts
    /// nothing against the steps still running. After an exit without it,
    /// every step that was running gains a suspicion, and a step with two
    /// may get the alone mark ([`Builder::crash_window`]).
    ///
    /// # Errors
    ///
    /// [`ShutdownError::Ledger`] if the ledger failed while closing; what
    /// was acknowledged is still recovered at the next open.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::memory()?;
    /// engine.shutdown(std::time::Duration::from_secs(5))?;
    /// # Ok(()) }
    /// ```
    pub fn shutdown(self, deadline: Duration) -> Result<ShutdownReport, ShutdownError> {
        // `Duration::MAX`, for "however long it takes", is past what a clock
        // can hold once it is added to the time.
        let deadline = deadline.min(LONGEST_SHUTDOWN);
        match &self.side {
            Side::Local(inner) => inner.shutdown(deadline),
            #[cfg(feature = "remote")]
            Side::Connected(c) => {
                // A task still running here is the engine's to send again
                // once its lease lapses; nothing it returns now is sent.
                let (busy_workers, undelivered_events) = c.shutdown(deadline);
                Ok(ShutdownReport {
                    busy_workers,
                    abandoned_workers: 0,
                    undelivered_events,
                })
            }
        }
    }

    /// The core, when this process owns it; otherwise the call's name, for
    /// its `NotOwner` error.
    fn owner(&self, call: &'static str) -> Result<&Arc<Inner>, &'static str> {
        #[cfg(not(feature = "remote"))]
        let _ = call;
        match &self.side {
            Side::Local(inner) => Ok(inner),
            #[cfg(feature = "remote")]
            Side::Connected(_) => Err(call),
        }
    }

    /// A connected engine over `dialer` (the simulated network), in tests.
    #[cfg(all(test, feature = "remote"))]
    pub(crate) fn connected_over(
        dialer: Arc<dyn crate::remote::client::Dialer>,
        key: &crate::remote::keys::RemoteKey,
        timeout: Duration,
    ) -> std::io::Result<Self> {
        let c =
            connected::Connected::start_with(vec!["engine".to_owned()], key, timeout, 2, dialer)?;
        Ok(Self {
            side: Side::Connected(c),
        })
    }

    /// Moves a connected engine's worker clock on by `ms`, as Windows' does
    /// over a sleep, for the tests.
    #[cfg(all(test, feature = "remote"))]
    pub(crate) fn jump_worker(&self, ms: u64) {
        if let Side::Connected(c) = &self.side {
            c.jump_worker(ms);
        }
    }

    /// The core, in tests of an engine that owns it.
    #[cfg(test)]
    #[allow(clippy::panic)]
    pub(crate) fn inner(&self) -> &Arc<Inner> {
        match self.owner("inner") {
            Ok(inner) => inner,
            Err(_) => panic!("a connected engine has no core in this process"),
        }
    }

    /// The addresses the engine listens for links on (feature `remote`):
    /// empty when it does not listen. With port 0 in
    /// [`Builder::listen`], this is how to learn the port.
    ///
    /// # Examples
    ///
    /// ```
    /// let engine = events_io::Engine::memory()?;
    /// assert!(engine.listening().is_empty());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[cfg(feature = "remote")]
    #[must_use]
    pub fn listening(&self) -> Vec<std::net::SocketAddr> {
        match &self.side {
            Side::Local(inner) => lock(&inner.listening)
                .as_ref()
                .map(crate::remote::listen::Listening::addrs)
                .unwrap_or_default(),
            Side::Connected(_) => Vec::new(),
        }
    }
}

/// How long an engine dropped without `shutdown` waits for its last events
/// to reach the watchers: a program that only drops its engine hears of the
/// runs that just ended.
const DROP_WATCH_WAIT: Duration = Duration::from_secs(1);

/// The longest a shutdown waits.
const LONGEST_SHUTDOWN: Duration = Duration::from_secs(365 * 24 * 60 * 60);

impl Drop for Engine {
    fn drop(&mut self) {
        // Dropped without `shutdown`: stop at once. Running steps resume at
        // the next open.
        match &self.side {
            Side::Local(inner) => {
                let _ = inner.stop(Duration::ZERO, DROP_WATCH_WAIT);
                #[cfg(test)]
                {
                    let early = std::mem::take(&mut *lock(&inner.early));
                    assert!(
                        early.is_empty() || std::thread::panicking(),
                        "dispatched before what it rests on was durable: {early:#?}"
                    );
                }
            }
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.close(),
        }
    }
}

/// An emit with options, from [`Engine::emit_with`].
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::builder().inline().build()?;
/// let r = engine.emit_with("no.match", b"").strict().send();
/// assert!(matches!(r, Err(events_io::EmitError::NoPipeline { .. })));
/// # Ok(()) }
/// ```
#[derive(Debug)]
#[must_use = "an emit does nothing until `send` is called"]
pub struct EmitBuilder<'a> {
    engine: &'a Engine,
    topic: &'a str,
    payload: &'a [u8],
    key: Option<&'a [u8]>,
    headers: Vec<(&'a str, &'a [u8])>,
    strict: bool,
}

impl<'a> EmitBuilder<'a> {
    /// A dedupe key (up to 256 bytes): an event with the same key inside the
    /// dedupe window is accepted once, and repeats return the first one's
    /// runs.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// engine.emit_with("t", b"").key(b"order-17").send()?;
    /// # Ok(()) }
    /// ```
    pub fn key(mut self, key: &'a [u8]) -> Self {
        self.key = Some(key);
        self
    }

    /// Adds a header (name: 1 to 128 bytes of ASCII letters, digits and
    /// `_ . -`; value up to 4 KiB; at most 64 headers).
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// engine.emit_with("t", b"").header("tenant", b"acme").send()?;
    /// # Ok(()) }
    /// ```
    pub fn header(mut self, name: &'a str, value: &'a [u8]) -> Self {
        self.headers.push((name, value));
        self
    }

    /// Refuses the event with [`EmitError::NoPipeline`] when no pipeline
    /// matches, instead of recording it with no runs.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// assert!(engine.emit_with("t", b"").strict().send().is_err());
    /// # Ok(()) }
    /// ```
    pub fn strict(mut self) -> Self {
        self.strict = true;
        self
    }

    /// Sends the event. See [`Engine::emit`].
    ///
    /// # Errors
    ///
    /// [`EmitError`].
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// let e = engine.emit_with("t", b"x").send()?;
    /// assert!(!e.duplicate);
    /// # Ok(()) }
    /// ```
    #[cfg_attr(not(feature = "remote"), allow(clippy::infallible_destructuring_match))]
    pub fn send(self) -> Result<Emitted, EmitError> {
        check_emit(self.payload, self.key, &self.headers)?;
        let inner = match &self.engine.side {
            Side::Local(inner) => inner,
            #[cfg(feature = "remote")]
            Side::Connected(c) => return self.send_connected(c),
        };
        let headers: Vec<Header<'_>> = self
            .headers
            .iter()
            .map(|(name, value)| Header { name, value })
            .collect();
        // Through the link, as from any peer (D-066).
        let core: &dyn ToCore = &**inner;
        core.emit(&Accept {
            topic: self.topic,
            payload: self.payload,
            key: self.key,
            headers,
            strict: self.strict,
            capacity: true,
            cron: None,
        })
    }

    /// The emit of a connected engine, kept out of line so the local path
    /// stays as short as it was (D-071).
    #[cfg(feature = "remote")]
    #[cold]
    #[inline(never)]
    fn send_connected(self, c: &connected::Connected) -> Result<Emitted, EmitError> {
        c.emit(
            self.topic,
            self.payload,
            self.key,
            &self.headers,
            self.strict,
        )
    }
}

/// The limits an emit is checked against before it reaches the core, from
/// this process or from a link.
fn check_emit(
    payload: &[u8],
    key: Option<&[u8]>,
    headers: &[(&str, &[u8])],
) -> Result<(), EmitError> {
    if payload.len() > MAX_PAYLOAD {
        return Err(EmitError::TooLarge {
            what: "payload",
            size: payload.len(),
            limit: MAX_PAYLOAD,
        });
    }
    if let Some(k) = key
        && k.len() > MAX_KEY
    {
        return Err(EmitError::TooLarge {
            what: "dedupe key",
            size: k.len(),
            limit: MAX_KEY,
        });
    }
    if headers.len() > MAX_HEADERS {
        return Err(EmitError::InvalidHeader {
            reason: "more than 64 headers",
        });
    }
    for (name, value) in headers {
        if !header_name_ok(name) {
            return Err(EmitError::InvalidHeader {
                reason: "a name must be 1 to 128 bytes of ASCII letters, digits and _ . -",
            });
        }
        if value.len() > MAX_HEADER_VALUE {
            return Err(EmitError::TooLarge {
                what: "header value",
                size: value.len(),
                limit: MAX_HEADER_VALUE,
            });
        }
    }
    Ok(())
}

/// The dead-letter queue, from [`Engine::dead_letters`].
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::sync::atomic::{AtomicBool, Ordering};
/// use events_io::{Engine, StepError};
///
/// let engine = Engine::builder().inline().build()?;
/// let fixed = std::sync::Arc::new(AtomicBool::new(false));
/// let f = fixed.clone();
/// engine.on("job", move |_ctx| {
///     if f.load(Ordering::Relaxed) { Ok(()) } else { Err(StepError::permanent("not yet")) }
/// })?;
/// engine.emit("job", b"")?;
/// engine.run_until_idle()?;
/// let run = engine.dead_letters().list()?[0].run;
/// fixed.store(true, Ordering::Relaxed);
/// engine.dead_letters().replay(run)?;
/// engine.run_until_idle()?;
/// assert!(engine.dead_letters().list()?.is_empty());
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Copy)]
pub struct DeadLetters<'a> {
    engine: &'a Engine,
}

impl DeadLetters<'_> {
    /// Every dead-lettered run, oldest first.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// assert!(engine.dead_letters().list()?.is_empty());
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Only for a connected engine (feature `remote`): [`MonitorError`] when
    /// the engine that owns the ledger does not answer, or refuses.
    pub fn list(&self) -> Result<Vec<DeadLetter>, MonitorError> {
        match &self.engine.side {
            Side::Local(inner) => Ok(inner.dead_list()),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.dead_list(),
        }
    }

    /// Restarts a dead-lettered run from its failed steps, with a new series
    /// of attempts; its history and completed steps are kept.
    ///
    /// # Errors
    ///
    /// [`DeadLetterError::UnknownRun`] if the run is not in the queue;
    /// [`DeadLetterError::StillRunning`] for an
    /// [`EffectUnknown`](DeadLetterKind::EffectUnknown) letter whose
    /// at-most-once step has an attempt the engine knows still runs;
    /// `Busy`, `ShuttingDown` or `Ledger` otherwise.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// let missing = events_io::RunId::from_bytes([0; 16]);
    /// assert!(engine.dead_letters().replay(missing).is_err());
    /// # Ok(()) }
    /// ```
    pub fn replay(&self, run: RunId) -> Result<(), DeadLetterError> {
        match &self.engine.side {
            Side::Local(inner) => inner.dead_replay(run),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.dead_replay(run),
        }
    }

    /// Removes a dead-lettered run for good; the removal is recorded.
    ///
    /// A letter names, beside the step it is for, each other at-most-once
    /// step of its run whose effect is unsettled (still running, may have
    /// run, or ran after a cancel): the discard drops them with the run.
    ///
    /// An [`EffectUnsettled`](DeadLetterKind::EffectUnsettled) letter is
    /// discarded for the steps it names: a step of the run still in flight
    /// is kept, and gets a letter of its own once it settles. One that
    /// settles between the list that showed the letter and the discard is
    /// discarded with it, unread: list the letters again right before a
    /// discard.
    ///
    /// # Errors
    ///
    /// [`DeadLetterError::UnknownRun`] if the run is not in the queue;
    /// `ShuttingDown` or `Ledger` otherwise.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let engine = events_io::Engine::builder().inline().build()?;
    /// let missing = events_io::RunId::from_bytes([0; 16]);
    /// assert!(engine.dead_letters().discard(missing).is_err());
    /// # Ok(()) }
    /// ```
    pub fn discard(&self, run: RunId) -> Result<(), DeadLetterError> {
        match &self.engine.side {
            Side::Local(inner) => inner.dead_discard(run),
            #[cfg(feature = "remote")]
            Side::Connected(c) => c.dead_discard(run),
        }
    }
}

/// A timer to arm: the recorded deadline on the wall clock, the step, and
/// when the wait is due on the monotonic clock, fixed when the wait began
/// (a retry or a delay), or `None` for a wait anchored to the wall clock (a
/// cron wait).
#[derive(Clone, Copy)]
struct Arm {
    at: u64,
    step: u16,
    due: Option<u64>,
}

impl Arm {
    /// A relative wait recorded as ending at `at`, seen at `wall` on the
    /// wall clock and `mono` on the monotonic clock, read together. The
    /// monotonic clock counts whole milliseconds, and `mono` may have been
    /// read up to one before the next: a wait with time left is due one
    /// millisecond after it, so it never ends before its length.
    fn relative(at: u64, step: u16, wall: u64, mono: u64) -> Self {
        Self {
            at,
            step,
            due: Some(due_after(mono, at.saturating_sub(wall))),
        }
    }
}

/// When a wait of `left` milliseconds begun at `mono` on the wait clock
/// (whole milliseconds, read at any point within one) is due: never before
/// `left` has passed. A wait of nothing is due at once, on any reading: the
/// count a wait begins on may be larger than the one it is checked by
/// (D-084), and a wait of nothing must not wait for that.
fn due_after(mono: u64, left: u64) -> u64 {
    if left == 0 {
        return 0;
    }
    mono.saturating_add(left).saturating_add(1)
}

/// What to do once a completion or failure is durable.
struct Act {
    ticket: Ticket,
    run: RunId,
    /// Steps the completion made ready.
    ready: Vec<u16>,
    /// The completion recorded follow-ups to send.
    outbox: bool,
    /// A timer to arm, for a retry or a timer step's wait.
    retry: Option<Arm>,
    /// The run left the live set: a compaction may be due.
    compact: bool,
    /// The run ended: its pipeline and how, for the watchers, told once
    /// the end is durable. A program that exits on `RunFinished` then
    /// finds the run ended at its next start.
    finished: Option<(Arc<str>, RunStatus)>,
}

/// An event to accept.
struct Accept<'a> {
    topic: &'a str,
    payload: &'a [u8],
    key: Option<&'a [u8]>,
    headers: Vec<Header<'a>>,
    strict: bool,
    /// Whether the in-flight limit applies (not to follow-ups of steps that
    /// already completed).
    capacity: bool,
    /// A cron tick: the one pipeline it starts, and the tick's time.
    cron: Option<(&'a Arc<str>, u64)>,
}

/// The outbox item an accept settles, written in the same unit.
#[derive(Clone, Copy)]
struct Source {
    run: RunId,
    step: u16,
    index: u16,
    /// Whether the source run's pipeline is sealed: a follow-up of a sealed
    /// run is sealed too, whatever it starts (D-062).
    sealed: bool,
}

impl Inner {
    fn open(mut b: Builder, hook: crate::ledger::FailureHook) -> Result<Arc<Self>, OpenError> {
        if let Some(crate::steps::notify::Target::Topic(topic)) = &b.notify
            && let Err(fault) = crate::topic::check_topic(topic)
        {
            return Err(OpenError::InvalidConfig {
                what: "notify topic",
                reason: fault.describe().to_owned(),
            });
        }
        let builtins = Handlers::builtin(&mut b)?;
        #[cfg(feature = "remote")]
        let servable = serving::Servable::of(b.listen.is_some(), &b.peer_keys);
        #[cfg(all(test, feature = "remote"))]
        let servable = if b.serve_any {
            serving::Servable::Any
        } else {
            servable
        };
        let keep = Keep {
            runs: b.history.div_ceil(SHARDS),
            retention_ms: u64::try_from(b.retention.as_millis()).unwrap_or(u64::MAX),
        };
        let mut shards: Vec<Shard> = (0..SHARDS).map(|_| Shard::new(keep)).collect();
        let mut registry = Registry::default();
        let window_ms = u64::try_from(b.dedupe_window.as_millis()).unwrap_or(u64::MAX);
        let mut dedupe = Dedupe::new(window_ms, DEDUPE_LIMIT);
        #[cfg(feature = "remote")]
        {
            dedupe = dedupe
                .generated_window(u64::try_from(b.resend_window.as_millis()).unwrap_or(u64::MAX));
        }
        let mut last: Option<Arc<Event>> = None;
        let mut cursors: BTreeMap<Arc<str>, u64> = BTreeMap::new();
        let mut fences = ReplayFences::default();
        let mut apply = |e: &Entry<'_>| -> Result<(), OpenError> {
            let ctx = fences.see(e);
            if let Entry::CronTick { pipeline, tick_ms } = e {
                let c = cursors.entry((*pipeline).into()).or_insert(0);
                *c = (*c).max(*tick_ms);
                return Ok(());
            }
            replay_entry(e, &mut shards, &mut registry, &mut dedupe, &mut last, ctx)
        };
        let mut names: Vec<&str> = b.tenant_quotas.iter().map(|(n, _)| n.as_str()).collect();
        if let Some(long) = names.iter().find(|n| n.len() > TENANT_MAX) {
            return Err(OpenError::InvalidConfig {
                what: "tenant quota",
                reason: format!("tenant name {long:?} is over {TENANT_MAX} bytes"),
            });
        }
        names.sort_unstable();
        if let Some(w) = names.windows(2).find(|w| w[0] == w[1]) {
            return Err(OpenError::InvalidConfig {
                what: "tenant quota",
                reason: format!("tenant {:?} is given two limits", w[0]),
            });
        }
        let quotas = Quotas::new(b.tenant_quota, &b.tenant_quotas);
        let cfg = b.ledger;
        #[cfg(feature = "seal")]
        let sealer = {
            let mut ids: Vec<u32> = b.seal_keys.iter().map(|(id, _)| *id).collect();
            ids.sort_unstable();
            if let Some(w) = ids.windows(2).find(|w| w[0] == w[1]) {
                return Err(OpenError::InvalidConfig {
                    what: "seal keys",
                    reason: format!("seal key id {} is given twice", w[0]),
                });
            }
            crate::seal::Sealer::new(&b.seal_keys).map(Arc::new)
        };
        #[cfg(not(feature = "seal"))]
        let sealer: Option<Arc<crate::seal::Sealer>> = None;
        if b.standby && !matches!(b.backend, Backend::Dir(_)) {
            return Err(OpenError::InvalidConfig {
                what: "standby",
                reason: "standby mode needs a ledger directory (Builder::dir)".to_owned(),
            });
        }
        // A durable engine counts a step that kills its process (D-088);
        // a memory engine, a custom store or a standby has no slot file.
        let slots_dir = match &b.backend {
            Backend::Dir(dir) if !b.standby => Some(dir.clone()),
            _ => None,
        };
        let not_counted = match &b.backend {
            Backend::Dir(_) => "not counted: an engine in standby mode keeps no slot file",
            Backend::Memory => "not counted: a memory engine keeps nothing across a restart",
            Backend::Store(_) => "not counted: a custom store has no ledger directory",
        };
        let (ledger, recovered) = match b.backend {
            Backend::Dir(dir) if b.standby => {
                Ledger::open_dir_standby(&dir, cfg, sealer.clone(), hook, &mut apply)?
            }
            Backend::Memory => Ledger::open_store_sealed(
                crate::ledger::mem::MemLog::new(),
                cfg,
                sealer.clone(),
                &mut apply,
            )?,
            Backend::Dir(dir) => Ledger::open_dir_sealed(&dir, cfg, sealer.clone(), &mut apply)?,
            Backend::Store(open) => open(cfg, sealer.clone(), &mut apply)?,
        };
        drop(last);
        let sealed = registry.sealed_names();
        if sealer.is_none()
            && let Some(name) = sealed.iter().next()
        {
            return Err(OpenError::InvalidConfig {
                what: "seal keys",
                reason: format!("pipeline {name:?} is sealed and no seal key is set"),
            });
        }
        let opened = now_ms();
        let workers = b.workers.unwrap_or_else(default_workers);
        let hold_ms = u64::try_from(b.crash_window.as_millis()).unwrap_or(u64::MAX);
        // After the replay and before `after_recovery`, which readies the
        // steps a dead process was running.
        #[cfg(test)]
        if b.dies_before_slots {
            return Err(OpenError::InvalidConfig {
                what: "test",
                reason: "the process died before the slot file was read".to_owned(),
            });
        }
        let (alone, counted) = match &slots_dir {
            Some(dir) => {
                let places = if b.inline {
                    1
                } else {
                    workers
                        .saturating_add(b.zombie_cap)
                        .saturating_add(2)
                        .min(alone::MAX_PLACES)
                };
                // The inline runner has no monitor: no window would end,
                // and the header's age stands still while a step runs, so
                // a death would count at any age. Its lives mark no one.
                #[cfg(test)]
                let marks = !b.inline || b.inline_marks;
                #[cfg(not(test))]
                let marks = !b.inline;
                let o = alone::open_slots(
                    dir,
                    u32::try_from(places).unwrap_or(1),
                    &mut shards,
                    &ledger,
                    opened,
                    marks,
                );
                (
                    alone::Alone::new(o.file, o.note, &o.table, o.past, hold_ms, marks),
                    o.stuck,
                )
            }
            None => (alone::Alone::off(not_counted, hold_ms), Vec::new()),
        };
        let crons = cursors
            .into_iter()
            .map(|(name, cursor)| {
                (
                    name,
                    CronSlot {
                        cursor,
                        floor: opened,
                    },
                )
            })
            .collect();
        for s in &mut shards {
            s.after_recovery();
            s.trim_history(now_ms());
        }
        let unsettled_at_open = shards
            .iter()
            .flat_map(|s| s.unsettled.values())
            .filter(|r| unsettled_letter(r).is_some())
            .count();
        // Tenant counts are rebuilt from the live runs.
        if let Some(q) = &quotas {
            for r in shards.iter().flat_map(|s| s.live.values()) {
                q.add(r.event.tenant(), 1);
            }
        }
        dedupe.prune(now_ms());
        let live = shards.iter().map(|s| s.live.len()).sum();
        let dead = shards.iter().map(|s| s.dead.len()).sum();
        let ids = IdSource::new().map_err(|source| OpenError::Io {
            context: "read random bytes for ids",
            source,
        })?;
        let mut seed = [0u8; 8];
        let _ = mod_rand::tier3::fill_bytes(&mut seed);
        let stats = ledger.stats();
        let inner = Arc::new(Self {
            ledger,
            inline: b.inline,
            max_in_flight: b.max_in_flight,
            compact_after: b.compact_after,
            policy: b.policy,
            shards: shards.into_iter().map(Mutex::new).collect(),
            registry: RwLock::new(registry),
            dedupe: Mutex::new(dedupe),
            handlers: Mutex::new(builtins),
            #[cfg(feature = "remote")]
            serving: serving::Serving::new(serving::Judging {
                probe_ms: u64::try_from(b.probe_timeout.as_millis()).unwrap_or(u64::MAX),
                quarantine_ms: u64::try_from(b.quarantine_for.as_millis()).unwrap_or(u64::MAX),
            }),
            #[cfg(feature = "remote")]
            served: Arc::new(|_| Err(StepError::permanent("this step is served on a link"))),
            #[cfg(feature = "remote")]
            servable,
            queue: Queue::new(),
            acts: Queue::new(),
            timers: Arc::new(Timers::new()),
            crons: Mutex::new(crons),
            cron_pass: Mutex::new(()),
            ids,
            rng: Mutex::new(Xoshiro256::seed_from_u64(u64::from_le_bytes(seed))),
            live: AtomicUsize::new(live),
            dead: AtomicUsize::new(dead),
            state: AtomicU8::new(RUNNING),
            compacted_size: AtomicU64::new(stats.end.saturating_sub(stats.head)),
            unsettled_at_open,
            deferred_live: AtomicUsize::new(usize::MAX),
            // A standby takeover leaves the fenced logs until a compaction
            // (D-076): ask for one now, so the next takeover replays less.
            compact_wanted: AtomicBool::new(recovered.fenced_logs > 0),
            #[cfg(test)]
            compact_passes: AtomicU64::new(0),
            #[cfg(test)]
            held_off: (AtomicU64::new(0), AtomicU64::new(0)),
            compacting: Mutex::new(()),
            threads: Mutex::new(Vec::new()),
            epoch: Instant::now(),
            running: clock::Running::new(
                clock::Running::gap_for(
                    u64::try_from(b.health_every.as_millis()).unwrap_or(u64::MAX),
                ),
                1,
            ),
            #[cfg(test)]
            raw_skew: AtomicU64::new(0),
            suspended: clock::Suspended::new(1),
            #[cfg(test)]
            wall_skew: std::sync::atomic::AtomicI64::new(0),
            #[cfg(test)]
            early: Mutex::new(Vec::new()),
            quotas,
            any_sealed: AtomicBool::new(!sealed.is_empty()),
            sealed: Mutex::new(sealed),
            sealer,
            mon: Monitoring::new(
                b.zombie_cap,
                u64::try_from(b.health_every.as_millis()).unwrap_or(u64::MAX),
                SHARDS,
            ),
            alone,
            #[cfg(feature = "remote")]
            listening: Mutex::new(None),
        });
        for s in counted {
            inner.note_stuck(s);
        }
        // One engine counts at a time in a process (D-088).
        inner.join_counting();
        {
            // The committer pokes the timer thread when the log outgrows the
            // compaction size, whatever wrote to it: emits that start no run
            // ask for compaction too.
            let timers = Arc::clone(&inner.timers);
            inner
                .ledger
                .on_growth(inner.compact_at(), Box::new(move || timers.poke()));
        }
        if !b.inline {
            Self::start_threads(&inner, workers)?;
            if recovered.fenced_logs > 0 {
                inner.timers.poke();
            }
        }
        inner.resume();
        inner.cron_due(inner.wall());
        Ok(inner)
    }

    fn start_threads(inner: &Arc<Self>, workers: usize) -> Result<(), OpenError> {
        inner
            .start_workers(workers)
            .map_err(|source| OpenError::Io {
                context: "start the worker and monitor threads",
                source,
            })?;
        let mut threads = lock(&inner.threads);
        let me = Arc::clone(inner);
        let h = std::thread::Builder::new()
            .name("events-io-ack".into())
            .spawn(move || me.acknowledger())
            .map_err(|source| OpenError::Io {
                context: "start the acknowledger thread",
                source,
            })?;
        threads.push(h);
        let me = Arc::clone(inner);
        let h = std::thread::Builder::new()
            .name("events-io-timer".into())
            .spawn(move || me.timer_loop())
            .map_err(|source| OpenError::Io {
                context: "start the timer thread",
                source,
            })?;
        threads.push(h);
        Ok(())
    }

    /// After recovery: arm the retry timers, dispatch every ready step, and
    /// send the follow-ups that were recorded but not yet sent.
    fn resume(&self) {
        let mut ready: Vec<(RunId, Vec<u16>)> = Vec::new();
        let mut outbox: Vec<RunId> = Vec::new();
        // Read once, before any shard lock: the wait clock may read a file.
        let (wall, wait_clock) = (self.wall(), self.wait_clock());
        for sh in self.shards.iter() {
            let sh = lock(sh);
            for r in sh.live.values() {
                for (i, s) in r.steps.iter().enumerate() {
                    if let StepState::Retry { at_ms } = s.state {
                        let step = u16::try_from(i).unwrap_or(u16::MAX);
                        self.arm(r.id, Arm::relative(at_ms, step, wall, wait_clock));
                    }
                }
                let steps: Vec<u16> = r.ready().collect();
                if !steps.is_empty() {
                    ready.push((r.id, steps));
                }
            }
            for r in sh.live.values().chain(sh.dead.values()) {
                if r.outbox_pending > 0 {
                    outbox.push(r.id);
                }
            }
        }
        for (run, steps) in ready {
            self.dispatch(run, &steps);
        }
        for run in outbox {
            self.send_outbox(run);
        }
    }

    fn running(&self) -> bool {
        self.state.load(Ordering::Acquire) == RUNNING
    }

    fn shard(&self, run: &RunId) -> MutexGuard<'_, Shard> {
        lock(&self.shards[shard_of(run)])
    }

    fn count(&self, d: Delta) {
        fn add(a: &AtomicUsize, by: i64) {
            if by > 0 {
                a.fetch_add(usize::try_from(by).unwrap_or(0), Ordering::AcqRel);
            } else if by < 0 {
                let n = usize::try_from(-by).unwrap_or(0);
                update(a, |v| Some(v.saturating_sub(n)));
            }
        }
        add(&self.live, d.live);
        add(&self.dead, d.dead);
        if d.live != 0
            && let (Some(q), Some(e)) = (&self.quotas, &d.event)
        {
            q.add(e.tenant(), d.live);
        }
    }

    /// Reserves room for `n` new runs under the in-flight limit.
    fn reserve(&self, n: usize) -> bool {
        update(&self.live, |v| {
            let next = v.checked_add(n)?;
            (next <= self.max_in_flight).then_some(next)
        })
    }

    fn unreserve(&self, n: usize) {
        update(&self.live, |v| Some(v.saturating_sub(n)));
    }

    // ------------------------------------------------------------ define

    fn register_condition(&self, name: &str, f: CondFn) -> Result<(), DefineError> {
        if !name_ok(name) {
            return Err(DefineError::InvalidName {
                name: name.to_owned(),
            });
        }
        let parked = {
            let mut h = lock(&self.handlers);
            if h.conds.contains_key(name) {
                return Err(DefineError::DuplicateCondition {
                    name: name.to_owned(),
                });
            }
            let key: Arc<str> = name.into();
            h.conds.insert(Arc::clone(&key), f);
            h.parked.remove(&key).unwrap_or_default()
        };
        self.dispatch_parked(parked);
        Ok(())
    }

    fn register(&self, name: &str, f: HandlerFn) -> Result<(), DefineError> {
        if !name_ok(name) {
            return Err(DefineError::InvalidName {
                name: name.to_owned(),
            });
        }
        let parked = {
            let mut h = lock(&self.handlers);
            if h.map.contains_key(name) {
                return Err(DefineError::DuplicateHandler {
                    name: name.to_owned(),
                });
            }
            let key: Arc<str> = name.into();
            h.map.insert(Arc::clone(&key), f);
            h.parked.remove(&key).unwrap_or_default()
        };
        self.dispatch_parked(parked);
        Ok(())
    }

    /// Dispatches steps that waited for a handler or a condition just
    /// registered, one at a time, in time linear in their number. A step
    /// ready from a record still on its way to the disk, such as a
    /// dead-letter replay being written, waits for it in `dispatch`
    /// (D-089), on the acknowledger: the caller does not wait.
    pub(crate) fn dispatch_parked(&self, parked: impl IntoIterator<Item = (RunId, u16)>) {
        for (run, step) in parked {
            self.dispatch(run, &[step]);
        }
    }

    /// Reads a pipeline file, checks every pipeline in it, then defines them
    /// in order.
    fn load(&self, text: &str) -> Result<Vec<PipelineVersion>, DefineError> {
        let loaded = crate::pipeline::file::read(text)?;
        #[cfg(feature = "remote")]
        let listens = lock(&self.listening).is_some();
        #[cfg(not(feature = "remote"))]
        let listens = false;
        loaded.check_mode(if listens {
            crate::pipeline::file::Mode::Engine
        } else {
            crate::pipeline::file::Mode::Single
        })?;
        {
            // The registry before the handlers: an emit holds the registry
            // while it waits for a shard, and a dispatch holds a shard while
            // it waits for the handlers.
            let reg = self.registry.read().unwrap_or_else(PoisonError::into_inner);
            let h = lock(&self.handlers);
            for p in &loaded.pipelines {
                let spec = p.resolve(&self.policy, &|name| self.known(&h, name), &|name| {
                    h.conds.contains_key(name)
                })?;
                self.check_sealing(&spec, &reg, false)?;
            }
        }
        loaded
            .pipelines
            .iter()
            .map(|p| self.define(p, false))
            .collect()
    }

    /// A sealed pipeline needs a seal key, and a sealed pipeline becomes
    /// unsealed only through `unseal` (D-062).
    fn check_sealing(&self, spec: &Spec, reg: &Registry, unseal: bool) -> Result<(), DefineError> {
        let refuse = |reason| {
            Err(DefineError::Sealing {
                pipeline: spec.name.to_string(),
                reason,
            })
        };
        if spec.sealed && self.sealer.is_none() {
            return refuse(if cfg!(feature = "seal") {
                "a sealed pipeline needs Builder::seal_key"
            } else {
                "a sealed pipeline needs feature `seal`, then Builder::seal_key"
            });
        }
        let was = reg.latest(&spec.name).is_some_and(|v| v.spec.sealed);
        if was && !spec.sealed && !unseal {
            return refuse("the pipeline is sealed: Engine::unseal redefines it unsealed");
        }
        Ok(())
    }

    /// Whether `pipeline`'s data is sealed in the ledger now.
    ///
    /// `define` updates the set, and `any_sealed`, before the new version
    /// enters the registry, under the registry's write lock; a run of that
    /// version exists only after it does, so every entry of a sealed
    /// version's runs sees it sealed. An entry of an older version's run
    /// written while the pipeline is being redefined may miss the change,
    /// and is restated as the pipeline is at the next compaction (D-062).
    pub(crate) fn sealed_now(&self, pipeline: &str) -> bool {
        self.any_sealed.load(Ordering::Acquire) && lock(&self.sealed).contains(pipeline)
    }

    /// Whether a pipeline may name handler `name`: registered here, or one
    /// a link key may serve.
    fn known(&self, h: &Handlers, name: &str) -> bool {
        #[cfg(feature = "remote")]
        if !crate::steps::builtin(name) && self.servable.allows(name) {
            return true;
        }
        h.map.contains_key(name)
    }

    fn define(&self, p: &Pipeline, unseal: bool) -> Result<PipelineVersion, DefineError> {
        if !self.running() {
            return Err(DefineError::ShuttingDown);
        }
        let spec = {
            let h = lock(&self.handlers);
            p.resolve(&self.policy, &|name| self.known(&h, name), &|name| {
                h.conds.contains_key(name)
            })?
        };
        self.define_spec(spec, unseal, None)
    }

    /// Defines a resolved spec. `by` is the link key (id and name) of a
    /// remote define, recorded with the version (D-069).
    fn define_spec(
        &self,
        spec: Spec,
        unseal: bool,
        by: Option<(u32, &str)>,
    ) -> Result<PipelineVersion, DefineError> {
        if !self.running() {
            return Err(DefineError::ShuttingDown);
        }
        let encoded = spec.encode();
        let mut reg = self
            .registry
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        self.check_sealing(&spec, &reg, unseal)?;
        let latest = reg
            .latest(&spec.name)
            .map(|v| (v.version, Arc::clone(&v.encoded), v.ticket));
        if let Some((version, enc, ticket)) = &latest
            && **enc == *encoded
        {
            let (version, ticket) = (*version, *ticket);
            drop(reg);
            // The same definition again: answered only once its record is
            // durable, so a repeat after a failed sync is not taken for a
            // success.
            if let Some(t) = ticket {
                self.ledger.wait(t).map_err(DefineError::Ledger)?;
            }
            return Ok(PipelineVersion {
                name: spec.name.to_string(),
                version,
                new: false,
            });
        }
        let version = latest.map_or(1, |(v, _, _)| v.saturating_add(1));
        // A pipeline that gains a cron trigger starts counting ticks now:
        // none before its definition starts a run (D-052).
        let gains_cron =
            spec.cron.is_some() && reg.latest(&spec.name).is_none_or(|v| v.spec.cron.is_none());
        let now = self.wall();
        let mut entries = vec![Entry::PipelineDefined {
            name: &spec.name,
            version,
            spec: &encoded,
        }];
        if gains_cron {
            entries.push(Entry::CronTick {
                pipeline: &spec.name,
                tick_ms: now,
            });
        }
        if let Some((key_id, key_name)) = by {
            entries.push(Entry::PipelineDefinedBy {
                name: &spec.name,
                version,
                key_id,
                key_name,
            });
        }
        let ticket = self.ledger.submit(&entries).map_err(DefineError::Ledger)?;
        drop(entries);
        let name = spec.name.to_string();
        let has_cron = spec.cron.is_some();
        if gains_cron {
            lock(&self.crons).insert(
                Arc::clone(&spec.name),
                CronSlot {
                    cursor: now,
                    floor: 0,
                },
            );
        }
        {
            let mut sealed = lock(&self.sealed);
            if spec.sealed {
                sealed.insert(Arc::clone(&spec.name));
            } else {
                sealed.remove(&spec.name);
            }
            self.any_sealed.store(!sealed.is_empty(), Ordering::Release);
        }
        reg.define(version, Arc::new(spec), encoded.into());
        reg.set_ticket(&name, version, ticket);
        if let Some((key_id, key_name)) = by {
            reg.set_by(&name, version, key_id, key_name);
        }
        drop(reg);
        self.ledger.wait(ticket).map_err(DefineError::Ledger)?;
        if has_cron {
            self.cron_due(self.wall());
        }
        Ok(PipelineVersion {
            name,
            version,
            new: true,
        })
    }

    // ------------------------------------------------------------ emit

    /// Accepts an event: records it with the runs it starts (and, for a
    /// follow-up, the outbox acknowledgement) in one unit, waits for it to
    /// be durable, then dispatches the runs' first steps.
    fn accept(&self, a: &Accept<'_>, source: Option<Source>) -> Result<Emitted, EmitError> {
        if source.is_none() && !self.running() {
            return Err(EmitError::ShuttingDown);
        }
        check_topic(a.topic).map_err(|f| EmitError::InvalidTopic {
            topic: a.topic.to_owned(),
            reason: f.describe(),
        })?;
        let now = self.wall();
        // The registry, then the crons or the dedupe keys, then the shards
        // in index order (the lock order at `Inner`).
        let reg = self.registry.read().unwrap_or_else(PoisonError::into_inner);
        let mut names: Vec<Arc<str>> = Vec::new();
        let mut crons = None;
        match a.cron {
            None => reg.matching(a.topic, &mut names),
            Some((name, tick)) => {
                let c = lock(&self.crons);
                let fresh = c.get(name).is_none_or(|slot| slot.cursor < tick);
                if !fresh || reg.latest(name).is_none_or(|v| v.spec.cron.is_none()) {
                    // Already started (by another pass, or before a
                    // restart), or no longer a cron pipeline.
                    return Ok(Emitted {
                        event: EventId::from_bytes([0; 16]),
                        runs: Vec::new(),
                        duplicate: true,
                    });
                }
                names.push(Arc::clone(name));
                crons = Some(c);
            }
        }
        if a.strict && names.is_empty() {
            return Err(EmitError::NoPipeline {
                topic: a.topic.to_owned(),
            });
        }
        if names.len() > RUNS_MAX {
            return Err(EmitError::TooManyRuns { limit: RUNS_MAX });
        }
        let mut dd = a.key.map(|_| lock(&self.dedupe));
        let seen = match (dd.as_mut(), a.key) {
            (Some(dd), Some(key)) => {
                dd.prune(now);
                dd.get(key, now).cloned()
            }
            _ => None,
        };
        if let Some(k) = seen {
            drop(dd);
            drop(reg);
            let out = Emitted {
                event: k.event,
                runs: k.runs,
                duplicate: true,
            };
            return match source {
                // A follow-up whose key was already used: acknowledge the
                // outbox item and start nothing.
                Some(src) => self.settle_outbox(src, out),
                None => {
                    if let Some(t) = k.ticket {
                        self.ledger.wait(t).map_err(EmitError::Ledger)?;
                    }
                    Ok(out)
                }
            };
        }
        let specs: Vec<(u32, Arc<Spec>)> = names
            .iter()
            .filter_map(|n| reg.latest(n).map(|v| (v.version, Arc::clone(&v.spec))))
            .collect();
        // The tenant's place, checked with the in-flight limit (D-065).
        let tenant: &[u8] = a
            .headers
            .iter()
            .find(|h| h.name == TENANT_HEADER)
            .map_or(&[][..], |h| h.value);
        let quota = self
            .quotas
            .as_ref()
            .filter(|_| a.capacity && !specs.is_empty());
        if quota.is_some() && tenant.len() > TENANT_MAX {
            return Err(EmitError::InvalidHeader {
                reason: "the tenant header is over 128 bytes",
            });
        }
        if a.capacity && !specs.is_empty() && !self.reserve(specs.len()) {
            return Err(EmitError::Busy {
                limit: self.max_in_flight,
            });
        }
        if let Some(q) = quota
            && let Err(limit) = q.reserve(tenant, specs.len())
        {
            self.unreserve(specs.len());
            return Err(EmitError::TenantBusy {
                tenant: String::from_utf8_lossy(tenant).into_owned(),
                limit,
            });
        }
        let reserved = if a.capacity { specs.len() } else { 0 };
        // Gives back both places when nothing is recorded.
        let release = || {
            self.unreserve(reserved);
            if let Some(q) = quota {
                q.add(tenant, -i64::try_from(specs.len()).unwrap_or(i64::MAX));
            }
        };
        let event_id = self.ids.event();
        let runs: Vec<RunId> = specs.iter().map(|_| self.ids.run()).collect();

        let mut idx: Vec<usize> = runs.iter().map(shard_of).collect();
        if let Some(src) = source {
            idx.push(shard_of(&src.run));
        }
        idx.sort_unstable();
        idx.dedup();
        let mut guards: Vec<(usize, MutexGuard<'_, Shard>)> =
            idx.iter().map(|i| (*i, lock(&self.shards[*i]))).collect();

        let mut entries: Vec<Entry<'_>> = Vec::with_capacity(runs.len() + 3);
        entries.push(Entry::EventAccepted {
            id: event_id,
            at_ms: now,
            topic: a.topic,
            key: a.key,
            headers: a.headers.clone(),
            payload: a.payload,
            sealed: specs.iter().any(|(_, s)| s.sealed)
                || source.as_ref().is_some_and(|s| s.sealed),
        });
        if let Some((name, tick)) = a.cron {
            entries.push(Entry::CronTick {
                pipeline: name,
                tick_ms: tick,
            });
        }
        for (run, (version, spec)) in runs.iter().zip(&specs) {
            entries.push(Entry::RunStarted {
                run: *run,
                at_ms: now,
                pipeline: &spec.name,
                version: *version,
                event: event_id,
            });
        }
        let mut finish: Option<(RunEnd, Box<str>)> = None;
        if let Some(src) = source {
            let g = guards
                .iter_mut()
                .find(|(i, _)| *i == shard_of(&src.run))
                .map(|(_, g)| g);
            let pending = g
                .as_ref()
                .and_then(|g| g.run(&src.run))
                .and_then(|r| r.steps.get(usize::from(src.step)))
                .and_then(|s| s.outbox.get(usize::from(src.index)))
                .is_some_and(|o| !o.done);
            if !pending {
                // Already sent (by another thread, or before a restart).
                release();
                return Ok(Emitted {
                    event: event_id,
                    runs: Vec::new(),
                    duplicate: true,
                });
            }
            entries.push(Entry::OutboxDone {
                run: src.run,
                step: src.step,
                index: src.index,
            });
            finish = g
                .and_then(|g| g.live.get(&src.run))
                .and_then(core::Run::end_on_last_follow_up);
            if let Some((end, reason)) = &finish {
                entries.push(Entry::RunFinished {
                    run: src.run,
                    at_ms: now,
                    end: *end,
                    reason,
                });
            }
        }
        let ticket = match self.ledger.submit(&entries) {
            Ok(t) => t,
            Err(e) => {
                release();
                return Err(EmitError::Ledger(e));
            }
        };
        if let (Some(c), Some((name, tick))) = (crons.as_mut(), a.cron) {
            c.entry(Arc::clone(name))
                .and_modify(|slot| slot.cursor = tick)
                .or_insert(CronSlot {
                    cursor: tick,
                    floor: 0,
                });
        }
        // Apply: the event, its runs, the outbox acknowledgement.
        let event = Arc::new(Event {
            id: event_id,
            at_ms: now,
            topic: a.topic.into(),
            key: a.key.map(Into::into),
            headers: a
                .headers
                .iter()
                .map(|h| (h.name.into(), h.value.into()))
                .collect(),
            payload: a.payload.into(),
        });
        let mut ready: Vec<(RunId, Vec<u16>)> = Vec::with_capacity(runs.len());
        for (run, (version, spec)) in runs.iter().zip(&specs) {
            if let Some((_, g)) = guards.iter_mut().find(|(i, _)| *i == shard_of(run)) {
                let d = g.start(*run, Arc::clone(spec), *version, Arc::clone(&event), now);
                if !a.capacity {
                    self.count(d);
                }
                if let Some(r) = g.live.get(run) {
                    ready.push((*run, r.ready().collect()));
                }
            }
        }
        if let Some(src) = source
            && let Some((_, g)) = guards.iter_mut().find(|(i, _)| *i == shard_of(&src.run))
        {
            for e in &entries[entries.len() - 1 - usize::from(finish.is_some())..] {
                let d = g.apply(e);
                self.count(d);
            }
        }
        if let (Some(dd), Some(key)) = (dd.as_mut(), a.key) {
            dd.insert(
                key,
                Kept {
                    event: event_id,
                    at_ms: now,
                    runs: runs.clone(),
                    ticket: Some(ticket),
                },
            );
        }
        drop(guards);
        drop(dd);
        drop(crons);
        drop(reg);
        // Counted among the threads a record released only when a caller
        // emitted: a follow-up is sent by the acknowledger and a cron start
        // by the timer thread, and the committer waits after a record for
        // emitters coming back, not for these.
        if source.is_none() && a.cron.is_none() {
            self.ledger.wait(ticket)
        } else {
            self.ledger.wait_uncounted(ticket)
        }
        .map_err(EmitError::Ledger)?;
        if let Some(key) = a.key {
            lock(&self.dedupe).settle(key, event_id);
        }
        for (run, spec) in runs.iter().zip(&specs) {
            self.publish(|| MonitorEvent::RunStarted {
                run: *run,
                pipeline: spec.1.name.to_string(),
            });
        }
        if let (Some((end, _)), Some(src)) = (&finish, source) {
            self.publish_finished(src.run, RunStatus::of(*end));
        }
        for (run, steps) in ready {
            self.dispatch(run, &steps);
        }
        if finish.is_some() {
            self.maybe_compact();
        }
        Ok(Emitted {
            event: event_id,
            runs,
            duplicate: false,
        })
    }

    /// A follow-up whose dedupe key was already used: only the outbox item
    /// is acknowledged.
    fn settle_outbox(&self, src: Source, out: Emitted) -> Result<Emitted, EmitError> {
        let mut sh = self.shard(&src.run);
        let Some(r) = sh.run(&src.run) else {
            return Ok(out);
        };
        let pending = r
            .steps
            .get(usize::from(src.step))
            .and_then(|s| s.outbox.get(usize::from(src.index)))
            .is_some_and(|o| !o.done);
        if !pending {
            return Ok(out);
        }
        // The last follow-up of a run with nothing else left ends it.
        let finished = sh
            .live
            .get(&src.run)
            .and_then(core::Run::end_on_last_follow_up);
        let mut entries = vec![Entry::OutboxDone {
            run: src.run,
            step: src.step,
            index: src.index,
        }];
        if let Some((end, reason)) = &finished {
            entries.push(Entry::RunFinished {
                run: src.run,
                at_ms: self.wall(),
                end: *end,
                reason,
            });
        }
        let ticket = self.ledger.submit(&entries).map_err(EmitError::Ledger)?;
        for e in &entries {
            let d = sh.apply(e);
            self.count(d);
        }
        drop(sh);
        // A follow-up's: not counted (see `accept`).
        self.ledger
            .wait_uncounted(ticket)
            .map_err(EmitError::Ledger)?;
        if let Some((end, _)) = finished {
            self.publish_finished(src.run, RunStatus::of(end));
        }
        Ok(out)
    }

    /// Tells the watchers a run finished (its last follow-up was sent).
    fn publish_finished(&self, run: RunId, status: RunStatus) {
        self.publish(|| {
            let pipeline = self
                .shard(&run)
                .find(&run)
                .map(|r| r.spec.name.to_string())
                .unwrap_or_default();
            MonitorEvent::RunFinished {
                run,
                pipeline,
                status,
            }
        });
    }

    /// Sends every follow-up of `run` not yet acknowledged, in order.
    fn send_outbox(&self, run: RunId) {
        loop {
            let next = {
                let sh = self.shard(&run);
                let Some(r) = sh.run(&run) else { return };
                let sealed = self.sealed_now(&r.spec.name);
                r.steps.iter().enumerate().find_map(|(i, s)| {
                    s.outbox
                        .iter()
                        .enumerate()
                        .find(|(_, o)| !o.done)
                        .map(|(k, o)| {
                            (
                                u16::try_from(i).unwrap_or(u16::MAX),
                                u16::try_from(k).unwrap_or(u16::MAX),
                                o.clone(),
                                sealed,
                            )
                        })
                })
            };
            let Some((step, index, item, sealed)) = next else {
                return;
            };
            let src = Source {
                run,
                step,
                index,
                sealed,
            };
            let result = match item.kind {
                OutboxKind::Emit => self.accept(
                    &Accept {
                        topic: &item.target,
                        payload: &item.body,
                        key: item.key.as_deref(),
                        headers: Vec::new(),
                        strict: false,
                        capacity: false,
                        cron: None,
                    },
                    Some(src),
                ),
                // Other kinds arrive with the built-in steps (0.5.0); none
                // can be recorded before then.
                _ => self.settle_outbox(
                    src,
                    Emitted {
                        event: EventId::from_bytes([0; 16]),
                        runs: Vec::new(),
                        duplicate: true,
                    },
                ),
            };
            if result.is_err() {
                // The ledger failed: the engine has stopped, and the item is
                // sent after the next open.
                return;
            }
        }
    }

    // ------------------------------------------------------------ dispatch

    /// Without feature `remote` no link serves a handler.
    #[cfg(not(feature = "remote"))]
    #[inline(always)]
    #[allow(clippy::unused_self)]
    fn link_served(&self, _: &str) -> Option<HandlerFn> {
        None
    }

    /// Gives each ready step of `run` to a worker: a fresh token, the
    /// `TaskStarted` record (not waited on, D-009), and the task on the
    /// queue. A step whose handler is not registered yet waits for it.
    fn dispatch(&self, run: RunId, steps: &[u16]) {
        if self.state.load(Ordering::Acquire) == STOPPED {
            return;
        }
        let mut tasks = Vec::with_capacity(steps.len());
        // Timer steps begun: the ticket, the deadline, the step, and for a
        // relative wait the wall clock when it began. Armed once the shard
        // lock is released, so the wait clock is not read under it.
        let mut timers: Vec<(Ticket, u64, u16, Option<u64>)> = Vec::new();
        // Steps whose stamp is not durable yet: they go through `after`.
        let mut late: Vec<u16> = Vec::new();
        {
            let mut sh = self.shard(&run);
            // Nothing is dispatched before what it rests on is durable
            // (D-024, D-089): the entry that made it ready (a result it
            // reads, the failure that started a compensation, the replay
            // that brought its run back, the retry it waits for) and its own
            // last checkpoint or sub-task output. Whoever asks, and however
            // old the act that names it, a step that is not there yet waits
            // for the disk. A fence's own step goes at once when its
            // progress is durable (D-044): the fence did not move its stamp.
            if let Some(r) = sh.live.get(&run) {
                for &step in steps {
                    if let Some(st) = r.steps.get(usize::from(step))
                        && st.state == StepState::Ready
                        && !self.ledger.is_durable(st.rests_on())
                        && !late.contains(&step)
                    {
                        late.push(step);
                    }
                }
            }
            // The check of the gate above, kept apart in the tests.
            #[cfg(test)]
            if let Some(r) = sh.live.get(&run) {
                for &step in steps.iter().filter(|s| !late.contains(s)) {
                    if let Some(st) = r.steps.get(usize::from(step))
                        && st.state == StepState::Ready
                        && !self.ledger.is_durable(st.rests_on())
                    {
                        lock(&self.early).push(format!(
                            "run {run} step {step} ({}{:?}) dispatched before ticket {} was \
                             durable",
                            if r.is_compensation(step) {
                                "the compensation of "
                            } else {
                                ""
                            },
                            &*r.spec.steps[usize::from(step)].name,
                            st.rests_on()
                        ));
                    }
                }
            }
            // An at-most-once step that started and has no result, after a
            // restart or a replacement, is never run again: its run goes to
            // the dead-letter queue instead (FR-27).
            let marked = sh.live.get(&run).and_then(|r| {
                steps.iter().copied().find(|&i| {
                    !late.contains(&i)
                        && r.steps
                            .get(usize::from(i))
                            .is_some_and(|s| s.state == StepState::Ready && s.effect_started())
                })
            });
            if let Some(step) = marked {
                let Some(r) = sh.live.get(&run) else { return };
                let pipeline = Arc::clone(&r.spec.name);
                let why = format!(
                    "step {:?} runs at most once and may have run: the engine stopped or its \
                     worker was replaced before its result was recorded. {SETTLE}",
                    &*r.spec.steps[usize::from(step)].name
                );
                let now = self.wall();
                let entries = [
                    Entry::StepFailed {
                        run,
                        step,
                        token: Token::from_u64(0),
                        at_ms: now,
                        reason: &why,
                        retry_at_ms: None,
                    },
                    Entry::RunFinished {
                        run,
                        at_ms: now,
                        end: RunEnd::EffectUnknown,
                        reason: &why,
                    },
                ];
                let Ok(ticket) = self.ledger.submit(&entries) else {
                    return;
                };
                for e in &entries {
                    let d = sh.apply(e);
                    self.count(d);
                }
                drop(sh);
                self.after(Act {
                    ticket,
                    run,
                    ready: Vec::new(),
                    outbox: false,
                    retry: None,
                    compact: true,
                    finished: Some((pipeline, RunStatus::DeadLettered)),
                });
                return;
            }
            for &step in steps {
                let Some(r) = sh.live.get(&run) else { break };
                let Some(st) = r.steps.get(usize::from(step)) else {
                    continue;
                };
                if st.state != StepState::Ready || late.contains(&step) {
                    continue;
                }
                let spec = Arc::clone(&r.spec);
                // A timer step: the wait's deadline is recorded as the
                // step's checkpoint when it begins, and kept, so a restart
                // arms the timer for the same time (D-051).
                if let Some(wait) = &spec.steps[usize::from(step)].wait {
                    let Ok(token) = self.ledger.next_token() else {
                        return;
                    };
                    let now = self.wall();
                    let recorded = r.deadline(usize::from(step));
                    let deadline = recorded.unwrap_or_else(|| wait.deadline(now));
                    let mark = deadline.to_be_bytes();
                    let mut entries = vec![Entry::TaskStarted {
                        run,
                        step,
                        attempt: st.attempt(),
                        token,
                        worker: 0,
                        at_ms: now,
                    }];
                    if recorded.is_none() {
                        entries.push(Entry::Checkpoint {
                            run,
                            step,
                            token,
                            seq: 1,
                            state: &mark,
                            sealed: self.sealed_now(&spec.name),
                        });
                    }
                    let Ok(ticket) = self.ledger.submit(&entries) else {
                        return;
                    };
                    for e in &entries {
                        sh.apply(e);
                    }
                    let began = (!matches!(wait, crate::pipeline::Wait::Cron(_))).then_some(now);
                    timers.push((ticket, deadline, step, began));
                    continue;
                }
                let handler_name = Arc::clone(&spec.steps[usize::from(step)].handler);
                let (handler, check) = {
                    let mut h = lock(&self.handlers);
                    // A handler registered here runs here; one served on a
                    // link runs there (D-072).
                    let Some(f) = h
                        .map
                        .get(&handler_name)
                        .map(Arc::clone)
                        .or_else(|| self.link_served(&handler_name))
                    else {
                        h.parked
                            .entry(handler_name)
                            .or_default()
                            .insert((run, step));
                        continue;
                    };
                    // A step whose predicate is not registered yet waits for
                    // it, as for its handler.
                    let check = match &spec.steps[usize::from(step)].when {
                        Some(CondSpec::Named(name)) => match h.conds.get(name) {
                            Some(c) => Some(Arc::clone(c)),
                            None => {
                                h.parked
                                    .entry(Arc::clone(name))
                                    .or_default()
                                    .insert((run, step));
                                continue;
                            }
                        },
                        _ => None,
                    };
                    (f, check)
                };
                let Ok(token) = self.ledger.next_token() else {
                    return;
                };
                let attempt = st.attempt();
                let entry = Entry::TaskStarted {
                    run,
                    step,
                    attempt,
                    token,
                    worker: 0,
                    at_ms: self.wall(),
                };
                if self.ledger.submit(std::slice::from_ref(&entry)).is_err() {
                    return;
                }
                sh.apply(&entry);
                let Some(r) = sh.live.get(&run) else { break };
                let input = match spec.steps[usize::from(step)].input {
                    Some(src) => r.steps[usize::from(src)]
                        .output
                        .clone()
                        .unwrap_or_else(|| Arc::from(&[][..])),
                    None => Arc::clone(&r.event.payload),
                };
                let outputs = r
                    .steps
                    .iter()
                    .enumerate()
                    .filter_map(|(i, s)| {
                        s.output
                            .as_ref()
                            .map(|o| (u16::try_from(i).unwrap_or(u16::MAX), Arc::clone(o)))
                    })
                    .collect();
                let st = &r.steps[usize::from(step)];
                // A compensation carries the key of the step it undoes.
                let key =
                    IdempotencyKey::new(run, spec.steps[usize::from(step)].undoes.unwrap_or(step));
                let task = Task {
                    run,
                    step,
                    token,
                    attempt,
                    version: r.version,
                    event: Arc::clone(&r.event),
                    spec,
                    input,
                    outputs,
                    key,
                    handler,
                    check,
                    resume: st.checkpoint.clone(),
                    subtasks: st.subtasks.clone(),
                    alone: false,
                    told: ctx::Told::default(),
                    #[cfg(feature = "remote")]
                    asks: lease::Asks::default(),
                };
                tasks.push(task);
            }
        }
        // The steps not there yet go once everything submitted so far is
        // durable; a ledger that failed or closed takes nothing more, and
        // they go at the next open.
        if !late.is_empty()
            && let Ok(ticket) = self.ledger.submit(&[])
        {
            self.after(Act {
                ticket,
                run,
                ready: late,
                outbox: false,
                retry: None,
                compact: false,
                finished: None,
            });
        }
        // To the runner, through the link (D-066), or to the connections
        // that serve the task's handler (D-072).
        for t in tasks {
            #[cfg(feature = "remote")]
            if Arc::ptr_eq(&t.handler, &self.served) {
                self.send_remote(t);
                continue;
            }
            // In a marking life a suspect waits aside until it is marked,
            // or until the marks are over (D-088).
            if self.alone.any()
                && let Some(order) = self.alone.suspect(t.run, t.step)
            {
                self.alone.held_aside(t.run, t.step, self.raw());
                self.queue.push_aside(order, t);
                self.mon.wake.poke();
                continue;
            }
            self.queue.deliver(t);
        }
        // Armed once the deadline is durable, as a retry is. A relative wait
        // counts from the wall clock read when it began and the wait clock
        // read now, a little later, so it ends late by that much at most.
        let wait_clock = timers
            .iter()
            .any(|t| t.3.is_some())
            .then(|| self.wait_clock());
        for (ticket, deadline, step, began) in timers {
            let arm = match (began, wait_clock) {
                (Some(wall), Some(mono)) => Arm::relative(deadline, step, wall, mono),
                _ => Arm {
                    at: deadline,
                    step,
                    due: None,
                },
            };
            self.after(Act {
                ticket,
                run,
                ready: Vec::new(),
                outbox: false,
                retry: Some(arm),
                compact: false,
                finished: None,
            });
        }
    }

    /// Whether the task may go on: it still holds its step (it was not
    /// fenced, and its run was not discarded) and its run is live. A task
    /// whose run went to the dead-letter queue while it waited is recorded
    /// here as a failed attempt that did not run, under the same hold of the
    /// shard lock as the look: a replay of the run comes before both, and
    /// the step runs, or after both, and it finds the step failed and gives
    /// it a new attempt. It never comes between them, where the failure
    /// would end the replayed run.
    ///
    /// A task that was told yes is told yes again when its run has died
    /// since: the question is a copy, and the handler may run by now, as one
    /// in flight when its run dies goes on.
    fn holds(&self, task: &Task, slot: &WorkerSlot) -> Holds {
        let sh = self.shard(&task.run);
        if !task_holds(&sh, task) {
            return Holds::No;
        }
        if sh.live.contains_key(&task.run) {
            task.told.hold.store(true, Ordering::Relaxed);
            return Holds::Yes;
        }
        if task.told.hold.load(Ordering::Relaxed) {
            return Holds::Yes;
        }
        self.not_run(sh, task, slot)
    }

    /// Records the task, which holds its step, as not run: its run went to
    /// the dead-letter queue before its handler could start. `No` if the
    /// ledger refused the record; the handler must not run either way.
    fn not_run(
        &self,
        mut sh: MutexGuard<'_, core::Shard>,
        task: &Task,
        slot: &WorkerSlot,
    ) -> Holds {
        let err = StepError::permanent(
            "not run: the run went to the dead-letter queue while this step waited",
        );
        let now = self.wall();
        let Some(done) = self.record_failure(&mut sh, task, slot, now, &err) else {
            return Holds::No;
        };
        drop(sh);
        self.after_failure(task, slot, now, &err, done);
        Holds::NotRun
    }

    /// Records that an at-most-once step's effect is starting, and waits
    /// until the record is durable, so a restart or a replacement can never
    /// run the step again without knowing (FR-27). Unless the answer is
    /// `Yes`, the handler must not run: the task no longer holds its step,
    /// the ledger failed, or its run went to the dead-letter queue since it
    /// asked to hold it, and it is recorded as not run.
    ///
    /// Asked again by a copy of the question, once this attempt's mark is
    /// recorded, it records nothing: it waits until the mark is durable and
    /// says yes if the task still holds its step, its run live or dead.
    fn mark_effect(&self, task: &Task, slot: &WorkerSlot) -> Holds {
        let ticket = {
            let mut sh = self.shard(&task.run);
            if !task_holds(&sh, task) {
                return Holds::No;
            }
            let marked = sh
                .run(&task.run)
                .and_then(|r| r.steps.get(usize::from(task.step)))
                .is_some_and(|s| s.mark == core::Mark::Started(task.token));
            if marked {
                // The mark was submitted before the state showed it, so an
                // empty submit's ticket covers it.
                let Ok(ticket) = self.ledger.submit(&[]) else {
                    return Holds::No;
                };
                ticket
            } else {
                if !sh.live.contains_key(&task.run) {
                    return self.not_run(sh, task, slot);
                }
                let entry = Entry::EffectStarted {
                    run: task.run,
                    step: task.step,
                    token: task.token,
                };
                let Ok(ticket) = self.ledger.submit(std::slice::from_ref(&entry)) else {
                    return Holds::No;
                };
                sh.apply(&entry);
                ticket
            }
        };
        // Fenced while the record was on its way: its run may be settled by
        // now, so the handler must not start. In a run that only went to the
        // dead-letter queue meanwhile it starts, as a handler in flight then
        // goes on: the mark is recorded.
        if self.ledger.wait(ticket).is_err() {
            return Holds::No;
        }
        let now = self.wall();
        let mut sh = self.shard(&task.run);
        if task_holds(&sh, task) {
            task.told.effect.store(true, Ordering::Relaxed);
            return Holds::Yes;
        }
        // Another copy of the question was told yes first: its handler may
        // run, and its result, or the cancel, settles the step.
        if task.told.effect.load(Ordering::Relaxed) {
            return Holds::No;
        }
        // Its run was cancelled meanwhile: the handler never starts, so
        // nothing happened, and the step settles with no letter.
        let _ = self.late_result(
            &mut sh,
            task,
            now,
            Err(&StepError::permanent(
                "not run: its run ended before the handler started",
            )),
        );
        Holds::No
    }

    /// [`mark_effect`](Self::mark_effect) by a worker with no slot, for the
    /// tests: whether the handler may run.
    #[cfg(test)]
    pub(crate) fn marks_effect(&self, task: &Task) -> bool {
        self.mark_effect(task, &WorkerSlot::new(0)) == Holds::Yes
    }

    /// The result of an at-most-once step's attempt that was in flight
    /// when its run was cancelled or ended by intent (`Ok` with its output
    /// for a success): recorded beside the run's end. A success in a run
    /// still compensating that compensates the step makes it done, and its
    /// compensation joins the walk; any other is kept for the step's
    /// letter, with its output. Where the step ran does not matter: what is
    /// recorded decides, live and in a replay alike. A step on a link is
    /// told to stop at the cancel, its attempt recorded as fenced, so its
    /// result from then on is refused (the effect may have happened). Asked
    /// under the same hold of the shard
    /// lock as the ordinary result, so a cancel cannot come between the two
    /// looks. `None` if the task's step is not such a step; `Some(None)` if
    /// it is and the task is not the attempt in flight, the result is
    /// refused, or the ledger failed; else the record's ticket and the
    /// steps of the run it made ready.
    fn late_result(
        &self,
        sh: &mut core::Shard,
        task: &Task,
        now: u64,
        result: Result<Option<&[u8]>, &StepError>,
    ) -> Option<Option<(Ticket, Vec<u16>)>> {
        let s = sh.late_step(&task.run, task.step)?;
        if s.mark != core::Mark::Started(task.token) {
            return Some(None);
        }
        let r = sh.late_run(&task.run)?;
        let sealed = self.sealed_now(&r.spec.name);
        let mut entries = vec![match result {
            Ok(output) => Entry::StepCompleted {
                run: task.run,
                step: task.step,
                token: task.token,
                at_ms: now,
                // Kept, for the compensation or the letter. Its follow-ups
                // are not sent: the run is ending.
                output: output.unwrap_or(&[]),
                outbox: Vec::new(),
                sealed,
            },
            Err(e) => Entry::StepFailed {
                run: task.run,
                step: task.step,
                token: task.token,
                at_ms: now,
                reason: e.reason(),
                retry_at_ms: None,
            },
        }];
        if result.is_err_and(|e| e.kind == ErrorKind::Unknown) {
            entries.push(Entry::EffectStarted {
                run: task.run,
                step: task.step,
                token: task.token,
            });
        }
        let Ok(ticket) = self.ledger.submit(&entries) else {
            return Some(None);
        };
        for e in &entries {
            sh.apply(e);
        }
        // The whole unit is applied: a clean failure settles the run.
        sh.settle_late(task.run);
        // A compensation the success let start, if none was in flight.
        let ready: Vec<u16> = sh
            .live
            .get(&task.run)
            .map(|r| r.ready().collect())
            .unwrap_or_default();
        Some(Some((ticket, ready)))
    }

    /// Records the at-most-once attempts of run `run` that `gone` names as
    /// fenced: their result is refused from now on, so their effects may
    /// have happened. A record, not only the state in memory, so a discard
    /// of the letter that names them settles them in a replay too.
    #[cfg(feature = "remote")]
    pub(crate) fn forget_attempts(
        &self,
        sh: &mut core::Shard,
        run: RunId,
        gone: impl Fn(crate::id::Token) -> bool,
    ) {
        let entries: Vec<Entry<'_>> = sh
            .attempts_to_forget(&run, gone)
            .into_iter()
            .map(|(step, token)| Entry::TaskFenced {
                run,
                step,
                token,
                verdict: Verdict::Lost,
            })
            .collect();
        if entries.is_empty() || self.ledger.submit(&entries).is_err() {
            return;
        }
        for e in &entries {
            sh.apply(e);
        }
    }

    /// Acts on a late result (see [`late_result`](Self::late_result)) once
    /// the shard lock is let go: the compensation it made ready starts once
    /// the result is durable.
    fn after_late(&self, run: RunId, late: Option<(Ticket, Vec<u16>)>) -> Option<Ticket> {
        let (ticket, ready) = late?;
        if !ready.is_empty() {
            self.after(Act {
                ticket,
                run,
                ready,
                outbox: false,
                retry: None,
                compact: false,
                finished: None,
            });
        }
        Some(ticket)
    }

    /// Records a completion, if the task still holds its step.
    fn complete(
        &self,
        task: &Task,
        slot: &WorkerSlot,
        output: Option<&[u8]>,
        emits: &[FollowUp],
        micros: u64,
    ) -> Option<Ticket> {
        let now = self.wall();
        let (ticket, ready, finished, failed_on) = {
            let mut sh = self.shard(&task.run);
            if let Some(late) = self.late_result(&mut sh, task, now, Ok(output)) {
                drop(sh);
                return self.after_late(task.run, late);
            }
            let r = sh.run(&task.run)?;
            let current = r
                .steps
                .get(usize::from(task.step))
                .is_some_and(|s| s.state == StepState::Running { token: task.token });
            if !current {
                // Fenced: the step was given to another attempt, or the run
                // is gone. This result is not recorded.
                return None;
            }
            let failed_on = sh
                .run_mut(&task.run)
                .and_then(|r| r.step_mut(task.step))
                .map(|s| std::mem::take(&mut s.failed_on))
                .unwrap_or_default();
            let r = sh.run(&task.run)?;
            let live = sh.live.contains_key(&task.run);
            let finished = live
                && r.ending.is_none()
                && r.remaining == 1
                && r.outbox_pending == 0
                && emits.is_empty();
            let sealed = self.sealed_now(&r.spec.name);
            let mut entries = vec![Entry::StepCompleted {
                run: task.run,
                step: task.step,
                token: task.token,
                at_ms: now,
                output: output.unwrap_or(&[]),
                outbox: emits
                    .iter()
                    .map(|f| Outbox {
                        kind: OutboxKind::Emit,
                        target: &f.topic,
                        key: None,
                        body: &f.payload,
                    })
                    .collect(),
                sealed,
            }];
            if finished {
                entries.push(Entry::RunFinished {
                    run: task.run,
                    at_ms: now,
                    end: RunEnd::Completed,
                    reason: "",
                });
            }
            let Ok(ticket) = self.ledger.submit(&entries) else {
                return None;
            };
            for e in &entries {
                let d = sh.apply(e);
                self.count(d);
            }
            let ready: Vec<u16> = sh
                .live
                .get(&task.run)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            (ticket, ready, finished, failed_on)
        };
        self.mon
            .record_latency(shard_of(&task.run), &task.spec, task.step, micros);
        self.note_success(slot, &failed_on);
        self.publish(|| MonitorEvent::StepCompleted {
            run: task.run,
            pipeline: task.spec.name.to_string(),
            step: task.spec.steps[usize::from(task.step)].name.to_string(),
            micros,
        });
        self.after(Act {
            ticket,
            run: task.run,
            ready,
            outbox: !emits.is_empty(),
            retry: None,
            compact: finished,
            finished: finished.then(|| (Arc::clone(&task.spec.name), RunStatus::Completed)),
        });
        Some(ticket)
    }

    /// Records a compensation's completion, if the task still holds its
    /// step, with the run's end when nothing else is left to it. The next
    /// compensation, if any, is dispatched once this is durable, or its
    /// retry armed then: one that waited again beside another, put back by
    /// an open with its retry still to come.
    fn compensated(&self, task: &Task, slot: &WorkerSlot, micros: u64) -> Option<Ticket> {
        let now = self.wall();
        let (ticket, ready, finished, failed_on, retry) = {
            let mut sh = self.shard(&task.run);
            let r = sh.live.get(&task.run)?;
            let holds = r
                .steps
                .get(usize::from(task.step))
                .is_some_and(|s| s.state == StepState::Running { token: task.token });
            let ending = r.ending.clone().filter(|_| holds)?;
            // Compensations run one at a time, with no step of the pipeline
            // running: this one is the last thing the run waits for if it
            // is the last compensation and no follow-up is pending.
            let last = r.compensations_left() == 1 && r.outbox_pending == 0;
            let failed_on = sh
                .run_mut(&task.run)
                .and_then(|r| r.step_mut(task.step))
                .map(|s| std::mem::take(&mut s.failed_on))
                .unwrap_or_default();
            let mut entries = vec![Entry::CompensationDone {
                run: task.run,
                step: task.step,
                token: task.token,
                at_ms: now,
            }];
            if last {
                entries.push(Entry::RunFinished {
                    run: task.run,
                    at_ms: now,
                    end: ending.end,
                    reason: &ending.reason,
                });
            }
            let Ok(ticket) = self.ledger.submit(&entries) else {
                return None;
            };
            for e in &entries {
                let d = sh.apply(e);
                self.count(d);
            }
            let ready: Vec<u16> = sh
                .live
                .get(&task.run)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            let retry = sh.live.get(&task.run).and_then(|r| {
                r.compensations()
                    .find_map(|c| match r.steps[usize::from(c)].state {
                        StepState::Retry { at_ms } => Some((c, at_ms)),
                        _ => None,
                    })
            });
            (ticket, ready, last.then_some(ending.end), failed_on, retry)
        };
        self.mon
            .record_latency(shard_of(&task.run), &task.spec, task.step, micros);
        self.note_success(slot, &failed_on);
        self.publish(|| MonitorEvent::StepCompensated {
            run: task.run,
            pipeline: task.spec.name.to_string(),
            step: task.spec.steps[usize::from(task.step)].name.to_string(),
        });
        self.after(Act {
            ticket,
            run: task.run,
            ready,
            outbox: false,
            retry: retry.map(|(c, at)| Arm::relative(at, c, now, self.wait_clock())),
            compact: finished.is_some(),
            finished: finished.map(|end| (Arc::clone(&task.spec.name), RunStatus::of(end))),
        });
        Some(ticket)
    }

    /// Records that a step's condition was false, if the task still holds
    /// its step. A skipped step satisfies the steps after it. In a run that
    /// went to the dead-letter queue meanwhile it is recorded too, as a
    /// completion is: a replay then finds the step settled.
    fn skip(&self, task: &Task) -> Option<Ticket> {
        let now = self.wall();
        let (ticket, ready, finished) = {
            let mut sh = self.shard(&task.run);
            if !task_holds(&sh, task) {
                return None;
            }
            let finished = sh
                .live
                .get(&task.run)
                .is_some_and(|r| r.ending.is_none() && r.remaining == 1 && r.outbox_pending == 0);
            let mut entries = vec![Entry::StepSkipped {
                run: task.run,
                step: task.step,
            }];
            if finished {
                entries.push(Entry::RunFinished {
                    run: task.run,
                    at_ms: now,
                    end: RunEnd::Completed,
                    reason: "",
                });
            }
            let Ok(ticket) = self.ledger.submit(&entries) else {
                return None;
            };
            for e in &entries {
                let d = sh.apply(e);
                self.count(d);
            }
            let ready: Vec<u16> = sh
                .live
                .get(&task.run)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            (ticket, ready, finished)
        };
        self.publish(|| MonitorEvent::StepSkipped {
            run: task.run,
            pipeline: task.spec.name.to_string(),
            step: task.spec.steps[usize::from(task.step)].name.to_string(),
        });
        self.after(Act {
            ticket,
            run: task.run,
            ready,
            outbox: false,
            retry: None,
            compact: finished,
            finished: finished.then(|| (Arc::clone(&task.spec.name), RunStatus::Completed)),
        });
        Some(ticket)
    }

    /// Records a failure: a retry at a later time, or, for good, the run's
    /// compensation (when a completed step has one), its dead letter, or,
    /// in a run already ending, nothing more.
    fn fail(&self, task: &Task, slot: &WorkerSlot, err: &StepError) -> Option<Ticket> {
        let now = self.wall();
        let done = {
            let mut sh = self.shard(&task.run);
            self.record_failure(&mut sh, task, slot, now, err)?
        };
        Some(self.after_failure(task, slot, now, err, done))
    }

    /// The part of [`fail`](Self::fail) under the shard lock: decides what
    /// the failure does to the step and its run, and records it. `None` if
    /// the task no longer holds its step or the ledger refused the record.
    /// What it returns goes to [`after_failure`](Self::after_failure) once
    /// the lock is let go.
    fn record_failure(
        &self,
        sh: &mut core::Shard,
        task: &Task,
        slot: &WorkerSlot,
        now: u64,
        err: &StepError,
    ) -> Option<Failure> {
        if let Some(late) = self.late_result(sh, task, now, Err(err)) {
            return late.map(|(ticket, ready)| Failure::Late { ticket, ready });
        }
        let r = sh.run(&task.run)?;
        let st = r.steps.get(usize::from(task.step))?;
        if st.state != (StepState::Running { token: task.token }) {
            return None;
        }
        let live = sh.live.contains_key(&task.run);
        let compensation = r.is_compensation(task.step);
        // A step of an ending run is not tried again (its compensations
        // are waiting for it); a compensation is, under its policy.
        let ending = r.ending.is_some() && !compensation;
        let spec = &r.spec.steps[usize::from(task.step)];
        let attempt = st.attempt();
        // An at-most-once step whose outcome is unknown is never tried
        // again (FR-27).
        let unknown = err.kind == ErrorKind::Unknown && spec.effect == Effect::AtMostOnce;
        let permanent = err.kind == ErrorKind::Permanent
            || unknown
            || attempt >= spec.retry.attempts
            || !live
            || ending;
        let retry_at = if permanent {
            None
        } else {
            let wait = match err.kind {
                ErrorKind::RetryAfter(d) => u64::try_from(d.as_millis()).unwrap_or(u64::MAX),
                _ => {
                    let random = lock(&self.rng).next_u64();
                    spec.retry.backoff_ms(attempt, random)
                }
            };
            Some(now.saturating_add(wait))
        };
        let then = if !permanent || !live || ending {
            Then::Nothing
        } else if unknown {
            Then::Dead(RunEnd::EffectUnknown)
        } else if compensation {
            Then::Dead(RunEnd::CompensationFailed)
        } else if r.has_compensations() {
            Then::Compensate
        } else {
            Then::Dead(RunEnd::DeadLettered)
        };
        let why = if unknown {
            format!(
                "step {:?} runs at most once and may have run: {}. {SETTLE}",
                &*spec.name,
                err.reason()
            )
        } else {
            format!(
                "{} {:?} failed after {attempt} attempt{}: {}",
                if compensation {
                    "the compensation of step"
                } else {
                    "step"
                },
                &*spec.name,
                if attempt == 1 { "" } else { "s" },
                err.reason()
            )
        };
        let mut entries = vec![Entry::StepFailed {
            run: task.run,
            step: task.step,
            token: task.token,
            at_ms: now,
            reason: err.reason(),
            retry_at_ms: retry_at,
        }];
        // In a run already dead-lettered or ending, no letter says the
        // outcome is unknown: the step stays marked, so a replay
        // dead-letters it as such and never runs it.
        if unknown && then == Then::Nothing {
            entries.push(Entry::EffectStarted {
                run: task.run,
                step: task.step,
                token: task.token,
            });
        }
        match then {
            Then::Nothing => {}
            Then::Compensate => entries.push(Entry::Compensating {
                run: task.run,
                at_ms: now,
                end: RunEnd::Compensated,
                reason: &why,
            }),
            Then::Dead(end) => entries.push(Entry::RunFinished {
                run: task.run,
                at_ms: now,
                end,
                reason: &why,
            }),
        }
        let Ok(ticket) = self.ledger.submit(&entries) else {
            return None;
        };
        for e in &entries {
            let d = sh.apply(e);
            self.count(d);
        }
        if slot.id != 0
            && let Some(s) = sh.run_mut(&task.run).and_then(|r| r.step_mut(task.step))
        {
            s.failed_on.push(slot.id);
        }
        // In an ending run, the failure may let the next compensation
        // start.
        let ready: Vec<u16> = sh
            .live
            .get(&task.run)
            .filter(|r| r.ending.is_some())
            .map(|r| r.ready().collect())
            .unwrap_or_default();
        Some(Failure::Recorded {
            ticket,
            retry_at,
            then,
            attempt,
            ready,
        })
    }

    /// The part of [`fail`](Self::fail) after the shard lock is let go:
    /// counts and tells the failure, and acts on it once it is durable.
    fn after_failure(
        &self,
        task: &Task,
        slot: &WorkerSlot,
        now: u64,
        err: &StepError,
        done: Failure,
    ) -> Ticket {
        let (ticket, retry_at, then, attempt, ready) = match done {
            Failure::Late { ticket, ready } => {
                let _ = self.after_late(task.run, Some((ticket, ready)));
                return ticket;
            }
            Failure::Recorded {
                ticket,
                retry_at,
                then,
                attempt,
                ready,
            } => (ticket, retry_at, then, attempt, ready),
        };
        slot.failed.fetch_add(1, Ordering::Relaxed);
        self.publish(|| MonitorEvent::StepFailed {
            run: task.run,
            pipeline: task.spec.name.to_string(),
            step: task.spec.steps[usize::from(task.step)].name.to_string(),
            attempt,
            reason: err.reason().to_owned(),
            retry_at_ms: retry_at,
        });
        match then {
            Then::Nothing => {}
            Then::Compensate => self.publish(|| MonitorEvent::Compensating {
                run: task.run,
                pipeline: task.spec.name.to_string(),
                reason: format!(
                    "step {:?} failed: {}",
                    &*task.spec.steps[usize::from(task.step)].name,
                    err.reason()
                ),
            }),
            // Told once the end is durable.
            Then::Dead(_) => {}
        }
        self.after(Act {
            ticket,
            run: task.run,
            ready,
            outbox: false,
            retry: retry_at.map(|at| Arm::relative(at, task.step, now, self.wait_clock())),
            compact: matches!(then, Then::Dead(_)),
            finished: match then {
                Then::Dead(end) => Some((Arc::clone(&task.spec.name), RunStatus::of(end))),
                _ => None,
            },
        });
        ticket
    }

    /// Acts on a recorded completion or failure once it is durable. With
    /// workers, the acknowledger thread waits for durability, so a worker
    /// takes its next task at once instead of waiting a flush; inline, the
    /// caller's thread waits and acts. Everything an act does is derived
    /// again from the state at recovery, so an act lost at shutdown or in a
    /// crash is redone at the next open.
    fn after(&self, act: Act) {
        if self.inline {
            if self.ledger.wait(act.ticket).is_ok() {
                self.act(act);
            }
        } else {
            self.acts.push(act);
        }
    }

    fn act(&self, a: Act) {
        if let Some((pipeline, status)) = a.finished {
            self.publish(|| MonitorEvent::RunFinished {
                run: a.run,
                pipeline: pipeline.to_string(),
                status,
            });
        }
        if !a.ready.is_empty() {
            self.dispatch(a.run, &a.ready);
        }
        if a.outbox {
            self.send_outbox(a.run);
        }
        if let Some(arm) = a.retry {
            self.arm(a.run, arm);
        }
        if a.compact {
            self.maybe_compact();
        }
    }

    /// Arms `arm` for `run`. A relative wait is due on the wait clock at
    /// the time fixed when it began: a wall clock set back or forward since
    /// does not move it. A wait anchored to the wall clock waits for
    /// the wall clock to reach it.
    fn arm(&self, run: RunId, arm: Arm) {
        match arm.due {
            Some(due) => self.timers.add(due, arm.at, run, arm.step),
            None => self.timers.add_wall(arm.at, run, arm.step),
        }
    }

    /// The clock delays and retries begin to wait on (D-084): the
    /// monotonic clock plus the time the machine spent suspended, read fresh
    /// with the count for beginning a wait, so a wait that begins now never
    /// ends early. Used where a wait begins: dispatch, retry and resume.
    pub(crate) fn wait_clock(&self) -> u64 {
        let (raw, suspended) = self.suspended.begin(|| self.raw());
        raw.saturating_add(suspended)
    }

    /// The wait clock with a suspend count up to `clock::CHECK_MS` old: for
    /// looking at what is due, where a stale count only delays a wait.
    fn wait_clock_seen(&self) -> u64 {
        let (raw, suspended) = self.suspended.at(|| self.raw(), false);
        raw.saturating_add(suspended)
    }

    /// Counts `ms` of suspend, as if the machine had slept that long, for
    /// the tests.
    #[cfg(test)]
    pub(crate) fn suspend(&self, ms: u64) {
        self.suspended.add(ms);
        self.timers.poke();
    }

    /// Moves the monotonic clock on by `ms` at once, as Windows' does over
    /// a sleep, for the tests.
    #[cfg(test)]
    pub(crate) fn jump(&self, ms: u64) {
        self.raw_skew.fetch_add(ms, Ordering::AcqRel);
        self.timers.poke();
    }

    /// The wall clock, in milliseconds since the Unix epoch: what deadlines
    /// are recorded in. In tests, set back or forward by `wall_skew`.
    pub(crate) fn wall(&self) -> u64 {
        let now = now_ms();
        #[cfg(test)]
        let now = now.saturating_add_signed(self.wall_skew.load(Ordering::Acquire));
        now
    }

    /// Sets the wall clock `by` milliseconds forward (back when negative)
    /// from where it is, for the tests.
    #[cfg(test)]
    pub(crate) fn jump_wall(&self, by: i64) {
        self.wall_skew.fetch_add(by, Ordering::AcqRel);
    }

    /// A timer fired: a retry is due, or a timer step's wait is over.
    fn wake(&self, run: RunId, step: u16, at: u64) {
        enum Woke {
            Retry,
            Timer(Token),
            Nothing,
        }
        let woke = {
            let mut sh = self.shard(&run);
            let live = sh.live.contains_key(&run);
            // A dead-lettered run's wait still ends, as a handler in flight
            // still completes: a replay then finds the step done.
            match sh.run_mut(&run) {
                None => Woke::Nothing,
                Some(r) => {
                    let i = usize::from(step);
                    let timer = i < r.steps.len() && r.is_timer(i);
                    let deadline = if timer { r.deadline(i) } else { None };
                    match r.steps.get_mut(i).map(|s| (s.state, s)) {
                        Some((StepState::Retry { at_ms }, s)) if live && at_ms == at => {
                            s.state = StepState::Ready;
                            Woke::Retry
                        }
                        Some((StepState::Running { token }, _)) if deadline == Some(at) => {
                            Woke::Timer(token)
                        }
                        _ => Woke::Nothing,
                    }
                }
            }
        };
        match woke {
            Woke::Retry => self.dispatch(run, &[step]),
            Woke::Timer(token) => self.timer_done(run, step, token),
            Woke::Nothing => {}
        }
    }

    /// Completes a timer step whose wait is over, if it still waits under
    /// `token`.
    fn timer_done(&self, run: RunId, step: u16, token: Token) {
        let now = self.wall();
        let (ticket, ready, finished, spec) = {
            let mut sh = self.shard(&run);
            let live = sh.live.contains_key(&run);
            let Some(r) = sh.run(&run) else {
                return;
            };
            if r.steps
                .get(usize::from(step))
                .is_none_or(|s| s.state != StepState::Running { token })
            {
                return;
            }
            let finished = live && r.ending.is_none() && r.remaining == 1 && r.outbox_pending == 0;
            let spec = Arc::clone(&r.spec);
            let mut entries = vec![Entry::StepCompleted {
                run,
                step,
                token,
                at_ms: now,
                output: &[],
                outbox: Vec::new(),
                sealed: self.sealed_now(&spec.name),
            }];
            if finished {
                entries.push(Entry::RunFinished {
                    run,
                    at_ms: now,
                    end: RunEnd::Completed,
                    reason: "",
                });
            }
            let Ok(ticket) = self.ledger.submit(&entries) else {
                return;
            };
            for e in &entries {
                let d = sh.apply(e);
                self.count(d);
            }
            let ready: Vec<u16> = sh
                .live
                .get(&run)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            (ticket, ready, finished, spec)
        };
        self.publish(|| MonitorEvent::StepCompleted {
            run,
            pipeline: spec.name.to_string(),
            step: spec.steps[usize::from(step)].name.to_string(),
            micros: 0,
        });
        self.after(Act {
            ticket,
            run,
            ready,
            outbox: false,
            retry: None,
            compact: finished,
            finished: finished.then(|| (Arc::clone(&spec.name), RunStatus::Completed)),
        });
    }

    // ------------------------------------------------------------ cancel

    pub(crate) fn cancel(&self, run: RunId) -> Result<(), CancelError> {
        if !self.running() {
            return Err(CancelError::ShuttingDown);
        }
        let reason = "cancelled";
        let (ticket, ready, finished, pipeline) = {
            let mut sh = self.shard(&run);
            let Some(r) = sh.live.get(&run) else {
                return Err(if sh.find(&run).is_some() {
                    CancelError::Finished { run }
                } else {
                    CancelError::UnknownRun { run }
                });
            };
            if r.ending.is_some() {
                drop(sh);
                // Already ending: done once what ended it is durable, which
                // may still be on its way (a repeated cancel, D-070).
                return self.settle().map_err(CancelError::Ledger);
            }
            let pipeline = r.spec.name.to_string();
            let now = self.wall();
            // With nothing to compensate and no follow-up to send, the run
            // ends now; otherwise it ends once they are done.
            let compensate = r.spec.compensate_on_cancel && r.has_compensations();
            let finished = !compensate && r.outbox_pending == 0;
            let entry = if finished {
                Entry::RunFinished {
                    run,
                    at_ms: now,
                    end: RunEnd::Cancelled,
                    reason,
                }
            } else {
                Entry::Compensating {
                    run,
                    at_ms: now,
                    end: RunEnd::Cancelled,
                    reason,
                }
            };
            let ticket = self
                .ledger
                .submit(std::slice::from_ref(&entry))
                .map_err(CancelError::Ledger)?;
            let d = sh.apply(&entry);
            self.count(d);
            let ready: Vec<u16> = sh
                .live
                .get(&run)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            (ticket, ready, finished, pipeline)
        };
        self.ledger.wait(ticket).map_err(CancelError::Ledger)?;
        if finished {
            // Its suspects held aside run nothing now (D-088).
            self.alone_run_ended(run);
            // A run that compensates lets its running steps finish, on
            // links too; one that ended tells its remote workers to stop.
            #[cfg(feature = "remote")]
            self.remote_cancelled(run);
            // Told through the acknowledger, as every other end is, so an
            // older end of the run still waiting there is told first.
            self.after(Act {
                ticket,
                run,
                ready: Vec::new(),
                outbox: false,
                retry: None,
                compact: true,
                finished: Some((Arc::from(pipeline.as_str()), RunStatus::Cancelled)),
            });
        } else {
            self.publish(|| MonitorEvent::Compensating {
                run,
                pipeline: pipeline.clone(),
                reason: reason.to_owned(),
            });
            self.dispatch(run, &ready);
        }
        Ok(())
    }

    // ------------------------------------------------------------ dead letters

    /// The ledger's test hold, for tests outside this module.
    #[cfg(all(test, feature = "remote"))]
    pub(crate) fn ledger_hold(&self) -> &crate::ledger::hold::Hold {
        self.ledger.hold()
    }

    /// Waits until everything submitted so far is durable: the state a
    /// caller just saw is then on stable storage.
    pub(crate) fn settle(&self) -> Result<(), crate::LedgerError> {
        let t = self.ledger.submit(&[])?;
        self.ledger.wait(t)
    }

    pub(crate) fn dead_list(&self) -> Vec<DeadLetter> {
        let mut out = Vec::new();
        for sh in self.shards.iter() {
            let sh = lock(sh);
            for r in sh.dead.values() {
                // The step whose failure put it here: a compensation's comes
                // after the step failure that started the compensating.
                let compensation = r
                    .end
                    .as_ref()
                    .is_some_and(|e| e.kind == RunEnd::CompensationFailed);
                let mut failed_steps = r
                    .steps
                    .iter()
                    .enumerate()
                    .filter(|(_, s)| s.state == StepState::Failed)
                    .map(|(i, _)| i);
                // Another step can fail after the run ended: the letter names
                // the one whose failure ended it, recorded with the end.
                let ended_by = r.end.as_ref().and_then(|e| {
                    r.steps.iter().enumerate().position(|(i, s)| {
                        s.state == StepState::Failed
                            && s.failures.last().is_some_and(|f| f.at_ms == e.at_ms)
                            && e.reason.contains(&format!("{:?}", &*r.spec.steps[i].name))
                    })
                });
                let failed = if !compensation && ended_by.is_some() {
                    ended_by
                } else if compensation {
                    failed_steps.next_back()
                } else {
                    failed_steps.next()
                }
                .unwrap_or(0);
                let st = &r.steps[failed];
                let end = r.end.as_ref();
                out.push(DeadLetter {
                    run: r.id,
                    event: r.event.id,
                    pipeline: r.spec.name.to_string(),
                    version: r.version,
                    step: r.spec.steps[failed].name.to_string(),
                    reason: with_marks(r, failed, end.map_or("", |e| &e.reason)),
                    attempts: st.attempt().saturating_sub(1),
                    at_ms: end.map_or(0, |e| e.at_ms),
                    kind: match end.map(|e| e.kind) {
                        Some(RunEnd::CompensationFailed) => DeadLetterKind::CompensationFailed,
                        Some(RunEnd::EffectUnknown) => DeadLetterKind::EffectUnknown,
                        _ => DeadLetterKind::StepFailed,
                    },
                });
            }
            out.extend(sh.unsettled.values().filter_map(unsettled_letter));
        }
        out.sort_by_key(|d| (d.at_ms, d.run));
        out
    }

    pub(crate) fn dead_replay(&self, run: RunId) -> Result<(), DeadLetterError> {
        if !self.running() {
            return Err(DeadLetterError::ShuttingDown);
        }
        // An effect letter is not replayed while an attempt taken away may
        // still make the effect: the replay would make it again. Asked
        // without the shard lock, which the list of workers is never taken
        // under; the letter is read again under the lock, and one that
        // changed meanwhile (another replay ran the run and it died again)
        // is asked about again.
        let (ticket, ready) = loop {
            let (letter, effect) = {
                let sh = self.shard(&run);
                if let Some(r) = sh.unsettled.get(&run)
                    && let Some(l) = unsettled_letter(r)
                {
                    return Err(DeadLetterError::EndedByIntent { run, step: l.step });
                }
                let r = sh
                    .dead
                    .get(&run)
                    .ok_or(DeadLetterError::UnknownRun { run })?;
                let effect = r
                    .end
                    .as_ref()
                    .is_some_and(|e| e.kind == RunEnd::EffectUnknown)
                    .then(|| Arc::clone(&r.spec));
                (letter_of(r), effect)
            };
            if let Some(spec) = effect
                && let Some((step, worker)) = self.effect_still_running(run, &spec)
            {
                return Err(DeadLetterError::StillRunning { run, step, worker });
            }
            let mut sh = self.shard(&run);
            let Some(r) = sh.dead.get(&run) else {
                return Err(DeadLetterError::UnknownRun { run });
            };
            if letter_of(r) != letter {
                continue;
            }
            if !self.reserve(1) {
                return Err(DeadLetterError::Busy {
                    limit: self.max_in_flight,
                });
            }
            let entry = Entry::DeadLetterReplayed { run, new_run: run };
            let ticket = match self.ledger.submit(std::slice::from_ref(&entry)) {
                Ok(t) => t,
                Err(e) => {
                    self.unreserve(1);
                    return Err(DeadLetterError::Ledger(e));
                }
            };
            let d = sh.apply(&entry);
            // The live slot was reserved above; the tenant's place was not
            // (a replay is counted, never refused).
            if let (Some(q), Some(e)) = (&self.quotas, &d.event) {
                q.add(e.tenant(), d.live);
            }
            self.count(Delta {
                live: 0,
                dead: d.dead,
                event: None,
            });
            let (ready, runs): (Vec<u16>, bool) = sh
                .live
                .get(&run)
                .map(|r| (r.ready().collect(), r.has_running()))
                .unwrap_or_default();
            drop(sh);
            // A step still running when its run died is watched again. The
            // monitor may sleep with nothing in hand: it looks now, and
            // again a health period later, so a step nobody has is found
            // on an engine where nothing else happens.
            if runs {
                self.mon.wake.poke();
            }
            break (ticket, ready);
        };
        self.ledger.wait(ticket).map_err(DeadLetterError::Ledger)?;
        self.dispatch(run, &ready);
        Ok(())
    }

    pub(crate) fn dead_discard(&self, run: RunId) -> Result<(), DeadLetterError> {
        if !self.running() {
            return Err(DeadLetterError::ShuttingDown);
        }
        let ticket = {
            let mut sh = self.shard(&run);
            // A run ended by intent has a letter only once a step of it
            // settled with one.
            let lettered = sh
                .unsettled
                .get(&run)
                .is_some_and(|r| r.unsettled().any(|(_, l)| l.lettered()));
            if !sh.dead.contains_key(&run) && !lettered {
                return Err(DeadLetterError::UnknownRun { run });
            }
            #[cfg(all(test, not(events_io_loom)))]
            DISCARDED.set(
                sh.unsettled
                    .get(&run)
                    .and_then(unsettled_letter)
                    .map_or_else(String::new, |l| l.reason),
            );
            // Each attempt the letter names as over records its fence first,
            // so a replay settles what this discard settles.
            let mut entries: Vec<Entry<'_>> = sh
                .discard_fences(&run)
                .into_iter()
                .map(|(step, token)| Entry::TaskFenced {
                    run,
                    step,
                    token,
                    verdict: Verdict::Lost,
                })
                .collect();
            entries.push(Entry::DeadLetterDiscarded {
                run,
                actor: "operator",
            });
            let ticket = self
                .ledger
                .submit(&entries)
                .map_err(DeadLetterError::Ledger)?;
            for e in &entries {
                let d = sh.apply(e);
                self.count(d);
            }
            ticket
        };
        self.ledger.wait(ticket).map_err(DeadLetterError::Ledger)?;
        Ok(())
    }

    // ------------------------------------------------------------ cron

    /// Starts a run of each cron-triggered pipeline with a tick due at
    /// `now` (the latest one, however many passed: D-052), then sets when
    /// the timer thread next looks. Returns the runs started.
    pub(crate) fn cron_due(&self, now: u64) -> Vec<RunId> {
        let _one = lock(&self.cron_pass);
        let mut due: Vec<(Arc<str>, u64)> = Vec::new();
        let mut next = u64::MAX;
        {
            let reg = self.registry.read().unwrap_or_else(PoisonError::into_inner);
            let crons = lock(&self.crons);
            for (name, slot) in crons.iter() {
                let Some(v) = reg.latest(name) else { continue };
                let Some(cron) = &v.spec.cron else { continue };
                let from = match v.spec.catch_up {
                    CatchUp::None => slot.cursor.max(slot.floor),
                    _ => slot.cursor,
                };
                if let Some(t) = cron.last_in(from, now) {
                    due.push((Arc::clone(name), t));
                }
                if let Some(n) = cron.next_after(now.max(from)) {
                    next = next.min(n);
                }
            }
        }
        let mut started = Vec::new();
        for (name, tick) in &due {
            let payload = tick.to_string();
            // A failure here is the ledger's; the engine stops with it.
            if let Ok(em) = self.accept(
                &Accept {
                    topic: "cron",
                    payload: payload.as_bytes(),
                    key: None,
                    headers: Vec::new(),
                    strict: false,
                    capacity: false,
                    cron: Some((name, *tick)),
                },
                None,
            ) {
                started.extend(em.runs);
            }
        }
        self.timers.set_cron(next);
        started
    }

    /// As if the engine had opened at `at`: what [`CatchUp::None`] skips.
    #[cfg(test)]
    pub(crate) fn cron_opened_at(&self, at: u64) {
        for slot in lock(&self.crons).values_mut() {
            slot.floor = at;
        }
    }

    // ------------------------------------------------------------ compaction

    /// Asks for a compaction when the ledger has grown past the threshold
    /// and at least half of it is history: the live state, estimated from
    /// what it holds, is under half the ledger's size.
    ///
    /// Called when a run finishes or is cancelled, and when the ledger's
    /// committer signals that the log outgrew [`Inner::compact_at`]. Each
    /// call arms that signal again at the size it leaves.
    ///
    /// A failed ledger takes no more records, so there is nothing to
    /// compact and no signal to arm: without this check the signal, still
    /// set, sent the timer thread round again at once, for good.
    fn maybe_compact(&self) {
        #[cfg(test)]
        self.compact_passes.fetch_add(1, Ordering::Relaxed);
        // An atomic read: this runs after every finished run, and taking
        // the ledger's lock for its cause slowed each completion.
        if self.ledger.failed() {
            return;
        }
        self.reconsider_deferred();
        self.consider_compaction();
        self.rearm_growth();
    }

    /// A compaction put off because the ledger was mostly live runs waits
    /// for the ledger to double again. Runs that end leave only history
    /// behind, so once half of those runs have ended the threshold goes back
    /// to the configured size, and what they left is cut. Without this an
    /// engine whose emitters ran ahead of its workers kept a ledger of twice
    /// its busiest moment after every run had finished.
    fn reconsider_deferred(&self) {
        let at = self.deferred_live.load(Ordering::Relaxed);
        if at != usize::MAX && self.live.load(Ordering::Relaxed).saturating_mul(2) <= at {
            self.deferred_live.store(usize::MAX, Ordering::Relaxed);
            self.compacted_size.store(0, Ordering::Relaxed);
        }
    }

    /// The size past which the log is considered for compaction: the
    /// configured size, or twice what the last compaction left.
    fn compact_at(&self) -> u64 {
        self.compact_after.max(
            self.compacted_size
                .load(Ordering::Relaxed)
                .saturating_mul(2),
        )
    }

    /// Arms the ledger's growth signal at the current compaction size.
    fn rearm_growth(&self) {
        self.ledger.rearm_growth(self.compact_at());
    }

    fn consider_compaction(&self) {
        let stats = self.ledger.stats();
        let size = stats.end.saturating_sub(stats.head);
        if size <= self.compact_at() || self.compact_wanted.load(Ordering::Acquire) {
            return;
        }
        let mut live: u64 = 0;
        for sh in self.shards.iter() {
            let sh = lock(sh);
            live += sh
                .live
                .values()
                .chain(sh.dead.values())
                .chain(sh.unsettled.values())
                .chain(sh.history.iter())
                .map(crate::core::Run::weight)
                .sum::<u64>();
        }
        if live.saturating_mul(2) >= size {
            // Mostly live state: wait until the ledger doubles again, or until
            // half of these runs have ended.
            self.compacted_size.store(size, Ordering::Relaxed);
            let runs = self.live.load(Ordering::Relaxed);
            self.deferred_live
                .store(if runs > 0 { runs } else { usize::MAX }, Ordering::Relaxed);
            return;
        }
        if !self.compact_wanted.swap(true, Ordering::AcqRel) {
            self.timers.poke();
        }
    }

    /// Writes a snapshot of the live state into the ledger and cuts its head
    /// (D-006, D-018): `SnapshotBegin`, every pipeline version and dedupe
    /// key, every live and dead run restated under its shard's lock, then
    /// `SnapshotEnd` and the cut.
    ///
    /// However it ends, the threshold is set from what the log holds now,
    /// and the growth signal is armed at it: a compaction that failed is
    /// tried again only once the log has doubled, never at once, and one
    /// that ended the ledger is not tried again at all.
    pub(crate) fn compact(&self) -> Result<(), LedgerError> {
        let _one = lock(&self.compacting);
        self.compact_wanted.store(false, Ordering::Release);
        let result = self.write_snapshot();
        let stats = self.ledger.stats();
        self.compacted_size
            .store(stats.end.saturating_sub(stats.head), Ordering::Relaxed);
        if result.is_ok() {
            self.deferred_live.store(usize::MAX, Ordering::Relaxed);
        }
        if !self.ledger.failed() {
            self.rearm_growth();
        }
        result
    }

    /// The snapshot and the cut, for [`Inner::compact`], which holds the
    /// compaction lock.
    fn write_snapshot(&self) -> Result<(), LedgerError> {
        // Every pipeline version, as the entries that define it.
        fn defined(reg: &Registry) -> Vec<Entry<'_>> {
            let mut out = Vec::new();
            for v in reg.versions() {
                out.push(Entry::PipelineDefined {
                    name: &v.spec.name,
                    version: v.version,
                    spec: &v.encoded,
                });
                if let Some((key_id, key_name)) = &v.by {
                    out.push(Entry::PipelineDefinedBy {
                        name: &v.spec.name,
                        version: v.version,
                        key_id: *key_id,
                        key_name,
                    });
                }
            }
            out
        }
        let snap;
        {
            // The definitions go in `SnapshotBegin`'s own record. Written as
            // units after it, a run an emit started on another thread could
            // land between them, ahead of the restated definition of its
            // pipeline version, and the head cut would take the older one
            // away: the next open would find a run whose version is defined
            // only later. The registry is read before the record and held
            // until it is written, so a version defined meanwhile is either
            // in it or recorded after it.
            let reg = self.registry.read().unwrap_or_else(PoisonError::into_inner);
            let begun = self.ledger.begin_snapshot_with(&defined(&reg));
            drop(reg);
            snap = match begun {
                Ok(snap) => snap,
                Err(LedgerError::TooLarge { .. }) => {
                    // More definitions than one record holds: emits are
                    // held off instead, from before `SnapshotBegin` until
                    // the last definition is submitted. An emit holds the
                    // registry until its run is submitted.
                    let reg = self
                        .registry
                        .write()
                        .unwrap_or_else(PoisonError::into_inner);
                    let snap = self.ledger.begin_snapshot_with(&[])?;
                    let defined = defined(&reg);
                    let mut rest = defined.as_slice();
                    while !rest.is_empty() {
                        // A definition and the key that wrote it, together.
                        let n = match rest.get(1) {
                            Some(Entry::PipelineDefinedBy { .. }) => 2,
                            _ => 1,
                        };
                        let (unit, after) = rest.split_at(n.min(rest.len()));
                        self.ledger.submit(unit)?;
                        rest = after;
                    }
                    #[cfg(test)]
                    {
                        self.held_off.0.fetch_add(1, Ordering::Relaxed);
                        let ms = self.held_off.1.load(Ordering::Relaxed);
                        std::thread::sleep(Duration::from_millis(ms));
                    }
                    snap
                }
                Err(e) => return Err(e),
            };
            for (name, slot) in lock(&self.crons).iter() {
                self.ledger.submit(&[Entry::CronTick {
                    pipeline: name,
                    tick_ms: slot.cursor,
                }])?;
            }
            // A dedupe key is the application's data too: kept sealed while
            // any pipeline is sealed (D-062).
            let seal_keys = self.any_sealed.load(Ordering::Acquire);
            let mut dd = lock(&self.dedupe);
            dd.prune(self.wall());
            for (key, k) in dd.keys() {
                self.ledger.submit(&[Entry::DedupeKept {
                    key,
                    event: k.event,
                    at_ms: k.at_ms,
                    runs: k.runs.clone(),
                    sealed: seal_keys,
                }])?;
            }
        }
        for sh in self.shards.iter() {
            let mut sh = lock(sh);
            sh.trim_history(self.wall());
            for r in sh
                .history
                .iter()
                .chain(sh.live.values())
                .chain(sh.dead.values())
                .chain(sh.unsettled.values())
            {
                // One unit per run. `RunStarted` resets a known run, so a
                // restatement cut short by a crash (in a snapshot that never
                // completes, replayed over the history) would lose what the
                // run had done; as one unit it is all there or not at all. A
                // run too large for one record stops the compaction, which
                // leaves the incomplete snapshot harmless.
                // Sealed as the pipeline is now: a pipeline sealed since the
                // run started has it sealed from this snapshot on, and one
                // unsealed has it in plaintext (D-062).
                self.ledger
                    .submit(&r.restate(self.sealed_now(&r.spec.name)))?;
            }
        }
        snap.finish()?;
        Ok(())
    }

    // ------------------------------------------------------------ threads

    fn acknowledger(self: Arc<Self>) {
        while let Some(act) = self.acts.pop() {
            // Not counted among the threads a record released: the committer
            // waits after a record for emitters coming back, not for this.
            if self.ledger.wait_uncounted(act.ticket).is_ok() {
                self.act(act);
            }
            self.acts.done();
            self.mon.ack_beat.store(self.mono(), Ordering::Release);
        }
    }

    fn timer_loop(self: Arc<Self>) {
        loop {
            match self.timers.next(|| self.wait_clock_seen(), || self.wall()) {
                queue::Next::Due(at, run, step) => self.wake(run, step, at),
                queue::Next::Cron => {
                    self.cron_due(self.wall());
                }
                queue::Next::Poked => {
                    if self.ledger.grown() {
                        self.maybe_compact();
                    }
                    if self.compact_wanted.load(Ordering::Acquire) {
                        let _ = self.compact();
                    }
                }
                queue::Next::Stopped => return,
            }
        }
    }

    fn run_until_idle(&self) -> Result<usize, RunError> {
        let mut ran = 0usize;
        let slot = WorkerSlot::placed(0, 0);
        loop {
            if self.ledger.failure().is_some() {
                return Err(RunError::Ledger(LedgerError::Failed));
            }
            let (due, cron) = self
                .timers
                .take_all_due(|| self.wait_clock_seen(), || self.wall());
            // A timer that fires can ready a timer step whose deadline is
            // already due (a zero delay): it is armed, not queued, so idle
            // means no timer was due this pass either.
            let fired = !due.is_empty() || cron;
            for (at, run, step) in due {
                self.wake(run, step, at);
            }
            if cron {
                self.cron_due(self.wall());
            }
            if self.ledger.grown() {
                self.maybe_compact();
            }
            if self.compact_wanted.load(Ordering::Acquire) {
                self.compact().map_err(RunError::Ledger)?;
            }
            // A suspect held aside runs once the quiet wait is over, given
            // the mark if it may be (D-088).
            if let Some(mut task) = self.alone_inline() {
                if task.alone {
                    self.alone_start(&mut task, &slot);
                }
                self.run_on(&task, &slot);
                self.alone_finish(&task);
                ran += 1;
                continue;
            }
            match self.queue.try_pop() {
                Some(task) => {
                    self.run_on(&task, &slot);
                    ran += 1;
                }
                None if fired => {}
                None => return Ok(ran),
            }
        }
    }

    /// Runs a task on the caller's thread, which is its worker: a slot of
    /// its own, and no monitor to fence it.
    #[cfg(test)]
    pub(crate) fn run_inline(&self, task: &Task) {
        self.run_on(task, &WorkerSlot::new(0));
    }

    /// Runs a task on the caller's thread with `slot`. Nothing reads an
    /// inline slot's lease (there is no monitor), so none is kept.
    fn run_on(&self, task: &Task, slot: &WorkerSlot) {
        slot.take_bare(
            task.token.get(),
            self.mono(),
            task.resume.as_ref().map_or(0, |(seq, _)| *seq),
        );
        self.publish(|| MonitorEvent::StepStarted {
            run: task.run,
            pipeline: task.spec.name.to_string(),
            step: task.spec.steps[usize::from(task.step)].name.to_string(),
            attempt: task.attempt,
            worker: 0,
        });
        link::execute(self, task, slot);
        slot.release(task.token.get());
        let _ = slot.pay_done();
    }

    fn shutdown(&self, deadline: Duration) -> Result<ShutdownReport, ShutdownError> {
        self.stop(deadline, Duration::ZERO)
    }

    /// As [`shutdown`](Self::shutdown), waiting at least `watches` for the
    /// events on their way to the watchers.
    fn stop(&self, deadline: Duration, watches: Duration) -> Result<ShutdownReport, ShutdownError> {
        if self
            .state
            .compare_exchange(RUNNING, STOPPING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(ShutdownReport {
                busy_workers: 0,
                abandoned_workers: 0,
                undelivered_events: 0,
            });
        }
        // A suspect that holds the mark loses it before anything waits: a
        // kill while the handlers finish is no fault of its own (D-088).
        self.alone_quit();
        // No link brings anything new: the listener stops first, and the
        // requests it holds see the engine stopping.
        #[cfg(feature = "remote")]
        if let Some(mut listening) = lock(&self.listening).take() {
            listening.stop(deadline);
        }
        // Workers finish the task in hand; queued tasks stay recorded as
        // started and resume at the next open. The monitor stops first: a
        // task fenced now could not be dispatched again anyway.
        self.queue.stop();
        #[cfg(feature = "remote")]
        self.remote_stop();
        self.timers.stop();
        self.stop_monitor();
        let until = std::time::Instant::now() + deadline;
        let still = self.queue.wait_idle(deadline);
        // Nothing still running is counted at the next open (D-088).
        self.alone_stop();
        // Nothing more is dispatched; the acts of what completed are carried
        // out (follow-ups sent) within the deadline, and any left are redone
        // at the next open.
        self.state.store(STOPPED, Ordering::Release);
        self.acts
            .wait_empty(until.saturating_duration_since(std::time::Instant::now()));
        self.acts.stop();
        // The watchers last: the acts drained just now tell of runs that
        // ended.
        let left = until.saturating_duration_since(std::time::Instant::now());
        let undelivered_events = self.stop_watchers(left.max(watches));
        let mut threads = std::mem::take(&mut *lock(&self.threads));
        threads.extend(self.worker_handles());
        let me = std::thread::current().id();
        for t in threads {
            // Never join the calling thread (the last engine handle dropped
            // inside a handler).
            if t.thread().id() != me && (t.is_finished() || still == 0) {
                let _ = t.join();
            }
            // A worker still inside a handler is left to finish on its own;
            // its result is refused by the closed ledger.
        }
        self.ledger.close().map_err(ShutdownError::Ledger)?;
        Ok(ShutdownReport {
            busy_workers: still,
            abandoned_workers: self.zombies(),
            undelivered_events,
        })
    }

    #[cfg(test)]
    pub(crate) fn counts(&self) -> (usize, usize) {
        (
            self.live.load(Ordering::Acquire),
            self.dead.load(Ordering::Acquire),
        )
    }
}

/// What replay knows to tell an app crash's fence from another (D-088):
/// the newest epoch, whether only app crashes were recorded since it began,
/// and the run of the last one, whose dead letter may follow it.
#[derive(Debug, Default)]
struct ReplayFences {
    ctx: FenceCtx,
    app_run: Option<RunId>,
}

impl ReplayFences {
    /// Notes the replayed entry `e`, and returns what a fence in it is
    /// judged in. An open records its counts right after its epoch, before
    /// anything else, each with the dead letter its poison check may add:
    /// an epoch begins that stretch, and a snapshot, a cron tick or any
    /// other entry ends it.
    fn see(&mut self, e: &Entry<'_>) -> FenceCtx {
        let ctx = self.ctx;
        let fresh = match e {
            Entry::Epoch { epoch } => {
                self.ctx.epoch = self.ctx.epoch.max(*epoch);
                self.ctx.fresh = true;
                self.app_run = None;
                return self.ctx;
            }
            Entry::SnapshotBegin { epoch } => {
                self.ctx.epoch = self.ctx.epoch.max(*epoch);
                self.ctx.fresh = false;
                return self.ctx;
            }
            Entry::CronTick { .. } => false,
            Entry::TaskFenced {
                run,
                token,
                verdict,
                ..
            } => {
                let app = rules::app_crash(*verdict, token.get(), self.ctx.epoch, self.ctx.fresh);
                if app {
                    self.app_run = Some(*run);
                }
                app
            }
            Entry::StepFailed {
                run,
                retry_at_ms: None,
                ..
            }
            | Entry::RunFinished { run, .. } => self.app_run == Some(*run),
            _ => false,
        };
        if !fresh {
            self.ctx.fresh = false;
        }
        ctx
    }
}

/// Applies one replayed entry to the state being recovered.
fn replay_entry(
    e: &Entry<'_>,
    shards: &mut [Shard],
    registry: &mut Registry,
    dedupe: &mut Dedupe,
    last: &mut Option<Arc<Event>>,
    fences: FenceCtx,
) -> Result<(), OpenError> {
    #[cfg(test)]
    let _replaying = core::Replaying::enter();
    let corrupt = |reason: &str| OpenError::Corrupt {
        offset: 0,
        reason: reason.to_owned(),
    };
    if matches!(e, Entry::Epoch { .. } | Entry::SnapshotBegin { .. }) {
        return Ok(());
    }
    // What tells an app crash's fence from another (D-088).
    if let Some(run) = run_of(e) {
        shards[shard_of(&run)].fences = fences;
    }
    match e {
        Entry::PipelineDefined {
            name,
            version,
            spec,
        } => {
            // Every definition is applied before the rest of the log, then
            // met again in it: one already known with these bytes would
            // change nothing, and is not decoded again.
            if registry.knows(name, *version, spec) {
                return Ok(());
            }
            let s = Spec::decode(name, spec).map_err(|d| {
                corrupt(&format!(
                    "a pipeline definition does not decode: {}",
                    d.describe()
                ))
            })?;
            registry.define(*version, Arc::new(s), (*spec).into());
        }
        Entry::PipelineDefinedBy {
            name,
            version,
            key_id,
            key_name,
        } => {
            if !registry.set_by(name, *version, *key_id, key_name) {
                return Err(corrupt(
                    "a define's key names a pipeline version the ledger does not define",
                ));
            }
        }
        Entry::EventAccepted { .. } => {
            let ev = Event::from_entry(e).map(Arc::new);
            if let Some(ev) = &ev
                && let Some(key) = &ev.key
            {
                dedupe.insert(
                    key,
                    Kept {
                        event: ev.id,
                        at_ms: ev.at_ms,
                        runs: Vec::new(),
                        ticket: None,
                    },
                );
            }
            *last = ev;
        }
        Entry::DedupeKept {
            key,
            event,
            at_ms,
            runs,
            ..
        } => dedupe.insert(
            key,
            Kept {
                event: *event,
                at_ms: *at_ms,
                runs: runs.clone(),
                ticket: None,
            },
        ),
        Entry::RunStarted {
            run,
            at_ms,
            pipeline,
            version,
            event,
        } => {
            let spec = registry.get(pipeline, *version).ok_or_else(|| {
                corrupt("a run names a pipeline version the ledger does not define")
            })?;
            let ev = last
                .as_ref()
                .filter(|ev| ev.id == *event)
                .ok_or_else(|| corrupt("a run does not follow the event that started it"))?;
            if let Some(key) = &ev.key {
                dedupe.add_run(key, ev.id, *run);
            }
            shards[shard_of(run)].start(*run, spec, *version, Arc::clone(ev), *at_ms);
        }
        other => {
            if let Some(run) = run_of(other) {
                shards[shard_of(&run)].apply(other);
            }
        }
    }
    Ok(())
}

#[cfg(all(test, not(events_io_loom)))]
mod alone_tests;
#[cfg(all(test, not(events_io_loom)))]
mod begun_tests;
#[cfg(test)]
mod clock_tests;
#[cfg(all(test, not(events_io_loom)))]
pub(crate) mod compaction_check;
#[cfg(test)]
mod compat_tests;
#[cfg(all(test, outage))]
mod crash_tests;
#[cfg(all(test, not(events_io_loom)))]
mod dead_run_tests;
#[cfg(all(test, not(events_io_loom)))]
mod head_tests;
#[cfg(all(test, not(events_io_loom)))]
mod kill_tests;
#[cfg(all(test, not(events_io_loom)))]
mod late_refund_tests;
#[cfg(all(test, not(events_io_loom)))]
mod lives_model;
#[cfg(all(test, not(events_io_loom)))]
mod lives_tests;
#[cfg(all(test, feature = "remote"))]
mod lost_yes_tests;
#[cfg(test)]
mod model_tests;
#[cfg(test)]
mod monitor_tests;
#[cfg(all(test, not(events_io_loom)))]
mod process_tests;
#[cfg(all(test, not(events_io_loom)))]
mod snapshot_walk_tests;
#[cfg(test)]
mod standby_tests;
#[cfg(test)]
mod tests;
#[cfg(all(test, not(events_io_loom)))]
mod unsettled_order_tests;
#[cfg(all(test, not(events_io_loom)))]
mod unsettled_tests;
#[cfg(all(test, not(events_io_loom)))]
mod verdict_tests;
#[cfg(all(test, not(events_io_loom)))]
mod watch_tests;
