//! Error types. Every enum is `#[non_exhaustive]`, keeps its cause as the
//! source, and says what to do.

use std::{fmt, io, path::PathBuf};

/// A failure of the ledger, the durable log every event and step result is
/// written to.
///
/// # Examples
///
/// ```
/// use events_io::LedgerError;
/// let e = LedgerError::Failed;
/// assert!(e.to_string().contains("restart"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum LedgerError {
    /// An operating-system call failed. `context` names what the ledger was
    /// doing. After a failed write or flush the ledger stops (see
    /// [`Failed`](Self::Failed)), because the operating system may have
    /// dropped what it could not write.
    Io {
        /// What the ledger was doing.
        context: &'static str,
        /// The operating-system error.
        source: io::Error,
    },
    /// An earlier write or flush failed, so nothing more can be made durable
    /// through this handle and nothing more is acknowledged. Restart the
    /// process: opening the ledger again recovers everything that was
    /// acknowledged.
    Failed,
    /// One entry is larger than a ledger record may be. Keep payloads,
    /// outputs and checkpoints under their limits, or raise the record limit.
    TooLarge {
        /// The entry's encoded size in bytes.
        size: usize,
        /// The largest record the ledger accepts, in bytes.
        limit: usize,
    },
    /// Every token epoch has been used (more than four billion opens). Move
    /// the engine to a fresh ledger directory.
    EpochsExhausted,
    /// The ledger was closed. Nothing more can be written through it.
    Closed,
}

impl fmt::Display for LedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { context, source } => write!(f, "ledger I/O failed while trying to {context}: {source}"),
            Self::Failed => f.write_str(
                "an earlier ledger write or flush failed, so nothing more is acknowledged; restart the process to recover",
            ),
            Self::TooLarge { size, limit } => {
                write!(f, "a ledger entry of {size} bytes is over the {limit}-byte record limit; keep payloads under their limits")
            }
            Self::EpochsExhausted => f.write_str("the ledger has used every token epoch; move the engine to a fresh ledger directory"),
            Self::Closed => f.write_str("the ledger is closed"),
        }
    }
}

impl std::error::Error for LedgerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// A failure to open a ledger.
///
/// # Examples
///
/// ```
/// use events_io::OpenError;
/// let e = OpenError::Locked { dir: "data/events".into() };
/// assert!(e.to_string().contains("another engine"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum OpenError {
    /// Another engine holds this ledger directory. Two engines writing one
    /// ledger would destroy it, so the second is refused. Stop the other
    /// engine, or run this one as a standby that waits for the lock.
    Locked {
        /// The ledger directory.
        dir: PathBuf,
    },
    /// An operating-system call failed while opening.
    Io {
        /// What the ledger was doing.
        context: &'static str,
        /// The operating-system error.
        source: io::Error,
    },
    /// A damaged record sits in the middle of the ledger, with intact records
    /// after it. The ledger is not opened and nothing is cut, because cutting
    /// would drop acknowledged entries. Restore the directory from a backup,
    /// or inspect it; a damaged record at the very end (a write torn by a
    /// crash) never causes this and is cut on its own.
    Corrupt {
        /// The byte offset of the damaged record in the log.
        offset: u64,
        /// What was wrong with it.
        reason: String,
    },
    /// The ledger was written by a newer version of events-io, in a format
    /// this version does not read. Upgrade events-io.
    Unsupported {
        /// The format version found.
        version: u8,
    },
    /// A setting given to the [`Builder`](crate::Builder) is not valid, such
    /// as a notify topic that is not a valid topic. Nothing was opened.
    InvalidConfig {
        /// The setting.
        what: &'static str,
        /// What is wrong with it.
        reason: String,
    },
    /// The ledger holds an entry sealed under seal key `id`, which is not
    /// configured (`Builder::seal_key`), or the
    /// build has no feature `seal`. The entry is never read as plaintext:
    /// give the engine that key. A key can be dropped once a compaction has
    /// finished after a newer key was added (D-062).
    UnknownSealKey {
        /// The key id the entry names.
        id: u32,
    },
    /// The ledger failed while it was being opened (writing the new epoch).
    Ledger(LedgerError),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Locked { dir } => write!(
                f,
                "another engine holds the ledger in {}; stop it, or run this engine as a standby",
                dir.display()
            ),
            Self::Io { context, source } => write!(
                f,
                "opening the ledger failed while trying to {context}: {source}"
            ),
            // Its reason says it all, and what to do.
            Self::Corrupt { reason, .. } if reason.starts_with(START_LOST) => {
                write!(f, "the ledger was not opened: {reason}")
            }
            Self::Corrupt { offset, reason } => write!(
                f,
                "the ledger has a damaged record at byte {offset} with intact records after it ({reason}); it was not opened and nothing was cut"
            ),
            Self::UnknownSealKey { id } => write!(
                f,
                "the ledger holds entries sealed under seal key {id}, which is not configured"
            ),
            Self::Unsupported { version } => {
                write!(
                    f,
                    "the ledger uses format version {version}, newer than this events-io reads; upgrade events-io"
                )
            }
            Self::InvalidConfig { what, reason } => {
                write!(f, "the {what} setting is not valid: {reason}")
            }
            Self::Ledger(e) => write!(f, "the ledger failed while opening: {e}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Ledger(e) => Some(e),
            _ => None,
        }
    }
}

impl From<LedgerError> for OpenError {
    fn from(e: LedgerError) -> Self {
        Self::Ledger(e)
    }
}

/// A pipeline or handler definition was refused.
///
/// # Examples
///
/// ```
/// use events_io::DefineError;
/// let e = DefineError::UnknownHandler { name: "media.thumbnails".into() };
/// assert!(e.to_string().contains("register"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum DefineError {
    /// A pipeline, step or handler name is empty, longer than 128 bytes, or
    /// has a byte other than ASCII letters, digits and `_ . - : * #`.
    InvalidName {
        /// The name as given.
        name: String,
    },
    /// The pipeline has no trigger, so nothing would ever start it. Add
    /// [`Pipeline::on`](crate::Pipeline::on) or
    /// [`Pipeline::cron`](crate::Pipeline::cron).
    NoTrigger {
        /// The pipeline.
        pipeline: String,
    },
    /// More trigger patterns than one pipeline may have.
    TooManyTriggers {
        /// The limit.
        limit: usize,
    },
    /// A trigger pattern is not valid.
    InvalidPattern {
        /// The pattern as given.
        pattern: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The pipeline has no steps.
    NoSteps {
        /// The pipeline.
        pipeline: String,
    },
    /// More steps than one pipeline may have.
    TooManySteps {
        /// The limit.
        limit: usize,
    },
    /// Two steps of one pipeline share a name.
    DuplicateStep {
        /// The name.
        name: String,
    },
    /// A step's `after` or `input` names a step the pipeline does not have.
    UnknownStep {
        /// The name.
        name: String,
    },
    /// A step's input is a step that does not come before it.
    InputNotBefore {
        /// The step.
        step: String,
        /// The input it names.
        input: String,
    },
    /// The steps' `after` lists form a cycle, so none of them could start.
    Cycle {
        /// The steps on or behind the cycle.
        steps: Vec<String>,
    },
    /// A step runs a handler that is not registered. Register it with
    /// [`Engine::handler`](crate::Engine::handler) before defining the
    /// pipeline.
    UnknownHandler {
        /// The handler name.
        name: String,
    },
    /// A built-in step needs a seam the engine was built without, such as
    /// [`Builder::database`](crate::Builder::database) for
    /// [`Step::db_write`](crate::Step::db_write).
    NotConfigured {
        /// The step.
        step: String,
        /// What to configure.
        needs: &'static str,
    },
    /// A sealed pipeline was defined on an engine with no seal key, or a
    /// sealed pipeline was redefined unsealed other than through
    /// `Engine::unseal` (D-062).
    Sealing {
        /// The pipeline.
        pipeline: String,
        /// What was refused and what to do.
        reason: &'static str,
    },
    /// A handler of this name is already registered.
    DuplicateHandler {
        /// The handler name.
        name: String,
    },
    /// A step's condition is not valid: a bad header name, or a value over
    /// 4 KiB.
    InvalidCondition {
        /// The step.
        step: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// A cron expression (a pipeline's trigger, or a `wait_cron` step) is not
    /// valid, or never fires.
    InvalidCron {
        /// The expression as given.
        expr: String,
        /// What is wrong with it.
        reason: String,
    },
    /// A `delay` or `wait_cron` step is not valid: a delay over 365 days, or
    /// a handler, condition or compensation on a step that has none.
    InvalidTimer {
        /// The step.
        step: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// A step's condition names a predicate that is not registered. Register
    /// it with [`Engine::condition`](crate::Engine::condition) before
    /// defining the pipeline.
    UnknownCondition {
        /// The predicate's name.
        name: String,
    },
    /// A predicate of this name is already registered.
    DuplicateCondition {
        /// The predicate's name.
        name: String,
    },
    /// An HTTP step's request is not valid: a URL that is not `http` or
    /// `https`, has user info or a fragment, or is over 2 KiB; a header
    /// the client sets itself or one that carries credentials; too many
    /// headers, or a value over 1 KiB.
    InvalidHttp {
        /// The step.
        step: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// A step's policy is out of range.
    InvalidPolicy {
        /// The step.
        step: String,
        /// What is out of range.
        reason: &'static str,
    },
    /// The engine is shutting down.
    ShuttingDown,
    /// The definition may not have been recorded: the ledger failed or closed
    /// before it was known to be on the disk. The record can still be found
    /// there at the next open.
    Ledger(LedgerError),
    /// A pipeline file could not be read or is not valid
    /// ([`Engine::load`](crate::Engine::load)).
    File(FileError),
    /// Over a link (feature `remote`): no reply from the engine within
    /// the connected engine's timeout. Whether the request took
    /// effect is not known; a resend with the same key is safe.
    Unavailable {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link (feature `remote`): the link was up, and the request still
    /// waited to be sent when the connected engine's timeout ran out. It was
    /// never sent and had no effect.
    LinkFull {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link: the engine refused the request, since the link's key
    /// may not make it.
    NotAllowed {
        /// The engine's reason.
        reason: String,
    },
    /// Over a link: the engine refused the request for a reason this
    /// version has no variant for (a newer engine).
    Remote {
        /// The engine's error code.
        code: u16,
        /// The engine's reason.
        reason: String,
    },
    /// In a connected process (feature `remote`): the call belongs to the
    /// engine that owns the ledger (`unseal`, and `condition`, which the
    /// engine evaluates before it sends a task).
    NotOwner {
        /// The call.
        call: &'static str,
    },
}

impl fmt::Display for DefineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName { name } => write!(
                f,
                "the name {name:?} is not valid: use 1 to 128 bytes of ASCII letters, digits and _ . - : * #"
            ),
            Self::NoTrigger { pipeline } => {
                write!(
                    f,
                    "pipeline {pipeline:?} has no trigger; add one with `on` or `cron`"
                )
            }
            Self::TooManyTriggers { limit } => {
                write!(f, "a pipeline may have at most {limit} triggers")
            }
            Self::InvalidPattern { pattern, reason } => {
                write!(f, "the trigger pattern {pattern:?} is not valid: {reason}")
            }
            Self::NoSteps { pipeline } => write!(f, "pipeline {pipeline:?} has no steps"),
            Self::TooManySteps { limit } => write!(f, "a pipeline may have at most {limit} steps"),
            Self::DuplicateStep { name } => {
                write!(f, "two steps are named {name:?}; step names must be unique")
            }
            Self::UnknownStep { name } => {
                write!(f, "no step named {name:?} in this pipeline")
            }
            Self::InputNotBefore { step, input } => write!(
                f,
                "step {step:?} reads the output of {input:?}, which does not come before it; add it to `after`"
            ),
            Self::Cycle { steps } => {
                write!(f, "these steps wait on each other in a cycle: {steps:?}")
            }
            Self::UnknownHandler { name } => write!(
                f,
                "no handler named {name:?}; register it with `handler` before defining the pipeline"
            ),
            Self::Sealing { pipeline, reason } => write!(f, "pipeline {pipeline:?}: {reason}"),
            Self::NotConfigured { step, needs } => write!(
                f,
                "step {step:?} is a built-in step that needs {needs}, which this engine was built without"
            ),
            Self::DuplicateHandler { name } => {
                write!(f, "a handler named {name:?} is already registered")
            }
            Self::InvalidCondition { step, reason } => {
                write!(f, "the condition of step {step:?} is not valid: {reason}")
            }
            Self::InvalidCron { expr, reason } => {
                write!(f, "the cron expression {expr:?} is not valid: {reason}")
            }
            Self::InvalidHttp { step, reason } => {
                write!(f, "HTTP step {step:?} is not valid: {reason}")
            }
            Self::InvalidTimer { step, reason } => {
                write!(f, "step {step:?} is not valid: {reason}")
            }
            Self::UnknownCondition { name } => write!(
                f,
                "no condition named {name:?}; register it with `condition` before defining the pipeline"
            ),
            Self::DuplicateCondition { name } => {
                write!(f, "a condition named {name:?} is already registered")
            }
            Self::InvalidPolicy { step, reason } => {
                write!(f, "the policy of step {step:?} is out of range: {reason}")
            }
            Self::ShuttingDown => f.write_str("the engine is shutting down"),
            Self::Ledger(e) => write!(f, "the definition may not have been recorded: {e}"),
            Self::File(e) => write!(f, "{e}"),
            Self::Unavailable { after } => write!(
                f,
                "no reply from the engine within {} ms",
                after.as_millis()
            ),
            Self::LinkFull { after } => write!(
                f,
                "the link to the engine is full: the request was not sent within {} ms",
                after.as_millis()
            ),
            Self::NotAllowed { reason } => write!(f, "not allowed: {reason}"),
            Self::Remote { code, reason } => {
                write!(f, "refused by the engine (code {code}): {reason}")
            }
            Self::NotOwner { call } => write!(
                f,
                "`{call}` is for the engine that owns the ledger, not a connected process"
            ),
        }
    }
}

impl std::error::Error for DefineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
            Self::File(e) => Some(e),
            _ => None,
        }
    }
}

impl From<FileError> for DefineError {
    fn from(e: FileError) -> Self {
        Self::File(e)
    }
}

/// A pipeline file could not be read, or is not valid. Every error found in
/// the text names its line and column, counted from 1 (columns in
/// characters).
///
/// # Examples
///
/// ```
/// use events_io::FileError;
/// let e = FileError::UnknownKey { line: 3, column: 1, key: "tmeout".into() };
/// assert_eq!(e.to_string(), "line 3, column 1: unknown key \"tmeout\"");
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum FileError {
    /// The file could not be read.
    Read {
        /// The path as given.
        path: PathBuf,
        /// What the operating system reported.
        source: io::Error,
    },
    /// The text is not in the pipeline file format.
    Syntax {
        /// The line, from 1.
        line: u32,
        /// The column, from 1.
        column: u32,
        /// What is wrong.
        reason: &'static str,
    },
    /// A key the format does not have here (often a typo).
    UnknownKey {
        /// The line, from 1.
        line: u32,
        /// The column, from 1.
        column: u32,
        /// The key.
        key: String,
    },
    /// A key or table given twice.
    Duplicate {
        /// The line, from 1.
        line: u32,
        /// The column, from 1.
        column: u32,
        /// The key.
        key: String,
    },
    /// A value of the wrong type or out of range, or a required key missing.
    Invalid {
        /// The line, from 1.
        line: u32,
        /// The column, from 1.
        column: u32,
        /// The key.
        key: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The file is over one of the format's limits.
    Limit {
        /// What is over its limit.
        what: &'static str,
        /// The limit.
        limit: usize,
    },
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { path, source } => write!(f, "cannot read {}: {source}", path.display()),
            Self::Syntax {
                line,
                column,
                reason,
            } => write!(f, "line {line}, column {column}: {reason}"),
            Self::UnknownKey { line, column, key } => {
                write!(f, "line {line}, column {column}: unknown key {key:?}")
            }
            Self::Duplicate { line, column, key } => {
                write!(f, "line {line}, column {column}: {key:?} is given twice")
            }
            Self::Invalid {
                line,
                column,
                key,
                reason,
            } => write!(f, "line {line}, column {column}: {key:?} {reason}"),
            Self::Limit { what, limit } => write!(f, "{what} is over its limit of {limit}"),
        }
    }
}

impl std::error::Error for FileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Read { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// An event was refused.
///
/// # Examples
///
/// ```
/// use events_io::EmitError;
/// let e = EmitError::Busy { limit: 10 };
/// assert!(e.to_string().contains("max_in_flight"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum EmitError {
    /// The topic is not valid: 1 to 128 bytes of `[a-z0-9_-]` segments
    /// joined by dots.
    InvalidTopic {
        /// The topic as given.
        topic: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The payload, a header or the key is over its limit.
    TooLarge {
        /// What is too large.
        what: &'static str,
        /// Its size in bytes.
        size: usize,
        /// The limit in bytes.
        limit: usize,
    },
    /// A header name is not valid, or there are too many headers.
    InvalidHeader {
        /// What is wrong.
        reason: &'static str,
    },
    /// `strict` was asked for and no pipeline matches the topic.
    NoPipeline {
        /// The topic.
        topic: String,
    },
    /// The topic matches more pipelines than one event may start.
    TooManyRuns {
        /// The limit.
        limit: usize,
    },
    /// The in-flight limit is reached. Retry later, or raise
    /// `Builder::max_in_flight`.
    Busy {
        /// The limit.
        limit: usize,
    },
    /// The event's tenant has as many runs in flight as its quota allows
    /// (`Builder::tenant_quota`). Retry later, or raise the quota. Nothing
    /// was recorded.
    TenantBusy {
        /// The tenant: the `tenant` header, or empty for events without
        /// one.
        tenant: String,
        /// Its limit.
        limit: usize,
    },
    /// The engine is shutting down.
    ShuttingDown,
    /// The event may not have been recorded: the ledger failed or closed
    /// before it was known to be on the disk. The record can still be found
    /// there at the next open.
    Ledger(LedgerError),
    /// Over a link (feature `remote`): no reply from the engine within
    /// the connected engine's timeout. Whether the request took
    /// effect is not known; a resend with the same key is safe.
    Unavailable {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link (feature `remote`): the link was up, and the request still
    /// waited to be sent when the connected engine's timeout ran out. It was
    /// never sent and had no effect.
    LinkFull {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link: the engine refused the request, since the link's key
    /// may not make it.
    NotAllowed {
        /// The engine's reason.
        reason: String,
    },
    /// Over a link: the engine refused the request for a reason this
    /// version has no variant for (a newer engine).
    Remote {
        /// The engine's error code.
        code: u16,
        /// The engine's reason.
        reason: String,
    },
}

impl fmt::Display for EmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTopic { topic, reason } => {
                write!(f, "the topic {topic:?} is not valid: {reason}")
            }
            Self::TooLarge { what, size, limit } => {
                write!(f, "the {what} is {size} bytes, over its {limit}-byte limit")
            }
            Self::InvalidHeader { reason } => write!(f, "a header is not valid: {reason}"),
            Self::NoPipeline { topic } => {
                write!(f, "no pipeline matches the topic {topic:?}")
            }
            Self::TooManyRuns { limit } => {
                write!(f, "the topic matches more than {limit} pipelines")
            }
            Self::Busy { limit } => write!(
                f,
                "{limit} runs are in flight; retry later or raise `max_in_flight`"
            ),
            Self::TenantBusy { tenant, limit } if tenant.is_empty() => write!(
                f,
                "events without a tenant header have {limit} runs in flight; retry later or raise their quota"
            ),
            Self::TenantBusy { tenant, limit } => write!(
                f,
                "tenant {tenant:?} has {limit} runs in flight; retry later or raise its quota"
            ),
            Self::ShuttingDown => f.write_str("the engine is shutting down"),
            Self::Ledger(e) => write!(f, "the event may not have been recorded: {e}"),
            Self::Unavailable { after } => write!(
                f,
                "no reply from the engine within {} ms",
                after.as_millis()
            ),
            Self::LinkFull { after } => write!(
                f,
                "the link to the engine is full: the request was not sent within {} ms",
                after.as_millis()
            ),
            Self::NotAllowed { reason } => write!(f, "not allowed: {reason}"),
            Self::Remote { code, reason } => {
                write!(f, "refused by the engine (code {code}): {reason}")
            }
        }
    }
}

impl std::error::Error for EmitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
            _ => None,
        }
    }
}

/// A call on a step's context was refused.
///
/// # Examples
///
/// ```
/// use events_io::CtxError;
/// let e = CtxError::TooLarge { what: "output", size: 70_000, limit: 65_536 };
/// assert!(e.to_string().contains("70000"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CtxError {
    /// The output, or a follow-up event, is over its limit.
    TooLarge {
        /// What is too large.
        what: &'static str,
        /// Its size in bytes.
        size: usize,
        /// The limit in bytes.
        limit: usize,
    },
    /// A follow-up event's topic is not valid.
    InvalidTopic {
        /// The topic as given.
        topic: String,
        /// What is wrong with it.
        reason: &'static str,
    },
    /// The step asked for more follow-up events than one step may send.
    TooManyEmits {
        /// The limit.
        limit: usize,
    },
    /// The task monitor took this task away from its worker (it was frozen,
    /// stalled, timed out, or lost): another worker runs the step now, and
    /// this one's result is refused. Return from the handler.
    Fenced,
    /// The ledger may not have recorded a checkpoint or sub-task: it failed
    /// or closed, or on a remote worker no answer came from the engine,
    /// before the record was known to be on the disk. It can still be there,
    /// and a later attempt then resumes from it. Return from the handler:
    /// once the ledger has failed or closed, the step's result is not
    /// recorded either.
    Ledger {
        /// What went wrong.
        reason: String,
    },
    /// A compensation cannot send follow-up events: its run is ending.
    InCompensation,
}

impl fmt::Display for CtxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { what, size, limit } => {
                write!(f, "the {what} is {size} bytes, over its {limit}-byte limit")
            }
            Self::InvalidTopic { topic, reason } => {
                write!(f, "the topic {topic:?} is not valid: {reason}")
            }
            Self::TooManyEmits { limit } => {
                write!(f, "a step may send at most {limit} follow-up events")
            }
            Self::Fenced => f.write_str(
                "the task monitor took this task away; another worker runs the step now",
            ),
            Self::Ledger { reason } => write!(f, "the ledger may not have recorded it: {reason}"),
            Self::InCompensation => {
                f.write_str("a compensation cannot send follow-up events: its run is ending")
            }
        }
    }
}

impl std::error::Error for CtxError {}

/// How the reason of an [`OpenError::Corrupt`] begins when the file that
/// says where a log starts is gone along with the log's start.
pub(crate) const START_LOST: &str =
    "the file `head` in the log directory, which says where the log starts,";

/// That reason in full; `standby` for an open in standby mode.
pub(crate) fn start_lost(standby: bool) -> String {
    format!(
        "{START_LOST} is missing or cannot be read, and the start of the log is gone, so where the \
         log starts is not known. Nothing was changed{}. Restore that file, or the whole ledger \
         directory, from a backup, and do not delete the log's files.",
        if standby {
            ", except that this open had already taken its term in `owner`"
        } else {
            ""
        }
    )
}

/// A dead-letter operation was refused.
///
/// # Examples
///
/// ```
/// use events_io::{DeadLetterError, RunId};
/// let e = DeadLetterError::UnknownRun { run: RunId::from_bytes([0; 16]) };
/// assert!(e.to_string().contains("dead-letter"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum DeadLetterError {
    /// No run with this id is in the dead-letter queue.
    UnknownRun {
        /// The run.
        run: crate::RunId,
    },
    /// The in-flight limit is reached, so the run cannot be replayed now.
    Busy {
        /// The limit.
        limit: usize,
    },
    /// The engine is shutting down.
    ShuttingDown,
    /// A replay of an
    /// [`EffectUnknown`](crate::DeadLetterKind::EffectUnknown) letter,
    /// refused: an attempt of its at-most-once step was taken away while
    /// it ran, and may still make the effect. A replay now could make it
    /// twice. Wait until that attempt ends, or stop the worker or the
    /// application it runs in (a restart frees a handler that hangs for
    /// good), then check whether the effect happened before you replay or
    /// discard. The engine knows of such an attempt in this process, and on
    /// a remote worker's open connection; not on a connection that was
    /// lost, nor from before a restart.
    StillRunning {
        /// The run.
        run: crate::RunId,
        /// The step whose attempt may still run.
        step: String,
        /// Where it runs: a worker of this process, or a remote worker.
        worker: String,
    },
    /// A replay of an
    /// [`EffectUnsettled`](crate::DeadLetterKind::EffectUnsettled) letter,
    /// refused: its run ended by intent (cancelled, or compensated), and
    /// running the step again would undo that end. Check whether the
    /// effect happened and undo it if needed, then discard the letter.
    /// Since 0.7.3.
    EndedByIntent {
        /// The run.
        run: crate::RunId,
        /// The first step the letter names.
        step: String,
    },
    /// The operation may not have been recorded: the ledger failed or closed
    /// before it was known to be on the disk. The record can still be found
    /// there at the next open.
    Ledger(LedgerError),
    /// Over a link (feature `remote`): no reply from the engine within
    /// the connected engine's timeout. Whether the request took
    /// effect is not known; a resend with the same key is safe.
    Unavailable {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link (feature `remote`): the link was up, and the request still
    /// waited to be sent when the connected engine's timeout ran out. It was
    /// never sent and had no effect.
    LinkFull {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link: the engine refused the request, since the link's key
    /// may not make it.
    NotAllowed {
        /// The engine's reason.
        reason: String,
    },
    /// Over a link: the engine refused the request for a reason this
    /// version has no variant for (a newer engine).
    Remote {
        /// The engine's error code.
        code: u16,
        /// The engine's reason.
        reason: String,
    },
}

impl fmt::Display for DeadLetterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownRun { run } => {
                write!(f, "run {run} is not in the dead-letter queue")
            }
            Self::Busy { limit } => write!(
                f,
                "{limit} runs are in flight; retry later or raise `max_in_flight`"
            ),
            Self::ShuttingDown => f.write_str("the engine is shutting down"),
            Self::StillRunning { run, step, worker } => write!(
                f,
                "step {step:?} of run {run} may still be running on {worker}, and could \
                 still make its effect: wait until it ends, or stop that worker or the \
                 application, then check whether the effect happened before you replay \
                 or discard"
            ),
            Self::EndedByIntent { run, step } => write!(
                f,
                "run {run} ended by intent, and its letter says step {step:?} may have made \
                 its effect: a replay would run the step again and undo that end; check \
                 whether the effect happened, undo it if needed, then discard the letter"
            ),
            Self::Ledger(e) => write!(f, "the operation may not have been recorded: {e}"),
            Self::Unavailable { after } => write!(
                f,
                "no reply from the engine within {} ms",
                after.as_millis()
            ),
            Self::LinkFull { after } => write!(
                f,
                "the link to the engine is full: the request was not sent within {} ms",
                after.as_millis()
            ),
            Self::NotAllowed { reason } => write!(f, "not allowed: {reason}"),
            Self::Remote { code, reason } => {
                write!(f, "refused by the engine (code {code}): {reason}")
            }
        }
    }
}

impl std::error::Error for DeadLetterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
            _ => None,
        }
    }
}

/// A cancel was refused.
///
/// # Examples
///
/// ```
/// use events_io::{CancelError, RunId};
/// let e = CancelError::Finished { run: RunId::from_bytes([0; 16]) };
/// assert!(e.to_string().contains("finished"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum CancelError {
    /// The engine does not know this run.
    UnknownRun {
        /// The run.
        run: crate::RunId,
    },
    /// The run has finished, or is in the dead-letter queue (discard it
    /// there instead).
    Finished {
        /// The run.
        run: crate::RunId,
    },
    /// The engine is shutting down.
    ShuttingDown,
    /// The cancel may not have been recorded: the ledger failed or closed
    /// before it was known to be on the disk. The record can still be found
    /// there at the next open.
    Ledger(LedgerError),
    /// Over a link (feature `remote`): no reply from the engine within
    /// the connected engine's timeout. Whether the request took
    /// effect is not known; a resend with the same key is safe.
    Unavailable {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link (feature `remote`): the link was up, and the request still
    /// waited to be sent when the connected engine's timeout ran out. It was
    /// never sent and had no effect.
    LinkFull {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link: the engine refused the request, since the link's key
    /// may not make it.
    NotAllowed {
        /// The engine's reason.
        reason: String,
    },
    /// Over a link: the engine refused the request for a reason this
    /// version has no variant for (a newer engine).
    Remote {
        /// The engine's error code.
        code: u16,
        /// The engine's reason.
        reason: String,
    },
}

impl fmt::Display for CancelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownRun { run } => write!(f, "run {run} is not known to this engine"),
            Self::Finished { run } => write!(
                f,
                "run {run} has finished or is in the dead-letter queue; it cannot be cancelled"
            ),
            Self::ShuttingDown => f.write_str("the engine is shutting down"),
            Self::Ledger(e) => write!(f, "the cancel may not have been recorded: {e}"),
            Self::Unavailable { after } => write!(
                f,
                "no reply from the engine within {} ms",
                after.as_millis()
            ),
            Self::LinkFull { after } => write!(
                f,
                "the link to the engine is full: the request was not sent within {} ms",
                after.as_millis()
            ),
            Self::NotAllowed { reason } => write!(f, "not allowed: {reason}"),
            Self::Remote { code, reason } => {
                write!(f, "refused by the engine (code {code}): {reason}")
            }
        }
    }
}

impl std::error::Error for CancelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
            _ => None,
        }
    }
}

/// `run_until_idle` was refused.
///
/// # Examples
///
/// ```
/// use events_io::RunError;
/// assert!(RunError::NotInline.to_string().contains("inline"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum RunError {
    /// The engine runs steps on its own workers; `run_until_idle` is for an
    /// engine built with `Builder::inline`.
    NotInline,
    /// The ledger failed; the engine has stopped. Restart the process.
    Ledger(LedgerError),
    /// In a connected process (feature `remote`): the call belongs to the
    /// engine that owns the ledger.
    NotOwner {
        /// The call.
        call: &'static str,
    },
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotInline => f.write_str(
                "`run_until_idle` drives an engine built with `Builder::inline`; this one has its own workers",
            ),
            Self::Ledger(e) => write!(f, "the engine stopped: {e}"),
            Self::NotOwner { call } => write!(
                f,
                "`{call}` is for the engine that owns the ledger, not a connected process"
            ),
        }
    }
}

impl std::error::Error for RunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
            Self::NotInline | Self::NotOwner { .. } => None,
        }
    }
}

/// A monitor call got no answer. An engine in this process always answers;
/// a connected one (feature `remote`, D-071) asks the engine that owns the
/// ledger, which may be unreachable or may refuse.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::memory()?;
/// match engine.monitor().snapshot() {
///     Ok(snap) => println!("{} runs in flight", snap.live_runs),
///     Err(e) => eprintln!("no snapshot: {e}"),
/// }
/// # Ok(()) }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum MonitorError {
    /// Over a link: no reply from the engine within the connected engine's
    /// timeout, reconnects included.
    Unavailable {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link (feature `remote`): the link was up, and the request still
    /// waited to be sent when the connected engine's timeout ran out. It was
    /// never sent and had no effect.
    LinkFull {
        /// How long the call waited.
        after: std::time::Duration,
    },
    /// Over a link: the key may not read the engine's state (it lacks the
    /// `MONITOR` right). The engine reports the refusal as a security
    /// signal.
    NotAllowed {
        /// Why.
        reason: String,
    },
    /// The connected engine was shut down, or the engine is shutting down.
    ShuttingDown,
    /// Over a link: the engine refused for a reason this version has no
    /// variant for, or its answer did not decode.
    Remote {
        /// The engine's error code; 0 for an answer that did not decode.
        code: u16,
        /// The reason.
        reason: String,
    },
}

impl fmt::Display for MonitorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable { after } => write!(
                f,
                "no reply from the engine within {} ms",
                after.as_millis()
            ),
            Self::LinkFull { after } => write!(
                f,
                "the link to the engine is full: the request was not sent within {} ms",
                after.as_millis()
            ),
            Self::NotAllowed { reason } => write!(f, "not allowed: {reason}"),
            Self::ShuttingDown => f.write_str("the engine is shutting down"),
            Self::Remote { code, reason } => {
                write!(f, "refused by the engine (code {code}): {reason}")
            }
        }
    }
}

impl std::error::Error for MonitorError {}

/// Shutdown did not finish cleanly. Everything acknowledged is still in the
/// ledger and resumes at the next open.
///
/// # Examples
///
/// ```
/// use events_io::{LedgerError, ShutdownError};
/// let e = ShutdownError::Ledger(LedgerError::Failed);
/// assert!(e.to_string().contains("next open"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum ShutdownError {
    /// The ledger failed while closing.
    Ledger(LedgerError),
}

impl fmt::Display for ShutdownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ledger(e) => write!(
                f,
                "the ledger failed while closing ({e}); what was acknowledged resumes at the next open"
            ),
        }
    }
}

impl std::error::Error for ShutdownError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Ledger(e) => Some(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn test_ledger_error_display_says_what_to_do() {
        let cases = [
            LedgerError::Io {
                context: "flush the log",
                source: io::Error::other("disk gone"),
            },
            LedgerError::Failed,
            LedgerError::TooLarge { size: 10, limit: 5 },
            LedgerError::EpochsExhausted,
            LedgerError::Closed,
        ];
        for e in &cases {
            assert!(!e.to_string().is_empty());
        }
        assert!(cases[0].source().is_some());
        assert!(cases[1].source().is_none());
        assert!(cases[2].to_string().contains("10 bytes"));
    }

    #[test]
    fn test_open_error_display_and_source() {
        let io = OpenError::Io {
            context: "lock",
            source: io::Error::other("x"),
        };
        assert!(io.source().is_some());
        let corrupt = OpenError::Corrupt {
            offset: 77,
            reason: "checksum".into(),
        };
        assert!(corrupt.to_string().contains("77"));
        assert!(corrupt.source().is_none());
        assert!(
            OpenError::Unsupported { version: 9 }
                .to_string()
                .contains('9')
        );
        let wrapped = OpenError::from(LedgerError::Failed);
        assert!(wrapped.source().is_some());
        assert!(
            OpenError::Locked { dir: "d".into() }
                .to_string()
                .contains("standby")
        );
    }
}
