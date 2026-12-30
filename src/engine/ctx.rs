//! What a handler sees: the task it runs, and the context it works through.

use std::{
    fmt,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

#[cfg(feature = "remote")]
use super::lease::Asks;
use super::{
    link::{ToCore, asking},
    monitor::WorkerSlot,
};
use crate::{
    core::Event,
    error::CtxError,
    id::{EventId, IdempotencyKey, RunId, Token},
    pipeline::{CondSpec, Spec, name_ok},
    topic::check_topic,
};

/// The largest output one step may record: 64 KiB.
pub const MAX_OUTPUT: usize = 64 * 1024;
/// The most follow-up events one step may send.
pub const MAX_EMITS: usize = 256;
/// The most bytes of follow-up payloads one step may send: 4 MiB.
pub const MAX_EMIT_BYTES: usize = 4 * 1024 * 1024;
/// The longest failure reason kept: 1 KiB.
pub const MAX_REASON: usize = 1024;
/// The largest checkpoint state: 1 MiB.
pub const MAX_CHECKPOINT: usize = 1024 * 1024;
/// The most sub-tasks one step may record.
pub const MAX_SUBTASKS: usize = 1024;
/// The most bytes of sub-task outputs one step may record: 4 MiB.
pub const MAX_SUBTASK_BYTES: usize = 4 * 1024 * 1024;

/// A step handler: any function or closure from a context to a result.
pub(crate) type HandlerFn = Arc<dyn Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync>;

/// What a task's worker was told. A worker asks again on a new link when the
/// old one goes down before the answer, and the network can deliver the first
/// question after the second was answered: such a copy must not settle a step
/// whose handler may be running. Read and written under the shard lock. Gone
/// with its task: leases live in memory and a task is built only with a new
/// token, so an engine that opens the ledger again, or takes it over, refuses
/// a question about an old one before it gets here.
#[derive(Default)]
pub(crate) struct Told {
    /// It may go on: its run was live, and it held its step.
    pub(crate) hold: AtomicBool,
    /// Its effect is marked, and its handler may run.
    pub(crate) effect: AtomicBool,
}

/// One attempt of one step, as a worker receives it.
pub(crate) struct Task {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) token: Token,
    pub(crate) attempt: u32,
    pub(crate) spec: Arc<Spec>,
    /// The version of the pipeline the run follows.
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    pub(crate) version: u32,
    pub(crate) event: Arc<Event>,
    pub(crate) input: Arc<[u8]>,
    /// The outputs of the run's completed steps when the task was dispatched.
    pub(crate) outputs: Vec<(u16, Arc<[u8]>)>,
    pub(crate) key: IdempotencyKey,
    pub(crate) handler: HandlerFn,
    /// The registered predicate of the step's named condition.
    pub(crate) check: Option<CondFn>,
    /// The step's last checkpoint when the task was dispatched.
    pub(crate) resume: Option<(u64, Arc<[u8]>)>,
    /// The step's finished sub-tasks when the task was dispatched.
    pub(crate) subtasks: Vec<(Box<str>, Arc<[u8]>)>,
    /// A suspect that holds the alone mark, its slot marked so (D-088).
    pub(crate) alone: bool,
    pub(crate) told: Told,
    /// The requests about it that the engine holds, for a task out on a
    /// link (D-087).
    #[cfg(feature = "remote")]
    pub(crate) asks: Asks,
}

/// A condition predicate: decides from what the run knows whether a step
/// runs.
pub(crate) type CondFn = Arc<dyn Fn(&Check<'_>) -> bool + Send + Sync>;

/// What a condition predicate sees: the event that started the run and the
/// outputs of its completed steps. It records nothing and cannot fail; a
/// predicate that panics counts as a temporary failure of its step.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::builder().inline().build()?;
/// engine.condition("is_premium", |c| c.header("tier") == Some(&b"gold"[..]))?;
/// # Ok(()) }
/// ```
pub struct Check<'a> {
    task: &'a Task,
}

impl fmt::Debug for Check<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Check")
            .field("run", &self.task.run)
            .field("step", &self.step())
            .finish_non_exhaustive()
    }
}

impl<'a> Check<'a> {
    pub(crate) fn new(task: &'a Task) -> Self {
        Self { task }
    }

    /// The event's topic.
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.task.event.topic
    }

    /// The event's payload.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.task.event.payload
    }

    /// The event header `name`, if the event has it.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.task.event.header(name)
    }

    /// The output of a completed step of this run, by name; `None` if it
    /// did not complete (or was skipped).
    #[must_use]
    pub fn output_of(&self, step: &str) -> Option<&[u8]> {
        output_of(self.task, step)
    }

    /// The step the condition is on.
    #[must_use]
    pub fn step(&self) -> &str {
        &self.task.spec.steps[usize::from(self.task.step)].name
    }

    /// The run.
    #[must_use]
    pub fn run_id(&self) -> RunId {
        self.task.run
    }

    /// Whether the condition holds, `predicate` being the registered one for
    /// a named condition.
    pub(crate) fn passes(&self, c: &CondSpec, predicate: Option<&CondFn>) -> bool {
        match c {
            CondSpec::Header { name, test } => test.passes(self.header(name)),
            CondSpec::Output { step, test } => test.passes(
                self.task
                    .outputs
                    .iter()
                    .find(|(i, _)| i == step)
                    .map(|(_, o)| &**o),
            ),
            CondSpec::Named(_) => predicate.is_some_and(|p| p(self)),
        }
    }
}

fn output_of<'t>(task: &'t Task, step: &str) -> Option<&'t [u8]> {
    let index = task.spec.steps.iter().position(|s| &*s.name == step)?;
    task.outputs
        .iter()
        .find(|(i, _)| usize::from(*i) == index)
        .map(|(_, o)| &**o)
}

/// A follow-up event a handler asked for.
#[derive(Debug, Clone)]
pub(crate) struct FollowUp {
    pub(crate) topic: String,
    pub(crate) payload: Vec<u8>,
}

/// The context a handler runs in: its input, the run it belongs to, and the
/// ways it records results.
///
/// # Examples
///
/// ```
/// use events_io::{Ctx, StepError};
///
/// fn thumbnails(ctx: &mut Ctx) -> Result<(), StepError> {
///     let listing = ctx.input().to_vec();
///     ctx.set_output(&listing)?;
///     ctx.emit("listing.thumbnails_ready", &listing)?;
///     Ok(())
/// }
/// # let _ = thumbnails;
/// ```
pub struct Ctx<'a> {
    task: &'a Task,
    /// The core, through the link: the only way a step reaches it.
    core: &'a dyn ToCore,
    slot: &'a WorkerSlot,
    pub(crate) output: Option<Vec<u8>>,
    pub(crate) emits: Vec<FollowUp>,
    emit_bytes: usize,
    /// The last checkpoint's state: the one resumed from, or a later one.
    resume: Option<Arc<[u8]>>,
    /// Sub-tasks finished by this attempt.
    done: Vec<(Box<str>, Arc<[u8]>)>,
}

impl fmt::Debug for Ctx<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctx")
            .field("run", &self.task.run)
            .field("step", &self.step())
            .field("attempt", &self.task.attempt)
            .finish_non_exhaustive()
    }
}

impl<'a> Ctx<'a> {
    pub(super) fn new(task: &'a Task, core: &'a dyn ToCore, slot: &'a WorkerSlot) -> Self {
        Self {
            task,
            core,
            slot,
            output: None,
            emits: Vec::new(),
            emit_bytes: 0,
            resume: task.resume.as_ref().map(|(_, s)| Arc::clone(s)),
            done: Vec::new(),
        }
    }

    /// The step's input: the event payload, or the output of the step named
    /// in [`Step::input`](crate::Step::input).
    #[must_use]
    pub fn input(&self) -> &[u8] {
        &self.task.input
    }

    /// The topic of the event that started the run.
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.task.event.topic
    }

    /// A header of the event that started the run.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&[u8]> {
        self.task.event.header(name)
    }

    /// The run this step belongs to.
    #[must_use]
    pub fn run_id(&self) -> RunId {
        self.task.run
    }

    /// The event that started the run.
    #[must_use]
    pub fn event_id(&self) -> EventId {
        self.task.event.id
    }

    /// The step's name.
    #[must_use]
    pub fn step(&self) -> &str {
        self.task
            .spec
            .steps
            .get(usize::from(self.task.step))
            .map_or("", |s| &s.name)
    }

    /// The pipeline's name.
    #[cfg(feature = "http")]
    pub(crate) fn pipeline(&self) -> &str {
        &self.task.spec.name
    }

    /// The request of the HTTP step this context runs.
    #[cfg(feature = "http")]
    pub(crate) fn http_spec(&self) -> Option<Arc<crate::steps::http::HttpSpec>> {
        self.task
            .spec
            .steps
            .get(usize::from(self.task.step))
            .and_then(|s| s.http.clone())
    }

    /// Queues a monitor event for the watchers.
    #[cfg(feature = "http")]
    pub(crate) fn publish(&self, make: impl FnOnce() -> crate::engine::MonitorEvent) {
        self.core.event(make());
    }

    /// The attempt number, 1 for the first. A worker replaced after a crash
    /// runs the same attempt number again.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.task.attempt
    }

    /// The key this step's effects carry: the same on every attempt, after a
    /// worker is replaced, after a restart, and when its dead letter is
    /// replayed. Pass it to anything that can apply a request once per key:
    /// for an [`Effect::AtMostOnce`](crate::Effect::AtMostOnce) step it is
    /// what stops an attempt taken away, still running, from making the
    /// effect a second time.
    #[must_use]
    pub fn idempotency_key(&self) -> &IdempotencyKey {
        &self.task.key
    }

    /// Records the step's output (up to 64 KiB), readable by later steps.
    /// It is recorded only if the handler returns `Ok`.
    ///
    /// # Errors
    ///
    /// [`CtxError::TooLarge`] past 64 KiB.
    pub fn set_output(&mut self, bytes: &[u8]) -> Result<(), CtxError> {
        if bytes.len() > MAX_OUTPUT {
            return Err(CtxError::TooLarge {
                what: "output",
                size: bytes.len(),
                limit: MAX_OUTPUT,
            });
        }
        self.output = Some(bytes.to_vec());
        Ok(())
    }

    /// The output of a completed step of this run, by name.
    #[must_use]
    pub fn output_of(&self, step: &str) -> Option<&[u8]> {
        output_of(self.task, step)
    }

    /// Sends a follow-up event once this step completes. It is recorded in
    /// the same ledger record as the completion, so the step's result and
    /// its follow-ups are recorded together or not at all, and each is
    /// emitted exactly once. Nothing is sent if the handler fails.
    ///
    /// # Errors
    ///
    /// [`CtxError::InvalidTopic`], [`CtxError::TooLarge`] (over 4 MiB of
    /// follow-ups per step), [`CtxError::TooManyEmits`] (over 256), or
    /// [`CtxError::InCompensation`] in a compensation.
    pub fn emit(&mut self, topic: &str, payload: &[u8]) -> Result<(), CtxError> {
        if self.task.spec.steps[usize::from(self.task.step)]
            .undoes
            .is_some()
        {
            return Err(CtxError::InCompensation);
        }
        check_topic(topic).map_err(|f| CtxError::InvalidTopic {
            topic: topic.to_owned(),
            reason: f.describe(),
        })?;
        if self.emits.len() >= MAX_EMITS {
            return Err(CtxError::TooManyEmits { limit: MAX_EMITS });
        }
        let total = self.emit_bytes.saturating_add(payload.len());
        if total > MAX_EMIT_BYTES {
            return Err(CtxError::TooLarge {
                what: "follow-up events",
                size: total,
                limit: MAX_EMIT_BYTES,
            });
        }
        self.emit_bytes = total;
        self.emits.push(FollowUp {
            topic: topic.to_owned(),
            payload: payload.to_vec(),
        });
        Ok(())
    }

    /// Tells the monitor this task is alive. A step that may run longer
    /// than its heartbeat timeout (default 15 seconds) must call this,
    /// [`progress`](Self::progress) or [`checkpoint`](Self::checkpoint) more
    /// often than that, or it is fenced as frozen and its step given to a
    /// new worker. Costs a load and a store: no lock, no allocation, no
    /// disk.
    ///
    /// # Errors
    ///
    /// [`CtxError::Fenced`] once the monitor has taken the task away: stop
    /// and return; the result is refused.
    ///
    /// # Examples
    ///
    /// ```
    /// fn crunch(ctx: &mut events_io::Ctx) -> Result<(), events_io::StepError> {
    ///     for _chunk in 0..3 {
    ///         ctx.heartbeat()?;
    ///     }
    ///     Ok(())
    /// }
    /// # let _ = crunch;
    /// ```
    pub fn heartbeat(&self) -> Result<(), CtxError> {
        if self.slot.heartbeat(self.task.token.get(), self.core.mono()) {
            Ok(())
        } else {
            Err(CtxError::Fenced)
        }
    }

    /// Reports progress (any number that moves as work is done, such as
    /// items processed), which is also a heartbeat. Once a task reports
    /// progress, the monitor fences it as stalled if the number stops
    /// moving for the step's stall timeout (default 60 seconds), even while
    /// heartbeats arrive.
    ///
    /// # Errors
    ///
    /// [`CtxError::Fenced`] once the monitor has taken the task away.
    ///
    /// # Examples
    ///
    /// ```
    /// fn import(ctx: &mut events_io::Ctx) -> Result<(), events_io::StepError> {
    ///     for row in 0..1_000u64 {
    ///         ctx.progress(row)?;
    ///     }
    ///     Ok(())
    /// }
    /// # let _ = import;
    /// ```
    pub fn progress(&self, n: u64) -> Result<(), CtxError> {
        // Values from u64::MAX / 2 up are the checkpoint sequence's.
        let n = n.min(u64::MAX / 2 - 1);
        if self
            .slot
            .progress(self.task.token.get(), n, self.core.mono())
        {
            Ok(())
        } else {
            Err(CtxError::Fenced)
        }
    }

    /// Records `state` (up to 1 MiB) durably as this step's checkpoint, and
    /// returns once it is on disk. A worker that replaces this one, or the
    /// step's next attempt, or the step after a restart, starts with
    /// [`resume`](Self::resume) returning this state (or a later one). Also
    /// a heartbeat and progress. A step's checkpoints are dropped when it
    /// completes.
    ///
    /// # Errors
    ///
    /// [`CtxError::TooLarge`] past 1 MiB, [`CtxError::Fenced`] once the
    /// monitor has taken the task away, [`CtxError::Ledger`] if it may
    /// not have been recorded.
    ///
    /// # Examples
    ///
    /// ```
    /// fn copy(ctx: &mut events_io::Ctx) -> Result<(), events_io::StepError> {
    ///     let from = ctx.resume().map_or(0, |s| u64::from_le_bytes(s.try_into().unwrap_or([0; 8])));
    ///     for block in from..4 {
    ///         // ... copy block ...
    ///         ctx.checkpoint(&(block + 1).to_le_bytes())?;
    ///     }
    ///     Ok(())
    /// }
    /// # let _ = copy;
    /// ```
    pub fn checkpoint(&mut self, state: &[u8]) -> Result<(), CtxError> {
        if state.len() > MAX_CHECKPOINT {
            return Err(CtxError::TooLarge {
                what: "checkpoint",
                size: state.len(),
                limit: MAX_CHECKPOINT,
            });
        }
        asking(self.core, self.slot, || {
            self.core.checkpoint(self.task, self.slot, state)
        })?;
        self.resume = Some(state.into());
        Ok(())
    }

    /// The state of the step's last checkpoint: the one this attempt
    /// resumed from, or one it recorded since. `None` if the step has none.
    #[must_use]
    pub fn resume(&self) -> Option<&[u8]> {
        self.resume.as_deref()
    }

    /// Runs the sub-task `name` once: if a worker before this one (an
    /// earlier attempt, a worker this one replaced, the step before a
    /// restart) finished it, returns its recorded output without running
    /// `f`. Otherwise runs `f` with the sub-task's idempotency key, records
    /// its output (up to 64 KiB) durably, and returns it. A crash between
    /// `f` and the record runs `f` again with the same key, and so does a
    /// fenced worker still inside `f` when its replacement reaches the same
    /// sub-task; then the first output recorded is the one every attempt
    /// gets.
    ///
    /// A step may record up to 1,024 sub-tasks and 4 MiB of their outputs.
    /// They are dropped when the step completes.
    ///
    /// # Errors
    ///
    /// Whatever `f` returns; a permanent [`StepError`] for a name that is
    /// not valid (1 to 128 bytes of ASCII letters, digits and `_ . - : * #`)
    /// or an output over the limits; a temporary one if the task was fenced
    /// or the record failed.
    ///
    /// # Examples
    ///
    /// ```
    /// fn onboard(ctx: &mut events_io::Ctx) -> Result<(), events_io::StepError> {
    ///     let account = ctx.subtask("create-account", |key| {
    ///         // Send `key` with the request, so a repeat is applied once.
    ///         let _ = key;
    ///         Ok(b"acct-42".to_vec())
    ///     })?;
    ///     ctx.subtask("send-welcome", |_key| Ok(Vec::new()))?;
    ///     ctx.set_output(&account)?;
    ///     Ok(())
    /// }
    /// # let _ = onboard;
    /// ```
    pub fn subtask<F>(&mut self, name: &str, f: F) -> Result<Vec<u8>, StepError>
    where
        F: FnOnce(&IdempotencyKey) -> Result<Vec<u8>, StepError>,
    {
        if !name_ok(name) {
            return Err(StepError::permanent(format!(
                "sub-task name {name:?} is not valid"
            )));
        }
        let recorded = self
            .done
            .iter()
            .chain(self.task.subtasks.iter())
            .find(|(n, _)| &**n == name)
            .map(|(_, o)| o.to_vec());
        if let Some(o) = recorded {
            return Ok(o);
        }
        if self.is_fenced() {
            return Err(StepError::retry(CtxError::Fenced));
        }
        // Recorded since the task was dispatched, by a worker it replaced?
        // And does this task still hold its step?
        match asking(self.core, self.slot, || {
            self.core.subtask_recorded(self.task, name)
        }) {
            Ok(Some(o)) => {
                self.done.push((name.into(), Arc::clone(&o)));
                return Ok(o.to_vec());
            }
            Ok(None) => {}
            Err(e) => return Err(StepError::retry(e)),
        }
        let key = self.task.key.subtask(name);
        let out = f(&key)?;
        if out.len() > MAX_OUTPUT {
            return Err(StepError::permanent(CtxError::TooLarge {
                what: "sub-task output",
                size: out.len(),
                limit: MAX_OUTPUT,
            }));
        }
        let kept = asking(self.core, self.slot, || {
            self.core.subtask_done(self.task, name, out)
        })
        .map_err(|e| match e {
            CtxError::TooLarge { .. } => StepError::permanent(e),
            _ => StepError::retry(e),
        })?;
        let o = kept.to_vec();
        self.done.push((name.into(), kept));
        Ok(o)
    }

    /// Whether the monitor has taken this task away. A fenced task's
    /// result, checkpoints and heartbeats are refused; it should return.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        !self.slot.holds(self.task.token.get())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorKind {
    Retry,
    RetryAfter(Duration),
    Permanent,
    /// The handler cannot tell whether its effect happened.
    Unknown,
}

/// How a step failed, as its handler reports it.
///
/// A temporary failure is retried under the step's retry policy; a permanent
/// one fails the run, which goes to the dead-letter queue. Any
/// `std::error::Error` converts to a temporary failure, so `?` works in a
/// handler. A panic in a handler counts as a temporary failure too.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use events_io::StepError;
///
/// let e = StepError::permanent("listing 42 does not exist");
/// assert!(e.is_permanent());
/// assert!(!StepError::retry("timeout").is_permanent());
/// let later = StepError::retry_after(Duration::from_secs(30), "rate limited");
/// assert_eq!(later.reason(), "rate limited");
/// let from_io: StepError = std::io::Error::other("connection reset").into();
/// assert!(!from_io.is_permanent());
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct StepError {
    pub(crate) kind: ErrorKind,
    reason: String,
}

fn bounded(reason: String) -> String {
    if reason.len() <= MAX_REASON {
        return reason;
    }
    let mut end = MAX_REASON;
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason[..end].to_owned()
}

impl StepError {
    /// A temporary failure: try again under the retry policy.
    #[must_use]
    pub fn retry(reason: impl fmt::Display) -> Self {
        Self {
            kind: ErrorKind::Retry,
            reason: bounded(reason.to_string()),
        }
    }

    /// A temporary failure: try again after `delay` (up to 365 days),
    /// instead of the policy's backoff. Still counts as an attempt.
    #[must_use]
    pub fn retry_after(delay: Duration, reason: impl fmt::Display) -> Self {
        Self {
            kind: ErrorKind::RetryAfter(delay.min(Duration::from_secs(365 * 24 * 3600))),
            reason: bounded(reason.to_string()),
        }
    }

    /// A permanent failure: do not try again. The run goes to the
    /// dead-letter queue.
    #[must_use]
    pub fn permanent(reason: impl fmt::Display) -> Self {
        Self {
            kind: ErrorKind::Permanent,
            reason: bounded(reason.to_string()),
        }
    }

    /// The handler cannot tell whether its effect happened: a request timed
    /// out after it was sent, or a mail server dropped the connection after
    /// the message. An [`Effect::AtMostOnce`](crate::Effect::AtMostOnce)
    /// step is not tried again: its run goes to the dead-letter queue as
    /// [`DeadLetterKind::EffectUnknown`](crate::DeadLetterKind::EffectUnknown).
    /// An at-least-once step treats it as a temporary failure and retries.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::StepError;
    /// let e = StepError::unknown("timed out after the request was sent");
    /// assert!(!e.is_permanent());
    /// assert!(e.to_string().contains("outcome unknown"));
    /// ```
    #[must_use]
    pub fn unknown(reason: impl fmt::Display) -> Self {
        Self {
            kind: ErrorKind::Unknown,
            reason: bounded(reason.to_string()),
        }
    }

    /// Whether the failure is permanent.
    #[must_use]
    pub fn is_permanent(&self) -> bool {
        self.kind == ErrorKind::Permanent
    }

    /// The reason, up to 1 KiB.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl<E: std::error::Error> From<E> for StepError {
    fn from(e: E) -> Self {
        Self::retry(e)
    }
}

impl fmt::Display for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            ErrorKind::Retry => write!(f, "temporary failure: {}", self.reason),
            ErrorKind::RetryAfter(d) => {
                write!(f, "temporary failure, retry after {d:?}: {}", self.reason)
            }
            ErrorKind::Permanent => write!(f, "permanent failure: {}", self.reason),
            ErrorKind::Unknown => write!(f, "outcome unknown: {}", self.reason),
        }
    }
}

impl fmt::Debug for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StepError({self})")
    }
}

/// The message of a caught panic.
pub(crate) fn panic_message(p: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        format!("handler panicked: {s}")
    } else if let Some(s) = p.downcast_ref::<String>() {
        format!("handler panicked: {s}")
    } else {
        "handler panicked".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reasons_are_cut_to_the_limit_on_a_char_boundary() {
        let long = "é".repeat(1000); // 2000 bytes
        let e = StepError::retry(&long);
        assert!(e.reason().len() <= MAX_REASON);
        assert!(e.reason().chars().all(|c| c == 'é'));
        assert_eq!(StepError::retry("x").reason(), "x");
    }

    #[test]
    fn test_step_error_kinds_display() {
        assert!(StepError::retry("a").to_string().contains("temporary"));
        assert!(StepError::permanent("a").to_string().contains("permanent"));
        let r = StepError::retry_after(Duration::from_secs(400 * 86_400), "a");
        assert_eq!(
            r.kind,
            ErrorKind::RetryAfter(Duration::from_secs(365 * 86_400))
        );
        assert!(r.to_string().contains("retry after"));
        assert!(format!("{r:?}").starts_with("StepError("));
    }

    #[test]
    fn test_panic_messages() {
        assert_eq!(panic_message(&"boom"), "handler panicked: boom");
        assert_eq!(panic_message(&String::from("b")), "handler panicked: b");
        assert_eq!(panic_message(&7u8), "handler panicked");
    }
}
