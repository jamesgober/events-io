//! What a handler sees: the task it runs, and the context it works through.

use std::{fmt, sync::Arc, time::Duration};

use crate::{
    core::Event,
    error::CtxError,
    id::{EventId, IdempotencyKey, RunId, Token},
    pipeline::Spec,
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

/// A step handler: any function or closure from a context to a result.
pub(crate) type HandlerFn = Arc<dyn Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync>;

/// One attempt of one step, as a worker receives it.
pub(crate) struct Task {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) token: Token,
    pub(crate) attempt: u32,
    pub(crate) spec: Arc<Spec>,
    pub(crate) event: Arc<Event>,
    pub(crate) input: Arc<[u8]>,
    /// The outputs of the run's completed steps when the task was dispatched.
    pub(crate) outputs: Vec<(u16, Arc<[u8]>)>,
    pub(crate) key: IdempotencyKey,
    pub(crate) handler: HandlerFn,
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
    pub(crate) output: Option<Vec<u8>>,
    pub(crate) emits: Vec<FollowUp>,
    emit_bytes: usize,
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
    pub(crate) fn new(task: &'a Task) -> Self {
        Self {
            task,
            output: None,
            emits: Vec::new(),
            emit_bytes: 0,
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

    /// The attempt number, 1 for the first. A worker replaced after a crash
    /// runs the same attempt number again.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.task.attempt
    }

    /// The key this step's effects carry: the same on every attempt, after a
    /// worker is replaced, and after a restart. Pass it to anything that can
    /// apply a request once per key.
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
        let index = self.task.spec.steps.iter().position(|s| &*s.name == step)?;
        self.task
            .outputs
            .iter()
            .find(|(i, _)| usize::from(*i) == index)
            .map(|(_, o)| &**o)
    }

    /// Sends a follow-up event once this step completes. It is recorded in
    /// the same ledger record as the completion, so the step's result and
    /// its follow-ups are recorded together or not at all, and each is
    /// emitted exactly once. Nothing is sent if the handler fails.
    ///
    /// # Errors
    ///
    /// [`CtxError::InvalidTopic`], [`CtxError::TooLarge`] (over 4 MiB of
    /// follow-ups per step) or [`CtxError::TooManyEmits`] (over 256).
    pub fn emit(&mut self, topic: &str, payload: &[u8]) -> Result<(), CtxError> {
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorKind {
    Retry,
    RetryAfter(Duration),
    Permanent,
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
