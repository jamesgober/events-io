//! Pipelines and steps: the builders an application uses, and the validated
//! `Spec` the engine records in the ledger and runs.

use std::{collections::HashMap, sync::Arc, time::Duration};

pub(crate) mod cron;
pub(crate) mod file;

use cron::Cron;

use crate::{
    error::DefineError,
    ledger::codec::{DecodeError, Reader, put_bytes, put_varint},
    topic::{Pattern, TOPIC_MAX},
};

/// The most steps one pipeline may have.
pub const MAX_STEPS: usize = 256;
/// The most trigger patterns one pipeline may have.
pub const MAX_TRIGGERS: usize = 64;
/// The most attempts a retry policy may allow.
pub const MAX_ATTEMPTS: u32 = 100;
/// The longest pipeline, step or handler name, in bytes.
pub const NAME_MAX: usize = 128;
/// The longest backoff a retry policy may name: 365 days.
const BACKOFF_MAX: Duration = Duration::from_secs(365 * 24 * 3600);
/// The most worker replacements a step may be allowed before it is a poison
/// task.
pub const MAX_REPLACEMENTS: u32 = 100;
/// The longest step timeout, heartbeat timeout or stall timeout: 365 days.
const WATCH_MAX: Duration = BACKOFF_MAX;
/// The longest delay a `delay` step waits.
pub const MAX_DELAY: Duration = Duration::from_secs(365 * 24 * 3600);

/// The default step timeout: 5 minutes.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// The default heartbeat timeout: 15 seconds.
const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(15);
/// The default stall timeout: 60 seconds.
const DEFAULT_STALL: Duration = Duration::from_secs(60);
/// The default number of worker replacements before a poison task.
const DEFAULT_REPLACEMENTS: u32 = 3;

/// Checks a header name: 1 to 128 bytes of ASCII letters, digits and `_ . -`.
pub(crate) fn header_name_ok(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

/// The longest value a condition may compare with: 4 KiB.
pub const MAX_CONDITION_VALUE: usize = 4 * 1024;

/// Checks a pipeline, step or handler name: 1 to 128 bytes of ASCII letters,
/// digits and `_ . - : * #`.
pub(crate) fn name_ok(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= NAME_MAX
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-:*#".contains(&b))
}

/// How often a step is tried, and how long it waits between attempts.
///
/// Each wait is drawn at random between zero and a cap that doubles with
/// every failure, from `min` up to `max` (exponential backoff with full
/// jitter), so many runs failing at once do not retry at once.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use events_io::Retry;
///
/// let r = Retry::attempts(3).backoff(Duration::from_millis(200), Duration::from_secs(30));
/// assert_eq!(r.max_attempts(), 3);
/// assert_eq!(Retry::none().max_attempts(), 1);
/// assert_eq!(Retry::default().max_attempts(), 5);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    attempts: u32,
    min: Duration,
    max: Duration,
}

impl Default for Retry {
    /// Five attempts, waiting from 1 second up to 10 minutes.
    fn default() -> Self {
        Self {
            attempts: 5,
            min: Duration::from_secs(1),
            max: Duration::from_secs(600),
        }
    }
}

impl Retry {
    /// `n` attempts in all (the first one included), with the default
    /// backoff. Between 1 and 100; anything else is refused when the pipeline
    /// is defined.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Retry::attempts(7).max_attempts(), 7);
    /// ```
    #[must_use]
    pub fn attempts(n: u32) -> Self {
        Self {
            attempts: n,
            ..Self::default()
        }
    }

    /// One attempt: a failure is final.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Retry::none().max_attempts(), 1);
    /// ```
    #[must_use]
    pub fn none() -> Self {
        Self::attempts(1)
    }

    /// The backoff cap starts at `min` and doubles up to `max`. Both may be
    /// zero (retry at once); `min` may not exceed `max`, and `max` may not
    /// exceed 365 days.
    ///
    /// With no backoff, one bad worker can spend every attempt before it is
    /// retired. A worker that fails at once is free again at once and takes
    /// the retry, and it is retired only once three of its failed attempts
    /// were followed by a success on another worker before it succeeded
    /// itself (`Verdict::Misbehaving`). Use a backoff.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let r = events_io::Retry::attempts(2).backoff(Duration::ZERO, Duration::ZERO);
    /// assert_eq!(r.max_attempts(), 2);
    /// ```
    #[must_use]
    pub fn backoff(mut self, min: Duration, max: Duration) -> Self {
        self.min = min;
        self.max = max;
        self
    }

    /// The number of attempts allowed, the first one included.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Retry::attempts(4).max_attempts(), 4);
    /// ```
    #[must_use]
    pub const fn max_attempts(&self) -> u32 {
        self.attempts
    }

    fn check(&self) -> Result<RetrySpec, &'static str> {
        if self.attempts == 0 || self.attempts > MAX_ATTEMPTS {
            return Err("attempts must be between 1 and 100");
        }
        if self.min > self.max {
            return Err("the backoff minimum is above its maximum");
        }
        if self.max > BACKOFF_MAX {
            return Err("the backoff maximum is over 365 days");
        }
        Ok(RetrySpec {
            attempts: self.attempts,
            min_ms: u64::try_from(self.min.as_millis()).unwrap_or(u64::MAX),
            max_ms: u64::try_from(self.max.as_millis()).unwrap_or(u64::MAX),
        })
    }
}

/// Settings that govern how steps run, settable on the engine, on a
/// pipeline, and on each step. The most specific one wins: a step's own
/// setting, then its pipeline's policy, then the engine's, then the default.
///
/// | Setting | Default |
/// |---|---|
/// | [`retries`](Self::retries) | 5 attempts, 1 s to 10 min, full jitter |
/// | [`timeout`](Self::timeout) | 5 min |
/// | [`heartbeat_timeout`](Self::heartbeat_timeout) | 15 s |
/// | [`stall_timeout`](Self::stall_timeout) | 60 s |
/// | [`max_replacements`](Self::max_replacements) | 3 |
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use events_io::{Policy, Retry};
///
/// let p = Policy::new().retries(Retry::attempts(10)).timeout(Duration::from_secs(30));
/// assert_eq!(p.retry().map(|r| r.max_attempts()), Some(10));
/// assert_eq!(p.step_timeout(), Some(Duration::from_secs(30)));
/// assert_eq!(Policy::new().retry(), None);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Policy {
    retries: Option<Retry>,
    timeout: Option<Duration>,
    heartbeat: Option<Duration>,
    stall: Option<Duration>,
    replacements: Option<u32>,
}

/// The parts of a policy as a link's welcome carries the engine's
/// (D-069): a flags byte for the settings present, then each one in
/// milliseconds or as a count.
#[cfg(feature = "remote")]
impl Policy {
    const RETRIES: u8 = 1;
    const TIMEOUT: u8 = 1 << 1;
    const HEARTBEAT: u8 = 1 << 2;
    const STALL: u8 = 1 << 3;
    const REPLACEMENTS: u8 = 1 << 4;

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let mut flags = 0;
        for (set, bit) in [
            (self.retries.is_some(), Self::RETRIES),
            (self.timeout.is_some(), Self::TIMEOUT),
            (self.heartbeat.is_some(), Self::HEARTBEAT),
            (self.stall.is_some(), Self::STALL),
            (self.replacements.is_some(), Self::REPLACEMENTS),
        ] {
            if set {
                flags |= bit;
            }
        }
        out.push(flags);
        if let Some(r) = self.retries {
            put_varint(out, u64::from(r.attempts));
            put_varint(out, ms(r.min));
            put_varint(out, ms(r.max));
        }
        for d in [self.timeout, self.heartbeat, self.stall]
            .into_iter()
            .flatten()
        {
            put_varint(out, ms(d));
        }
        if let Some(n) = self.replacements {
            put_varint(out, u64::from(n));
        }
    }

    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let flags = r.u8()?;
        if flags & !0b1_1111 != 0 {
            return r.err("unknown policy setting");
        }
        let ms = |r: &mut Reader<'_>| r.varint().map(Duration::from_millis);
        let mut p = Self::default();
        if flags & Self::RETRIES != 0 {
            p.retries = Some(Retry {
                attempts: r.u32()?,
                min: ms(r)?,
                max: ms(r)?,
            });
        }
        if flags & Self::TIMEOUT != 0 {
            p.timeout = Some(ms(r)?);
        }
        if flags & Self::HEARTBEAT != 0 {
            p.heartbeat = Some(ms(r)?);
        }
        if flags & Self::STALL != 0 {
            p.stall = Some(ms(r)?);
        }
        if flags & Self::REPLACEMENTS != 0 {
            p.replacements = Some(r.u32()?);
        }
        Ok(p)
    }
}

impl Policy {
    /// A policy that sets nothing, so every setting comes from the next level
    /// out.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Policy::new(), events_io::Policy::default());
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the retry policy.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Policy::new().retries(events_io::Retry::none());
    /// assert!(p.retry().is_some());
    /// ```
    #[must_use]
    pub fn retries(mut self, retry: Retry) -> Self {
        self.retries = Some(retry);
        self
    }

    /// The retry policy this level sets, if any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Policy::new().retry().is_none());
    /// ```
    #[must_use]
    pub const fn retry(&self) -> Option<Retry> {
        self.retries
    }

    /// Sets how long one attempt of a step may run, from the moment a worker
    /// takes it. Past it the monitor fences the attempt with the verdict
    /// `TimedOut`, retires the worker, and starts the step again from its
    /// last checkpoint. Up to 365 days.
    ///
    /// It holds whatever became of the run: a handler still inside at its
    /// timeout is taken away in a cancelled run and in one in the dead
    /// letters too, and what it returns later is refused.
    ///
    /// The attempt's own writes to the disk count against it: waiting until
    /// what it rests on is durable, an at-most-once step's effect record,
    /// its checkpoints. Make it longer than those take on that disk at its
    /// slowest, or a slow disk turns every attempt into a timeout and the
    /// step into a poison task.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let p = events_io::Policy::new().timeout(Duration::from_secs(120));
    /// assert_eq!(p.step_timeout(), Some(Duration::from_secs(120)));
    /// ```
    #[must_use]
    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }

    /// The step timeout this level sets, if any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Policy::new().step_timeout().is_none());
    /// ```
    #[must_use]
    pub const fn step_timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Sets how long a running step may go without a heartbeat
    /// ([`Ctx::heartbeat`](crate::Ctx::heartbeat), `progress` or
    /// `checkpoint`) before the monitor scans its worker. A step that runs
    /// longer than this must heartbeat. Up to 365 days.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let p = events_io::Policy::new().heartbeat_timeout(Duration::from_secs(5));
    /// assert_eq!(p.heartbeat(), Some(Duration::from_secs(5)));
    /// ```
    #[must_use]
    pub fn heartbeat_timeout(mut self, d: Duration) -> Self {
        self.heartbeat = Some(d);
        self
    }

    /// The heartbeat timeout this level sets, if any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Policy::new().heartbeat().is_none());
    /// ```
    #[must_use]
    pub const fn heartbeat(&self) -> Option<Duration> {
        self.heartbeat
    }

    /// Sets how long a step that reports progress
    /// ([`Ctx::progress`](crate::Ctx::progress) or `checkpoint`) may keep
    /// heartbeating without its progress moving, before the monitor calls it
    /// stalled. A step that never reports progress is never stalled. Up to
    /// 365 days.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let p = events_io::Policy::new().stall_timeout(Duration::from_secs(90));
    /// assert_eq!(p.stall(), Some(Duration::from_secs(90)));
    /// ```
    #[must_use]
    pub fn stall_timeout(mut self, d: Duration) -> Self {
        self.stall = Some(d);
        self
    }

    /// The stall timeout this level sets, if any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Policy::new().stall().is_none());
    /// ```
    #[must_use]
    pub const fn stall(&self) -> Option<Duration> {
        self.stall
    }

    /// Sets how many times a step's worker may be replaced (its task fenced
    /// and given to another worker) within one attempt series. One verdict
    /// more makes it a poison task: its run goes to the dead-letter queue
    /// with every verdict, instead of breaking more workers. 0 to 100; 0
    /// sends the run to the dead-letter queue at the first verdict.
    ///
    /// Only attempts that may have run count. A remote task whose worker
    /// never asked to hold it never ran its handler: judged lost or dead, it
    /// is sent again under a new token, and counts nothing.
    ///
    /// A handler or condition that ends a durable engine's own process (an
    /// abort, `std::process::exit`, a fault in native code) is counted too,
    /// with a `crashed` verdict, once it is sure enough. Each step running
    /// when the process ends without
    /// [`Engine::shutdown`](crate::Engine::shutdown) or a drop gains a
    /// suspicion, however soon after its start the process ended; a step with two is a suspect, and a return or progress
    /// takes its suspicions away. Suspects get the alone mark one at a
    /// time, in a life that marks, after the new process has lived longer
    /// than the last unclean ones did (10 s to 10 minutes, or at once after
    /// a clean stop), each for up to
    /// [`Builder::crash_window`](crate::Builder::crash_window). Only a
    /// death while a step holds the mark is counted, a kill from outside
    /// then included, and a life without marks follows. So a step that ends
    /// the process early in its run, every time, is dead-lettered after
    /// twice this many deaths plus 3: 3 deaths for 0, 5 for 1, 9 for the
    /// default 3. With 0, the process dies three times and the fourth start
    /// finds the step in the dead letters. This is the control for a step that causes its own memory
    /// shortage too, and a dead letter can always be replayed. An
    /// application that dies by itself at every start can get a healthy
    /// step dead-lettered; a replay after the repair brings it back. A memory
    /// engine and an engine in standby mode count no such death, and
    /// neither does an engine while another durable engine is open in the
    /// same process. A remote worker's process that dies is judged by its
    /// connection.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Policy::new().max_replacements(1);
    /// assert_eq!(p.replacements(), Some(1));
    /// ```
    #[must_use]
    pub fn max_replacements(mut self, n: u32) -> Self {
        self.replacements = Some(n);
        self
    }

    /// The replacement limit this level sets, if any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Policy::new().replacements().is_none());
    /// ```
    #[must_use]
    pub const fn replacements(&self) -> Option<u32> {
        self.replacements
    }

    /// Fills every setting this policy leaves open from `outer`.
    pub(crate) fn over(self, outer: &Policy) -> Policy {
        Policy {
            retries: self.retries.or(outer.retries),
            timeout: self.timeout.or(outer.timeout),
            heartbeat: self.heartbeat.or(outer.heartbeat),
            stall: self.stall.or(outer.stall),
            replacements: self.replacements.or(outer.replacements),
        }
    }

    /// Resolves the monitor settings, with the defaults for what no level
    /// sets.
    fn watch(&self) -> Result<WatchSpec, &'static str> {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        let timeout = self.timeout.unwrap_or(DEFAULT_TIMEOUT);
        let heartbeat = self.heartbeat.unwrap_or(DEFAULT_HEARTBEAT);
        let stall = self.stall.unwrap_or(DEFAULT_STALL);
        for (d, zero, long) in [
            (
                timeout,
                "the step timeout is zero",
                "the step timeout is over 365 days",
            ),
            (
                heartbeat,
                "the heartbeat timeout is zero",
                "the heartbeat timeout is over 365 days",
            ),
            (
                stall,
                "the stall timeout is zero",
                "the stall timeout is over 365 days",
            ),
        ] {
            if d.is_zero() {
                return Err(zero);
            }
            if d > WATCH_MAX {
                return Err(long);
            }
        }
        let replacements = self.replacements.unwrap_or(DEFAULT_REPLACEMENTS);
        if replacements > MAX_REPLACEMENTS {
            return Err("max replacements must be at most 100");
        }
        Ok(WatchSpec {
            timeout_ms: ms(timeout).max(1),
            heartbeat_ms: ms(heartbeat).max(1),
            stall_ms: ms(stall).max(1),
            replacements,
        })
    }
}

/// A test that decides whether a step runs (FR-9): on a header of the
/// event, on the output of an earlier step, or a predicate registered in code
/// with [`Engine::condition`](crate::Engine::condition).
///
/// # Examples
///
/// ```
/// use events_io::Condition;
/// let gold = Condition::header("tier").equals("gold");
/// let scored = Condition::output("score").exists();
/// let premium = Condition::named("is_premium");
/// # let _ = (gold, scored, premium);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    kind: CondKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CondKind {
    Header { name: String, test: Test },
    Output { step: String, test: Test },
    Named(String),
}

/// What a header or output condition checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Test {
    Exists,
    Equals(Arc<[u8]>),
    NotEquals(Arc<[u8]>),
}

impl Test {
    /// Whether `value` (absent when the header is missing or the step did
    /// not complete) passes.
    pub(crate) fn passes(&self, value: Option<&[u8]>) -> bool {
        match self {
            Self::Exists => value.is_some(),
            Self::Equals(v) => value == Some(&**v),
            Self::NotEquals(v) => value != Some(&**v),
        }
    }
}

/// The first half of a header or output condition, from
/// [`Condition::header`] or [`Condition::output`]: what to test it with.
///
/// # Examples
///
/// ```
/// let c = events_io::Condition::header("tier").not_equals("free");
/// # let _ = c;
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "say what to test with `equals`, `not_equals` or `exists`"]
pub struct ConditionSubject {
    header: bool,
    name: String,
}

impl Condition {
    /// A test on the event header `name`.
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::header("tier").exists();
    /// # let _ = c;
    /// ```
    pub fn header(name: &str) -> ConditionSubject {
        ConditionSubject {
            header: true,
            name: name.to_owned(),
        }
    }

    /// A test on the output of step `step`, which must come before the
    /// step the condition is on. A step that was skipped has no output.
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::output("fraud_check").equals("ok");
    /// # let _ = c;
    /// ```
    pub fn output(step: &str) -> ConditionSubject {
        ConditionSubject {
            header: false,
            name: step.to_owned(),
        }
    }

    /// The predicate registered under `name` with
    /// [`Engine::condition`](crate::Engine::condition).
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::named("is_premium");
    /// # let _ = c;
    /// ```
    #[must_use]
    pub fn named(name: &str) -> Self {
        Self {
            kind: CondKind::Named(name.to_owned()),
        }
    }
}

impl ConditionSubject {
    fn with(self, test: Test) -> Condition {
        Condition {
            kind: if self.header {
                CondKind::Header {
                    name: self.name,
                    test,
                }
            } else {
                CondKind::Output {
                    step: self.name,
                    test,
                }
            },
        }
    }

    /// Holds when the header is present, or the step completed, with exactly
    /// these bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::header("tier").equals("gold");
    /// # let _ = c;
    /// ```
    pub fn equals(self, value: impl AsRef<[u8]>) -> Condition {
        self.with(Test::Equals(value.as_ref().into()))
    }

    /// Holds unless the header is present, or the step completed, with
    /// exactly these bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::header("tier").not_equals("free");
    /// # let _ = c;
    /// ```
    pub fn not_equals(self, value: impl AsRef<[u8]>) -> Condition {
        self.with(Test::NotEquals(value.as_ref().into()))
    }

    /// Holds when the header is present, or the step completed (with any
    /// output, empty included).
    ///
    /// # Examples
    ///
    /// ```
    /// let c = events_io::Condition::output("score").exists();
    /// # let _ = c;
    /// ```
    pub fn exists(self) -> Condition {
        self.with(Test::Exists)
    }
}

/// A resolved condition, as the engine records and checks it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CondSpec {
    Header { name: Box<str>, test: Test },
    Output { step: u16, test: Test },
    Named(Arc<str>),
}

/// One step of a pipeline: what runs it, and what it comes after.
///
/// # Examples
///
/// ```
/// use events_io::{Retry, Step};
///
/// let s = Step::new("index").run("search.index").after(["thumbnails"]).retries(Retry::attempts(3));
/// assert_eq!(s.name(), "index");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    name: String,
    handler: Option<String>,
    after: Vec<String>,
    input: Option<String>,
    when: Option<Condition>,
    compensate: Option<String>,
    wait: Option<StepWait>,
    effect: Effect,
    policy: Policy,
    /// The request of a [`Step::http`] step.
    http: Option<crate::steps::http::Http>,
}

/// What a step promises about its effect when the engine restarts, or its
/// worker is replaced, before its result is recorded (PLAN FR-27).
///
/// Delivery is at least once: a step that started may run again. Whether
/// its effect then happens twice depends on the target. One that honours
/// the step's idempotency key ([`Ctx::idempotency_key`](crate::Ctx::idempotency_key)) applies it
/// once, so most steps need nothing more than the default.
///
/// # Examples
///
/// ```
/// use events_io::{Effect, Step};
/// let s = Step::new("charge").effect(Effect::AtMostOnce);
/// # let _ = s;
/// assert_eq!(Effect::default(), Effect::AtLeastOnce);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Effect {
    /// The default: a step whose result was not recorded runs again, and is
    /// retried until it reports one. Exactly once where the target honours
    /// the idempotency key.
    #[default]
    AtLeastOnce,
    /// Never run again by the engine on its own. The engine records,
    /// durably, that the step's effect started before its handler runs. A
    /// step that started and has no result, because the engine stopped or
    /// its worker was replaced, is not run again: its run goes to the
    /// dead-letter queue as
    /// [`DeadLetterKind::EffectUnknown`](crate::DeadLetterKind::EffectUnknown)
    /// for an operator to settle, by replaying or discarding it. So does a
    /// handler that panics, or that returns [`StepError::unknown`](crate::StepError::unknown).
    /// It runs again only when an operator replays a letter that names it
    /// as `EffectUnknown`, or when its handler itself reports a failure
    /// (`retry`, `permanent`), which is a result. Costs one ledger flush
    /// before the handler runs.
    ///
    /// The engine never starts the step twice on its own, but it cannot
    /// stop an attempt it took away: a handler past its timeout keeps
    /// running, and so does a remote worker cut off from the engine or
    /// outliving it, and either can make the effect after the letter. An
    /// operator checks once that worker has stopped; a replay is refused
    /// while the engine knows the attempt runs, here or on a remote
    /// worker's open connection, but not on a lost connection or after a
    /// restart. A restart frees a handler that hangs for good. What closes
    /// it: give the outside service
    /// [`Ctx::idempotency_key`](crate::Ctx::idempotency_key), the same for
    /// every attempt of the step in its run, replays included, so the
    /// service refuses a second request with it.
    ///
    /// A dead letter written by 0.7.2 or earlier stays as it was recorded:
    /// a poison-task letter of a started at-most-once step runs it again
    /// when replayed. Check its effect first.
    ///
    /// A run that is cancelled, or compensates for another step's failure,
    /// after this step's effect record and before its result keeps its
    /// end, and gets a letter of kind
    /// [`DeadLetterKind::EffectUnsettled`](crate::DeadLetterKind::EffectUnsettled)
    /// once the step settles: its handler succeeded after the end (the
    /// effect happened, and was not undone), or its outcome is lost (it
    /// was taken away, said it does not know, or the engine stopped). A
    /// handler that fails cleanly leaves no letter. A step that succeeds
    /// while its run compensates for another step is compensated, as any
    /// completed step is.
    AtMostOnce,
}

/// What a timer step waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StepWait {
    Delay(Duration),
    Cron(String),
}

/// What a cron-triggered pipeline does about ticks it missed while the
/// engine was down.
///
/// # Examples
///
/// ```
/// use events_io::{CatchUp, Pipeline};
/// let p = Pipeline::new("nightly").cron("0 3 * * *").catch_up(CatchUp::None);
/// # let _ = p;
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatchUp {
    /// Run once at start for the latest tick missed, however many were.
    #[default]
    One,
    /// Run for no missed tick; wait for the next one.
    None,
}

impl Step {
    /// A step named `name`, unique within its pipeline. With no
    /// [`run`](Self::run), it runs the handler of the same name.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Step::new("send").name(), "send");
    /// ```
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            handler: None,
            after: Vec::new(),
            input: None,
            when: None,
            compensate: None,
            wait: None,
            effect: Effect::AtLeastOnce,
            policy: Policy::new(),
            http: None,
        }
    }

    /// A step that waits `d` (up to 365 days) on a durable timer, then
    /// completes: it survives restarts, and the wait is measured from when
    /// the step became ready, not from the restart. It runs no handler and
    /// has no output. A run that is cancelled or compensating stops
    /// waiting.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let s = events_io::Step::delay("cool_off", Duration::from_secs(3600)).after(["signup"]);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn delay(name: &str, d: Duration) -> Self {
        let mut s = Self::new(name);
        s.wait = Some(StepWait::Delay(d));
        s
    }

    /// A built-in step that applies a [`Write`](crate::Write) through the
    /// engine's [`Database`](crate::Database), with the step's idempotency
    /// key. Its input, usually another step's output
    /// ([`input`](Self::input)), is the encoded write; its output is `new`,
    /// or `already` when the database had applied the key before. A
    /// [`DbError`](crate::DbError) retries the step, fails it for good, or
    /// is an unknown outcome, as its kind says; an input that is not a
    /// write fails it for good. Defining one needs
    /// [`Builder::database`](crate::Builder::database).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Pipeline, Step};
    /// let p = Pipeline::new("signup")
    ///     .on("user.signed_up")
    ///     .step(Step::new("build"))
    ///     .step(Step::db_write("save").input("build"));
    /// ```
    #[must_use]
    pub fn db_write(name: &str) -> Self {
        Self::new(name).run(crate::steps::DB_WRITE)
    }

    /// A built-in step that sends a [`Notification`](crate::Notification):
    /// to the engine's [`Notifier`](crate::Notifier) with the step's
    /// idempotency key, or as an event on a topic through the step's
    /// outbox, which is exactly once with nothing outside to trust. Its
    /// input, usually another step's output, is the encoded notification;
    /// an input that is not one fails the step for good. Defining one needs
    /// [`Builder::notifier`](crate::Builder::notifier) or
    /// [`Builder::notify_topic`](crate::Builder::notify_topic).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Pipeline, Step};
    /// let p = Pipeline::new("shipped")
    ///     .on("order.shipped")
    ///     .step(Step::new("compose"))
    ///     .step(Step::notify("tell").input("compose"));
    /// ```
    #[must_use]
    pub fn notify(name: &str) -> Self {
        Self::new(name).run(crate::steps::NOTIFY)
    }

    /// A built-in step that sends an [`Email`](crate::Email) through the
    /// engine's SMTP server (feature `email`). Its `Message-ID` is derived
    /// from the step's idempotency key under the engine's wire key, so every
    /// retry sends the same `Message-ID` and the raw key never leaves the
    /// process. Its input, usually another step's output, is the encoded
    /// email; an input that is not one, or an address that does not parse,
    /// fails the step for good. When the connection drops after the message
    /// was sent, the outcome is unknown: an at-least-once step sends it
    /// again with the same `Message-ID`, and an
    /// [`Effect::AtMostOnce`](crate::Effect::AtMostOnce) step dead-letters
    /// as [`DeadLetterKind::EffectUnknown`](crate::DeadLetterKind::EffectUnknown).
    /// Its output is the `Message-ID`. Defining one needs `Builder::smtp` and
    /// `Builder::wire_key`.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Effect, Pipeline, Step};
    /// let p = Pipeline::new("receipt")
    ///     .on("order.paid")
    ///     .step(Step::new("compose"))
    ///     .step(Step::email("send").input("compose").effect(Effect::AtMostOnce));
    /// ```
    #[must_use]
    pub fn email(name: &str) -> Self {
        Self::new(name).run(crate::steps::EMAIL)
    }

    /// A built-in step that sends an HTTP request (feature `http`): the
    /// method, URL and fixed headers come from `request`, which is stored
    /// with the pipeline, and the body is the step's input (none for `GET`
    /// and `DELETE`). Every request carries an `Idempotency-Key` derived
    /// from the step's idempotency key and the URL's host under the
    /// engine's wire key, the same on every retry, so a target that honours
    /// it applies the request once. The raw key never leaves the process.
    ///
    /// The destination is checked before anything connects (by default:
    /// public addresses, ports 80 and 443), and a refused one fails the
    /// step for good and is reported as a security event. A 2xx completes
    /// the step with the response body as its output. 408, 425, 429 and
    /// 503, and a failure to connect, retry. Any other 5xx, or a connection
    /// lost after the request was sent, is an unknown outcome: an
    /// at-least-once step sends it again with the same key, and an
    /// [`Effect::AtMostOnce`] step dead-letters as
    /// [`DeadLetterKind::EffectUnknown`](crate::DeadLetterKind::EffectUnknown).
    /// Redirects are not followed, and every other status fails the step
    /// for good. Defining one needs `Builder::http`,
    /// `Builder::security_sink` and `Builder::wire_key`; the request is
    /// checked when the pipeline is defined.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Http, Pipeline, Step};
    /// let p = Pipeline::new("orders")
    ///     .on("order.placed")
    ///     .step(Step::new("build"))
    ///     .step(
    ///         Step::http("submit", Http::post("https://api.example.com/v1/orders")
    ///             .header("content-type", "application/json"))
    ///         .input("build"),
    ///     );
    /// ```
    #[must_use]
    pub fn http(name: &str, request: crate::steps::http::Http) -> Self {
        let mut s = Self::new(name).run(crate::steps::HTTP);
        s.http = Some(request);
        s
    }

    /// A step that waits for the next tick of a cron expression (five
    /// fields, UTC; see `docs/API.md`), counted from when the step became
    /// ready, on a durable timer, then completes. Like
    /// [`delay`](Self::delay), it runs no handler.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::wait_cron("monday_morning", "0 9 * * mon");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn wait_cron(name: &str, expr: &str) -> Self {
        let mut s = Self::new(name);
        s.wait = Some(StepWait::Cron(expr.to_owned()));
        s
    }

    /// The step's name.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Step::new("a").name(), "a");
    /// ```
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Runs the handler registered under `handler`
    /// ([`Engine::handler`](crate::Engine::handler)).
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("thumbs").run("media.thumbnails");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn run(mut self, handler: &str) -> Self {
        self.handler = Some(handler.to_owned());
        self
    }

    /// Runs only after every named step has completed. Naming any `after` in
    /// a pipeline makes it a DAG: steps without `after` then start at once.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("c").after(["a", "b"]);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn after<const N: usize>(mut self, steps: [&str; N]) -> Self {
        self.after.extend(steps.iter().map(|s| (*s).to_owned()));
        self
    }

    /// Reads the output of step `step` as this step's input, instead of the
    /// event payload. The named step must come before this one.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("send").after(["compose"]).input("compose");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn input(mut self, step: &str) -> Self {
        self.input = Some(step.to_owned());
        self
    }

    /// Runs the step only if `condition` holds when the step is ready;
    /// otherwise the step is skipped, and a skipped step satisfies the steps
    /// that come after it, as a completed one does.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Condition, Step};
    /// let s = Step::new("gift").when(Condition::header("tier").equals("gold"));
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn when(mut self, condition: Condition) -> Self {
        self.when = Some(condition);
        self
    }

    /// What the step promises about its effect if it is interrupted
    /// ([`Effect`]); [`Effect::AtLeastOnce`] by default. A compensation
    /// always runs at least once, under the step's idempotency key. A
    /// `delay` or `wait_cron` step has no effect, and takes no policy
    /// ([`DefineError::InvalidTimer`](crate::DefineError::InvalidTimer)).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Effect, Step};
    /// let s = Step::new("send").effect(Effect::AtMostOnce);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn effect(mut self, effect: Effect) -> Self {
        self.effect = effect;
        self
    }

    /// Undoes this step, once it has completed, if its run fails for good
    /// (or is cancelled, with [`Pipeline::compensate_on_cancel`]): the
    /// handler registered under `handler` runs with this step's output as
    /// its input and this step's idempotency key. A run's compensations run
    /// one at a time, the step completed last first, each under this step's
    /// retry policy and timeouts. A compensation that takes longer than
    /// that timeout is taken away and started again, and again, until its
    /// attempts run out: make compensations idempotent, and give the step a
    /// timeout they fit in. See `docs/API.md`.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("reserve").run("stock.reserve").compensate("stock.release");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn compensate(mut self, handler: &str) -> Self {
        self.compensate = Some(handler.to_owned());
        self
    }

    /// This step's retry policy, over its pipeline's and the engine's.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("a").retries(events_io::Retry::none());
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn retries(mut self, retry: Retry) -> Self {
        self.policy = self.policy.retries(retry);
        self
    }

    /// This step's timeout ([`Policy::timeout`]), over its pipeline's and
    /// the engine's.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let s = events_io::Step::new("probe").timeout(Duration::from_secs(10));
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn timeout(mut self, d: Duration) -> Self {
        self.policy = self.policy.timeout(d);
        self
    }

    /// This step's heartbeat timeout ([`Policy::heartbeat_timeout`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let s = events_io::Step::new("encode").heartbeat_timeout(Duration::from_secs(30));
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn heartbeat_timeout(mut self, d: Duration) -> Self {
        self.policy = self.policy.heartbeat_timeout(d);
        self
    }

    /// This step's stall timeout ([`Policy::stall_timeout`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let s = events_io::Step::new("encode").stall_timeout(Duration::from_secs(300));
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn stall_timeout(mut self, d: Duration) -> Self {
        self.policy = self.policy.stall_timeout(d);
        self
    }

    /// This step's replacement limit ([`Policy::max_replacements`]).
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Step::new("encode").max_replacements(1);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn max_replacements(mut self, n: u32) -> Self {
        self.policy = self.policy.max_replacements(n);
        self
    }
}

/// A named set of steps, started by the events whose topics it matches.
///
/// With no [`Step::after`] on any step, the steps run in the order given,
/// each after the one before. Otherwise the pipeline is a DAG, checked for
/// cycles when it is defined, and steps whose dependencies are met run at the
/// same time.
///
/// # Examples
///
/// ```
/// use events_io::{Pipeline, Step};
///
/// let p = Pipeline::new("listing_published")
///     .on("listing.published")
///     .step(Step::new("thumbnails").run("media.thumbnails"))
///     .step(Step::new("index").run("search.index").after(["thumbnails"]));
/// assert_eq!(p.name(), "listing_published");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pipeline {
    name: String,
    triggers: Vec<String>,
    policy: Policy,
    steps: Vec<Step>,
    compensate_on_cancel: bool,
    cron: Option<String>,
    catch_up: CatchUp,
    sealed: bool,
}

impl Pipeline {
    /// A pipeline named `name`.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Pipeline::new("p").name(), "p");
    /// ```
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            triggers: Vec::new(),
            policy: Policy::new(),
            steps: Vec::new(),
            compensate_on_cancel: false,
            cron: None,
            catch_up: CatchUp::One,
            sealed: false,
        }
    }

    /// The pipeline's name.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Pipeline::new("p").name(), "p");
    /// ```
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Starts this pipeline for every event whose topic matches `pattern`: a
    /// literal topic, `*` for exactly one segment, or a trailing `#` for one
    /// or more segments. May be called more than once.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("p").on("user.*").on("admin.#");
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn on(mut self, pattern: &str) -> Self {
        self.triggers.push(pattern.to_owned());
        self
    }

    /// Defaults for this pipeline's steps, over the engine's.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Pipeline, Policy, Retry};
    /// let p = Pipeline::new("p").policy(Policy::new().retries(Retry::attempts(9)));
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    /// Starts this pipeline at every tick of a cron expression: five fields
    /// (minute, hour, day of month, month, day of week), in UTC. Each tick
    /// is recorded with the run it starts, so a restart never runs a tick
    /// twice; see [`catch_up`](Self::catch_up) for ticks missed while the
    /// engine was down. The run's event has the topic `cron` and the tick's
    /// time, in milliseconds since the Unix epoch, as decimal digits for its
    /// payload. One expression per pipeline; it may also have `on`
    /// triggers.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("nightly").cron("0 3 * * *");
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn cron(mut self, expr: &str) -> Self {
        self.cron = Some(expr.to_owned());
        self
    }

    /// What to do about cron ticks missed while the engine was down:
    /// [`CatchUp::One`] (the default) runs once at start, for the latest
    /// one; [`CatchUp::None`] waits for the next tick.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("nightly")
    ///     .cron("0 3 * * *")
    ///     .catch_up(events_io::CatchUp::None);
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn catch_up(mut self, policy: CatchUp) -> Self {
        self.catch_up = policy;
        self
    }

    /// Whether a cancelled run's completed steps are compensated
    /// ([`Step::compensate`]) before it ends. Off by default: a cancelled
    /// run then ends at once, and its completed steps stay as they are.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("order").compensate_on_cancel(true);
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn compensate_on_cancel(mut self, yes: bool) -> Self {
        self.compensate_on_cancel = yes;
        self
    }

    /// Whether this pipeline's data is sealed in the ledger (feature
    /// `seal`): the payloads of the events that start it, its steps'
    /// outputs, checkpoints and sub-task outputs, its follow-up bodies,
    /// header values and dedupe keys, under the engine's newest seal key
    /// (`Builder::seal_key`). Names stay plain.
    /// Defining a sealed pipeline without a seal key is refused, and so is
    /// redefining a sealed pipeline as unsealed, except through
    /// `Engine::unseal`. Sealing a pipeline that
    /// was not sealed covers its runs' old entries at the next compaction.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("payroll").on("salary.paid").sealed(true);
    /// assert!(p.is_sealed());
    /// ```
    #[must_use]
    pub fn sealed(mut self, yes: bool) -> Self {
        self.sealed = yes;
        self
    }

    /// Whether [`sealed`](Self::sealed) is set.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(!events_io::Pipeline::new("p").is_sealed());
    /// ```
    #[must_use]
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// Adds a step.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::Pipeline::new("p").step(events_io::Step::new("a"));
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn step(mut self, step: Step) -> Self {
        self.steps.push(step);
        self
    }

    /// Validates the pipeline against the engine policy and the handlers that
    /// exist, and resolves it into the spec the engine records.
    pub(crate) fn resolve(
        &self,
        engine: &Policy,
        has_handler: &dyn Fn(&str) -> bool,
        has_condition: &dyn Fn(&str) -> bool,
    ) -> Result<Spec, DefineError> {
        if !name_ok(&self.name) {
            return Err(DefineError::InvalidName {
                name: self.name.clone(),
            });
        }
        if self.triggers.is_empty() && self.cron.is_none() {
            return Err(DefineError::NoTrigger {
                pipeline: self.name.clone(),
            });
        }
        let cron = match &self.cron {
            None => None,
            Some(expr) => Some(Arc::new(Cron::parse(expr).map_err(|reason| {
                DefineError::InvalidCron {
                    expr: expr.clone(),
                    reason,
                }
            })?)),
        };
        if self.triggers.len() > MAX_TRIGGERS {
            return Err(DefineError::TooManyTriggers {
                limit: MAX_TRIGGERS,
            });
        }
        let mut triggers = Vec::with_capacity(self.triggers.len());
        for t in &self.triggers {
            let p = Pattern::parse(t).map_err(|f| DefineError::InvalidPattern {
                pattern: t.clone(),
                reason: f.describe(),
            })?;
            if !triggers.contains(&p) {
                triggers.push(p);
            }
        }
        if self.steps.is_empty() {
            return Err(DefineError::NoSteps {
                pipeline: self.name.clone(),
            });
        }
        if self.steps.len() > MAX_STEPS {
            return Err(DefineError::TooManySteps { limit: MAX_STEPS });
        }
        let mut index: HashMap<&str, u16> = HashMap::with_capacity(self.steps.len());
        for (i, s) in self.steps.iter().enumerate() {
            if !name_ok(&s.name) {
                return Err(DefineError::InvalidName {
                    name: s.name.clone(),
                });
            }
            // `i` < 256 by the check above.
            let i = u16::try_from(i).unwrap_or(u16::MAX);
            if index.insert(&s.name, i).is_some() {
                return Err(DefineError::DuplicateStep {
                    name: s.name.clone(),
                });
            }
        }
        let ordered = self.steps.iter().all(|s| s.after.is_empty());
        let mut steps = Vec::with_capacity(self.steps.len());
        for (i, s) in self.steps.iter().enumerate() {
            let handler = s.handler.as_deref().unwrap_or(&s.name);
            let builtin = crate::steps::builtin(handler);
            if !name_ok(handler) && !builtin {
                return Err(DefineError::InvalidName {
                    name: handler.to_owned(),
                });
            }
            if builtin && !has_handler(handler) {
                return Err(DefineError::NotConfigured {
                    step: s.name.clone(),
                    needs: crate::steps::needs(handler),
                });
            }
            let invalid_http = |reason| DefineError::InvalidHttp {
                step: s.name.clone(),
                reason,
            };
            let http = match (&s.http, handler == crate::steps::HTTP) {
                (Some(h), true) => Some(Arc::new(h.resolve().map_err(invalid_http)?)),
                (None, false) => None,
                (None, true) => return Err(invalid_http("an HTTP step is made with Step::http")),
                (Some(_), false) => {
                    return Err(invalid_http(
                        "an HTTP step runs no handler of its own: drop run",
                    ));
                }
            };
            let wait = match &s.wait {
                None => None,
                Some(w) => {
                    let bad = |reason| DefineError::InvalidTimer {
                        step: s.name.clone(),
                        reason,
                    };
                    if s.handler.is_some() {
                        return Err(bad("a delay or wait_cron step runs no handler"));
                    }
                    if s.when.is_some() {
                        return Err(bad("a delay or wait_cron step has no condition"));
                    }
                    if s.compensate.is_some() {
                        return Err(bad("a delay or wait_cron step has nothing to compensate"));
                    }
                    if s.effect != Effect::AtLeastOnce {
                        return Err(bad("a delay or wait_cron step has no effect policy"));
                    }
                    Some(match w {
                        StepWait::Delay(d) if *d > MAX_DELAY => {
                            return Err(bad("a delay is at most 365 days"));
                        }
                        StepWait::Delay(d) => Wait::Delay(ms(*d)),
                        StepWait::Cron(expr) => {
                            Wait::Cron(Arc::new(Cron::parse(expr).map_err(|reason| {
                                DefineError::InvalidCron {
                                    expr: expr.clone(),
                                    reason,
                                }
                            })?))
                        }
                    })
                }
            };
            if wait.is_none() && !has_handler(handler) {
                return Err(DefineError::UnknownHandler {
                    name: handler.to_owned(),
                });
            }
            let mut deps: Vec<u16> = Vec::new();
            if ordered {
                if i > 0 {
                    deps.push(u16::try_from(i - 1).unwrap_or(u16::MAX));
                }
            } else {
                for a in &s.after {
                    let Some(d) = index.get(a.as_str()) else {
                        return Err(DefineError::UnknownStep { name: a.clone() });
                    };
                    if !deps.contains(d) {
                        deps.push(*d);
                    }
                }
            }
            let input = match &s.input {
                None => None,
                Some(n) => match index.get(n.as_str()) {
                    Some(d) => Some(*d),
                    None => return Err(DefineError::UnknownStep { name: n.clone() }),
                },
            };
            let bad_condition = |reason| DefineError::InvalidCondition {
                step: s.name.clone(),
                reason,
            };
            let value_ok = |t: &Test| match t {
                Test::Equals(v) | Test::NotEquals(v) if v.len() > MAX_CONDITION_VALUE => {
                    Err(bad_condition("the value is over 4 KiB"))
                }
                _ => Ok(()),
            };
            let when = match s.when.as_ref().map(|c| &c.kind) {
                None => None,
                Some(CondKind::Header { name, test }) => {
                    if !header_name_ok(name) {
                        return Err(bad_condition(
                            "a header name is 1 to 128 bytes of ASCII letters, digits and _ . -",
                        ));
                    }
                    value_ok(test)?;
                    Some(CondSpec::Header {
                        name: name.as_str().into(),
                        test: test.clone(),
                    })
                }
                Some(CondKind::Output { step, test }) => {
                    let Some(d) = index.get(step.as_str()) else {
                        return Err(DefineError::UnknownStep { name: step.clone() });
                    };
                    value_ok(test)?;
                    Some(CondSpec::Output {
                        step: *d,
                        test: test.clone(),
                    })
                }
                Some(CondKind::Named(name)) => {
                    if !name_ok(name) {
                        return Err(DefineError::InvalidName { name: name.clone() });
                    }
                    if !has_condition(name) {
                        return Err(DefineError::UnknownCondition { name: name.clone() });
                    }
                    Some(CondSpec::Named(name.as_str().into()))
                }
            };
            let policy = s.policy.over(&self.policy).over(engine);
            let invalid = |reason| DefineError::InvalidPolicy {
                step: s.name.clone(),
                reason,
            };
            let retry = policy
                .retries
                .unwrap_or_default()
                .check()
                .map_err(invalid)?;
            let watch = policy.watch().map_err(invalid)?;
            let compensate = match &s.compensate {
                None => None,
                Some(h) => {
                    if !name_ok(h) {
                        return Err(DefineError::InvalidName { name: h.clone() });
                    }
                    if !has_handler(h) {
                        return Err(DefineError::UnknownHandler { name: h.clone() });
                    }
                    Some(Arc::from(h.as_str()))
                }
            };
            steps.push(StepSpec {
                name: s.name.as_str().into(),
                handler: handler.into(),
                deps: deps.into(),
                dependents: Box::new([]),
                input,
                retry,
                watch,
                when,
                compensate,
                undo: None,
                undoes: None,
                wait,
                effect: s.effect,
                http,
            });
        }
        let spec = Spec::assemble(
            self.name.as_str().into(),
            triggers,
            steps,
            Extra {
                compensate_on_cancel: self.compensate_on_cancel,
                cron,
                catch_up: self.catch_up,
                sealed: self.sealed,
            },
        )
        .map_err(|steps| DefineError::Cycle { steps })?;
        // The input step, and the step an output condition reads, must come
        // before: be an ancestor of the step.
        for (i, st) in spec.steps[..spec.forward].iter().enumerate() {
            let i = u16::try_from(i).unwrap_or(u16::MAX);
            for src in st.reads() {
                if !spec.is_ancestor(src, i) {
                    return Err(DefineError::InputNotBefore {
                        step: st.name.to_string(),
                        input: spec.steps[usize::from(src)].name.to_string(),
                    });
                }
            }
        }
        Ok(spec)
    }
}

/// A resolved retry policy, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetrySpec {
    pub(crate) attempts: u32,
    pub(crate) min_ms: u64,
    pub(crate) max_ms: u64,
}

impl RetrySpec {
    /// The wait before the attempt after failure number `failures` (1-based):
    /// uniform in `[0, min(max, min * 2^(failures-1))]`.
    pub(crate) fn backoff_ms(&self, failures: u32, random: u64) -> u64 {
        let shift = failures.saturating_sub(1).min(63);
        let cap = self.min_ms.saturating_mul(1u64 << shift).min(self.max_ms);
        if cap == 0 { 0 } else { random % (cap + 1) }
    }
}

/// The monitor's settings for one step, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WatchSpec {
    pub(crate) timeout_ms: u64,
    pub(crate) heartbeat_ms: u64,
    pub(crate) stall_ms: u64,
    pub(crate) replacements: u32,
}

impl Default for WatchSpec {
    /// What a step recorded by 0.2.0 (spec format 1) runs with.
    fn default() -> Self {
        let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        Self {
            timeout_ms: ms(DEFAULT_TIMEOUT),
            heartbeat_ms: ms(DEFAULT_HEARTBEAT),
            stall_ms: ms(DEFAULT_STALL),
            replacements: DEFAULT_REPLACEMENTS,
        }
    }
}

/// One step of a resolved pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepSpec {
    pub(crate) name: Box<str>,
    pub(crate) handler: Arc<str>,
    /// The steps this one comes after.
    pub(crate) deps: Box<[u16]>,
    /// The steps that come after this one (derived).
    pub(crate) dependents: Box<[u16]>,
    /// The step whose output is this step's input; `None` for the payload.
    pub(crate) input: Option<u16>,
    pub(crate) retry: RetrySpec,
    pub(crate) watch: WatchSpec,
    /// The condition the step runs on, if any.
    pub(crate) when: Option<CondSpec>,
    /// The handler that undoes this step, if any.
    pub(crate) compensate: Option<Arc<str>>,
    /// The number of this step's compensation step (derived).
    pub(crate) undo: Option<u16>,
    /// For a compensation step: the step it undoes (derived).
    pub(crate) undoes: Option<u16>,
    /// For a timer step: what it waits for. It runs no handler.
    pub(crate) wait: Option<Wait>,
    /// What the step promises if it is interrupted. Always at least once
    /// for a compensation step.
    pub(crate) effect: Effect,
    /// The request of an HTTP step.
    pub(crate) http: Option<Arc<crate::steps::http::HttpSpec>>,
}

/// What a timer step waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Wait {
    /// A delay, in milliseconds.
    Delay(u64),
    /// The next tick of a cron expression.
    Cron(Arc<Cron>),
}

impl Wait {
    /// When a wait that starts at `now_ms` ends.
    pub(crate) fn deadline(&self, now_ms: u64) -> u64 {
        match self {
            Self::Delay(d) => now_ms.saturating_add(*d),
            // Parsing refused expressions that never fire; the search is
            // bounded, so a tick is always found.
            Self::Cron(c) => c.next_after(now_ms).unwrap_or(u64::MAX),
        }
    }
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// A spec's settings beyond its triggers and steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Extra {
    pub(crate) compensate_on_cancel: bool,
    pub(crate) cron: Option<Arc<Cron>>,
    pub(crate) catch_up: CatchUp,
    pub(crate) sealed: bool,
}

impl StepSpec {
    /// The steps whose outputs this step reads: its input, and the step its
    /// condition tests.
    fn reads(&self) -> impl Iterator<Item = u16> + '_ {
        let cond = match &self.when {
            Some(CondSpec::Output { step, .. }) => Some(*step),
            _ => None,
        };
        self.input.into_iter().chain(cond)
    }
}

/// A validated pipeline version, as the engine records and runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spec {
    pub(crate) name: Arc<str>,
    pub(crate) triggers: Vec<Pattern>,
    /// The pipeline's steps (`..forward`), then one compensation step for
    /// each step with a compensation, in step order. A compensation step
    /// has no dependencies: it runs only when its run is ending (D-049).
    pub(crate) steps: Box<[StepSpec]>,
    /// The number of the pipeline's own steps.
    pub(crate) forward: usize,
    pub(crate) compensate_on_cancel: bool,
    /// The cron trigger, if any.
    pub(crate) cron: Option<Arc<Cron>>,
    pub(crate) catch_up: CatchUp,
    /// Whether its data is sealed in the ledger (D-062).
    pub(crate) sealed: bool,
}

/// The format byte of an encoded spec. Format 1 (0.2.0) has no monitor
/// settings, format 2 (0.3.0) no conditions, compensations or timers, and
/// format 3 (0.4.0) no effect policies or HTTP requests; all still decode,
/// with the defaults. Format 4 (0.5.0) adds the effect byte, and after it
/// an HTTP step's request.
const SPEC_FORMAT: u8 = 4;

impl Spec {
    /// Fills in the dependents and checks the graph is acyclic. On a cycle,
    /// returns the names of the steps on it.
    fn assemble(
        name: Arc<str>,
        triggers: Vec<Pattern>,
        mut steps: Vec<StepSpec>,
        extra: Extra,
    ) -> Result<Self, Vec<String>> {
        let n = steps.len();
        let mut dependents: Vec<Vec<u16>> = vec![Vec::new(); n];
        for (i, s) in steps.iter().enumerate() {
            for d in &s.deps {
                dependents[usize::from(*d)].push(u16::try_from(i).unwrap_or(u16::MAX));
            }
        }
        // Kahn's algorithm: whatever is never freed sits on a cycle.
        let mut indegree: Vec<usize> = steps.iter().map(|s| s.deps.len()).collect();
        let mut queue: Vec<usize> = (0..n).filter(|i| indegree[*i] == 0).collect();
        let mut seen = 0usize;
        while let Some(i) = queue.pop() {
            seen += 1;
            for d in &dependents[i] {
                let d = usize::from(*d);
                indegree[d] -= 1;
                if indegree[d] == 0 {
                    queue.push(d);
                }
            }
        }
        if seen != n {
            return Err((0..n)
                .filter(|i| indegree[*i] > 0)
                .map(|i| steps[i].name.to_string())
                .collect());
        }
        for (s, d) in steps.iter_mut().zip(dependents) {
            s.dependents = d.into();
        }
        // The compensation steps, after the pipeline's own (at most 512
        // steps in all, so the numbers fit in a u16).
        for i in 0..n {
            let Some(handler) = steps[i].compensate.clone() else {
                continue;
            };
            let at = u16::try_from(steps.len()).unwrap_or(u16::MAX);
            let i16 = u16::try_from(i).unwrap_or(u16::MAX);
            steps[i].undo = Some(at);
            let s = &steps[i];
            steps.push(StepSpec {
                name: s.name.clone(),
                handler,
                deps: Box::new([]),
                dependents: Box::new([]),
                input: Some(i16),
                retry: s.retry,
                watch: s.watch,
                when: None,
                compensate: None,
                undo: None,
                undoes: Some(i16),
                wait: None,
                effect: Effect::AtLeastOnce,
                http: None,
            });
        }
        Ok(Self {
            name,
            triggers,
            steps: steps.into(),
            forward: n,
            compensate_on_cancel: extra.compensate_on_cancel,
            cron: extra.cron,
            catch_up: extra.catch_up,
            sealed: extra.sealed,
        })
    }

    /// Whether `a` comes (directly or not) before `b`.
    pub(crate) fn is_ancestor(&self, a: u16, b: u16) -> bool {
        let mut stack: Vec<u16> = self.steps[usize::from(b)].deps.to_vec();
        let mut seen = vec![false; self.steps.len()];
        while let Some(s) = stack.pop() {
            if s == a {
                return true;
            }
            let i = usize::from(s);
            if !seen[i] {
                seen[i] = true;
                stack.extend_from_slice(&self.steps[i].deps);
            }
        }
        false
    }

    /// Encodes the spec for the ledger.
    pub(crate) fn encode(&self) -> Vec<u8> {
        self.encode_in(SPEC_FORMAT)
    }

    /// Encodes the spec in `format`: 3 or the current one. Tests write the
    /// older format with it.
    fn encode_in(&self, format: u8) -> Vec<u8> {
        let mut out = vec![format];
        // Every field was checked against its limit at resolve or decode
        // time, so the length checks below cannot fail.
        put_varint(&mut out, self.triggers.len() as u64);
        for t in &self.triggers {
            let _ = put_bytes(&mut out, t.as_str().as_bytes(), TOPIC_MAX, "");
        }
        put_varint(&mut out, self.forward as u64);
        for s in &self.steps[..self.forward] {
            let _ = put_bytes(&mut out, s.name.as_bytes(), NAME_MAX, "");
            let _ = put_bytes(&mut out, s.handler.as_bytes(), NAME_MAX, "");
            put_varint(&mut out, s.deps.len() as u64);
            for d in &s.deps {
                put_varint(&mut out, u64::from(*d));
            }
            put_varint(&mut out, s.input.map_or(0, |i| u64::from(i) + 1));
            put_varint(&mut out, u64::from(s.retry.attempts));
            put_varint(&mut out, s.retry.min_ms);
            put_varint(&mut out, s.retry.max_ms);
            put_varint(&mut out, s.watch.timeout_ms);
            put_varint(&mut out, s.watch.heartbeat_ms);
            put_varint(&mut out, s.watch.stall_ms);
            put_varint(&mut out, u64::from(s.watch.replacements));
            let test = |out: &mut Vec<u8>, t: &Test| match t {
                Test::Exists => out.push(0),
                Test::Equals(v) | Test::NotEquals(v) => {
                    out.push(if matches!(t, Test::Equals(_)) { 1 } else { 2 });
                    let _ = put_bytes(out, v, MAX_CONDITION_VALUE, "");
                }
            };
            match &s.when {
                None => out.push(0),
                Some(CondSpec::Header { name, test: t }) => {
                    out.push(1);
                    let _ = put_bytes(&mut out, name.as_bytes(), NAME_MAX, "");
                    test(&mut out, t);
                }
                Some(CondSpec::Output { step, test: t }) => {
                    out.push(2);
                    put_varint(&mut out, u64::from(*step));
                    test(&mut out, t);
                }
                Some(CondSpec::Named(name)) => {
                    out.push(3);
                    let _ = put_bytes(&mut out, name.as_bytes(), NAME_MAX, "");
                }
            }
            match &s.compensate {
                None => out.push(0),
                Some(h) => {
                    out.push(1);
                    let _ = put_bytes(&mut out, h.as_bytes(), NAME_MAX, "");
                }
            }
            match &s.wait {
                None => out.push(0),
                Some(Wait::Delay(d)) => {
                    out.push(1);
                    put_varint(&mut out, *d);
                }
                Some(Wait::Cron(c)) => {
                    out.push(2);
                    let _ = put_bytes(&mut out, c.as_str().as_bytes(), cron::CRON_MAX, "");
                }
            }
            if format >= 4 {
                out.push(match s.effect {
                    Effect::AtLeastOnce => 0,
                    Effect::AtMostOnce => 1,
                });
                // An HTTP step's request follows its effect byte.
                if let Some(h) = &s.http {
                    h.encode(&mut out);
                }
            }
        }
        // Flags: compensate on cancel, a cron trigger, catch-up none, and
        // (format 4) sealed.
        let flags = u8::from(self.compensate_on_cancel)
            | u8::from(self.cron.is_some()) << 1
            | u8::from(self.catch_up == CatchUp::None) << 2
            | u8::from(self.sealed && format >= 4) << 3;
        out.push(flags);
        if let Some(c) = &self.cron {
            let _ = put_bytes(&mut out, c.as_str().as_bytes(), cron::CRON_MAX, "");
        }
        out
    }

    /// Checks a spec that came over a link against this engine (D-069): a
    /// built-in step needs its seam configured here, and a named condition
    /// must be registered here, since both run inside the engine. Other
    /// handlers may be served by a remote worker, so they are not checked.
    #[cfg(feature = "remote")]
    pub(crate) fn check_here(
        &self,
        has_handler: &dyn Fn(&str) -> bool,
        has_condition: &dyn Fn(&str) -> bool,
    ) -> Result<(), DefineError> {
        for s in &self.steps[..self.forward] {
            if crate::steps::builtin(&s.handler) && !has_handler(&s.handler) {
                return Err(DefineError::NotConfigured {
                    step: s.name.to_string(),
                    needs: crate::steps::needs(&s.handler),
                });
            }
            if let Some(CondSpec::Named(name)) = &s.when
                && !has_condition(name)
            {
                return Err(DefineError::UnknownCondition {
                    name: name.to_string(),
                });
            }
        }
        Ok(())
    }

    /// Decodes and validates a spec read from the ledger. Every byte is
    /// treated as hostile: limits before allocation, names and graph checked
    /// as at definition.
    pub(crate) fn decode(name: &str, bytes: &[u8]) -> Result<Self, DecodeError> {
        let bad = |reason: &'static str| DecodeError::Malformed { at: 0, reason };
        if !name_ok(name) {
            return Err(bad("pipeline name is not valid"));
        }
        let mut r = Reader::new(bytes);
        let format = r.u8()?;
        if !(1..=SPEC_FORMAT).contains(&format) {
            return Err(DecodeError::Unsupported { version: format });
        }
        let n = r.count(MAX_TRIGGERS, 2, "too many triggers")?;
        let mut triggers = Vec::with_capacity(n);
        for _ in 0..n {
            let t = r.str(TOPIC_MAX, "trigger over its limit")?;
            let p = Pattern::parse(t).map_err(|_| bad("trigger is not a valid pattern"))?;
            triggers.push(p);
        }
        let n = r.count(MAX_STEPS, 8, "too many steps")?;
        if n == 0 {
            return Err(bad("pipeline has no steps"));
        }
        let mut steps = Vec::with_capacity(n);
        let mut names: Vec<&str> = Vec::with_capacity(n);
        for _ in 0..n {
            let sname = r.str(NAME_MAX, "step name over its limit")?;
            let handler = r.str(NAME_MAX, "handler name over its limit")?;
            let handler_ok = name_ok(handler) || crate::steps::builtin(handler);
            if !name_ok(sname) || !handler_ok || names.contains(&sname) {
                return Err(bad("step or handler name is not valid"));
            }
            names.push(sname);
            let nd = r.count(MAX_STEPS, 1, "too many dependencies")?;
            let mut deps = Vec::with_capacity(nd);
            for _ in 0..nd {
                let d = r.u16()?;
                if usize::from(d) >= n || deps.contains(&d) {
                    return Err(bad("dependency is not a step of the pipeline"));
                }
                deps.push(d);
            }
            let input = match r.u16()? {
                0 => None,
                i if usize::from(i) <= n => Some(i - 1),
                _ => return Err(bad("input is not a step of the pipeline")),
            };
            let attempts = r.u32()?;
            let min_ms = r.varint()?;
            let max_ms = r.varint()?;
            if attempts == 0 || attempts > MAX_ATTEMPTS || min_ms > max_ms {
                return Err(bad("retry policy out of range"));
            }
            let watch = if format == 1 {
                WatchSpec::default()
            } else {
                let watch_max = u64::try_from(WATCH_MAX.as_millis()).unwrap_or(u64::MAX);
                let w = WatchSpec {
                    timeout_ms: r.varint()?,
                    heartbeat_ms: r.varint()?,
                    stall_ms: r.varint()?,
                    replacements: r.u32()?,
                };
                let ok = |v: u64| (1..=watch_max).contains(&v);
                if !ok(w.timeout_ms)
                    || !ok(w.heartbeat_ms)
                    || !ok(w.stall_ms)
                    || w.replacements > MAX_REPLACEMENTS
                {
                    return Err(bad("monitor settings out of range"));
                }
                w
            };
            let when = if format < 3 {
                None
            } else {
                let test = |r: &mut Reader<'_>| -> Result<Test, DecodeError> {
                    Ok(match r.u8()? {
                        0 => Test::Exists,
                        k @ (1 | 2) => {
                            let v: Arc<[u8]> = r
                                .bytes(MAX_CONDITION_VALUE, "condition value over its limit")?
                                .into();
                            if k == 1 {
                                Test::Equals(v)
                            } else {
                                Test::NotEquals(v)
                            }
                        }
                        _ => return Err(bad("unknown condition test")),
                    })
                };
                match r.u8()? {
                    0 => None,
                    1 => {
                        let name = r.str(NAME_MAX, "header name over its limit")?;
                        if !header_name_ok(name) {
                            return Err(bad("condition header name is not valid"));
                        }
                        Some(CondSpec::Header {
                            name: name.into(),
                            test: test(&mut r)?,
                        })
                    }
                    2 => {
                        let step = r.u16()?;
                        if usize::from(step) >= n {
                            return Err(bad("condition step is not a step of the pipeline"));
                        }
                        Some(CondSpec::Output {
                            step,
                            test: test(&mut r)?,
                        })
                    }
                    3 => {
                        let name = r.str(NAME_MAX, "condition name over its limit")?;
                        if !name_ok(name) {
                            return Err(bad("condition name is not valid"));
                        }
                        Some(CondSpec::Named(name.into()))
                    }
                    _ => return Err(bad("unknown condition kind")),
                }
            };
            let compensate = if format < 3 {
                None
            } else {
                match r.u8()? {
                    0 => None,
                    1 => {
                        let h = r.str(NAME_MAX, "compensation name over its limit")?;
                        if !name_ok(h) {
                            return Err(bad("compensation name is not valid"));
                        }
                        Some(Arc::from(h))
                    }
                    _ => return Err(bad("unknown compensation kind")),
                }
            };
            let wait = if format < 3 {
                None
            } else {
                match r.u8()? {
                    0 => None,
                    1 => {
                        let d = r.varint()?;
                        if d > ms(MAX_DELAY) {
                            return Err(bad("delay over its limit"));
                        }
                        Some(Wait::Delay(d))
                    }
                    2 => {
                        let text = r.str(cron::CRON_MAX, "cron expression over its limit")?;
                        let c =
                            Cron::parse(text).map_err(|_| bad("cron expression is not valid"))?;
                        Some(Wait::Cron(Arc::new(c)))
                    }
                    _ => return Err(bad("unknown wait kind")),
                }
            };
            if wait.is_some() && (when.is_some() || compensate.is_some()) {
                return Err(bad("a timer step has a condition or a compensation"));
            }
            let effect = if format < 4 {
                Effect::AtLeastOnce
            } else {
                match r.u8()? {
                    0 => Effect::AtLeastOnce,
                    1 if wait.is_none() => Effect::AtMostOnce,
                    1 => return Err(bad("a timer step has an effect policy")),
                    _ => return Err(bad("unknown effect policy")),
                }
            };
            let http = if handler != crate::steps::HTTP {
                None
            } else if format < 4 {
                return Err(bad("an HTTP step in a format before 4"));
            } else {
                Some(Arc::new(crate::steps::http::HttpSpec::decode(&mut r)?))
            };
            steps.push(StepSpec {
                name: sname.into(),
                handler: handler.into(),
                deps: deps.into(),
                dependents: Box::new([]),
                input,
                retry: RetrySpec {
                    attempts,
                    min_ms,
                    max_ms,
                },
                watch,
                when,
                compensate,
                undo: None,
                undoes: None,
                wait,
                effect,
                http,
            });
        }
        let extra = if format < 3 {
            Extra {
                compensate_on_cancel: false,
                cron: None,
                catch_up: CatchUp::One,
                sealed: false,
            }
        } else {
            let flags = r.u8()?;
            let known = if format >= 4 { 0b1111 } else { 0b111 };
            if flags & !known != 0 {
                return Err(bad("unknown pipeline flags"));
            }
            let cron = if flags & 0b10 == 0 {
                None
            } else {
                let text = r.str(cron::CRON_MAX, "cron expression over its limit")?;
                Some(Arc::new(
                    Cron::parse(text).map_err(|_| bad("cron expression is not valid"))?,
                ))
            };
            if flags & 0b100 != 0 && cron.is_none() {
                return Err(bad("a catch-up policy without a cron trigger"));
            }
            Extra {
                compensate_on_cancel: flags & 1 != 0,
                sealed: flags & 0b1000 != 0,
                cron,
                catch_up: if flags & 0b100 != 0 {
                    CatchUp::None
                } else {
                    CatchUp::One
                },
            }
        };
        if !r.is_empty() {
            return Err(bad("bytes after the spec"));
        }
        let spec = Self::assemble(name.into(), triggers, steps, extra)
            .map_err(|_| bad("pipeline steps form a cycle"))?;
        for (i, st) in spec.steps[..spec.forward].iter().enumerate() {
            let i = u16::try_from(i).unwrap_or(u16::MAX);
            if st.reads().any(|src| !spec.is_ancestor(src, i)) {
                return Err(bad("input or condition step does not come before"));
            }
        }
        Ok(spec)
    }

    /// The fuzz check: decoding never panics, and whatever decodes encodes
    /// back to the same bytes.
    #[cfg(any(test, fuzzing))]
    pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
        if let Ok(spec) = Self::decode("p", data) {
            let again = spec.encode();
            // An older format encodes as the current one, with the defaults;
            // it must decode back to the same spec.
            if data.first() == Some(&SPEC_FORMAT) && again != data {
                return Err("a decoded spec does not encode back to the same bytes".into());
            }
            if Self::decode("p", &again).ok().as_ref() != Some(&spec) {
                return Err("a re-encoded spec decodes to a different spec".into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(_: &str) -> bool {
        true
    }

    fn resolve(p: &Pipeline) -> Result<Spec, DefineError> {
        p.resolve(&Policy::new(), &all, &all)
    }

    #[test]
    fn test_ordered_pipeline_chains_steps_in_order() -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("p")
                .on("a.b")
                .step(Step::new("one"))
                .step(Step::new("two"))
                .step(Step::new("three").run("h3")),
        )?;
        assert_eq!(spec.steps[0].deps.len(), 0);
        assert_eq!(&*spec.steps[1].deps, &[0]);
        assert_eq!(&*spec.steps[2].deps, &[1]);
        assert_eq!(&*spec.steps[0].dependents, &[1]);
        assert_eq!(&*spec.steps[2].handler, "h3");
        assert_eq!(&*spec.steps[0].handler, "one");
        assert_eq!(
            spec.steps[0].retry,
            Retry::default().check().map_err(|_| DefineError::NoSteps {
                pipeline: String::new()
            })?
        );
        Ok(())
    }

    #[test]
    fn test_dag_pipeline_uses_after_and_roots_have_no_deps() -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("p")
                .on("x")
                .step(Step::new("a"))
                .step(Step::new("b"))
                .step(Step::new("c").after(["a", "b", "a"]).input("b")),
        )?;
        assert!(spec.steps[0].deps.is_empty());
        assert!(spec.steps[1].deps.is_empty());
        assert_eq!(&*spec.steps[2].deps, &[0, 1]);
        assert_eq!(spec.steps[2].input, Some(1));
        Ok(())
    }

    #[test]
    fn test_policy_levels_most_specific_wins() -> Result<(), DefineError> {
        let engine = Policy::new().retries(Retry::attempts(2));
        let p = Pipeline::new("p")
            .on("x")
            .policy(Policy::new().retries(Retry::attempts(3)))
            .step(Step::new("a"))
            .step(Step::new("b").retries(Retry::attempts(4)));
        let spec = p.resolve(&engine, &all, &all)?;
        assert_eq!(spec.steps[0].retry.attempts, 3);
        assert_eq!(spec.steps[1].retry.attempts, 4);
        let spec = Pipeline::new("q")
            .on("x")
            .step(Step::new("a"))
            .resolve(&engine, &all, &all)?;
        assert_eq!(spec.steps[0].retry.attempts, 2);
        Ok(())
    }

    #[test]
    fn test_monitor_settings_resolve_per_setting_with_defaults() -> Result<(), DefineError> {
        let secs = Duration::from_secs;
        let engine = Policy::new()
            .heartbeat_timeout(secs(20))
            .retries(Retry::attempts(2));
        let spec = Pipeline::new("p")
            .on("x")
            .policy(Policy::new().timeout(secs(30)).heartbeat_timeout(secs(25)))
            .step(Step::new("a"))
            .step(Step::new("b").stall_timeout(secs(5)).max_replacements(1))
            .resolve(&engine, &all, &all)?;
        let a = spec.steps[0].watch;
        assert_eq!(
            (a.timeout_ms, a.heartbeat_ms, a.stall_ms, a.replacements),
            (30_000, 25_000, 60_000, 3)
        );
        let b = spec.steps[1].watch;
        assert_eq!(
            (b.timeout_ms, b.heartbeat_ms, b.stall_ms, b.replacements),
            (30_000, 25_000, 5_000, 1)
        );
        // Each setting on its own: the step's stall timeout does not drop
        // the pipeline's step timeout or the engine's retries.
        assert_eq!(spec.steps[1].retry.attempts, 2);
        let d = resolve(&Pipeline::new("q").on("x").step(Step::new("a")))?;
        assert_eq!(d.steps[0].watch, WatchSpec::default());
        assert_eq!(WatchSpec::default().timeout_ms, 300_000);
        assert_eq!(WatchSpec::default().heartbeat_ms, 15_000);
        Ok(())
    }

    /// The 0.2.0 layout (spec format 1): no monitor settings.
    fn encode_format_1(spec: &Spec) -> Vec<u8> {
        let mut out = vec![1];
        put_varint(&mut out, spec.triggers.len() as u64);
        for t in &spec.triggers {
            let _ = put_bytes(&mut out, t.as_str().as_bytes(), TOPIC_MAX, "");
        }
        put_varint(&mut out, spec.steps.len() as u64);
        for s in spec.steps.iter() {
            let _ = put_bytes(&mut out, s.name.as_bytes(), NAME_MAX, "");
            let _ = put_bytes(&mut out, s.handler.as_bytes(), NAME_MAX, "");
            put_varint(&mut out, s.deps.len() as u64);
            for d in &s.deps {
                put_varint(&mut out, u64::from(*d));
            }
            put_varint(&mut out, s.input.map_or(0, |i| u64::from(i) + 1));
            put_varint(&mut out, u64::from(s.retry.attempts));
            put_varint(&mut out, s.retry.min_ms);
            put_varint(&mut out, s.retry.max_ms);
        }
        out
    }

    #[test]
    fn test_a_spec_recorded_by_0_2_decodes_with_the_default_monitor_settings()
    -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("p")
                .on("x")
                .step(Step::new("a").timeout(Duration::from_secs(9)))
                .step(Step::new("b").after(["a"])),
        )?;
        let old = encode_format_1(&spec);
        let back = Spec::decode("p", &old).map_err(|_| DefineError::NoSteps {
            pipeline: String::new(),
        })?;
        assert!(back.steps.iter().all(|s| s.watch == WatchSpec::default()));
        assert_eq!(back.steps[1].deps, spec.steps[1].deps);
        assert_eq!(back.encode()[0], SPEC_FORMAT);
        assert_eq!(Spec::fuzz_check(&old), Ok(()));
        Ok(())
    }

    /// A format 2 (0.3.0) encoding: format 3 without the condition byte.
    fn encode_format_2(spec: &Spec) -> Vec<u8> {
        let mut out = vec![2];
        put_varint(&mut out, spec.triggers.len() as u64);
        for t in &spec.triggers {
            let _ = put_bytes(&mut out, t.as_str().as_bytes(), TOPIC_MAX, "");
        }
        put_varint(&mut out, spec.steps.len() as u64);
        for s in spec.steps.iter() {
            let _ = put_bytes(&mut out, s.name.as_bytes(), NAME_MAX, "");
            let _ = put_bytes(&mut out, s.handler.as_bytes(), NAME_MAX, "");
            put_varint(&mut out, s.deps.len() as u64);
            for d in &s.deps {
                put_varint(&mut out, u64::from(*d));
            }
            put_varint(&mut out, s.input.map_or(0, |i| u64::from(i) + 1));
            put_varint(&mut out, u64::from(s.retry.attempts));
            put_varint(&mut out, s.retry.min_ms);
            put_varint(&mut out, s.retry.max_ms);
            put_varint(&mut out, s.watch.timeout_ms);
            put_varint(&mut out, s.watch.heartbeat_ms);
            put_varint(&mut out, s.watch.stall_ms);
            put_varint(&mut out, u64::from(s.watch.replacements));
        }
        out
    }

    #[test]
    fn test_conditions_round_trip_and_a_0_3_spec_decodes_without_them() -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("p")
                .on("x")
                .step(Step::new("a"))
                .step(Step::new("b").when(Condition::header("tier").equals("gold")))
                .step(Step::new("c").when(Condition::header("tier").not_equals(b"\x00\xff")))
                .step(Step::new("d").when(Condition::header("h").exists()))
                .step(Step::new("e").when(Condition::output("a").equals("")))
                .step(Step::new("f").when(Condition::output("b").exists()))
                .step(Step::new("g").when(Condition::named("is_premium"))),
        )?;
        let bytes = spec.encode();
        assert_eq!(Spec::decode("p", &bytes).ok().as_ref(), Some(&spec));
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        assert_eq!(
            spec.steps[4].when,
            Some(CondSpec::Output {
                step: 0,
                test: Test::Equals(Arc::from(&b""[..]))
            })
        );

        let plain = resolve(
            &Pipeline::new("p")
                .on("x")
                .step(Step::new("a").timeout(Duration::from_secs(9))),
        )?;
        let old = encode_format_2(&plain);
        let back = Spec::decode("p", &old).map_err(|_| DefineError::NoSteps {
            pipeline: String::new(),
        })?;
        assert_eq!(back, plain);
        assert_eq!(Spec::fuzz_check(&old), Ok(()));
        Ok(())
    }

    /// Specs that reach every part of the current format, for the fuzz
    /// target's seed corpus.
    fn seed_specs() -> Result<Vec<Spec>, DefineError> {
        Ok(vec![
            resolve(
                &Pipeline::new("p")
                    .on("mail.send")
                    .step(Step::new("render"))
                    .step(
                        Step::new("send")
                            .effect(Effect::AtMostOnce)
                            .after(["render"]),
                    )
                    .step(
                        Step::new("log")
                            .after(["send"])
                            .when(Condition::output("send").exists()),
                    ),
            )?,
            resolve(
                &Pipeline::new("p")
                    .on("pay.*")
                    .compensate_on_cancel(true)
                    .step(Step::new("hold").compensate("release"))
                    .step(
                        Step::new("debit")
                            .compensate("refund")
                            .effect(Effect::AtMostOnce)
                            .when(Condition::header("tier").equals("gold")),
                    ),
            )?,
            resolve(
                &Pipeline::new("p")
                    .cron("0 3 * * *")
                    .catch_up(CatchUp::None)
                    .step(Step::delay("wait", Duration::from_secs(60)))
                    .step(Step::wait_cron("night", "0 0 * * *"))
                    .step(Step::new("go").when(Condition::named("open"))),
            )?,
        ])
    }

    #[test]
    fn test_effects_round_trip_and_a_0_4_spec_decodes_at_least_once() -> Result<(), DefineError> {
        let err = |_| DefineError::NoSteps {
            pipeline: String::new(),
        };
        for spec in seed_specs()? {
            let bytes = spec.encode();
            assert_eq!(Spec::decode("p", &bytes).ok().as_ref(), Some(&spec));
            assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
            // Format 3 has no effect byte: every step decodes at least once.
            let old = spec.encode_in(3);
            assert_eq!(old.len() + spec.forward, bytes.len());
            let back = Spec::decode("p", &old).map_err(err)?;
            assert!(back.steps.iter().all(|s| s.effect == Effect::AtLeastOnce));
            assert_eq!(back.encode()[0], SPEC_FORMAT);
            assert_eq!(Spec::fuzz_check(&old), Ok(()));
        }
        // An unknown policy, and at most once on a timer step, are refused.
        let spec = &seed_specs()?[2];
        let bytes = spec.encode();
        let effect_at = |step: usize| {
            // The effect byte ends each step: find it from the next step's
            // start by re-encoding with that step's effect flipped.
            let mut flipped = spec.clone();
            flipped.steps[step].effect = Effect::AtMostOnce;
            let other = flipped.encode();
            bytes.iter().zip(&other).position(|(a, b)| a != b)
        };
        let (step, timer) = (effect_at(2), effect_at(0));
        assert!(step.is_some() && timer.is_some());
        let mut bad = bytes.clone();
        bad[step.unwrap_or(0)] = 2;
        assert!(Spec::decode("p", &bad).is_err());
        let mut bad = bytes.clone();
        bad[timer.unwrap_or(0)] = 1;
        assert!(Spec::decode("p", &bad).is_err());
        Ok(())
    }

    /// A pipeline with an HTTP step, for the seeds and the round trip.
    fn http_spec() -> Result<Spec, DefineError> {
        resolve(
            &Pipeline::new("p")
                .on("order.placed")
                .step(Step::new("build"))
                .step(
                    Step::http(
                        "send",
                        crate::Http::put("https://API.example.com:8443/v1/o?x=1")
                            .header("Content-Type", "application/json")
                            .header("x-trace", "t"),
                    )
                    .input("build")
                    .effect(Effect::AtMostOnce),
                ),
        )
    }

    #[test]
    fn test_http_requests_round_trip_in_format_4_only() -> Result<(), Box<dyn std::error::Error>> {
        let spec = http_spec()?;
        let h = spec.steps[1].http.as_deref().ok_or("no request")?;
        assert_eq!(h.target.render(), "https://api.example.com:8443/v1/o?x=1");
        assert!(spec.steps[0].http.is_none());
        let bytes = spec.encode();
        assert_eq!(Spec::decode("p", &bytes).ok().as_ref(), Some(&spec));
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        // Format 3 has no place for the request: an HTTP step there is
        // refused rather than decoded without one.
        assert!(Spec::decode("p", &spec.encode_in(3)).is_err());
        // Every cut of the request is refused.
        let plain = resolve(
            &Pipeline::new("p")
                .on("order.placed")
                .step(Step::new("build")),
        )?;
        let start = plain.encode().len() - 1;
        for cut in start..bytes.len() {
            assert!(Spec::decode("p", &bytes[..cut]).is_err(), "cut at {cut}");
        }
        Ok(())
    }

    fn sealed_spec() -> Result<Spec, DefineError> {
        resolve(
            &Pipeline::new("p")
                .on("salary.paid")
                .sealed(true)
                .step(Step::new("pay")),
        )
    }

    #[test]
    fn test_the_sealed_flag_round_trips_in_format_4_only() -> Result<(), Box<dyn std::error::Error>>
    {
        let spec = sealed_spec()?;
        assert!(spec.sealed);
        let bytes = spec.encode();
        let back = Spec::decode("p", &bytes).ok().ok_or("does not decode")?;
        assert!(back.sealed);
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        // Format 3 has no sealed flag: written there it is left out, and a
        // format 3 spec that claims it is refused.
        let old = spec.encode_in(3);
        assert!(!Spec::decode("p", &old).ok().ok_or("format 3")?.sealed);
        let unsealed = resolve(&Pipeline::new("p").on("salary.paid").step(Step::new("pay")))?;
        let plain = unsealed.encode_in(3);
        let at = plain.iter().zip(&old).position(|(a, b)| a != b);
        assert_eq!(at, None, "format 3 wrote the flag");
        // The flags byte in format 3: where compensate_on_cancel (bit 0)
        // shows.
        let other = resolve(
            &Pipeline::new("p")
                .on("salary.paid")
                .compensate_on_cancel(true)
                .step(Step::new("pay")),
        )?
        .encode_in(3);
        let flags_at = other
            .iter()
            .zip(&plain)
            .position(|(a, b)| a != b)
            .ok_or("no flags byte")?;
        let mut claims = old.clone();
        claims[flags_at] |= 0b1000;
        assert!(Spec::decode("p", &claims).is_err());
        Ok(())
    }

    /// Writes the fuzz target's seed corpus, `tests/seeds/spec_decode/`,
    /// when `EVENTS_IO_WRITE_SEEDS` is set; otherwise checks that every
    /// committed seed still decodes.
    #[test]
    fn test_spec_decode_seeds_decode() -> Result<(), Box<dyn std::error::Error>> {
        let dir = crate::test_files::path("tests/seeds/spec_decode");
        if std::env::var_os("EVENTS_IO_WRITE_SEEDS").is_some() {
            std::fs::create_dir_all(&dir)?;
            for (i, spec) in seed_specs()?.iter().enumerate() {
                std::fs::write(dir.join(format!("format4-{i}")), spec.encode())?;
                std::fs::write(dir.join(format!("format3-{i}")), spec.encode_in(3))?;
            }
            std::fs::write(dir.join("format4-http"), http_spec()?.encode())?;
            std::fs::write(dir.join("format4-sealed"), sealed_spec()?.encode())?;
        }
        let mut seen = 0;
        for path in crate::test_files::list("tests/seeds/spec_decode")? {
            let bytes = std::fs::read(path)?;
            assert!(Spec::decode("p", &bytes).is_ok());
            assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
            seen += 1;
        }
        assert!(seen > 0, "no seeds in {}", dir.display());
        Ok(())
    }

    #[test]
    fn test_compensations_become_hidden_steps_and_round_trip() -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("p")
                .on("x")
                .compensate_on_cancel(true)
                .step(Step::new("a").compensate("undo_a"))
                .step(Step::new("b"))
                .step(
                    Step::new("c")
                        .compensate("undo_c")
                        .retries(Retry::attempts(7)),
                ),
        )?;
        assert_eq!(spec.forward, 3);
        assert_eq!(spec.steps.len(), 5);
        assert_eq!(spec.steps[0].undo, Some(3));
        assert_eq!(spec.steps[1].undo, None);
        assert_eq!(spec.steps[2].undo, Some(4));
        let c = &spec.steps[4];
        assert_eq!(
            (&*c.name, &*c.handler, c.undoes, c.input),
            ("c", "undo_c", Some(2), Some(2))
        );
        assert!(c.deps.is_empty() && c.dependents.is_empty());
        assert_eq!(c.retry.attempts, 7);
        // Only the pipeline's own steps are encoded.
        let bytes = spec.encode();
        assert_eq!(Spec::decode("p", &bytes).ok().as_ref(), Some(&spec));
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        assert!(spec.compensate_on_cancel);

        let unknown = Pipeline::new("p")
            .on("x")
            .step(Step::new("a").compensate("nobody"));
        assert!(matches!(
            unknown.resolve(&Policy::new(), &|n| n != "nobody", &all),
            Err(DefineError::UnknownHandler { name }) if name == "nobody"
        ));
        let bad = Pipeline::new("p")
            .on("x")
            .step(Step::new("a").compensate("no good"));
        assert!(matches!(
            resolve(&bad),
            Err(DefineError::InvalidName { name }) if name == "no good"
        ));
        Ok(())
    }

    #[test]
    fn test_timer_steps_and_a_cron_trigger_resolve_and_round_trip() -> Result<(), DefineError> {
        let spec = Pipeline::new("p")
            .cron("0 3 * * *")
            .catch_up(CatchUp::None)
            .step(Step::delay("cool", Duration::from_secs(90)))
            .step(Step::wait_cron("monday", "0 9 * * mon"))
            .step(Step::new("send"))
            .resolve(&Policy::new(), &|n| n == "send", &all)?;
        // A cron trigger alone is enough; timer steps need no handler.
        assert!(spec.triggers.is_empty());
        assert_eq!(spec.cron.as_ref().map(|c| c.as_str()), Some("0 3 * * *"));
        assert_eq!(spec.catch_up, CatchUp::None);
        assert_eq!(spec.steps[0].wait, Some(Wait::Delay(90_000)));
        assert_eq!(
            spec.steps[0].wait.as_ref().map(|w| w.deadline(10)),
            Some(90_010)
        );
        assert!(matches!(&spec.steps[1].wait, Some(Wait::Cron(c)) if c.as_str() == "0 9 * * mon"));
        assert_eq!(spec.steps[2].wait, None);
        let bytes = spec.encode();
        assert_eq!(Spec::decode("p", &bytes).ok().as_ref(), Some(&spec));
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        // The default catch-up, and a pipeline with both kinds of trigger.
        let both = resolve(
            &Pipeline::new("q")
                .on("x")
                .cron("* * * * *")
                .step(Step::new("a")),
        )?;
        assert_eq!(both.catch_up, CatchUp::One);
        assert_eq!(Spec::decode("q", &both.encode()).ok().as_ref(), Some(&both));
        Ok(())
    }

    #[test]
    fn test_resolve_refuses_bad_timers_and_cron_expressions() {
        let r = |p: Pipeline| p.resolve(&Policy::new(), &all, &all);
        let one = |s: Step| Pipeline::new("p").on("x").step(s);
        assert!(matches!(
            r(Pipeline::new("p").cron("61 * * * *").step(Step::new("a"))),
            Err(DefineError::InvalidCron { expr, reason }) if expr == "61 * * * *" && reason.contains("out of range")
        ));
        assert!(matches!(
            r(one(Step::wait_cron("w", "0 0 30 2 *"))),
            Err(DefineError::InvalidCron { reason, .. }) if reason.contains("never fires")
        ));
        assert!(matches!(
            r(one(Step::delay("d", MAX_DELAY + Duration::from_millis(1)))),
            Err(DefineError::InvalidTimer { reason, .. }) if reason.contains("365 days")
        ));
        assert!(r(one(Step::delay("d", MAX_DELAY))).is_ok());
        for bad in [
            Step::delay("d", Duration::ZERO).run("h"),
            Step::delay("d", Duration::ZERO).when(Condition::named("c")),
            Step::wait_cron("d", "* * * * *").compensate("u"),
        ] {
            assert!(matches!(
                r(one(bad)),
                Err(DefineError::InvalidTimer { step, .. }) if step == "d"
            ));
        }
        // A timer step needs no handler registered under its name.
        let none = |_: &str| false;
        assert!(
            one(Step::delay("d", Duration::ZERO))
                .resolve(&Policy::new(), &none, &all)
                .is_ok()
        );
        assert!(matches!(
            r(Pipeline::new("p").step(Step::new("a"))),
            Err(DefineError::NoTrigger { .. })
        ));
    }

    #[test]
    fn test_resolve_refuses_each_invalid_condition() {
        let p = |c: Condition| {
            Pipeline::new("p")
                .on("x")
                .step(Step::new("a"))
                .step(Step::new("b").when(c))
        };
        let r = |pl: Pipeline| pl.resolve(&Policy::new(), &all, &|n| n == "known");
        assert!(matches!(
            r(p(Condition::header("bad name").exists())),
            Err(DefineError::InvalidCondition { .. })
        ));
        assert!(matches!(
            r(p(Condition::header("h").equals(vec![0u8; MAX_CONDITION_VALUE + 1]))),
            Err(DefineError::InvalidCondition { reason, .. }) if reason.contains("4 KiB")
        ));
        assert!(
            r(p(
                Condition::header("h").equals(vec![0u8; MAX_CONDITION_VALUE])
            ))
            .is_ok()
        );
        assert!(matches!(
            r(p(Condition::output("nope").exists())),
            Err(DefineError::UnknownStep { .. })
        ));
        assert!(matches!(
            r(p(Condition::named("unknown"))),
            Err(DefineError::UnknownCondition { .. })
        ));
        assert!(matches!(
            r(p(Condition::named("bad name"))),
            Err(DefineError::InvalidName { .. })
        ));
        assert!(r(p(Condition::named("known"))).is_ok());
        // An output condition must read a step that comes before.
        let dag = Pipeline::new("p")
            .on("x")
            .step(
                Step::new("a")
                    .after(["c"])
                    .when(Condition::output("b").exists()),
            )
            .step(Step::new("b").after(["c"]))
            .step(Step::new("c"));
        assert!(matches!(r(dag), Err(DefineError::InputNotBefore { .. })));
    }

    #[test]
    fn test_resolve_refuses_each_invalid_definition() {
        let base = || Pipeline::new("p").on("x");
        type Check = fn(&DefineError) -> bool;
        let cases: Vec<(Pipeline, Check)> = vec![
            (
                Pipeline::new("bad name").on("x").step(Step::new("a")),
                |e| matches!(e, DefineError::InvalidName { .. }),
            ),
            (Pipeline::new("p").step(Step::new("a")), |e| {
                matches!(e, DefineError::NoTrigger { .. })
            }),
            (Pipeline::new("p").on("X").step(Step::new("a")), |e| {
                matches!(e, DefineError::InvalidPattern { .. })
            }),
            (base(), |e| matches!(e, DefineError::NoSteps { .. })),
            (base().step(Step::new("a")).step(Step::new("a")), |e| {
                matches!(e, DefineError::DuplicateStep { .. })
            }),
            (base().step(Step::new("a").after(["zz"])), |e| {
                matches!(e, DefineError::UnknownStep { .. })
            }),
            (base().step(Step::new("a").input("zz")), |e| {
                matches!(e, DefineError::UnknownStep { .. })
            }),
            (
                base()
                    .step(Step::new("a").after(["b"]))
                    .step(Step::new("b").after(["a"])),
                |e| matches!(e, DefineError::Cycle { steps } if steps.len() == 2),
            ),
            (base().step(Step::new("a").after(["a"])), |e| {
                matches!(e, DefineError::Cycle { .. })
            }),
            (
                base().step(Step::new("a").retries(Retry::attempts(0))),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
            (
                base().step(Step::new("a").retries(Retry::attempts(101))),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
            (
                base().step(Step::new("a").retries(
                    Retry::attempts(2).backoff(Duration::from_secs(2), Duration::from_secs(1)),
                )),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
            (
                base().step(Step::new("a").retries(
                    Retry::attempts(2).backoff(Duration::ZERO, Duration::from_secs(400 * 86_400)),
                )),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
            (
                base()
                    .step(Step::new("a"))
                    .step(Step::new("b"))
                    .step(Step::new("c").after(["a"]).input("b")),
                |e| matches!(e, DefineError::InputNotBefore { .. }),
            ),
            (
                base().step(Step::new("a").timeout(Duration::ZERO)),
                |e| matches!(e, DefineError::InvalidPolicy { reason, .. } if reason.contains("zero")),
            ),
            (
                base().step(Step::new("a").heartbeat_timeout(Duration::from_secs(400 * 86_400))),
                |e| matches!(e, DefineError::InvalidPolicy { reason, .. } if reason.contains("365")),
            ),
            (
                base().step(Step::new("a").stall_timeout(Duration::ZERO)),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
            (
                base().step(Step::new("a").max_replacements(MAX_REPLACEMENTS + 1)),
                |e| matches!(e, DefineError::InvalidPolicy { .. }),
            ),
        ];
        for (p, want) in cases {
            match resolve(&p) {
                Err(e) => assert!(want(&e), "{p:?} gave {e:?}"),
                Ok(_) => panic!("{p:?} was accepted"),
            }
        }
        let mut many = base();
        for i in 0..=MAX_STEPS {
            many = many.step(Step::new(&format!("s{i}")));
        }
        assert!(matches!(
            resolve(&many),
            Err(DefineError::TooManySteps { .. })
        ));
        let mut trig = Pipeline::new("p");
        for i in 0..=MAX_TRIGGERS {
            trig = trig.on(&format!("t{i}"));
        }
        assert!(matches!(
            resolve(&trig.step(Step::new("a"))),
            Err(DefineError::TooManyTriggers { .. })
        ));
        let none = |_: &str| false;
        assert!(matches!(
            base()
                .step(Step::new("a"))
                .resolve(&Policy::new(), &none, &all),
            Err(DefineError::UnknownHandler { .. })
        ));
    }

    #[test]
    fn test_spec_encodes_and_decodes_to_the_same_spec() -> Result<(), DefineError> {
        let spec = resolve(
            &Pipeline::new("listing")
                .on("listing.published")
                .on("listing.#")
                .step(Step::new("a").retries(
                    Retry::attempts(7).backoff(Duration::from_millis(5), Duration::from_secs(9)),
                ))
                .step(Step::new("b").run("h.b"))
                .step(Step::new("c").after(["a", "b"]).input("a")),
        )?;
        let bytes = spec.encode();
        let back = Spec::decode("listing", &bytes).map_err(|_| DefineError::NoSteps {
            pipeline: String::new(),
        })?;
        assert_eq!(back, spec);
        assert_eq!(Spec::fuzz_check(&bytes), Ok(()));
        Ok(())
    }

    #[test]
    fn test_spec_decode_refuses_hostile_bytes() {
        let ok = resolve(
            &Pipeline::new("p")
                .on("x")
                .step(Step::new("a"))
                .step(Step::new("b").after(["a"])),
        )
        .map(|s| s.encode())
        .unwrap_or_default();
        assert!(!ok.is_empty());
        // Every truncation fails cleanly.
        for cut in 0..ok.len() {
            assert!(Spec::decode("p", &ok[..cut]).is_err());
        }
        let mut trailing = ok.clone();
        trailing.push(0);
        assert!(Spec::decode("p", &trailing).is_err());
        assert!(matches!(
            Spec::decode("p", &[9]),
            Err(DecodeError::Unsupported { version: 9 })
        ));
        assert!(Spec::decode("bad name", &ok).is_err());
        // A count far past the bytes is refused before allocating.
        assert!(Spec::decode("p", &[SPEC_FORMAT, 0, 0xff, 0x01]).is_err());
        // A cycle written directly is refused.
        let mut cyc = vec![SPEC_FORMAT, 0, 2];
        for (name, dep) in [(b'a', 1u8), (b'b', 0u8)] {
            cyc.extend_from_slice(&[1, name, 1, name, 1, dep, 0, 1, 0, 0]);
        }
        assert!(Spec::decode("p", &cyc).is_err());
        for code in 0..=255u8 {
            let _ = Spec::fuzz_check(&[SPEC_FORMAT, code, code, code]);
        }
    }

    #[test]
    fn test_backoff_is_full_jitter_under_a_doubling_cap() {
        let r = RetrySpec {
            attempts: 10,
            min_ms: 100,
            max_ms: 1_000,
        };
        assert_eq!(r.backoff_ms(1, 1_000_000), 1_000_000 % 101);
        assert!(r.backoff_ms(2, u64::MAX) <= 200);
        assert!(r.backoff_ms(4, u64::MAX) <= 800);
        assert!(r.backoff_ms(9, u64::MAX) <= 1_000);
        assert!(r.backoff_ms(70, u64::MAX) <= 1_000);
        let zero = RetrySpec {
            attempts: 2,
            min_ms: 0,
            max_ms: 0,
        };
        assert_eq!(zero.backoff_ms(5, 12345), 0);
    }

    #[test]
    fn test_name_rules() {
        assert!(name_ok("on:user.*"));
        assert!(name_ok("media.thumbnails"));
        assert!(!name_ok(""));
        assert!(!name_ok("a b"));
        assert!(!name_ok(&"a".repeat(129)));
        assert!(name_ok(&"a".repeat(128)));
    }
}
