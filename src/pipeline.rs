//! Pipelines and steps: the builders an application uses, and the validated
//! `Spec` the engine records in the ledger and runs.

use std::{collections::HashMap, sync::Arc, time::Duration};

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
/// In this release a policy holds the retry policy; the task monitor adds
/// timeouts and heartbeat limits in `0.3.0`.
///
/// # Examples
///
/// ```
/// use events_io::{Policy, Retry};
///
/// let p = Policy::new().retries(Retry::attempts(10));
/// assert_eq!(p.retry().map(|r| r.max_attempts()), Some(10));
/// assert_eq!(Policy::new().retry(), None);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Policy {
    retries: Option<Retry>,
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
    retries: Option<Retry>,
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
            retries: None,
        }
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
        self.retries = Some(retry);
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
    ) -> Result<Spec, DefineError> {
        if !name_ok(&self.name) {
            return Err(DefineError::InvalidName {
                name: self.name.clone(),
            });
        }
        if self.triggers.is_empty() {
            return Err(DefineError::NoTrigger {
                pipeline: self.name.clone(),
            });
        }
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
            if !name_ok(handler) {
                return Err(DefineError::InvalidName {
                    name: handler.to_owned(),
                });
            }
            if !has_handler(handler) {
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
            let retry = s
                .retries
                .or(self.policy.retries)
                .or(engine.retries)
                .unwrap_or_default()
                .check()
                .map_err(|reason| DefineError::InvalidPolicy {
                    step: s.name.clone(),
                    reason,
                })?;
            steps.push(StepSpec {
                name: s.name.as_str().into(),
                handler: handler.into(),
                deps: deps.into(),
                dependents: Box::new([]),
                input,
                retry,
            });
        }
        let spec = Spec::assemble(self.name.as_str().into(), triggers, steps)
            .map_err(|steps| DefineError::Cycle { steps })?;
        // The input step must come before: be an ancestor of the step.
        for (i, st) in spec.steps.iter().enumerate() {
            if let Some(src) = st.input
                && !spec.is_ancestor(src, u16::try_from(i).unwrap_or(u16::MAX))
            {
                return Err(DefineError::InputNotBefore {
                    step: st.name.to_string(),
                    input: spec.steps[usize::from(src)].name.to_string(),
                });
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
}

/// A validated pipeline version, as the engine records and runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spec {
    pub(crate) name: Arc<str>,
    pub(crate) triggers: Vec<Pattern>,
    pub(crate) steps: Box<[StepSpec]>,
}

/// The format byte of an encoded spec.
const SPEC_FORMAT: u8 = 1;

impl Spec {
    /// Fills in the dependents and checks the graph is acyclic. On a cycle,
    /// returns the names of the steps on it.
    fn assemble(
        name: Arc<str>,
        triggers: Vec<Pattern>,
        mut steps: Vec<StepSpec>,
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
        Ok(Self {
            name,
            triggers,
            steps: steps.into(),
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
        let mut out = vec![SPEC_FORMAT];
        // Every field was checked against its limit at resolve or decode
        // time, so the length checks below cannot fail.
        put_varint(&mut out, self.triggers.len() as u64);
        for t in &self.triggers {
            let _ = put_bytes(&mut out, t.as_str().as_bytes(), TOPIC_MAX, "");
        }
        put_varint(&mut out, self.steps.len() as u64);
        for s in self.steps.iter() {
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
        if format != SPEC_FORMAT {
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
            if !name_ok(sname) || !name_ok(handler) || names.contains(&sname) {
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
            });
        }
        if !r.is_empty() {
            return Err(bad("bytes after the spec"));
        }
        let spec = Self::assemble(name.into(), triggers, steps)
            .map_err(|_| bad("pipeline steps form a cycle"))?;
        for (i, st) in spec.steps.iter().enumerate() {
            if let Some(src) = st.input
                && !spec.is_ancestor(src, u16::try_from(i).unwrap_or(u16::MAX))
            {
                return Err(bad("input step does not come before"));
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
            if again != data {
                return Err("a decoded spec does not encode back to the same bytes".into());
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
        p.resolve(&Policy::new(), &all)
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
        let spec = p.resolve(&engine, &all)?;
        assert_eq!(spec.steps[0].retry.attempts, 3);
        assert_eq!(spec.steps[1].retry.attempts, 4);
        let spec = Pipeline::new("q")
            .on("x")
            .step(Step::new("a"))
            .resolve(&engine, &all)?;
        assert_eq!(spec.steps[0].retry.attempts, 2);
        Ok(())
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
            base().step(Step::new("a")).resolve(&Policy::new(), &none),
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
