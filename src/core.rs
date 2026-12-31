//! The engine's state, and the one function that changes it: `apply`.
//!
//! Every change goes through `apply`, for a live command once its entries are
//! submitted to the ledger and for recovery as the ledger is replayed, so the
//! state after a restart is the state before the crash minus whatever was
//! never durable (dev/PLAN.md 6.3). `apply` records facts and never refuses
//! one: whether a command may happen is decided before its entries are
//! written (in `engine`), and an entry for a run this state does not know is
//! ignored, which makes replaying a snapshot over what came before it
//! harmless (D-018).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, OnceLock},
};

/// One shared empty byte slice, for stripped runs.
fn empty() -> Arc<[u8]> {
    static EMPTY: OnceLock<Arc<[u8]>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from(&[][..])))
}

use crate::{
    id::{EventId, RunId, Token},
    ledger::entry::{Entry, Header, Outbox, OutboxKind, RunEnd, Verdict},
    pipeline::Spec,
    topic::{ListIndex, TopicIndex},
};

/// The most failures kept per step (attempts are capped at 100 per series;
/// replays start new series).
const FAILURES_KEPT: usize = 256;

/// An event's headers: (name, value) pairs.
pub(crate) type Headers = Box<[(Box<str>, Box<[u8]>)]>;

/// An accepted event, shared by the runs it started.
#[derive(Debug)]
pub(crate) struct Event {
    pub(crate) id: EventId,
    pub(crate) at_ms: u64,
    pub(crate) topic: Box<str>,
    pub(crate) key: Option<Box<[u8]>>,
    pub(crate) headers: Headers,
    pub(crate) payload: Arc<[u8]>,
}

impl Event {
    /// The event's tenant for quotas: its `tenant` header, or the bucket of
    /// events without one (D-065).
    pub(crate) fn tenant(&self) -> &[u8] {
        self.header(crate::engine::TENANT_HEADER)
            .unwrap_or_default()
    }

    pub(crate) fn from_entry(e: &Entry<'_>) -> Option<Self> {
        let Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
            ..
        } = e
        else {
            return None;
        };
        Some(Self {
            id: *id,
            at_ms: *at_ms,
            topic: (*topic).into(),
            key: key.map(Into::into),
            headers: headers
                .iter()
                .map(|h| (h.name.into(), h.value.into()))
                .collect(),
            payload: (*payload).into(),
        })
    }

    /// The entry that records this event, sealed in the ledger or not.
    pub(crate) fn entry(&self, sealed: bool) -> Entry<'_> {
        Entry::EventAccepted {
            id: self.id,
            at_ms: self.at_ms,
            topic: &self.topic,
            key: self.key.as_deref(),
            headers: self.headers(),
            payload: &self.payload,
            sealed,
        }
    }

    pub(crate) fn headers(&self) -> Vec<Header<'_>> {
        self.headers
            .iter()
            .map(|(n, v)| Header { name: n, value: v })
            .collect()
    }

    pub(crate) fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(n, _)| &**n == name)
            .map(|(_, v)| &**v)
    }

    /// Approximate memory held, for the compaction estimate.
    pub(crate) fn weight(&self) -> u64 {
        let h: usize = self.headers.iter().map(|(n, v)| n.len() + v.len()).sum();
        (self.payload.len() + self.topic.len() + h + 64) as u64
    }
}

/// Where one step of one run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepState {
    /// Some step it comes after is not complete.
    Waiting,
    /// Every step it comes after is complete; it may be dispatched.
    Ready,
    /// Given to a worker under this token.
    Running { token: Token },
    /// Failed; runs again at this wall-clock time.
    Retry { at_ms: u64 },
    /// Completed by the attempt holding this token (a result resent after
    /// a lost reply is told it was recorded).
    Done { by: Token },
    /// Its condition was false. Satisfies the steps after it, as `Done`
    /// does.
    Skipped,
    /// Failed for good (its run is in the dead-letter queue).
    Failed,
}

/// What is known of an at-most-once step's effect, kept in this one place:
/// set when an attempt records `EffectStarted`, cleared only by a result
/// of that attempt recorded or by the discard of a letter that names it,
/// and restated by a snapshot with the attempt's token. Whether the run
/// counts the step done, and whether the run has ended, are read beside
/// it, never copied into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
    /// No effect started since the step's last result.
    None,
    /// The effect started under the attempt holding this token, and no
    /// result of that attempt is recorded. Token 0: the attempt is over
    /// with none (it was taken away, it said it does not know, its process
    /// ended), or it is not known (restated by a version that kept no
    /// token): the effect may have happened.
    Started(Token),
    /// The attempt holding this token failed cleanly: nothing happened. An
    /// `EffectStarted` of the same attempt may follow in the same unit,
    /// which says its outcome is unknown instead.
    Failed(Token),
    /// The attempt succeeded after its run was cancelled, when nothing
    /// counts the step done: the effect happened and was not undone. Its
    /// output is kept with the step, for its letter's run and a replay.
    Ran,
}

impl Mark {
    /// Whether the effect is unsettled: started with no result, or made
    /// and not undone. The step must not run again (FR-27).
    pub(crate) fn held(self) -> bool {
        matches!(self, Self::Started(_) | Self::Ran)
    }

    /// Whether the attempt holding `token` is in flight past its effect
    /// record. Never for token 0: no attempt holds it, so a result under
    /// it (a step restated as ran) is never the attempt in flight.
    pub(crate) fn in_flight(self, token: Token) -> bool {
        token.get() != 0 && self == Self::Started(token)
    }

    /// How a held mark stands, for the letters and the run detail.
    fn late(self) -> Option<Late> {
        match self {
            Self::Started(t) if t.get() == 0 => Some(Late::Unknown),
            Self::Started(t) => Some(Late::Running(t)),
            Self::Ran => Some(Late::Ran),
            Self::None | Self::Failed(_) => None,
        }
    }
}

/// How an at-most-once step whose effect is unsettled stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Late {
    /// The attempt holding this token is still in flight: its result may
    /// still come. No letter yet.
    Running(Token),
    /// It succeeded after its run was cancelled: the effect happened and
    /// was not undone.
    Ran,
    /// No result, and none is coming: the effect may have happened.
    Unknown,
}

impl Late {
    /// Whether it gives its run a letter.
    pub(crate) fn lettered(self) -> bool {
        matches!(self, Self::Ran | Self::Unknown)
    }
}

impl StepState {
    /// Done or skipped: the steps after it may run.
    pub(crate) fn settled(self) -> bool {
        matches!(self, Self::Done { .. } | Self::Skipped)
    }
}

/// One recorded failure.
#[derive(Debug, Clone)]
pub(crate) struct Failure {
    /// The attempt it was recorded for (0 when no attempt was running, as
    /// for a restated failure written before 0.6.0).
    pub(crate) token: Token,
    pub(crate) at_ms: u64,
    pub(crate) reason: Box<str>,
    pub(crate) retry_at_ms: Option<u64>,
}

/// One follow-up a completed step asked for.
#[derive(Debug, Clone)]
pub(crate) struct OutItem {
    pub(crate) kind: OutboxKind,
    pub(crate) target: Box<str>,
    pub(crate) key: Option<Box<[u8]>>,
    pub(crate) body: Arc<[u8]>,
    pub(crate) done: bool,
}

/// One step of one run.
#[derive(Debug, Clone)]
pub(crate) struct StepRun {
    pub(crate) state: StepState,
    pub(crate) failures: Vec<Failure>,
    /// Failures before this index belong to earlier attempt series (before a
    /// dead-letter replay).
    pub(crate) series: usize,
    pub(crate) output: Option<Arc<[u8]>>,
    pub(crate) done_at_ms: u64,
    /// Its place in the run's completion order, once done: compensations
    /// run in the reverse of it.
    pub(crate) done_seq: u16,
    pub(crate) outbox: Vec<OutItem>,
    /// The last durable checkpoint: its sequence number and state. Kept
    /// across attempts and replacements until the step completes.
    pub(crate) checkpoint: Option<(u64, Arc<[u8]>)>,
    /// Sub-tasks that finished, with their outputs, until the step
    /// completes.
    pub(crate) subtasks: Vec<(Box<str>, Arc<[u8]>)>,
    /// Every scan verdict that took an attempt of this step away from its
    /// worker.
    pub(crate) fences: Vec<Verdict>,
    /// Fences before this index belong to earlier attempt series.
    pub(crate) fence_series: usize,
    /// Which fences are app crashes, counted from the slot file at an open
    /// (D-088), beside `fences`.
    pub(crate) fence_app: Vec<bool>,
    /// The fences when the step last made progress (a checkpoint with new
    /// data, a sub-task recorded for the first time) or returned: the app
    /// crashes before this index are not counted again.
    pub(crate) progress_at: usize,
    /// The workers that failed attempts of the current series, for the
    /// monitor's misbehaving check. In memory only: not restated.
    pub(crate) failed_on: Vec<u32>,
    /// The newest token of any entry about the step replayed or recorded,
    /// for the open's reading of the slot file (D-088): a slot whose token
    /// is newer names an attempt whose end the ledger does not hold. In
    /// memory only: not restated.
    pub(crate) newest: Token,
    /// The ticket of the entry that last made the step ready or put it in
    /// `Retry`, as [`submitted::here`](crate::ledger::submitted::here)
    /// gives it (0 from a replay), set where the step's state changes. A
    /// fence or a take-back does not move it for its own step: the fence is
    /// not what that step rests on.
    pub(crate) ready_at: u64,
    /// The ticket of its last checkpoint or sub-task output: what its next
    /// attempt resumes from or reads (0 from a replay).
    pub(crate) progress_ticket: u64,
    /// What is known of its effect, if it runs at most once.
    pub(crate) mark: Mark,
    /// The attempt a mark of token 0 was set under, when this life knows
    /// it: an open that found it in flight, or a fence. A discard records
    /// that attempt's fence beside it, so a replay, where the mark still
    /// holds the token at that point, settles the same steps.
    pub(crate) was: Token,
}

impl StepRun {
    /// What it rests on: the later of the entry that made it ready and its
    /// own last progress (D-089). It is dispatched once that is durable.
    pub(crate) fn rests_on(&self) -> u64 {
        self.ready_at.max(self.progress_ticket)
    }

    /// How firmly a compensation is in flight, for the walk's one rule
    /// ([`Run::one_in_flight`]): failed for good (0), begun (1: running,
    /// waiting for its retry, or ready again after a failure), or only
    /// chosen (2: ready, never failed in this series). `None` if it is not
    /// in flight. Read only from what a snapshot restates: a step with a
    /// failure in this series replays as waiting for its retry, a chosen
    /// one as started under token 0.
    fn flight(&self) -> Option<u8> {
        match self.state {
            StepState::Failed => Some(0),
            StepState::Running { .. } | StepState::Retry { .. } => Some(1),
            StepState::Ready if self.failures.len() > self.series => Some(1),
            StepState::Ready => Some(2),
            _ => None,
        }
    }

    /// The state a compensation takes when the walk comes to it: ready, or
    /// waiting for its retry if a failure of this series set one. Only one
    /// that waited again beside another has such a failure (see
    /// [`Run::one_in_flight`]): its retry is kept, as its attempts are.
    fn chosen(&self) -> StepState {
        match self
            .failures
            .get(self.series..)
            .and_then(<[Failure]>::last)
            .and_then(|f| f.retry_at_ms)
        {
            Some(at_ms) => StepState::Retry { at_ms },
            None => StepState::Ready,
        }
    }

    /// The token of the attempt that completed it (0 if it is not done).
    pub(crate) fn done_by(&self) -> Token {
        match self.state {
            StepState::Done { by } => by,
            _ => Token::from_u64(0),
        }
    }

    fn new() -> Self {
        Self {
            state: StepState::Waiting,
            failures: Vec::new(),
            series: 0,
            output: None,
            done_at_ms: 0,
            done_seq: 0,
            outbox: Vec::new(),
            checkpoint: None,
            subtasks: Vec::new(),
            fences: Vec::new(),
            fence_series: 0,
            fence_app: Vec::new(),
            progress_at: 0,
            failed_on: Vec::new(),
            newest: Token::from_u64(0),
            ready_at: 0,
            progress_ticket: 0,
            mark: Mark::None,
            was: Token::from_u64(0),
        }
    }

    /// An at-most-once step's effect started (`EffectStarted`) and is not
    /// settled: it must not run again (FR-27).
    pub(crate) fn effect_started(&self) -> bool {
        self.mark.held()
    }

    /// Worker replacements in the current attempt series, for the tests.
    #[cfg(test)]
    pub(crate) fn replacements(&self) -> u32 {
        u32::try_from(self.fences.len() - self.fence_series).unwrap_or(u32::MAX)
    }

    /// Drops its mark, settled, with the output of a run kept beside a mark
    /// of [`Mark::Ran`]: nothing reads it once the step is not marked so.
    pub(crate) fn unmark(&mut self) {
        if self.mark == Mark::Ran {
            self.output = None;
        }
        self.mark = Mark::None;
    }

    /// The replacements the poison check counts: those of the current
    /// series, less the app crashes before the step's last progress
    /// (D-088).
    pub(crate) fn counted(&self) -> u32 {
        crate::engine::rules::counted_fences(&self.fence_app, self.fence_series, self.progress_at)
    }

    /// The step made progress or returned: the app crashes so far are not
    /// counted again.
    fn progressed(&mut self) {
        self.progress_at = self.fences.len();
    }

    /// The recorded output of sub-task `name`.
    pub(crate) fn subtask(&self, name: &str) -> Option<&Arc<[u8]>> {
        self.subtasks
            .iter()
            .find(|(n, _)| &**n == name)
            .map(|(_, o)| o)
    }

    /// The number of the next attempt in the current series (1 for the
    /// first).
    pub(crate) fn attempt(&self) -> u32 {
        u32::try_from(self.failures.len() - self.series)
            .unwrap_or(u32::MAX)
            .saturating_add(1)
    }
}

/// How a run is ending (recorded by `Compensating`): the end it takes once
/// its compensations have run and its follow-ups are sent.
#[derive(Debug, Clone)]
pub(crate) struct Ending {
    pub(crate) at_ms: u64,
    pub(crate) end: RunEnd,
    pub(crate) reason: Box<str>,
}

/// How a run that left the live set ended, while it sits in the dead-letter
/// queue.
#[derive(Debug, Clone)]
pub(crate) struct End {
    pub(crate) kind: RunEnd,
    pub(crate) reason: Box<str>,
    pub(crate) at_ms: u64,
}

/// One run of one pipeline version.
#[derive(Debug, Clone)]
pub(crate) struct Run {
    pub(crate) id: RunId,
    pub(crate) spec: Arc<Spec>,
    pub(crate) version: u32,
    pub(crate) event: Arc<Event>,
    pub(crate) started_ms: u64,
    pub(crate) steps: Box<[StepRun]>,
    /// The pipeline's steps not yet done (compensation steps not counted).
    pub(crate) remaining: usize,
    /// Outbox items not yet acknowledged.
    pub(crate) outbox_pending: usize,
    /// The pipeline's steps completed so far: the next completion's
    /// `done_seq`.
    pub(crate) done_count: u16,
    /// Set once the run is ending (failed for good with something to
    /// compensate, or cancelled): no step of it runs forward any more.
    /// Boxed: most runs never end this way, and every run carries the field.
    pub(crate) ending: Option<Box<Ending>>,
    pub(crate) end: Option<End>,
}

impl Run {
    fn new(id: RunId, spec: Arc<Spec>, version: u32, event: Arc<Event>, at_ms: u64) -> Self {
        let n = spec.steps.len();
        let mut run = Self {
            id,
            version,
            event,
            started_ms: at_ms,
            steps: (0..n).map(|_| StepRun::new()).collect(),
            remaining: spec.forward,
            outbox_pending: 0,
            done_count: 0,
            ending: None,
            end: None,
            spec,
        };
        for i in 0..run.spec.forward {
            run.refresh(i);
        }
        run
    }

    /// Makes step `i` ready if it waits and every step it comes after is
    /// done. Never a compensation step, and nothing once the run is ending.
    fn refresh(&mut self, i: usize) {
        if i < self.spec.forward
            && self.ending.is_none()
            && self.steps[i].state == StepState::Waiting
            && self.spec.steps[i]
                .deps
                .iter()
                .all(|d| self.steps[usize::from(*d)].state.settled())
        {
            self.steps[i].state = StepState::Ready;
            self.steps[i].ready_at = here();
        }
    }

    fn refresh_all(&mut self) {
        for i in 0..self.steps.len() {
            self.refresh(i);
        }
    }

    /// Whether step `i` is a compensation step.
    pub(crate) fn is_compensation(&self, i: u16) -> bool {
        usize::from(i) >= self.spec.forward
    }

    /// Whether step `i` is a timer step (`delay`, `wait_cron`).
    pub(crate) fn is_timer(&self, i: usize) -> bool {
        self.spec.steps[i].wait.is_some()
    }

    /// The deadline a timer step recorded when its wait began.
    pub(crate) fn deadline(&self, i: usize) -> Option<u64> {
        self.steps[i]
            .checkpoint
            .as_ref()
            .and_then(|(_, b)| <[u8; 8]>::try_from(&b[..]).ok())
            .map(u64::from_be_bytes)
    }

    /// Whether any step of the pipeline (not a compensation, not a timer)
    /// is running.
    fn forward_running(&self) -> bool {
        (0..self.spec.forward)
            .any(|i| !self.is_timer(i) && matches!(self.steps[i].state, StepState::Running { .. }))
    }

    /// Whether any step, a compensation included, runs on a worker: a timer
    /// step waits on no worker.
    pub(crate) fn has_running(&self) -> bool {
        self.steps
            .iter()
            .enumerate()
            .any(|(i, s)| !self.is_timer(i) && matches!(s.state, StepState::Running { .. }))
    }

    /// The compensations of an ending run, in the order they run: the
    /// compensation step of each completed step that has one, the step
    /// completed last first. None for a cancel, unless the pipeline
    /// compensates on cancel.
    pub(crate) fn compensations(&self) -> impl Iterator<Item = u16> + '_ {
        let on = !self
            .ending
            .as_ref()
            .is_some_and(|e| e.end == RunEnd::Cancelled && !self.spec.compensate_on_cancel);
        let order = if on { self.done_order() } else { Vec::new() };
        order
            .into_iter()
            .rev()
            .filter_map(|f| self.spec.steps[usize::from(f)].undo)
    }

    /// The pipeline's completed steps in the order they completed. Built
    /// when asked, only for an ending run or a restatement, so a completion
    /// records a number and allocates nothing.
    pub(crate) fn done_order(&self) -> Vec<u16> {
        let mut done: Vec<(u16, u16)> = self.steps[..self.spec.forward]
            .iter()
            .enumerate()
            .filter(|(_, s)| matches!(s.state, StepState::Done { .. }))
            .map(|(i, s)| (s.done_seq, u16::try_from(i).unwrap_or(u16::MAX)))
            .collect();
        done.sort_unstable();
        done.into_iter().map(|(_, i)| i).collect()
    }

    /// The compensations that wait ahead of the one in flight (or failed
    /// for good) in the order. Each undoes a step that completed after the
    /// walk had passed its place: a late success taken as done while its
    /// cancelled run compensated. Read from the order of completion, not
    /// from a clock.
    pub(crate) fn joined_late(&self) -> Vec<u16> {
        let mut ahead = Vec::new();
        for c in self.compensations() {
            match self.steps[usize::from(c)].state {
                StepState::Done { .. } => {}
                StepState::Waiting => ahead.push(c),
                _ => return ahead,
            }
        }
        Vec::new()
    }

    /// Compensations of the run not yet done.
    pub(crate) fn compensations_left(&self) -> usize {
        self.compensations()
            .filter(|c| !matches!(self.steps[usize::from(*c)].state, StepState::Done { .. }))
            .count()
    }

    /// Whether the run, ending, has nothing left to run: every compensation
    /// done and no step running. It ends once its follow-ups are sent.
    pub(crate) fn ending_settled(&self) -> bool {
        self.ending.is_some()
            && self.compensations_left() == 0
            && !self
                .steps
                .iter()
                .any(|s| matches!(s.state, StepState::Running { .. }))
    }

    /// The end the run takes when its one pending follow-up is
    /// acknowledged, if nothing else is left to it.
    pub(crate) fn end_on_last_follow_up(&self) -> Option<(RunEnd, Box<str>)> {
        if self.outbox_pending != 1 {
            return None;
        }
        match &self.ending {
            None if self.remaining == 0 => Some((RunEnd::Completed, Box::from(""))),
            Some(e) if self.ending_settled() => Some((e.end, e.reason.clone())),
            _ => None,
        }
    }

    /// Whether any completed step has a compensation.
    pub(crate) fn has_compensations(&self) -> bool {
        self.compensations().next().is_some()
    }

    /// Moves an ending run on: no step of the pipeline is ready or waits
    /// for a retry any more, and once none runs, the next compensation is
    /// made ready (one at a time, D-049).
    ///
    /// Nothing starts while a compensation is in flight (ready, running,
    /// waiting for its retry, or failed for good). A step that succeeded
    /// late while its cancelled run compensated is done last, so its
    /// compensation comes first in the order, ahead of the one in flight:
    /// it waits for that one, and starts next.
    fn advance(&mut self) {
        if self.ending.is_none() {
            return;
        }
        self.one_in_flight();
        for i in 0..self.spec.forward {
            let timer = self.is_timer(i);
            let s = &mut self.steps[i];
            // A timer step stops waiting too: nothing follows it now.
            if matches!(s.state, StepState::Ready | StepState::Retry { .. })
                || (timer && matches!(s.state, StepState::Running { .. }))
            {
                s.state = StepState::Waiting;
            }
        }
        if self.forward_running() {
            return;
        }
        let next = self.next_compensation();
        #[cfg(test)]
        walk_check(self, next);
        if let Some(c) = next {
            let s = &mut self.steps[usize::from(c)];
            s.state = s.chosen();
            s.ready_at = here();
        }
    }

    /// The walk's one rule for what a log holds in flight: of its
    /// compensations in flight, one goes on and every other waits again.
    /// One failed for good stops the walk, and nothing goes on beside it;
    /// otherwise the first in the order of those begun (running, waiting
    /// for a retry, or ready after a failure), else the first chosen. A
    /// compensation not in the order (of a step the run does not count
    /// done) never goes on. One that waits again keeps its attempts,
    /// failures and fences, so its series goes on, and its retry when its
    /// turn comes ([`StepRun::chosen`]).
    ///
    /// A live run never has two in flight, nor a replay of what this
    /// version wrote: its snapshot restates the one in flight, started
    /// under its token or token 0, after the steps done, and so ahead of
    /// a late success's compensation, which the replay chooses first and
    /// this puts back. An older version can leave two: its snapshot does
    /// not say which compensation ran, and 0.7.2 starts two after a
    /// restart, or the refund of a payment it took as done when it
    /// replayed a letter. Applied wherever the walk moves, so a replay is
    /// never left with two either, at any record: the same records always
    /// make the same choice, and a snapshot of it replays to it again.
    fn one_in_flight(&mut self) {
        let keep = self
            .compensations()
            .filter_map(|c| self.steps[usize::from(c)].flight().map(|f| (f, c)))
            .min_by_key(|&(f, _)| f)
            .map(|(_, c)| usize::from(c));
        for (i, s) in self.steps.iter_mut().enumerate().skip(self.spec.forward) {
            if Some(i) != keep
                && matches!(
                    s.state,
                    StepState::Ready | StepState::Running { .. } | StepState::Retry { .. }
                )
            {
                s.state = StepState::Waiting;
            }
        }
    }

    /// The compensation to start now: the first in the order that waits,
    /// if none is in flight.
    fn next_compensation(&self) -> Option<u16> {
        let mut next = None;
        for c in self.compensations() {
            match self.steps[usize::from(c)].state {
                StepState::Done { .. } => {}
                StepState::Waiting => {
                    next = next.or(Some(c));
                }
                _ => return None,
            }
        }
        next
    }

    /// Whether a success of its at-most-once step `step`, come after the
    /// run was cancelled, is taken as the step done, so its compensation
    /// runs: the run is still compensating (it has not ended), and the
    /// pipeline compensates on cancel and gives the step a compensation.
    /// Otherwise the step is marked as having run, for a letter.
    pub(crate) fn late_compensates(&self, step: u16) -> bool {
        self.cancelled()
            && self.end.is_none()
            && self.spec.compensate_on_cancel
            && self
                .spec
                .steps
                .get(usize::from(step))
                .is_some_and(|s| usize::from(step) < self.spec.forward && s.undo.is_some())
    }

    /// Every step done and every follow-up acknowledged.
    #[cfg(test)]
    pub(crate) fn complete(&self) -> bool {
        self.remaining == 0 && self.outbox_pending == 0
    }

    /// Steps ready to dispatch.
    /// Drops what a finished run kept for its later steps (outputs, the
    /// event's payload and headers, follow-up bodies), keeping what the
    /// monitor's run detail shows.
    fn strip(&mut self) {
        let e = &self.event;
        self.event = Arc::new(Event {
            id: e.id,
            at_ms: e.at_ms,
            topic: e.topic.clone(),
            key: None,
            headers: Box::new([]),
            payload: empty(),
        });
        for st in self.steps.iter_mut() {
            st.output = None;
            st.checkpoint = None;
            st.subtasks = Vec::new();
            for o in &mut st.outbox {
                o.body = empty();
            }
        }
    }

    pub(crate) fn ready(&self) -> impl Iterator<Item = u16> + '_ {
        self.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| s.state == StepState::Ready)
            .map(|(i, _)| u16::try_from(i).unwrap_or(u16::MAX))
    }

    /// Approximate memory held, for the compaction estimate.
    pub(crate) fn weight(&self) -> u64 {
        let outputs: usize = self
            .steps
            .iter()
            .map(|s| {
                s.output.as_ref().map_or(0, |o| o.len())
                    + s.failures.len() * 64
                    + s.fences.len() * 16
                    + s.checkpoint.as_ref().map_or(0, |(_, c)| c.len())
                    + s.subtasks
                        .iter()
                        .map(|(n, o)| n.len() + o.len())
                        .sum::<usize>()
            })
            .sum();
        self.event.weight() + outputs as u64 + 128
    }

    pub(crate) fn step_mut(&mut self, step: u16) -> Option<&mut StepRun> {
        self.steps.get_mut(usize::from(step))
    }

    /// Takes back step `step`'s task `token` that never started (a remote
    /// task whose worker never asked to hold it): the step is ready again
    /// and no fence is counted. Nothing is recorded: the step's next
    /// `TaskStarted` replaces the token, and until it is recorded a replay
    /// finds the step running and recovery makes it ready again. Returns
    /// whether the step was still running `token`.
    #[cfg(feature = "remote")]
    pub(crate) fn withdraw(&mut self, step: u16, token: Token) -> bool {
        let Some(s) = self.step_mut(step) else {
            return false;
        };
        if s.state != (StepState::Running { token }) {
            return false;
        }
        s.state = StepState::Ready;
        self.advance();
        true
    }

    /// The entries that restate this run, for a snapshot: replaying them on
    /// an empty state rebuilds the run as it is now, and the entries
    /// recorded after the snapshot move it on as they move the run itself.
    /// `sealed` is whether the run's pipeline is sealed now, so a pipeline
    /// sealed since its runs started has them sealed by the next snapshot.
    ///
    /// What the walk of an ending run and the refund of a late success
    /// rest on, each restated as the log has it, with a test that fails
    /// when it is left out:
    ///
    /// 1. The order the steps completed in, which the compensations run in
    ///    the reverse of (`snapshot_walk_tests`, a compaction while a step
    ///    ran).
    /// 2. The steps running when the run began to end, started ahead of
    ///    `Compensating`: the walk waits for them, and their compensations
    ///    run first once they complete (`snapshot_walk_tests`, a compaction
    ///    while a step ran).
    /// 3. The compensations done, so none runs twice
    ///    (`late_refund_tests`, a refund that fails, replayed).
    /// 4. The compensation in flight, after those done: started under its
    ///    attempt's token, or under token 0 if it is chosen and not started.
    ///    One at a time, and a compensation of a step that succeeded while
    ///    it was in flight waits for it (`late_refund_tests`, a late payment
    ///    after a compaction and a death in the release).
    /// 5. A late success taken as done, as a completion with its output, so
    ///    its compensation runs once and is given it (`late_refund_tests`,
    ///    a death in the refund after a compaction).
    /// 6. The mark of an at-most-once step past its effect record, with its
    ///    attempt's token, so a result of that attempt is still known for
    ///    its own (`unsettled_order_tests`, a compaction then a payment
    ///    while compensating).
    /// 7. A step given up as ran, with its output and token 0, after the
    ///    cancel: never the attempt in flight, so never refunded by a
    ///    replay (`late_refund_tests`, a payment given up, replayed and
    ///    compacted).
    ///
    /// Beside them the tests of random lives and kills check every log they
    /// leave by a compaction after each record (`compaction_check`).
    pub(crate) fn restate(&self, sealed: bool) -> Vec<Entry<'_>> {
        let mut out = vec![
            self.event.entry_without_key(sealed),
            Entry::RunStarted {
                run: self.id,
                at_ms: self.started_ms,
                pipeline: &self.spec.name,
                version: self.version,
                event: self.event.id,
            },
        ];
        // A run is restated as one unit, so its size is kept down: only the
        // last failure of each step keeps its reason (the count is what the
        // state needs), and an acknowledged follow-up keeps no body. Each
        // failure keeps the attempt it was recorded for, so a worker's copy
        // of its failure report is still told it was recorded.
        fn failed<'a>(
            out: &mut Vec<Entry<'a>>,
            run: RunId,
            i: usize,
            all: &'a [Failure],
            f: &'a [Failure],
        ) {
            let last = all.len().checked_sub(1);
            let base = all.len() - f.len();
            for (k, x) in f.iter().enumerate() {
                let keep = Some(base + k) == last;
                out.push(Entry::StepFailed {
                    run,
                    step: u16::try_from(i).unwrap_or(u16::MAX),
                    token: x.token,
                    at_ms: x.at_ms,
                    reason: if keep { &x.reason } else { "" },
                    retry_at_ms: x.retry_at_ms,
                });
            }
        }
        // Fences carry no token, a step being restated running only after
        // them, but for an app crash's (D-088), restated with a token of
        // epoch 0.
        fn fenced<'a>(out: &mut Vec<Entry<'a>>, run: RunId, i: usize, f: &[Verdict], app: &[bool]) {
            for (k, v) in f.iter().enumerate() {
                let app = app.get(k).copied().unwrap_or(false);
                out.push(Entry::TaskFenced {
                    run,
                    step: u16::try_from(i).unwrap_or(u16::MAX),
                    token: Token::from_u64(if app {
                        crate::engine::rules::RESTATED_APP_CRASH
                    } else {
                        0
                    }),
                    verdict: *v,
                });
            }
        }
        // Failures and fences of earlier attempt series, then the replay
        // that ended them, so the counts of the current series are kept.
        let replayed = self
            .steps
            .iter()
            .any(|s| s.series > 0 || s.fence_series > 0);
        if replayed {
            for (i, s) in self.steps.iter().enumerate() {
                let old = &s.failures[..s.series];
                failed(&mut out, self.id, i, old, old);
                fenced(
                    &mut out,
                    self.id,
                    i,
                    &s.fences[..s.fence_series],
                    &s.fence_app[..s.fence_series.min(s.fence_app.len())],
                );
            }
            out.push(Entry::RunFinished {
                run: self.id,
                at_ms: self.started_ms,
                end: RunEnd::DeadLettered,
                reason: "",
            });
            out.push(Entry::DeadLetterReplayed {
                run: self.id,
                new_run: self.id,
            });
        }
        let step_of = |i: usize| u16::try_from(i).unwrap_or(u16::MAX);
        for (i, s) in self.steps.iter().enumerate() {
            // The fences before the step's last progress, then its
            // failures, checkpoint and sub-tasks, which are progress again
            // when replayed, then the fences after it (D-088).
            let from = if replayed { s.fence_series } else { 0 };
            let at = s.progress_at.clamp(from, s.fences.len());
            let app = |r: std::ops::Range<usize>| s.fence_app.get(r).unwrap_or(&[]);
            fenced(&mut out, self.id, i, &s.fences[from..at], app(from..at));
            let from = if replayed { s.series } else { 0 };
            failed(&mut out, self.id, i, &s.failures, &s.failures[from..]);
            let step = step_of(i);
            // After the failures, which clear it. With the attempt's token,
            // so a result of an attempt still in flight is known for its
            // own after a replay; a payment made after a cancel is marked
            // too, and said to have run after the cancel, below.
            let marked = match s.mark {
                Mark::Started(t) => Some(t),
                Mark::Ran => Some(Token::from_u64(0)),
                Mark::None | Mark::Failed(_) => None,
            };
            if let Some(token) = marked {
                out.push(Entry::EffectStarted {
                    run: self.id,
                    step,
                    token,
                });
            }
            if let Some((seq, state)) = &s.checkpoint {
                out.push(Entry::Checkpoint {
                    run: self.id,
                    step,
                    token: Token::from_u64(0),
                    seq: *seq,
                    state,
                    sealed,
                });
            }
            for (name, output) in &s.subtasks {
                out.push(Entry::SubtaskDone {
                    run: self.id,
                    step,
                    token: Token::from_u64(0),
                    name,
                    output,
                    sealed,
                });
            }
            let from = if replayed { s.fence_series } else { 0 };
            let at = s.progress_at.clamp(from, s.fences.len());
            fenced(
                &mut out,
                self.id,
                i,
                &s.fences[at..],
                s.fence_app.get(at..).unwrap_or(&[]),
            );
            if s.state == StepState::Skipped {
                out.push(Entry::StepSkipped { run: self.id, step });
            }
        }
        // Completions in the order they happened, which compensation
        // follows.
        for step in self.done_order() {
            let s = &self.steps[usize::from(step)];
            out.push(Entry::StepCompleted {
                run: self.id,
                step,
                // The attempt that completed it, so a resend of its result
                // is still told it was recorded (D-072).
                token: s.done_by(),
                at_ms: s.done_at_ms,
                output: s.output.as_deref().unwrap_or(&[]),
                outbox: s
                    .outbox
                    .iter()
                    .map(|o| Outbox {
                        kind: o.kind,
                        target: &o.target,
                        key: o.key.as_deref(),
                        body: if o.done { &[] } else { &o.body },
                    })
                    .collect(),
                sealed,
            });
            for (k, o) in s.outbox.iter().enumerate() {
                if o.done {
                    out.push(Entry::OutboxDone {
                        run: self.id,
                        step,
                        index: u16::try_from(k).unwrap_or(u16::MAX),
                    });
                }
            }
        }
        // The steps of the pipeline running now, after the steps they
        // follow and ahead of the end begun, as the log has them: the walk
        // waits for them.
        out.extend(self.running(0..self.spec.forward));
        if let Some(e) = &self.ending {
            out.push(Entry::Compensating {
                run: self.id,
                at_ms: e.at_ms,
                end: e.end,
                reason: &e.reason,
            });
            if self.end.is_none() {
                out.extend(self.ran_entries(e.at_ms, sealed));
            }
            // Every compensation done, in any order: the replay chooses the
            // next in the walk once they are all applied. One of a step this
            // version does not count done was recorded by an older version.
            for (c, s) in self.steps.iter().enumerate().skip(self.spec.forward) {
                if matches!(s.state, StepState::Done { .. }) {
                    out.push(Entry::CompensationDone {
                        run: self.id,
                        step: u16::try_from(c).unwrap_or(u16::MAX),
                        token: s.done_by(),
                        at_ms: s.done_at_ms,
                    });
                }
            }
            // The compensation in flight, after those done: started under
            // its attempt's token, or under token 0 when it is chosen and
            // no attempt has started it yet. A step that succeeded while it
            // was in flight is restated with the completions above, so the
            // replay chooses that step's compensation first; this start
            // puts it back behind the one in flight.
            for (c, s) in self.steps.iter().enumerate().skip(self.spec.forward) {
                match s.state {
                    StepState::Running { token } => out.push(self.started(c, token)),
                    StepState::Ready => out.push(self.started(c, Token::from_u64(0))),
                    _ => {}
                }
            }
        }
        if let Some(end) = &self.end {
            out.push(Entry::RunFinished {
                run: self.id,
                at_ms: end.at_ms,
                end: end.kind,
                reason: &end.reason,
            });
            out.extend(self.ran_entries(end.at_ms, sealed));
        }
        out
    }

    /// A start for each of steps `steps` that runs now.
    fn running(&self, steps: std::ops::Range<usize>) -> impl Iterator<Item = Entry<'_>> + '_ {
        steps.filter_map(move |i| match self.steps[i].state {
            StepState::Running { token } => Some(self.started(i, token)),
            _ => None,
        })
    }

    /// A start of step `i` under `token`. The worker and the time are not
    /// kept: a replay reads neither. Recovery makes the step ready again,
    /// and an open counts no crash for a token of epoch 0 (D-088).
    fn started(&self, i: usize, token: Token) -> Entry<'_> {
        Entry::TaskStarted {
            run: self.id,
            step: u16::try_from(i).unwrap_or(u16::MAX),
            attempt: self.steps[i].attempt(),
            token,
            worker: 0,
            at_ms: 0,
        }
    }

    /// Each step that succeeded after its run was cancelled, with its
    /// output, restated where a replay takes it as such: after the cancel
    /// while the run has not ended, else after the end, where the log has
    /// it too.
    fn ran_entries(&self, at_ms: u64, sealed: bool) -> impl Iterator<Item = Entry<'_>> + '_ {
        self.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| s.mark == Mark::Ran)
            .map(move |(i, s)| Entry::StepCompleted {
                run: self.id,
                step: u16::try_from(i).unwrap_or(u16::MAX),
                token: Token::from_u64(0),
                at_ms,
                output: s.output.as_deref().unwrap_or(&[]),
                outbox: Vec::new(),
                sealed,
            })
    }

    /// Whether it was cancelled with something left to do: it compensates
    /// or sends its follow-ups, or was dead-lettered while it did, or ended
    /// so. A run cancelled with nothing left has no such stage.
    pub(crate) fn cancelled(&self) -> bool {
        self.ending
            .as_ref()
            .is_some_and(|e| e.end == RunEnd::Cancelled)
    }

    /// Whether a late result of one of its at-most-once steps is recorded
    /// as such, beside its end: it was cancelled, or it ended by intent.
    pub(crate) fn takes_late(&self) -> bool {
        self.cancelled()
            || self
                .end
                .as_ref()
                .is_some_and(|e| matches!(e.kind, RunEnd::Compensated | RunEnd::Cancelled))
    }

    /// Its steps whose effects are unsettled, with how each stands.
    pub(crate) fn marks(&self) -> impl Iterator<Item = (u16, Late)> + '_ {
        self.steps[..self.spec.forward]
            .iter()
            .enumerate()
            .filter_map(|(i, s)| Some((u16::try_from(i).unwrap_or(u16::MAX), s.mark.late()?)))
    }

    /// The steps of this run, cancelled or ended by intent, whose effects
    /// are left unsettled, with how each stands.
    pub(crate) fn unsettled(&self) -> impl Iterator<Item = (u16, Late)> + '_ {
        let on = self.takes_late();
        self.marks().filter(move |_| on)
    }
}

impl Event {
    /// The event's entry without its dedupe key: a restated run must not
    /// re-register a key (keys are restated on their own, with their runs).
    fn entry_without_key(&self, sealed: bool) -> Entry<'_> {
        let mut e = self.entry(sealed);
        if let Entry::EventAccepted { key, .. } = &mut e {
            *key = None;
        }
        e
    }
}

/// How many finished runs a shard keeps for the monitor's run detail, and
/// for how long.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Keep {
    pub(crate) runs: usize,
    pub(crate) retention_ms: u64,
}

/// The runs whose ids fall in one shard.
#[derive(Debug, Default)]
pub(crate) struct Shard {
    pub(crate) live: HashMap<RunId, Run>,
    pub(crate) dead: HashMap<RunId, Run>,
    /// Completed runs, oldest first, kept for the monitor's run detail up to
    /// `keep`. Restated by a snapshot, so they survive a restart.
    pub(crate) history: VecDeque<Run>,
    /// The ids in `history`.
    kept: HashSet<RunId>,
    /// Runs that ended by intent (cancelled, or compensated) with an
    /// at-most-once step's effect unsettled (its [`Mark`] held): kept
    /// whole, beside the dead letters, until each such step settles
    /// cleanly or a letter naming it is discarded. Where a run is kept is
    /// read from its end and its steps' marks; the marks say what is
    /// known. Their end stands: nothing waits for them.
    pub(crate) unsettled: HashMap<RunId, Run>,
    pub(crate) keep: Keep,
    /// What tells an app crash's fence from another (D-088).
    pub(crate) fences: FenceCtx,
}

/// The newest epoch seen and whether only app crashes were recorded since
/// it began, for [`crate::engine::rules::app_crash`]. The open sets it
/// while it records the counts from the slot file; replay sets it from the
/// entries; at any other time a fence is no app crash.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FenceCtx {
    pub(crate) epoch: u32,
    pub(crate) fresh: bool,
}

/// What applying one entry did to the counts the engine keeps.
#[derive(Debug, Default, Clone)]
pub(crate) struct Delta {
    /// Change in live runs.
    pub(crate) live: i64,
    /// Change in dead-lettered runs.
    pub(crate) dead: i64,
    /// The event of the run whose live count changed, for its tenant's
    /// count (an entry concerns one run).
    pub(crate) event: Option<Arc<Event>>,
}

/// Deltas compare by their counts: which event they carry follows from the
/// entry.
impl PartialEq for Delta {
    fn eq(&self, other: &Self) -> bool {
        (self.live, self.dead) == (other.live, other.dead)
    }
}

impl Shard {
    pub(crate) fn new(keep: Keep) -> Self {
        Self {
            keep,
            ..Self::default()
        }
    }

    /// Whether a fence is an app crash, in this shard's [`FenceCtx`].
    pub(crate) fn app_crash(&self, verdict: Verdict, token: Token) -> bool {
        crate::engine::rules::app_crash(verdict, token.get(), self.fences.epoch, self.fences.fresh)
    }

    /// Finds a run, live, dead-lettered or kept in the history.
    pub(crate) fn find(&self, id: &RunId) -> Option<&Run> {
        self.run(id).or_else(|| self.unsettled.get(id)).or_else(|| {
            if self.kept.contains(id) {
                self.history.iter().rev().find(|r| r.id == *id)
            } else {
                None
            }
        })
    }

    /// Drops history past its count, and runs that finished more than the
    /// retention before `now_ms`.
    pub(crate) fn trim_history(&mut self, now_ms: u64) {
        while self.history.len() > self.keep.runs
            || self.history.front().is_some_and(|r| {
                r.end
                    .as_ref()
                    .is_some_and(|e| now_ms.saturating_sub(e.at_ms) > self.keep.retention_ms)
            })
        {
            if let Some(r) = self.history.pop_front() {
                self.kept.remove(&r.id);
            }
        }
    }

    /// Finds a run, live or dead.
    pub(crate) fn run(&self, id: &RunId) -> Option<&Run> {
        self.live.get(id).or_else(|| self.dead.get(id))
    }

    pub(crate) fn run_mut(&mut self, id: &RunId) -> Option<&mut Run> {
        match self.live.get_mut(id) {
            Some(r) => Some(r),
            None => self.dead.get_mut(id),
        }
    }

    /// Starts a run (or, for a snapshot's restatement, replaces it).
    pub(crate) fn start(
        &mut self,
        id: RunId,
        spec: Arc<Spec>,
        version: u32,
        event: Arc<Event>,
        at_ms: u64,
    ) -> Delta {
        let mut d = Delta::default();
        if self.dead.remove(&id).is_some() {
            d.dead -= 1;
        }
        // Restated again by a snapshot that never completed: its end, if
        // restated, puts it back.
        self.unsettled.remove(&id);
        let carried = Arc::clone(&event);
        let run = Run::new(id, spec, version, event, at_ms);
        if self.live.insert(id, run).is_none() {
            d.live += 1;
            d.event = Some(carried);
        }
        d
    }

    /// Applies an entry about a run in this shard. `RunStarted` goes through
    /// [`start`](Self::start) instead.
    pub(crate) fn apply(&mut self, e: &Entry<'_>) -> Delta {
        let d = self.apply_entry(e);
        // What the step's next attempt resumes from or reads (D-089).
        if let Entry::Checkpoint { run, step, .. } | Entry::SubtaskDone { run, step, .. } = e
            && let Some(s) = self.live.get_mut(run).and_then(|r| r.step_mut(*step))
        {
            s.progress_ticket = here();
        }
        d
    }

    fn apply_entry(&mut self, e: &Entry<'_>) -> Delta {
        let mut d = Delta::default();
        if self.apply_late(e) {
            return d;
        }
        if let Some((run, step, token)) = attempt_of(e)
            && let Some(s) = self.run_mut(&run).and_then(|r| r.step_mut(step))
        {
            // An entry an attempt makes while it runs. After a snapshot
            // written before 0.7.3, which restates no start, it shows the
            // attempt was running.
            if token > s.newest
                && s.state == StepState::Ready
                && matches!(
                    e,
                    Entry::Checkpoint { .. }
                        | Entry::SubtaskDone { .. }
                        | Entry::EffectStarted { .. }
                )
            {
                s.state = StepState::Running { token };
            }
            // Whether or not the entry changes the step's state.
            s.newest = s.newest.max(token);
        }
        match e {
            Entry::TaskStarted {
                run, step, token, ..
            } => {
                if let Some(r) = self.run_mut(run)
                    && let Some(s) = r.steps.get(usize::from(*step))
                {
                    // A compensation the log says started is in flight,
                    // though the replay made another ready. A snapshot
                    // restates a step that succeeded while the walk ran
                    // ahead of the cancel, so its replay chooses that
                    // step's compensation first; one written before 0.7.3
                    // does not say which compensation ran at all, and
                    // 0.7.2 can start two. The walk's one rule keeps one of
                    // them (`one_in_flight`, through `advance`).
                    let behind = s.state == StepState::Waiting
                        && r.is_compensation(*step)
                        && r.end.is_none();
                    if behind
                        || matches!(
                            s.state,
                            StepState::Ready | StepState::Running { .. } | StepState::Retry { .. }
                        )
                    {
                        r.steps[usize::from(*step)].state = StepState::Running { token: *token };
                    }
                    if behind {
                        r.advance();
                    }
                }
            }
            Entry::StepCompleted {
                run,
                step,
                token,
                at_ms,
                output,
                outbox,
                ..
            } => {
                if let Some(r) = self.run_mut(run)
                    && !r.is_compensation(*step)
                    && let Some(s) = r.step_mut(*step)
                    && !s.state.settled()
                {
                    s.state = StepState::Done { by: *token };
                    s.output = Some((*output).into());
                    s.done_at_ms = *at_ms;
                    s.mark = Mark::None;
                    s.checkpoint = None;
                    s.subtasks = Vec::new();
                    s.outbox = outbox
                        .iter()
                        .map(|o| OutItem {
                            kind: o.kind,
                            target: o.target.into(),
                            key: o.key.map(Into::into),
                            body: o.body.into(),
                            done: false,
                        })
                        .collect();
                    r.outbox_pending += outbox.len();
                    r.remaining -= 1;
                    r.steps[usize::from(*step)].done_seq = r.done_count;
                    r.done_count = r.done_count.saturating_add(1);
                    let deps: Vec<u16> = r.spec.steps[usize::from(*step)].dependents.to_vec();
                    for i in deps {
                        r.refresh(usize::from(i));
                    }
                    r.advance();
                }
            }
            Entry::StepSkipped { run, step } => {
                if let Some(r) = self.run_mut(run)
                    && !r.is_compensation(*step)
                    && let Some(s) = r.step_mut(*step)
                    && !s.state.settled()
                {
                    s.state = StepState::Skipped;
                    s.output = None;
                    s.checkpoint = None;
                    s.subtasks = Vec::new();
                    r.remaining -= 1;
                    let deps: Vec<u16> = r.spec.steps[usize::from(*step)].dependents.to_vec();
                    for i in deps {
                        r.refresh(usize::from(i));
                    }
                    r.advance();
                }
            }
            Entry::StepFailed {
                run,
                step,
                token,
                at_ms,
                reason,
                retry_at_ms,
            } => {
                if let Some(r) = self.run_mut(run)
                    && let Some(s) = r.step_mut(*step)
                    && !s.state.settled()
                {
                    if s.failures.len() >= FAILURES_KEPT {
                        s.failures.remove(0);
                        s.series = s.series.saturating_sub(1);
                    }
                    s.failures.push(Failure {
                        token: *token,
                        at_ms: *at_ms,
                        reason: (*reason).into(),
                        retry_at_ms: *retry_at_ms,
                    });
                    // A failure is a result: the next attempt marks again.
                    s.mark = Mark::Failed(*token);
                    // And a return (D-088).
                    s.progressed();
                    s.state = match retry_at_ms {
                        Some(at_ms) => StepState::Retry { at_ms: *at_ms },
                        None => StepState::Failed,
                    };
                    // A retry rests on its failure. No path is known that
                    // dispatches one before the failure is durable, since
                    // the retry's timer is armed only then; the stamp is
                    // kept so none can.
                    s.ready_at = here();
                    r.advance();
                }
            }
            // Written only by the attempt that holds the step, checked under
            // the shard lock, so it is not checked against the step's token
            // here: a compaction by a version before 0.7.3, which restated
            // no `TaskStarted`, may have restated the step as not running
            // since. Right after the same attempt's failure, it says that
            // attempt's outcome is unknown: it is over, with no result.
            Entry::EffectStarted {
                run, step, token, ..
            } => {
                if let Some(s) = self.run_mut(run).and_then(|r| r.step_mut(*step))
                    && !s.state.settled()
                {
                    s.mark = Mark::Started(if s.mark == Mark::Failed(*token) {
                        Token::from_u64(0)
                    } else {
                        *token
                    });
                }
            }
            Entry::Checkpoint {
                run,
                step,
                seq,
                state,
                ..
            } => {
                if let Some(s) = self.run_mut(run).and_then(|r| r.step_mut(*step))
                    && !s.state.settled()
                    && s.checkpoint.as_ref().is_none_or(|(last, _)| *seq > *last)
                {
                    // New data is progress (D-088).
                    if s.checkpoint
                        .as_ref()
                        .is_none_or(|(_, old)| **old != **state)
                    {
                        s.progressed();
                    }
                    s.checkpoint = Some((*seq, (*state).into()));
                }
            }
            Entry::SubtaskDone {
                run,
                step,
                name,
                output,
                ..
            } => {
                if let Some(s) = self.run_mut(run).and_then(|r| r.step_mut(*step))
                    && !s.state.settled()
                    && s.subtask(name).is_none()
                {
                    s.subtasks.push(((*name).into(), (*output).into()));
                    s.progressed();
                }
            }
            Entry::TaskFenced {
                run,
                step,
                token,
                verdict,
            } => {
                let app = self.app_crash(*verdict, *token);
                if let Some(r) = self.run_mut(run)
                    && let Some(s) = r.step_mut(*step)
                    && !s.state.settled()
                {
                    if s.fences.len() >= FAILURES_KEPT {
                        s.fences.remove(0);
                        if !s.fence_app.is_empty() {
                            s.fence_app.remove(0);
                        }
                        s.fence_series = s.fence_series.saturating_sub(1);
                        s.progress_at = s.progress_at.saturating_sub(1);
                    }
                    s.fences.push(*verdict);
                    // Kept beside the fences, an older ledger's included.
                    s.fence_app.resize(s.fences.len() - 1, false);
                    s.fence_app.push(app);
                    if s.state == (StepState::Running { token: *token }) {
                        s.state = StepState::Ready;
                    }
                    // Taken away: no result of the attempt will come.
                    if s.mark == Mark::Started(*token) {
                        s.mark = Mark::Started(Token::from_u64(0));
                        s.was = *token;
                    }
                    r.advance();
                }
            }
            Entry::OutboxDone { run, step, index } => {
                if let Some(r) = self.run_mut(run)
                    && let Some(o) = r
                        .steps
                        .get_mut(usize::from(*step))
                        .and_then(|s| s.outbox.get_mut(usize::from(*index)))
                    && !o.done
                {
                    o.done = true;
                    r.outbox_pending -= 1;
                }
            }
            Entry::RunFinished {
                run,
                at_ms,
                end,
                reason,
            } => {
                if let Some(mut r) = self.live.remove(run) {
                    d.live -= 1;
                    d.event = Some(Arc::clone(&r.event));
                    r.end = Some(End {
                        kind: *end,
                        reason: (*reason).into(),
                        at_ms: *at_ms,
                    });
                    // Ended by intent with an at-most-once effect unsettled:
                    // its attempt may still be running, or may have made
                    // the effect. The run stays whole until that settles.
                    // A run that failed keeps its marks for its letter and
                    // its replay.
                    let by_intent = matches!(end, RunEnd::Compensated | RunEnd::Cancelled);
                    if by_intent && r.marks().next().is_some() {
                        self.unsettled.insert(*run, r);
                    } else if matches!(
                        end,
                        RunEnd::Completed | RunEnd::Compensated | RunEnd::Cancelled
                    ) {
                        self.keep_in_history(r);
                    } else {
                        self.dead.insert(*run, r);
                        d.dead += 1;
                    }
                }
            }
            Entry::DeadLetterReplayed { run, .. } => {
                if let Some(mut r) = self.dead.remove(run) {
                    d.dead -= 1;
                    r.end = None;
                    for s in r.steps.iter_mut() {
                        s.series = s.failures.len();
                        s.fence_series = s.fences.len();
                        s.failed_on.clear();
                        // The mark stays: the failure that settles an
                        // at-most-once step clears it, so a step still
                        // marked is one the letter did not name.
                        if matches!(s.state, StepState::Failed | StepState::Retry { .. }) {
                            s.state = StepState::Waiting;
                        }
                    }
                    r.refresh_all();
                    r.advance();
                    // Every step that goes rests on the replay, a step left
                    // ready in the dead run too: only a live run's steps
                    // are dispatched.
                    for s in r.steps.iter_mut().filter(|s| goes(s.state)) {
                        s.ready_at = here();
                    }
                    d.event = Some(Arc::clone(&r.event));
                    self.live.insert(*run, r);
                    d.live += 1;
                }
            }
            Entry::Compensating {
                run,
                at_ms,
                end,
                reason,
            } => {
                if let Some(r) = self.live.get_mut(run)
                    && r.ending.is_none()
                {
                    r.ending = Some(Box::new(Ending {
                        at_ms: *at_ms,
                        end: *end,
                        reason: (*reason).into(),
                    }));
                    // A cancel fences the steps in flight (FR-12): their
                    // results are refused. A failure lets them finish, so
                    // what they did is compensated too. An at-most-once
                    // step past its effect record keeps its mark, with
                    // the attempt's token, so its result is recorded
                    // beside the cancel.
                    if *end == RunEnd::Cancelled {
                        for s in r.steps[..r.spec.forward].iter_mut() {
                            if let StepState::Running { .. } = s.state {
                                s.state = StepState::Waiting;
                            }
                        }
                    }
                    r.advance();
                }
            }
            Entry::CompensationDone {
                run,
                step,
                token,
                at_ms,
            } => {
                if let Some(r) = self.run_mut(run)
                    && r.is_compensation(*step)
                    && let Some(s) = r.step_mut(*step)
                    && !s.state.settled()
                {
                    s.state = StepState::Done { by: *token };
                    s.done_at_ms = *at_ms;
                    s.checkpoint = None;
                    s.subtasks = Vec::new();
                    // The step it undoes is undone, whoever ran it: a step
                    // this version gave up as ran, an older version that
                    // replayed the letter took as done and compensated.
                    if let Some(f) = r.spec.steps[usize::from(*step)].undoes
                        && let Some(f) = r.step_mut(f)
                        && f.mark == Mark::Ran
                    {
                        f.unmark();
                    }
                    r.advance();
                }
            }
            Entry::DeadLetterDiscarded { run, .. } if self.dead.remove(run).is_some() => {
                d.dead -= 1;
            }
            _ => {}
        }
        d
    }

    /// After recovery: every step that was running has no worker any more,
    /// so it is ready again (with a fresh token when dispatched, which fences
    /// the old attempt). An at-most-once attempt that was in flight, in any
    /// run, gives no result now: its effect may have happened. A run ended
    /// by intent whose steps all settled during the replay goes to the
    /// history.
    pub(crate) fn after_recovery(&mut self) {
        for r in self.live.values_mut().chain(self.dead.values_mut()) {
            for s in r.steps.iter_mut() {
                if matches!(s.state, StepState::Running { .. }) {
                    s.state = StepState::Ready;
                }
            }
            r.advance();
        }
        let zero = Token::from_u64(0);
        for r in self
            .live
            .values_mut()
            .chain(self.dead.values_mut())
            .chain(self.unsettled.values_mut())
        {
            for s in r.steps.iter_mut() {
                if let Mark::Started(t) = s.mark
                    && t != zero
                {
                    s.mark = Mark::Started(zero);
                    s.was = t;
                }
            }
        }
        let ids: Vec<RunId> = self.unsettled.keys().copied().collect();
        for id in ids {
            self.settle_late(id);
        }
    }

    /// Keeps a finished run, stripped, in the history.
    fn keep_in_history(&mut self, mut r: Run) {
        if self.keep.runs == 0 {
            return;
        }
        let at_ms = r.end.as_ref().map_or(0, |e| e.at_ms);
        r.strip();
        // Restated by a snapshot that never completed, and so replayed
        // twice: keep it once.
        if !self.kept.insert(r.id) {
            let id = r.id;
            self.history.retain(|h| h.id != id);
        }
        self.history.push_back(r);
        self.trim_history(at_ms);
    }

    /// Moves run `id`, ended by intent, to the history once none of its
    /// steps' effects is unsettled any more. Returns whether it did. Called
    /// once a whole unit is applied, never between two of its entries: a
    /// clean failure may be followed by an `EffectStarted` that says its
    /// outcome is unknown.
    pub(crate) fn settle_late(&mut self, id: RunId) -> bool {
        let clean = self
            .unsettled
            .get(&id)
            .is_some_and(|r| r.marks().next().is_none());
        if clean && let Some(r) = self.unsettled.remove(&id) {
            self.keep_in_history(r);
        }
        clean
    }

    /// The run `run`, if a late result of its at-most-once steps is
    /// recorded as such: ended by intent with an effect unsettled, or
    /// cancelled and not ended.
    pub(crate) fn late_run(&self, run: &RunId) -> Option<&Run> {
        match self.unsettled.get(run) {
            Some(r) => Some(r),
            None => self.run(run).filter(|r| r.cancelled()),
        }
    }

    /// Step `step` of [`late_run`](Self::late_run) `run`, if it is one of
    /// its at-most-once steps with a mark: an entry about it is a late
    /// result, or a fence of the attempt in flight.
    pub(crate) fn late_step(&self, run: &RunId, step: u16) -> Option<&StepRun> {
        let r = self.late_run(run)?;
        if usize::from(step) >= r.spec.forward {
            return None;
        }
        r.steps
            .get(usize::from(step))
            .filter(|s| s.mark != Mark::None)
    }

    fn late_step_mut(&mut self, run: &RunId, step: u16) -> Option<&mut StepRun> {
        self.late_step(run, step)?;
        if self.unsettled.contains_key(run) {
            self.unsettled.get_mut(run)?.step_mut(step)
        } else {
            self.run_mut(run)?.step_mut(step)
        }
    }

    /// The fences a discard of the letter of run `run`, ended by intent,
    /// records beside it: one for each step it settles whose mark this life
    /// set to token 0 from a known attempt. A replay finds those marks with
    /// their tokens still, as the open or the fence that cleared them is not
    /// recorded, or comes later: with the fences, the discard settles the
    /// same steps there.
    pub(crate) fn discard_fences(&self, run: &RunId) -> Vec<(u16, Token)> {
        let Some(r) = self.unsettled.get(run) else {
            return Vec::new();
        };
        r.steps
            .iter()
            .enumerate()
            .filter(|(_, s)| s.mark == Mark::Started(Token::from_u64(0)) && s.was.get() != 0)
            .map(|(i, s)| (u16::try_from(i).unwrap_or(u16::MAX), s.was))
            .collect()
    }

    /// The at-most-once attempts of run `run`, cancelled or ended by
    /// intent, that are in flight and that `gone` names, as step and token.
    /// Their worker is told to stop, or their result is refused: each is
    /// recorded as fenced, so its effect may have happened, in this life
    /// and in a replay alike.
    #[cfg(feature = "remote")]
    pub(crate) fn attempts_to_forget(
        &self,
        run: &RunId,
        gone: impl Fn(Token) -> bool,
    ) -> Vec<(u16, Token)> {
        let Some(r) = self.late_run(run) else {
            return Vec::new();
        };
        r.steps[..r.spec.forward]
            .iter()
            .enumerate()
            .filter_map(|(i, s)| match s.mark {
                Mark::Started(t) if t.get() != 0 && gone(t) => {
                    Some((u16::try_from(i).unwrap_or(u16::MAX), t))
                }
                _ => None,
            })
            .collect()
    }

    /// An entry about an at-most-once step of a run cancelled or ended by
    /// intent (a late result, or a fence of the attempt in flight), or the
    /// discard of the letter of a run ended by intent. Returns whether it
    /// was: it changes nothing else then.
    fn apply_late(&mut self, e: &Entry<'_>) -> bool {
        let (run, step) = match e {
            Entry::StepCompleted { run, step, .. }
            | Entry::StepFailed { run, step, .. }
            | Entry::EffectStarted { run, step, .. }
            | Entry::TaskFenced { run, step, .. } => (*run, *step),
            Entry::DeadLetterDiscarded { run, .. } => {
                let Some(r) = self.unsettled.get_mut(run) else {
                    return false;
                };
                // What the letter says is settled. A step still in flight
                // keeps its mark, and gets a letter of its own.
                for s in r.steps.iter_mut() {
                    if s.mark.late().is_some_and(Late::lettered) {
                        s.unmark();
                    }
                }
                self.settle_late(*run);
                return true;
            }
            _ => return false,
        };
        // A success of the attempt in flight, in a run still compensating
        // that compensates the step: the step is done, as any success is,
        // and its compensation joins the walk.
        if let Entry::StepCompleted { token, .. } = e
            && self
                .late_step(&run, step)
                .is_some_and(|s| s.mark.in_flight(*token))
            && self
                .late_run(&run)
                .is_some_and(|r| r.late_compensates(step))
        {
            return false;
        }
        let Some(s) = self.late_step_mut(&run, step) else {
            return false;
        };
        match e {
            // The attempt in flight; or, restated, a step that ran after the
            // cancel, marked with no token. Its output is kept.
            Entry::StepCompleted {
                token,
                at_ms,
                output,
                ..
            } if s.mark == Mark::Started(*token) => {
                s.mark = Mark::Ran;
                s.output = Some((*output).into());
                s.done_at_ms = *at_ms;
            }
            Entry::StepFailed { token, .. } if s.mark == Mark::Started(*token) => {
                s.mark = Mark::Failed(*token);
            }
            // Written after a failure whose outcome is unknown.
            Entry::EffectStarted { token, .. } if s.mark == Mark::Failed(*token) => {
                s.mark = Mark::Started(Token::from_u64(0));
            }
            Entry::TaskFenced { token, .. } if s.mark == Mark::Started(*token) => {
                s.mark = Mark::Started(Token::from_u64(0));
                s.was = *token;
            }
            _ => {}
        }
        true
    }
}

/// Faults the tests' check of the walk found, by run: a compensation
/// chosen other than as before 0.7.3 where no step done after the run
/// began to end explains it, or more than one compensation of a run in
/// flight.
#[cfg(test)]
static WALK_FAULTS: crate::locks::Mutex<Vec<(RunId, String)>> =
    crate::locks::Mutex::new(Vec::new());

/// The faults of the walk check (see [`WALK_FAULTS`]) in runs `runs`. The
/// loom build leaves out the tests that read them.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn walk_faults_of(runs: &[RunId]) -> Vec<(RunId, String)> {
    WALK_FAULTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .filter(|(r, _)| runs.contains(r))
        .cloned()
        .collect()
}

#[cfg(test)]
thread_local! {
    /// Whether this thread applies replayed entries now.
    static REPLAYING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// While held, the walk check passes over this thread's entries: they are
/// replayed. A snapshot restates a compensation's failure ahead of the
/// compensations done before it, so for a moment the replay sees an order
/// no live run has. The state the replay ends in is checked.
#[cfg(test)]
pub(crate) struct Replaying(bool);

#[cfg(test)]
impl Replaying {
    pub(crate) fn enter() -> Self {
        Self(REPLAYING.with(|r| r.replace(true)))
    }
}

#[cfg(test)]
impl Drop for Replaying {
    fn drop(&mut self) {
        REPLAYING.with(|r| r.set(self.0));
    }
}

/// The tests' check of the walk, as `advance` chooses `next`, in a run
/// still ending (a dead run starts nothing until it is replayed), outside
/// a replay.
#[cfg(test)]
fn walk_check(r: &Run, next: Option<u16>) {
    if r.end.is_some() || REPLAYING.with(std::cell::Cell::get) {
        return;
    }
    // As chosen before 0.7.3: the first compensation not done, if it waits.
    let before = r
        .compensations()
        .find_map(|c| match r.steps[usize::from(c)].state {
            StepState::Done { .. } => None,
            StepState::Waiting => Some(Some(c)),
            _ => Some(None),
        })
        .flatten();
    let in_flight = r
        .compensations()
        .filter(|c| {
            matches!(
                r.steps[usize::from(*c)].state,
                StepState::Ready | StepState::Running { .. } | StepState::Retry { .. }
            )
        })
        .count();
    // Only a late success taken as done puts a compensation that waits
    // ahead of one in flight.
    let late = before.is_some_and(|c| r.joined_late().contains(&c));
    if (before != next && !late) || in_flight > 1 {
        let why = format!(
            "the walk of {:?} ({}): chose {next:?}, before 0.7.3 {before:?}, {in_flight} in \
             flight",
            r.id, r.spec.name
        );
        eprintln!("{why}");
        WALK_FAULTS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((r.id, why));
    }
}

/// The attempt an entry is about, if it names one by its token.
fn attempt_of(e: &Entry<'_>) -> Option<(RunId, u16, Token)> {
    match e {
        Entry::TaskStarted {
            run, step, token, ..
        }
        | Entry::EffectStarted { run, step, token }
        | Entry::Checkpoint {
            run, step, token, ..
        }
        | Entry::SubtaskDone {
            run, step, token, ..
        }
        | Entry::StepCompleted {
            run, step, token, ..
        }
        | Entry::StepFailed {
            run, step, token, ..
        }
        | Entry::TaskFenced {
            run, step, token, ..
        }
        | Entry::CompensationDone {
            run, step, token, ..
        } => Some((*run, *step, *token)),
        _ => None,
    }
}

/// Whether a step in `state` waits to be dispatched: ready, or waiting for
/// its retry.
pub(crate) fn goes(state: StepState) -> bool {
    matches!(state, StepState::Ready | StepState::Retry { .. })
}

/// The ticket of the entry being applied: what a step it makes ready, or
/// puts in `Retry`, rests on (D-089). Only the step whose state changes is
/// stamped, where it changes, so an entry costs nothing more in a wide run.
/// Not the step a fence or a take-back made ready again: the fence is not
/// what it rests on (D-044).
fn here() -> u64 {
    crate::ledger::submitted::here()
}

/// The run an entry is about, if it is about one.
pub(crate) fn run_of(e: &Entry<'_>) -> Option<RunId> {
    Some(match e {
        Entry::RunStarted { run, .. }
        | Entry::TaskStarted { run, .. }
        | Entry::EffectStarted { run, .. }
        | Entry::Checkpoint { run, .. }
        | Entry::SubtaskDone { run, .. }
        | Entry::StepCompleted { run, .. }
        | Entry::StepFailed { run, .. }
        | Entry::StepSkipped { run, .. }
        | Entry::TaskFenced { run, .. }
        | Entry::OutboxDone { run, .. }
        | Entry::RunFinished { run, .. }
        | Entry::Compensating { run, .. }
        | Entry::CompensationDone { run, .. }
        | Entry::DeadLetterReplayed { run, .. }
        | Entry::DeadLetterDiscarded { run, .. } => *run,
        _ => return None,
    })
}

/// One recorded pipeline version.
#[derive(Debug, Clone)]
pub(crate) struct Version {
    pub(crate) version: u32,
    pub(crate) spec: Arc<Spec>,
    pub(crate) encoded: Arc<[u8]>,
    /// The link key that defined it (id and name), for a remote define.
    pub(crate) by: Option<(u32, Arc<str>)>,
    /// The ledger ticket its record waits on while it may not be durable
    /// yet: a repeat of the same definition waits on it before answering,
    /// as a repeated dedupe key does.
    pub(crate) ticket: Option<crate::ledger::Ticket>,
}

/// Every pipeline version, and the trigger index of the latest ones.
pub(crate) struct Registry {
    pipelines: HashMap<Arc<str>, Vec<Version>>,
    /// Pipeline names in the order they were first defined. A snapshot
    /// restates them in this order, so the trigger index (and the order of
    /// an emit's runs) is the same after a compaction and a restart.
    order: Vec<Arc<str>>,
    index: Box<dyn TopicIndex>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("pipelines", &self.pipelines.len())
            .finish_non_exhaustive()
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            pipelines: HashMap::new(),
            order: Vec::new(),
            index: Box::new(ListIndex::default()),
        }
    }
}

impl Registry {
    /// Records a version (again, idempotently, if it is already known). The
    /// highest version of a pipeline owns its triggers.
    pub(crate) fn define(&mut self, version: u32, spec: Arc<Spec>, encoded: Arc<[u8]>) {
        let name = Arc::clone(&spec.name);
        if !self.pipelines.contains_key(&name) {
            self.order.push(Arc::clone(&name));
        }
        let versions = self.pipelines.entry(Arc::clone(&name)).or_default();
        match versions.iter_mut().find(|v| v.version == version) {
            Some(v) => {
                v.spec = Arc::clone(&spec);
                v.encoded = encoded;
            }
            None => {
                versions.push(Version {
                    version,
                    spec: Arc::clone(&spec),
                    encoded,
                    by: None,
                    ticket: None,
                });
                versions.sort_by_key(|v| v.version);
            }
        }
        // Rebuild the index in first-defined order, whatever was redefined:
        // the same order replay and a restatement produce.
        for n in &self.order {
            self.index.remove(n);
        }
        for n in &self.order {
            if let Some(latest) = self.pipelines.get(n).and_then(|v| v.last()) {
                for t in &latest.spec.triggers {
                    self.index.insert(t.clone(), Arc::clone(n));
                }
            }
        }
    }

    /// Records the ticket a version's record waits on.
    pub(crate) fn set_ticket(&mut self, name: &str, version: u32, ticket: crate::ledger::Ticket) {
        if let Some(v) = self
            .pipelines
            .get_mut(name)
            .and_then(|vs| vs.iter_mut().find(|v| v.version == version))
        {
            v.ticket = Some(ticket);
        }
    }

    /// Records which link key defined a version; `false` when the version
    /// is not defined.
    pub(crate) fn set_by(&mut self, name: &str, version: u32, key_id: u32, key_name: &str) -> bool {
        let v = self
            .pipelines
            .get_mut(name)
            .and_then(|vs| vs.iter_mut().find(|v| v.version == version));
        match v {
            Some(v) => {
                v.by = Some((key_id, Arc::from(key_name)));
                true
            }
            None => false,
        }
    }

    pub(crate) fn latest(&self, name: &str) -> Option<&Version> {
        self.pipelines.get(name).and_then(|v| v.last())
    }

    /// Whether version `version` of `name` is defined with exactly these
    /// bytes: defining it again would change nothing.
    pub(crate) fn knows(&self, name: &str, version: u32, encoded: &[u8]) -> bool {
        self.pipelines
            .get(name)
            .and_then(|vs| vs.iter().find(|v| v.version == version))
            .is_some_and(|v| *v.encoded == *encoded)
    }

    /// The pipelines whose latest version is sealed (D-062).
    pub(crate) fn sealed_names(&self) -> std::collections::HashSet<Arc<str>> {
        self.pipelines
            .iter()
            .filter(|(_, v)| v.last().is_some_and(|v| v.spec.sealed))
            .map(|(n, _)| Arc::clone(n))
            .collect()
    }

    pub(crate) fn get(&self, name: &str, version: u32) -> Option<Arc<Spec>> {
        self.pipelines
            .get(name)?
            .iter()
            .find(|v| v.version == version)
            .map(|v| Arc::clone(&v.spec))
    }

    /// A version's definition as encoded, for a link that runs its steps.
    #[cfg(feature = "remote")]
    pub(crate) fn encoded(&self, name: &str, version: u32) -> Option<Arc<[u8]>> {
        self.pipelines
            .get(name)?
            .iter()
            .find(|v| v.version == version)
            .map(|v| Arc::clone(&v.encoded))
    }

    pub(crate) fn matching(&self, topic: &str, out: &mut Vec<Arc<str>>) {
        self.index.matching(topic, out);
    }

    /// Every version, for a snapshot: pipelines in the order they were
    /// first defined, each one's versions in order.
    pub(crate) fn versions(&self) -> impl Iterator<Item = &Version> {
        self.order
            .iter()
            .filter_map(|n| self.pipelines.get(n))
            .flatten()
    }
}

/// One dedupe key inside its window.
#[derive(Debug, Clone)]
pub(crate) struct Kept {
    pub(crate) event: EventId,
    pub(crate) at_ms: u64,
    pub(crate) runs: Vec<RunId>,
    /// The ledger ticket the key's event waits on while it is not yet
    /// durable; a repeat waits on it before answering.
    pub(crate) ticket: Option<crate::ledger::Ticket>,
}

/// The start of a key a connected process generated for an emit that had
/// none (D-069): such keys are kept for the resend window only.
pub(crate) const GENERATED_KEY: &[u8] = b"\xffeio";

/// Whether `key` is one a connected process generated.
pub(crate) fn is_generated(key: &[u8]) -> bool {
    key.starts_with(GENERATED_KEY)
}

/// The dedupe keys of the window, oldest first. Generated keys have a
/// window and a queue of their own, so unkeyed remote emits neither fill
/// the table for the whole window nor push application keys out.
#[derive(Debug)]
pub(crate) struct Dedupe {
    window_ms: u64,
    /// The window of generated keys.
    short_ms: u64,
    limit: usize,
    keys: HashMap<Box<[u8]>, Kept>,
    order: VecDeque<(u64, Box<[u8]>)>,
    short: VecDeque<(u64, Box<[u8]>)>,
}

impl Dedupe {
    pub(crate) fn new(window_ms: u64, limit: usize) -> Self {
        Self {
            window_ms,
            short_ms: window_ms,
            limit: limit.max(1),
            keys: HashMap::new(),
            order: VecDeque::new(),
            short: VecDeque::new(),
        }
    }

    /// Sets the window of generated keys (at most the main window).
    #[must_use]
    #[cfg_attr(not(feature = "remote"), allow(dead_code))]
    pub(crate) fn generated_window(mut self, ms: u64) -> Self {
        self.short_ms = ms.min(self.window_ms);
        self
    }

    fn window_of(&self, key: &[u8]) -> u64 {
        if is_generated(key) {
            self.short_ms
        } else {
            self.window_ms
        }
    }

    /// Drops keys older than their window, and the oldest keys past the
    /// limit (of each queue).
    pub(crate) fn prune(&mut self, now_ms: u64) {
        for generated in [false, true] {
            let (window, queue) = if generated {
                (self.short_ms, &mut self.short)
            } else {
                (self.window_ms, &mut self.order)
            };
            while let Some((at, key)) = queue.front() {
                let expired = now_ms.saturating_sub(*at) > window;
                if !expired && queue.len() <= self.limit {
                    break;
                }
                // A key re-inserted later has a newer `at`; only drop the
                // entry this queue slot belongs to.
                if self.keys.get(key).is_some_and(|k| k.at_ms == *at) {
                    self.keys.remove(key);
                }
                queue.pop_front();
            }
        }
    }

    pub(crate) fn get(&self, key: &[u8], now_ms: u64) -> Option<&Kept> {
        let window = self.window_of(key);
        self.keys
            .get(key)
            .filter(|k| now_ms.saturating_sub(k.at_ms) <= window)
    }

    pub(crate) fn insert(&mut self, key: &[u8], kept: Kept) {
        let queue = if is_generated(key) {
            &mut self.short
        } else {
            &mut self.order
        };
        queue.push_back((kept.at_ms, key.into()));
        self.keys.insert(key.into(), kept);
    }

    pub(crate) fn add_run(&mut self, key: &[u8], event: EventId, run: RunId) {
        if let Some(k) = self.keys.get_mut(key)
            && k.event == event
            && !k.runs.contains(&run)
        {
            k.runs.push(run);
        }
    }

    pub(crate) fn settle(&mut self, key: &[u8], event: EventId) {
        if let Some(k) = self.keys.get_mut(key)
            && k.event == event
        {
            k.ticket = None;
        }
    }

    /// Every key, for a snapshot.
    pub(crate) fn keys(&self) -> impl Iterator<Item = (&[u8], &Kept)> {
        self.keys.iter().map(|(k, v)| (&**k, v))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::{Pipeline, Policy, Step};

    fn spec() -> Arc<Spec> {
        let p = Pipeline::new("p")
            .on("x")
            .step(Step::new("a"))
            .step(Step::new("b"))
            .step(Step::new("c").after(["a", "b"]));
        Arc::new(
            p.resolve(&Policy::new(), &|_| true, &|_| true)
                .unwrap_or_else(|_| unreachable!()),
        )
    }

    fn event() -> Arc<Event> {
        Arc::new(Event {
            id: EventId::from_bytes([1; 16]),
            at_ms: 5,
            topic: "x".into(),
            key: None,
            headers: vec![("h".into(), b"v".to_vec().into_boxed_slice())].into(),
            payload: b"pay".to_vec().into(),
        })
    }

    fn rid(n: u8) -> RunId {
        RunId::from_bytes([n; 16])
    }

    fn completed(run: RunId, step: u16, outbox: Vec<Outbox<'static>>) -> Entry<'static> {
        Entry::StepCompleted {
            run,
            step,
            token: Token::from_u64(1),
            at_ms: 9,
            output: b"out",
            outbox,
            sealed: false,
        }
    }

    fn failed(run: RunId, step: u16, retry: Option<u64>) -> Entry<'static> {
        Entry::StepFailed {
            run,
            step,
            token: Token::from_u64(1),
            at_ms: 3,
            reason: "boom",
            retry_at_ms: retry,
        }
    }

    #[test]
    fn test_dag_readiness_follows_completions() {
        let mut sh = Shard::default();
        let d = sh.start(rid(1), spec(), 1, event(), 7);
        assert_eq!(
            d,
            Delta {
                live: 1,
                dead: 0,
                event: None
            }
        );
        let r = sh.run(&rid(1)).map(|r| r.ready().collect::<Vec<_>>());
        assert_eq!(r, Some(vec![0, 1]));
        sh.apply(&completed(rid(1), 0, vec![]));
        assert_eq!(
            sh.run(&rid(1)).map(|r| r.ready().collect::<Vec<_>>()),
            Some(vec![1])
        );
        sh.apply(&completed(rid(1), 1, vec![]));
        assert_eq!(
            sh.run(&rid(1)).map(|r| r.ready().collect::<Vec<_>>()),
            Some(vec![2])
        );
        // A repeat completion changes nothing.
        sh.apply(&completed(rid(1), 1, vec![]));
        sh.apply(&completed(rid(1), 2, vec![]));
        assert!(sh.run(&rid(1)).is_some_and(Run::complete));
        let d = sh.apply(&Entry::RunFinished {
            run: rid(1),
            at_ms: 10,
            end: RunEnd::Completed,
            reason: "",
        });
        assert_eq!(
            d,
            Delta {
                live: -1,
                dead: 0,
                event: None
            }
        );
        assert!(sh.run(&rid(1)).is_none());
    }

    #[test]
    fn test_failures_count_attempts_and_replay_starts_a_new_series() {
        let mut sh = Shard::default();
        sh.start(rid(2), spec(), 1, event(), 7);
        sh.apply(&failed(rid(2), 0, Some(100)));
        let s = |sh: &Shard| {
            sh.run(&rid(2))
                .map(|r| (r.steps[0].state, r.steps[0].attempt()))
        };
        assert_eq!(s(&sh), Some((StepState::Retry { at_ms: 100 }, 2)));
        sh.apply(&failed(rid(2), 0, None));
        assert_eq!(s(&sh), Some((StepState::Failed, 3)));
        let d = sh.apply(&Entry::RunFinished {
            run: rid(2),
            at_ms: 11,
            end: RunEnd::DeadLettered,
            reason: "boom",
        });
        assert_eq!(
            d,
            Delta {
                live: -1,
                dead: 1,
                event: None
            }
        );
        assert!(sh.dead.contains_key(&rid(2)));
        let d = sh.apply(&Entry::DeadLetterReplayed {
            run: rid(2),
            new_run: rid(2),
        });
        assert_eq!(
            d,
            Delta {
                live: 1,
                dead: -1,
                event: None
            }
        );
        assert_eq!(s(&sh), Some((StepState::Ready, 1)));
        assert_eq!(sh.run(&rid(2)).map(|r| r.steps[0].failures.len()), Some(2));
        sh.apply(&Entry::RunFinished {
            run: rid(2),
            at_ms: 12,
            end: RunEnd::DeadLettered,
            reason: "again",
        });
        let d = sh.apply(&Entry::DeadLetterDiscarded {
            run: rid(2),
            actor: "op",
        });
        assert_eq!(
            d,
            Delta {
                live: 0,
                dead: -1,
                event: None
            }
        );
        assert!(sh.run(&rid(2)).is_none());
    }

    /// A `crashed` fence of step 0 of `run`: an app crash (as the open
    /// records it) if `app`, else a worker crash.
    fn fence(sh: &mut Shard, run: RunId, app: bool) {
        sh.fences = FenceCtx {
            epoch: 2,
            fresh: app,
        };
        sh.apply(&Entry::TaskFenced {
            run,
            step: 0,
            token: Token::from_u64((1 << 32) | 5),
            verdict: crate::ledger::entry::Verdict::Crashed,
        });
        sh.fences = FenceCtx::default();
    }

    fn counted(sh: &Shard, run: RunId) -> Option<u32> {
        sh.run(&run).map(|r| r.steps[0].counted())
    }

    /// An ordinary error the handler returned is a return: the app crashes
    /// before it are not counted again, and a worker crash still is.
    #[test]
    fn test_a_returned_error_restarts_the_count_of_app_crashes() {
        let mut sh = Shard::default();
        sh.start(rid(3), spec(), 1, event(), 7);
        fence(&mut sh, rid(3), true);
        fence(&mut sh, rid(3), false);
        fence(&mut sh, rid(3), true);
        assert_eq!(counted(&sh, rid(3)), Some(3));
        sh.apply(&failed(rid(3), 0, Some(100)));
        assert_eq!(counted(&sh, rid(3)), Some(1));
        fence(&mut sh, rid(3), true);
        assert_eq!(counted(&sh, rid(3)), Some(2));
    }

    /// When the list of fences is full and drops its oldest, the place of
    /// the last progress moves with it: an app crash after the progress
    /// stays counted.
    #[test]
    fn test_the_progress_place_moves_when_the_oldest_fence_is_dropped() {
        let mut sh = Shard::default();
        sh.start(rid(4), spec(), 1, event(), 7);
        fence(&mut sh, rid(4), true);
        fence(&mut sh, rid(4), true);
        sh.apply(&failed(rid(4), 0, Some(100)));
        fence(&mut sh, rid(4), true);
        for _ in 0..FAILURES_KEPT - 3 {
            fence(&mut sh, rid(4), false);
        }
        // Full: the app crash after the progress and every worker crash.
        let full = u32::try_from(FAILURES_KEPT - 2).unwrap_or(u32::MAX);
        assert_eq!(counted(&sh, rid(4)), Some(full));
        // The oldest app crash goes; one forgiven app crash is left before
        // the progress.
        fence(&mut sh, rid(4), false);
        assert_eq!(counted(&sh, rid(4)), Some(full + 1));
        assert_eq!(
            sh.run(&rid(4)).map(|r| r.steps[0].fences.len()),
            Some(FAILURES_KEPT)
        );
    }

    #[test]
    fn test_unknown_runs_and_bad_steps_are_ignored() {
        let mut sh = Shard::default();
        assert_eq!(sh.apply(&completed(rid(9), 0, vec![])), Delta::default());
        assert_eq!(sh.apply(&failed(rid(9), 0, None)), Delta::default());
        sh.start(rid(3), spec(), 1, event(), 7);
        assert_eq!(sh.apply(&completed(rid(3), 77, vec![])), Delta::default());
        assert_eq!(
            sh.apply(&Entry::OutboxDone {
                run: rid(3),
                step: 0,
                index: 5
            }),
            Delta::default()
        );
        assert_eq!(
            sh.apply(&Entry::DeadLetterReplayed {
                run: rid(3),
                new_run: rid(3)
            }),
            Delta::default()
        );
        assert_eq!(sh.apply(&Entry::Epoch { epoch: 1 }), Delta::default());
    }

    #[test]
    fn test_outbox_keeps_run_open_until_acknowledged() {
        let mut sh = Shard::default();
        sh.start(rid(4), spec(), 1, event(), 7);
        let ob = Outbox {
            kind: OutboxKind::Emit,
            target: "next.topic",
            key: None,
            body: b"b",
        };
        sh.apply(&completed(rid(4), 0, vec![ob, ob]));
        sh.apply(&completed(rid(4), 1, vec![]));
        sh.apply(&completed(rid(4), 2, vec![]));
        let open = |sh: &Shard| sh.run(&rid(4)).map(|r| (r.complete(), r.outbox_pending));
        assert_eq!(open(&sh), Some((false, 2)));
        sh.apply(&Entry::OutboxDone {
            run: rid(4),
            step: 0,
            index: 1,
        });
        sh.apply(&Entry::OutboxDone {
            run: rid(4),
            step: 0,
            index: 1,
        });
        assert_eq!(open(&sh), Some((false, 1)));
        sh.apply(&Entry::OutboxDone {
            run: rid(4),
            step: 0,
            index: 0,
        });
        assert_eq!(open(&sh), Some((true, 0)));
    }

    #[test]
    fn test_task_started_and_recovery_make_running_steps_ready() {
        let mut sh = Shard::default();
        sh.start(rid(5), spec(), 1, event(), 7);
        sh.apply(&Entry::TaskStarted {
            run: rid(5),
            step: 0,
            attempt: 1,
            token: Token::from_u64(42),
            worker: 0,
            at_ms: 8,
        });
        assert_eq!(
            sh.run(&rid(5)).map(|r| r.steps[0].state),
            Some(StepState::Running {
                token: Token::from_u64(42)
            })
        );
        sh.after_recovery();
        assert_eq!(
            sh.run(&rid(5)).map(|r| r.steps[0].state),
            Some(StepState::Ready)
        );
    }

    /// Replaying a run's restatement on an empty shard gives the same run.
    fn same(a: &Run, b: &Run) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.version, b.version);
        assert_eq!(a.remaining, b.remaining);
        assert_eq!(a.outbox_pending, b.outbox_pending);
        assert_eq!(
            a.end.as_ref().map(|e| e.kind),
            b.end.as_ref().map(|e| e.kind)
        );
        for (x, y) in a.steps.iter().zip(b.steps.iter()) {
            let norm = |s: StepState| match s {
                StepState::Running { .. } => StepState::Ready,
                o => o,
            };
            assert_eq!(norm(x.state), norm(y.state));
            assert_eq!(x.attempt(), y.attempt());
            assert_eq!(x.failures.len(), y.failures.len());
            assert_eq!(x.output, y.output);
            assert_eq!(
                x.outbox.iter().map(|o| o.done).collect::<Vec<_>>(),
                y.outbox.iter().map(|o| o.done).collect::<Vec<_>>()
            );
        }
    }

    fn replay_restatement(run: &Run, sp: &Arc<Spec>) -> Shard {
        let mut back = Shard::default();
        let entries = run.restate(false);
        let mut last: Option<Arc<Event>> = None;
        for e in &entries {
            match e {
                Entry::EventAccepted { .. } => last = Event::from_entry(e).map(Arc::new),
                Entry::RunStarted {
                    run,
                    at_ms,
                    version,
                    ..
                } => {
                    if let Some(ev) = &last {
                        back.start(*run, Arc::clone(sp), *version, Arc::clone(ev), *at_ms);
                    }
                }
                other => {
                    back.apply(other);
                }
            }
        }
        back
    }

    #[test]
    fn test_restatement_rebuilds_live_dead_and_replayed_runs() {
        let sp = spec();
        let ob = Outbox {
            kind: OutboxKind::Emit,
            target: "t",
            key: Some(b"k"),
            body: b"b",
        };
        let mut sh = Shard::default();
        // Live, part done, one outbox acknowledged, a failure pending retry.
        sh.start(rid(6), Arc::clone(&sp), 3, event(), 7);
        sh.apply(&completed(rid(6), 0, vec![ob, ob]));
        sh.apply(&Entry::OutboxDone {
            run: rid(6),
            step: 0,
            index: 1,
        });
        sh.apply(&failed(rid(6), 1, Some(50)));
        // Dead.
        sh.start(rid(7), Arc::clone(&sp), 3, event(), 7);
        sh.apply(&failed(rid(7), 0, None));
        sh.apply(&Entry::RunFinished {
            run: rid(7),
            at_ms: 1,
            end: RunEnd::DeadLettered,
            reason: "x",
        });
        // Replayed, then failed once more.
        sh.start(rid(8), Arc::clone(&sp), 3, event(), 7);
        sh.apply(&failed(rid(8), 0, Some(1)));
        sh.apply(&failed(rid(8), 0, None));
        sh.apply(&Entry::RunFinished {
            run: rid(8),
            at_ms: 1,
            end: RunEnd::DeadLettered,
            reason: "x",
        });
        sh.apply(&Entry::DeadLetterReplayed {
            run: rid(8),
            new_run: rid(8),
        });
        sh.apply(&failed(rid(8), 0, Some(9)));
        for id in [rid(6), rid(7), rid(8)] {
            let run = sh.run(&id).cloned().unwrap_or_else(|| unreachable!());
            let back = replay_restatement(&run, &sp);
            let again = back.run(&id).unwrap_or_else(|| unreachable!());
            same(&run, again);
            assert_eq!(back.dead.contains_key(&id), sh.dead.contains_key(&id));
        }
    }

    #[test]
    fn test_registry_latest_version_owns_triggers() {
        let mut reg = Registry::default();
        let v1 = spec();
        let v2 = Arc::new(
            Pipeline::new("p")
                .on("y")
                .step(Step::new("a"))
                .resolve(&Policy::new(), &|_| true, &|_| true)
                .unwrap_or_else(|_| unreachable!()),
        );
        reg.define(1, Arc::clone(&v1), v1.encode().into());
        let mut out = Vec::new();
        reg.matching("x", &mut out);
        assert_eq!(out.len(), 1);
        reg.define(2, Arc::clone(&v2), v2.encode().into());
        out.clear();
        reg.matching("x", &mut out);
        assert!(out.is_empty());
        reg.matching("y", &mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(reg.latest("p").map(|v| v.version), Some(2));
        assert!(reg.get("p", 1).is_some());
        assert!(reg.get("p", 3).is_none());
        // Defining v1 again (a replayed snapshot) keeps v2 as latest.
        assert!(reg.knows("p", 1, &v1.encode()));
        assert!(!reg.knows("p", 1, &v2.encode()));
        assert!(!reg.knows("p", 3, &v1.encode()));
        assert!(!reg.knows("q", 1, &v1.encode()));
        reg.define(1, Arc::clone(&v1), v1.encode().into());
        assert_eq!(reg.latest("p").map(|v| v.version), Some(2));
        assert_eq!(reg.versions().count(), 2);
        // A second pipeline on the same topic comes after the first, and
        // stays after it when the first is redefined.
        let q = Arc::new(
            Pipeline::new("q")
                .on("y")
                .step(Step::new("a"))
                .resolve(&Policy::new(), &|_| true, &|_| true)
                .unwrap_or_else(|_| unreachable!()),
        );
        reg.define(1, Arc::clone(&q), q.encode().into());
        let v3 = Arc::new(
            Pipeline::new("p")
                .on("y")
                .step(Step::new("z"))
                .resolve(&Policy::new(), &|_| true, &|_| true)
                .unwrap_or_else(|_| unreachable!()),
        );
        reg.define(3, Arc::clone(&v3), v3.encode().into());
        out.clear();
        reg.matching("y", &mut out);
        let names: Vec<&str> = out.iter().map(|n| &**n).collect();
        assert_eq!(names, ["p", "q"]);
        let order: Vec<(&str, u32)> = reg.versions().map(|v| (&*v.spec.name, v.version)).collect();
        assert_eq!(order, [("p", 1), ("p", 2), ("p", 3), ("q", 1)]);
        assert!(format!("{reg:?}").contains("Registry"));
    }

    #[test]
    fn test_dedupe_window_and_limit() {
        let mut d = Dedupe::new(100, 2);
        let k = |at| Kept {
            event: EventId::from_bytes([at as u8; 16]),
            at_ms: at,
            runs: vec![],
            ticket: None,
        };
        d.insert(b"a", k(0));
        assert!(d.get(b"a", 50).is_some());
        assert!(d.get(b"a", 101).is_none());
        d.add_run(b"a", EventId::from_bytes([0; 16]), rid(1));
        d.add_run(b"a", EventId::from_bytes([9; 16]), rid(2));
        assert_eq!(d.get(b"a", 1).map(|k| k.runs.clone()), Some(vec![rid(1)]));
        d.insert(b"b", k(10));
        d.insert(b"c", k(20));
        d.prune(20);
        assert_eq!(d.len(), 2);
        assert!(d.get(b"a", 20).is_none());
        d.prune(500);
        assert_eq!(d.len(), 0);
        // Re-inserting a key keeps only the newer entry alive.
        d.insert(b"x", k(1));
        d.insert(b"x", k(90));
        d.prune(150);
        assert!(d.get(b"x", 150).is_some());
        d.settle(b"x", EventId::from_bytes([90; 16]));
        assert_eq!(d.keys().count(), 1);
    }

    #[test]
    fn test_generated_keys_keep_their_own_window_and_limit() {
        let mut d = Dedupe::new(1000, 2).generated_window(100);
        let k = |at| Kept {
            event: EventId::from_bytes([at as u8; 16]),
            at_ms: at,
            runs: vec![],
            ticket: None,
        };
        let generated = |n: u8| [GENERATED_KEY, &[n; 16]].concat();
        d.insert(b"app", k(0));
        d.insert(&generated(1), k(0));
        // Past the generated window, inside the main one.
        assert!(d.get(&generated(1), 101).is_none());
        assert!(d.get(b"app", 101).is_some());
        d.prune(101);
        assert_eq!(d.len(), 1);
        // Generated keys past the limit push out only generated keys.
        for n in 2..6 {
            d.insert(&generated(n), k(200));
        }
        d.prune(200);
        assert!(d.get(b"app", 200).is_some());
        assert_eq!(d.len(), 3);
        assert!(is_generated(&generated(9)));
        assert!(!is_generated(b"\xffei"));
        // The generated window is never longer than the main one.
        assert_eq!(Dedupe::new(10, 1).generated_window(99).short_ms, 10);
    }

    #[test]
    fn test_event_round_trips_through_its_entry() {
        let e = event();
        let back = Event::from_entry(&e.entry(false)).unwrap_or_else(|| unreachable!());
        assert_eq!(back.id, e.id);
        assert_eq!(&*back.payload, &*e.payload);
        assert_eq!(back.header("h"), Some(&b"v"[..]));
        assert_eq!(back.header("nope"), None);
        assert!(back.weight() > 0);
        assert!(Event::from_entry(&Entry::Epoch { epoch: 1 }).is_none());
        assert_eq!(run_of(&Entry::Epoch { epoch: 1 }), None);
        assert_eq!(run_of(&failed(rid(1), 0, None)), Some(rid(1)));
    }
}
