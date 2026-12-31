//! The engine's side of a link's requests (D-069): an emit is checked as a
//! local one is and accepted the same way; a define arrives resolved, is
//! checked against this engine's seams, and is recorded with the key that
//! made it.

use std::{
    collections::HashSet,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, PoisonError},
    time::Duration,
};

use super::{
    Accept, Emitted, Holds, Inner, PipelineVersion, Ticket, check_emit,
    ctx::{self, FollowUp, HandlerFn, Task, panic_message},
    lease::Arrivals,
    lock,
    monitor::WorkerSlot,
    serving::{Asked, Cancel, Found, Limits, Placed, ServerId, TaskSink},
};
use crate::{
    RunId, StepError,
    core::StepState,
    error::{CtxError, DefineError, EmitError},
    id::Token,
    ledger::entry::{Header, Verdict},
    pipeline::Spec,
    remote::{
        host::OwnedAsk,
        wire::{FailKind, Msg, Status, TaskRef},
    },
};

impl Inner {
    /// A link's emit, after its key's rights were checked.
    pub(crate) fn link_emit(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        headers: &[(String, Vec<u8>)],
        payload: &[u8],
        strict: bool,
    ) -> Result<Emitted, EmitError> {
        let pairs: Vec<(&str, &[u8])> = headers
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_slice()))
            .collect();
        check_emit(payload, key, &pairs)?;
        self.accept(
            &Accept {
                topic,
                payload,
                key,
                headers: pairs
                    .iter()
                    .map(|(name, value)| Header { name, value })
                    .collect(),
                strict,
                capacity: true,
                cron: None,
            },
            None,
        )
    }

    /// A link's define, after its key's rights (and the host's switch) were
    /// checked: `spec` decoded and validated from the wire.
    pub(crate) fn link_define(
        &self,
        spec: Spec,
        key_id: u32,
        key_name: &str,
    ) -> Result<PipelineVersion, DefineError> {
        {
            let h = lock(&self.handlers);
            spec.check_here(&|name| h.map.contains_key(name), &|name| {
                h.conds.contains_key(name)
            })?;
        }
        self.define_spec(spec, false, Some((key_id, key_name)))
    }

    /// A link's check of a definition (D-071): what `link_define` would
    /// refuse it for, before anything is recorded. A connected engine's
    /// `load` checks every pipeline this way before it defines any, as a
    /// local `load` does.
    pub(crate) fn link_check(&self, spec: &Spec) -> Result<(), DefineError> {
        if !self.running() {
            return Err(DefineError::ShuttingDown);
        }
        {
            let h = lock(&self.handlers);
            spec.check_here(&|name| h.map.contains_key(name), &|name| {
                h.conds.contains_key(name)
            })?;
        }
        let reg = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.check_sealing(spec, &reg, false)
    }

    /// The ledger epoch this engine writes under.
    pub(crate) fn ledger_epoch(&self) -> u32 {
        self.ledger.epoch()
    }

    /// The engine's default step policy.
    pub(crate) fn default_policy(&self) -> crate::Policy {
        self.policy
    }

    /// The runs, live, dead or kept in history, whose event carries
    /// `payload`, for the tests.
    #[cfg(test)]
    pub(crate) fn runs_with_payload(&self, payload: &[u8]) -> usize {
        self.shards
            .iter()
            .map(|s| {
                let sh = lock(s);
                sh.live
                    .values()
                    .chain(sh.dead.values())
                    .chain(sh.history.iter())
                    .filter(|r| &*r.event.payload == payload)
                    .count()
            })
            .sum()
    }

    /// A step as recorded, live, dead or kept in history, for the tests:
    /// the token that completed it, its output, its last checkpoint's
    /// sequence number and its sub-tasks' names.
    #[cfg(all(test, outage))]
    #[allow(clippy::type_complexity)]
    pub(crate) fn step_view(
        &self,
        run: RunId,
        step: u16,
    ) -> Option<(Option<u64>, Option<Vec<u8>>, Option<u64>, Vec<String>)> {
        let sh = self.shard(&run);
        let s = sh.find(&run)?.steps.get(usize::from(step))?;
        let by = match s.state {
            StepState::Done { by } => Some(by.get()),
            _ => None,
        };
        Some((
            by,
            s.output.as_ref().map(|o| o.to_vec()),
            s.checkpoint.as_ref().map(|(seq, _)| *seq),
            s.subtasks.iter().map(|(n, _)| n.to_string()).collect(),
        ))
    }

    /// The link key that defined a pipeline version, for the tests.
    #[cfg(test)]
    pub(crate) fn defined_by(
        &self,
        name: &str,
        version: u32,
    ) -> Option<(u32, std::sync::Arc<str>)> {
        let reg = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.versions()
            .find(|v| &*v.spec.name == name && v.version == version)
            .and_then(|v| v.by.clone())
    }
}

// ---------------------------------------------------------- remote workers

/// Tells a worker to stop running a task: it was fenced, or its run ended.
fn send_cancel((sink, task): &Cancel) {
    let mut frame = Vec::new();
    if (Msg::Cancel { task: *task }).encode(&mut frame).is_ok() {
        let _ = sink.push(frame);
    }
}

/// Whether a request settles its step, so a resend may be answered
/// `Already`.
fn settles(ask: &OwnedAsk) -> bool {
    matches!(
        ask,
        OwnedAsk::Complete { .. }
            | OwnedAsk::Compensated { .. }
            | OwnedAsk::Fail { .. }
            | OwnedAsk::Skip
    )
}

/// A failure as its worker reported it.
fn step_error(kind: FailKind, reason: &str) -> StepError {
    match kind {
        FailKind::Retry => StepError::retry(reason),
        FailKind::RetryAfter(ms) => StepError::retry_after(Duration::from_millis(ms), reason),
        FailKind::Permanent => StepError::permanent(reason),
        FailKind::Unknown => StepError::unknown(reason),
    }
}

/// The engine's answer to a worker's request about a task.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TaskAnswer {
    Held {
        holds: bool,
        live: bool,
    },
    Ack {
        status: Status,
        seq: Option<u64>,
        value: Option<Arc<[u8]>>,
    },
    /// The ledger failed: nothing was recorded.
    Failed(String),
}

fn ack(status: Status) -> TaskAnswer {
    TaskAnswer::Ack {
        status,
        seq: None,
        value: None,
    }
}

/// The answer to a request about a task the asker does not hold.
fn refused(ask: &OwnedAsk) -> TaskAnswer {
    match ask {
        OwnedAsk::Hold => TaskAnswer::Held {
            holds: false,
            live: false,
        },
        _ => ack(Status::Refused),
    }
}

fn ctx_answer(e: &CtxError) -> TaskAnswer {
    match e {
        CtxError::Fenced => ack(Status::Refused),
        other => TaskAnswer::Failed(other.to_string()),
    }
}

/// A fresh lease secret from the operating system's random source (T-5).
fn lease_secret() -> Option<u64> {
    let mut b = [0u8; 8];
    mod_rand::tier3::fill_bytes(&mut b).ok()?;
    Some(u64::from_le_bytes(b))
}

/// A step's heartbeat window, timeout and stall timeout.
fn limits(task: &Task) -> Limits {
    task.spec.steps.get(usize::from(task.step)).map_or(
        Limits {
            silence_ms: u64::MAX,
            timeout_ms: u64::MAX,
            stall_ms: u64::MAX,
        },
        |s| Limits {
            silence_ms: s.watch.heartbeat_ms,
            timeout_ms: s.watch.timeout_ms,
            stall_ms: s.watch.stall_ms,
        },
    )
}

/// A worker slot that holds `task`, for the core's checks of a request
/// that arrived on a link (the lease was checked against the table).
/// `worker` is the connection's worker id, so a failure is counted against
/// it (D-034), or 0 for a task no connection holds.
fn standin(task: &Task, now: u64, worker: u32) -> WorkerSlot {
    let slot = WorkerSlot::new(worker);
    slot.take_bare(task.token.get(), now, 0);
    slot
}

impl Inner {
    /// For a step whose handler is not registered here: the stand-in
    /// handler of a task served on a link, if a link serves it. Kept out of
    /// `dispatch`, the hot path of every local run (D-071's release gate).
    #[cold]
    #[inline(never)]
    pub(crate) fn link_served(&self, handler: &str) -> Option<HandlerFn> {
        self.serving
            .serves(handler)
            .then(|| Arc::clone(&self.served))
    }

    /// Sends a task whose handler is served on a link (its handler is the
    /// stand-in [`Inner::link_served`] gave it). Its condition is checked
    /// here first: conditions are this engine's (D-071), so the worker
    /// never sees a step that is skipped. Not inlined, so `dispatch`
    /// carries no remote code but this call.
    #[inline(never)]
    pub(crate) fn send_remote(&self, task: Task) {
        let handler = Arc::clone(&task.spec.steps[usize::from(task.step)].handler);
        if let Some(c) = &task.spec.steps[usize::from(task.step)].when {
            let check = ctx::Check::new(&task);
            match catch_unwind(AssertUnwindSafe(|| check.passes(c, task.check.as_ref()))) {
                Ok(true) => {}
                Ok(false) => {
                    let _ = self.skip(&task);
                    return;
                }
                Err(p) => {
                    let reason = format!("the step's condition panicked: {}", panic_message(&*p));
                    let slot = standin(&task, self.mono(), 0);
                    let _ = self.fail(&task, &slot, &StepError::retry(reason));
                    return;
                }
            }
        }
        // Without a secret nothing is sent: the step stays started with
        // nobody holding it, and the health check fences it.
        let Some(secret) = lease_secret() else {
            return;
        };
        let l = limits(&task);
        if let Some(p) = self
            .serving
            .place(&handler, Arc::new(task), secret, l, self.mono())
        {
            self.push_task(&p);
        }
    }

    /// Encodes a placed task and queues it on its connection. A task that
    /// cannot be encoded fails for good; one whose connection is gone keeps
    /// its lease until it lapses.
    fn push_task(&self, p: &Placed) {
        let t = &p.task;
        let spec = if p.with_spec {
            self.registry
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .encoded(&t.spec.name, t.version)
        } else {
            None
        };
        let msg = Msg::Task {
            task: TaskRef {
                run: t.run,
                step: t.step,
                token: t.token,
                secret: p.secret,
            },
            attempt: t.attempt,
            key_step: t.spec.steps[usize::from(t.step)].undoes.unwrap_or(t.step),
            pipeline: &t.spec.name,
            version: t.version,
            spec: spec.as_deref(),
            event: t.event.id,
            topic: &t.event.topic,
            headers: t.event.headers.iter().map(|(n, v)| (&**n, &**v)).collect(),
            payload: &t.event.payload,
            outputs: t.outputs.iter().map(|(i, o)| (*i, &**o)).collect(),
            resume: t.resume.as_ref().map(|(s, b)| (*s, &**b)),
            subtasks: t.subtasks.iter().map(|(n, o)| (&**n, &**o)).collect(),
            lease_ms: u32::try_from(p.silence_ms).unwrap_or(u32::MAX),
        };
        let mut frame = Vec::new();
        match msg.encode(&mut frame) {
            Ok(()) => {
                let _ = p.sink.push(frame);
                // The monitor watches the lease from now on.
                self.mon.wake.poke();
            }
            Err(e) => {
                self.serving.forget(t.token.get());
                let slot = standin(t, self.mono(), 0);
                let _ = self.fail(
                    t,
                    &slot,
                    &StepError::permanent(format!(
                        "the task cannot be sent on a link: {}",
                        e.reason
                    )),
                );
            }
        }
    }

    /// Gives waiting tasks to connections with room.
    fn pump_remote(&self) {
        for p in self.serving.pump(self.mono(), lease_secret, limits) {
            self.push_task(&p);
        }
    }

    /// A connection serves `handlers`, up to `capacity` tasks at once: the
    /// steps parked for them are dispatched to it.
    pub(crate) fn serve_open(
        &self,
        key_id: u32,
        capacity: u32,
        handlers: &[&str],
        instance: Option<&str>,
        sink: Arc<dyn TaskSink>,
    ) -> ServerId {
        let id = self
            .serving
            .open(key_id, capacity, handlers, instance, Arc::clone(&sink));
        // Asked first what its worker still runs; given tasks once answered.
        if let Some(nonce) = self.serving.greet(id, self.mono()) {
            let mut frame = Vec::new();
            if (Msg::Probe { nonce }).encode(&mut frame).is_ok() {
                let _ = sink.push(frame);
            }
            self.mon.wake.poke();
        }
        self.publish(|| crate::MonitorEvent::RemoteWorkerJoined {
            worker: super::serving::worker_id(id),
            key_id,
            instance: instance.map(str::to_owned),
        });
        let parked: Vec<(RunId, u16)> = {
            let mut h = lock(&self.handlers);
            let mut out = Vec::new();
            for n in handlers {
                if !h.map.contains_key(*n) {
                    out.extend(h.parked.remove(*n).unwrap_or_default());
                }
            }
            out
        };
        self.dispatch_parked(parked);
        self.pump_remote();
        id
    }

    /// A serving connection closed. Its tasks keep their leases until they
    /// lapse or move to the worker's next connection.
    pub(crate) fn serve_close(&self, id: ServerId) {
        let _ = self.serving.close(id);
        self.publish(|| crate::MonitorEvent::RemoteWorkerLeft {
            worker: super::serving::worker_id(id),
        });
    }

    /// The open serving connections, for a snapshot.
    pub(crate) fn remote_workers(&self) -> Vec<crate::RemoteWorker> {
        self.serving.workers(self.mono())
    }

    /// A heartbeat from a worker, with the progress it reports: renews its
    /// task's lease. Returns the connection's key id when the secret is not
    /// the task's.
    pub(crate) fn link_heartbeat(
        &self,
        from: ServerId,
        r: &TaskRef,
        progress: Option<u64>,
    ) -> Option<u32> {
        match self
            .serving
            .renew(r.token.get(), r.secret, from, self.mono(), progress)
        {
            Found::Forged { key_id } => Some(key_id),
            _ => None,
        }
    }

    /// Answers a worker's request about a task: checked against its lease
    /// (token and secret, T-5), then done as for a local worker. A result
    /// is answered `Recorded` once its record is durable, `Already` when
    /// this attempt's result was recorded before (a resend after a lost
    /// answer), and `Refused` otherwise. Returns the connection's key id as
    /// well when the secret is not the task's.
    pub(crate) fn link_task(
        &self,
        from: ServerId,
        r: &TaskRef,
        ask: &OwnedAsk,
    ) -> (TaskAnswer, Option<u32>) {
        let token = r.token.get();
        let now = self.mono();
        let held = match self.serving.ask(token, r.secret, from) {
            Found::Held(a) => Holding {
                inner: self,
                asked: a,
            },
            Found::Forged { key_id } => return (refused(ask), Some(key_id)),
            Found::Settled if settles(ask) => return (self.already(), None),
            Found::Settled => return (refused(ask), None),
            Found::Unknown => {
                let answer = if settles(ask) && self.recorded(ask, r.run, r.step, r.token) {
                    self.already()
                } else {
                    refused(ask)
                };
                return (answer, None);
            }
        };
        // Held until the answer is ready, as the request was from its
        // arrival: the task's heartbeat window stands still (D-087).
        let (task, worker) = match &held.asked {
            a if a.task.run == r.run && a.task.step == r.step => (Arc::clone(&a.task), a.worker),
            _ => return (refused(ask), None),
        };
        if matches!(
            ask,
            OwnedAsk::Checkpoint(_) | OwnedAsk::SubtaskRecorded(_) | OwnedAsk::SubtaskDone(..)
        ) {
            let _ = self.serving.renew(token, r.secret, from, now, None);
        }
        #[cfg(test)]
        if let Some(f) = lock(&self.serving.after_find).take() {
            f();
        }
        // A worker asks to hold a task before its handler runs, but a task
        // that records anything has run whether it asked or not: noted as
        // started, so it is never taken back without a fence. A lease judged
        // since it was found may be taken back without one, so the request
        // is refused, as `Hold` is: nothing is recorded for a task that is
        // sent again.
        if matches!(
            ask,
            OwnedAsk::EffectStarted
                | OwnedAsk::Checkpoint(_)
                | OwnedAsk::SubtaskRecorded(_)
                | OwnedAsk::SubtaskDone(..)
        ) && !self.serving.started(token, r.secret)
        {
            return (refused(ask), None);
        }
        let slot = standin(&task, now, worker);
        let answer = match ask {
            OwnedAsk::Hold => {
                // Noted on its lease first: a task whose worker asked to hold
                // it may have started, and counts if it is replaced. A lease
                // already judged is gone, and the answer is no.
                if self.serving.started(token, r.secret) {
                    let holds = self.holds(&task, &slot);
                    self.if_not_run(token, holds);
                    let holds = holds == Holds::Yes;
                    TaskAnswer::Held { holds, live: holds }
                } else {
                    refused(ask)
                }
            }
            OwnedAsk::EffectStarted => {
                let marked = self.mark_effect(&task, &slot);
                self.if_not_run(token, marked);
                ack(if marked == Holds::Yes {
                    Status::Recorded
                } else {
                    Status::Refused
                })
            }
            OwnedAsk::Checkpoint(state) => match Inner::checkpoint(self, &task, &slot, state) {
                Ok(seq) => TaskAnswer::Ack {
                    status: Status::Recorded,
                    seq: Some(seq),
                    value: None,
                },
                Err(e) => ctx_answer(&e),
            },
            // An output found in memory is answered once it is durable:
            // `subtask_recorded` waits for it.
            OwnedAsk::SubtaskRecorded(name) => match Inner::subtask_recorded(self, &task, name) {
                Ok(value) => TaskAnswer::Ack {
                    status: Status::Recorded,
                    seq: None,
                    value,
                },
                Err(e) => ctx_answer(&e),
            },
            OwnedAsk::SubtaskDone(name, output) => {
                match Inner::subtask_done(self, &task, name, output.clone()) {
                    Ok(v) => TaskAnswer::Ack {
                        status: Status::Recorded,
                        seq: None,
                        value: Some(v),
                    },
                    Err(e) => ctx_answer(&e),
                }
            }
            OwnedAsk::Complete {
                output,
                emits,
                micros,
            } => {
                let emits: Vec<FollowUp> = emits
                    .iter()
                    .map(|(topic, payload)| FollowUp {
                        topic: topic.clone(),
                        payload: payload.clone(),
                    })
                    .collect();
                let t = self.complete(&task, &slot, output.as_deref(), &emits, *micros);
                if t.is_some() {
                    self.serving.clear_marks(worker);
                }
                self.settled(&task, ask, t)
            }
            OwnedAsk::Compensated { micros } => {
                let t = self.compensated(&task, &slot, *micros);
                self.settled(&task, ask, t)
            }
            OwnedAsk::Fail { kind, reason } => {
                let t = self.fail(&task, &slot, &step_error(*kind, reason));
                self.settled(&task, ask, t)
            }
            OwnedAsk::Skip => {
                let t = self.skip(&task);
                self.settled(&task, ask, t)
            }
        };
        (answer, None)
    }

    /// A task recorded as not run when its worker asked about it: its worker
    /// drops it, so its lease is settled, as after a result, and its room
    /// goes to a waiting task.
    fn if_not_run(&self, token: u64, answer: Holds) {
        if answer == Holds::NotRun {
            self.serving.settle(token, self.mono());
            self.pump_remote();
        }
    }

    /// The answer to a result: `Recorded` once durable, or, when it was not
    /// recorded, `Already` if this attempt's result was recorded before and
    /// `Refused` if not.
    fn settled(&self, task: &Task, ask: &OwnedAsk, ticket: Option<Ticket>) -> TaskAnswer {
        let token = task.token.get();
        let answer = match ticket {
            Some(t) => {
                self.serving.settle(token, self.mono());
                match self.ledger.wait(t) {
                    Ok(()) => ack(Status::Recorded),
                    Err(e) => TaskAnswer::Failed(e.to_string()),
                }
            }
            None => {
                // Its worker sent this result: the handler has returned.
                self.serving.forget(token);
                if self.recorded(ask, task.run, task.step, task.token) {
                    self.already()
                } else {
                    ack(Status::Refused)
                }
            }
        };
        self.pump_remote();
        answer
    }

    /// Waits until everything submitted so far is durable.
    fn barrier(&self) -> Result<(), crate::LedgerError> {
        let t = self.ledger.submit(&[])?;
        self.ledger.wait(t)
    }

    /// `Already`, once the record it stands on is durable. What the state
    /// in memory shows was submitted before it showed it, so a barrier
    /// taken now covers it; a ledger that failed answers nothing.
    fn already(&self) -> TaskAnswer {
        match self.barrier() {
            Ok(()) => ack(Status::Already),
            Err(e) => TaskAnswer::Failed(e.to_string()),
        }
    }

    /// Whether the result `ask` reports for the attempt holding `token` is
    /// already recorded: the step was completed by that attempt, or, for a
    /// failure, a failure of that attempt is recorded. Asked of a copy that
    /// found no lease, or found it and then the step no longer running: the
    /// copy may have raced its first, which records first and settles the
    /// lease after. A failure the monitor recorded for the attempt when it
    /// fenced it (an at-most-once step's unknown outcome) also counts: the
    /// attempt ended failed, as the worker reports. A run past the history's
    /// retention is not found, and the answer is no.
    fn recorded(&self, ask: &OwnedAsk, run: RunId, step: u16, token: Token) -> bool {
        let sh = self.shard(&run);
        sh.find(&run)
            .and_then(|r| r.steps.get(usize::from(step)))
            .is_some_and(|s| match ask {
                OwnedAsk::Fail { .. } => {
                    token.get() != 0 && s.failures.iter().any(|f| f.token == token)
                }
                _ => s.state == StepState::Done { by: token },
            })
    }

    /// The health check's view of the tasks out on links: those held (the
    /// sweep judges them), those waiting for room.
    pub(crate) fn remote_health(&self) -> (HashSet<u64>, HashSet<u64>) {
        self.serving.tokens()
    }

    /// Judges the tasks out on links (the monitor calls it each time it
    /// wakes, D-073): fences what the table judged and sends those tasks'
    /// `Cancel`, sends the probes due, closes the connections judged dead.
    /// Returns when it is next due.
    pub(crate) fn remote_sweep(self: &Arc<Self>, now: u64) -> Option<u64> {
        let sweep = self.serving.sweep(now);
        #[cfg(test)]
        if sweep.next.is_some_and(|n| n <= now) {
            self.mon
                .faults
                .past_next
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        for (sink, nonce) in &sweep.probes {
            let mut frame = Vec::new();
            if (Msg::Probe { nonce: *nonce }).encode(&mut frame).is_ok() {
                let _ = sink.push(frame);
            }
        }
        for j in sweep.judged {
            let lease = self.lease_of(&j.task);
            // Never started: no attempt to count, only a task to send again.
            if j.started || !self.withdraw(&lease) {
                let _ = self.fence(&lease, j.verdict, None);
                if !self.shard(&lease.run).live.contains_key(&lease.run) {
                    self.serving.ended(lease.run);
                }
            }
            if let Some(c) = &j.cancel {
                send_cancel(c);
            }
        }
        for (sink, worker) in &sweep.dead {
            sink.close();
            self.remote_retired(*worker, Verdict::Dead);
        }
        if sweep.reopened {
            self.pump_remote();
        }
        sweep.next
    }

    /// Records sub-task `name` of the one task out on a link on another
    /// thread, as a worker it replaced might, and returns once the record
    /// is in memory: its sync may still be under way. For the tests.
    #[cfg(test)]
    pub(crate) fn record_subtask_aside(
        self: &Arc<Self>,
        name: &str,
    ) -> Result<std::thread::JoinHandle<()>, String> {
        let task = self
            .serving
            .tasks()
            .pop()
            .ok_or_else(|| "no task out on a link".to_owned())?;
        let (me, t, n) = (Arc::clone(self), Arc::clone(&task), name.to_owned());
        let h = std::thread::spawn(move || {
            let _ = me.subtask_done(&t, &n, b"aside".to_vec());
        });
        let start = std::time::Instant::now();
        // In memory, without waiting for the disk as a lookup does.
        let seen = || {
            self.shard(&task.run)
                .run(&task.run)
                .and_then(|r| r.steps.get(usize::from(task.step)))
                .is_some_and(|s| s.subtask(name).is_some())
        };
        while !seen() {
            if start.elapsed() > Duration::from_secs(5) {
                return Err("the sub-task was not recorded".to_owned());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(h)
    }

    /// The task requests the connection `from` received and has not
    /// answered (D-087); given `keep`, it counts on that list instead.
    pub(crate) fn link_arrivals(
        &self,
        from: ServerId,
        keep: Option<Arc<Arrivals>>,
    ) -> Option<Arc<Arrivals>> {
        self.serving.arrivals(from, keep)
    }

    /// Holds the next request about a task, once it has found its lease,
    /// for `d` before it is answered: an engine wait as long as a test
    /// needs. For the tests.
    #[cfg(test)]
    pub(crate) fn hold_next_request(&self, d: Duration) {
        *lock(&self.serving.after_find) = Some(Box::new(move || std::thread::sleep(d)));
    }

    /// A probe's answer from the connection `from`: the worker runs
    /// `tokens`. The monitor acts on it at once.
    pub(crate) fn link_probed(&self, from: ServerId, nonce: u64, tokens: &[Token]) {
        let tokens: Vec<u64> = tokens.iter().map(|t| t.get()).collect();
        let p = self.serving.probed(from, nonce, &tokens, self.mono());
        if p.judged || p.ask {
            self.mon.wake.poke();
        }
        if p.freed {
            self.pump_remote();
        }
    }

    /// A task fenced by the health check: if it was out on a link, its lease
    /// ends and its worker is told to stop; its connection's room goes to a
    /// waiting task once its worker no longer runs it.
    pub(crate) fn remote_fenced(&self, token: u64) {
        if let Some(cancel) = self.serving.release(token, self.mono()) {
            if let Some(c) = &cancel {
                send_cancel(c);
            }
            self.pump_remote();
            // Its worker is asked whether it still runs it: the monitor
            // plans that question.
            self.mon.wake.poke();
        }
    }

    /// The run `run` was cancelled and has ended: its tasks out on links are
    /// told to stop, and those waiting for room are forgotten.
    pub(crate) fn remote_cancelled(&self, run: RunId) {
        let (cancels, tokens) = self.serving.release_run_tokens(run, self.mono());
        // An at-most-once attempt in flight on a link when its run ended by
        // intent: its result is refused from now on, so its effect may have
        // happened, as a replay of the ledger finds too.
        if !tokens.is_empty() {
            let mut sh = self.shard(&run);
            self.forget_attempts(&mut sh, run, |t| tokens.contains(&t.get()));
        }
        for c in &cancels {
            send_cancel(c);
        }
        if !cancels.is_empty() {
            self.pump_remote();
            self.mon.wake.poke();
        }
    }

    /// One of the connection `worker`'s failed attempts was followed by a
    /// success elsewhere; at three it is quarantined (D-034).
    pub(crate) fn remote_mark(&self, worker: u32) {
        if self.serving.mark(worker, self.mono()) {
            self.remote_retired(worker, Verdict::Misbehaving);
        }
    }

    /// The engine is stopping: waiting tasks stay recorded as started and
    /// resume at the next open.
    pub(crate) fn remote_stop(&self) {
        self.serving.drain();
    }
}

/// A task request the engine holds, from its lease being found until its
/// answer is ready (D-087); ended when dropped, so no error, refusal or
/// panic leaves the task's window standing still.
struct Holding<'a> {
    inner: &'a Inner,
    asked: Asked,
}

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        self.asked.end(self.inner.mono());
    }
}

#[cfg(test)]
mod tests {
    use crate::locks::Mutex;
    use std::{
        sync::{Arc, PoisonError},
        time::Duration,
    };

    use super::{OwnedAsk, TaskAnswer, standin, step_error};
    use crate::{
        Engine, Pipeline, Step,
        engine::serving::{Found, TaskSink},
        pipeline::Retry,
        remote::wire::{FailKind, Msg, Status, TaskRef},
    };

    type R = Result<(), Box<dyn std::error::Error>>;

    /// A serving connection that keeps the frames it is sent.
    #[derive(Default)]
    struct Frames(Mutex<Vec<Vec<u8>>>);

    impl TaskSink for Frames {
        fn push(&self, frame: Vec<u8>) -> bool {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(frame);
            true
        }

        fn close(&self) {}
    }

    /// The first task pushed to `f`.
    fn pushed(f: &Frames) -> Result<TaskRef, Box<dyn std::error::Error>> {
        let frames = f.0.lock().unwrap_or_else(PoisonError::into_inner);
        for frame in frames.iter() {
            if let Msg::Task { task, .. } = Msg::decode(frame).map_err(|e| format!("{e:?}"))? {
                return Ok(task);
            }
        }
        Err("no task was pushed".into())
    }

    /// Answers the first probe sent to the new connection `from`: its
    /// worker runs nothing yet.
    fn greet(inner: &super::Inner, from: super::ServerId, f: &Frames) -> R {
        let nonce = {
            let frames = f.0.lock().unwrap_or_else(PoisonError::into_inner);
            let frame = frames.first().ok_or("no probe was sent")?;
            match Msg::decode(frame).map_err(|e| format!("{e:?}"))? {
                Msg::Probe { nonce } => nonce,
                _ => return Err("the first frame is not a probe".into()),
            }
        };
        inner.link_probed(from, nonce, &[]);
        Ok(())
    }

    fn status(a: &TaskAnswer) -> Option<Status> {
        match a {
            TaskAnswer::Ack { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Two copies of one failure report (the first sent on a connection the
    /// worker then gave up on) run at once. The first records the failure;
    /// before it settles the lease, the second finds the lease, then the
    /// step no longer running. It is told the failure is recorded, as a
    /// copy of a completion is.
    #[test]
    fn test_a_failure_copy_racing_its_first_is_told_it_was_recorded() -> R {
        for kind in [FailKind::Permanent, FailKind::Retry] {
            let engine = Engine::builder().memory().inline().serve_any().build()?;
            engine.pipeline(
                Pipeline::new("p")
                    .on("p.in")
                    .step(Step::new("h").retries(Retry::attempts(3))),
            )?;
            let inner = engine.inner();
            let sink = Arc::new(Frames::default());
            let from = inner.serve_open(1, 1, &["h"], None, sink.clone());
            greet(inner, from, &sink)?;
            let _ = engine.emit("p.in", b"")?;
            let t = pushed(&sink)?;
            assert!(inner.serving.started(t.token.get(), t.secret));
            let ask = OwnedAsk::Fail {
                kind,
                reason: "no".to_owned(),
            };
            // The first copy, as `link_task` runs it, up to the record.
            let Found::Held((task, worker)) = inner.serving.find(t.token.get(), t.secret, from)
            else {
                return Err("the task has no lease".into());
            };
            let slot = standin(&task, inner.mono(), worker);
            let first = inner.fail(&task, &slot, &step_error(kind, "no"));
            assert!(first.is_some(), "{kind:?}: the failure was not recorded");
            // The second copy runs now.
            let (second, forged) = inner.link_task(from, &t, &ask);
            assert!(forged.is_none());
            assert_eq!(status(&second), Some(Status::Already), "{kind:?}");
            // The first settles and is answered; a later copy is told too.
            assert_eq!(
                status(&inner.settled(&task, &ask, first)),
                Some(Status::Recorded),
                "{kind:?}"
            );
            assert_eq!(
                status(&inner.link_task(from, &t, &ask).0),
                Some(Status::Already),
                "{kind:?}"
            );
            engine.shutdown(Duration::from_secs(1))?;
        }
        Ok(())
    }

    /// A worker that never asked to hold its task marks its start. Between
    /// the lease being found and the start being noted, the lease lapses:
    /// the request holds it, so it is not probed (D-087). It then passes its
    /// step's timeout and is judged timed out, not started: it may be taken
    /// back without a fence, so the mark is refused and nothing is recorded.
    #[test]
    fn test_a_mark_whose_lease_is_judged_after_it_was_found_is_refused() -> R {
        let engine = Engine::builder().memory().inline().serve_any().build()?;
        engine.pipeline(
            Pipeline::new("p")
                .on("p.in")
                .step(Step::new("h").effect(crate::Effect::AtMostOnce)),
        )?;
        let inner = Arc::clone(engine.inner());
        let sink = Arc::new(Frames::default());
        let from = inner.serve_open(1, 1, &["h"], None, sink.clone());
        greet(&inner, from, &sink)?;
        let _ = engine.emit("p.in", b"")?;
        let t = pushed(&sink)?;
        let token = t.token.get();
        let judged = Arc::new(Mutex::new((0, None)));
        let (i, j) = (Arc::clone(&inner), Arc::clone(&judged));
        *crate::engine::lock(&inner.serving.after_find) = Some(Box::new(move || {
            let lapsed = i.mono() + 60_000;
            let sw = i.serving.sweep(lapsed);
            let asked = sw.probes.len() + sw.judged.len();
            // Past any timeout a step can have.
            let sw = i.serving.sweep(i.mono() + 400 * 86_400_000);
            *j.lock().unwrap_or_else(PoisonError::into_inner) =
                (asked, sw.judged.first().map(|x| (x.verdict, x.started)));
        }));
        let (answer, forged) = inner.link_task(from, &t, &OwnedAsk::EffectStarted);
        assert!(forged.is_none());
        assert_eq!(
            *judged.lock().unwrap_or_else(PoisonError::into_inner),
            (0, Some((crate::Verdict::TimedOut, false)))
        );
        assert_eq!(status(&answer), Some(Status::Refused));
        assert!(inner.serving.task(token).is_none());
        engine.shutdown(Duration::from_secs(1))?;
        Ok(())
    }

    /// A fleet of single-room workers, every task cancelled at once while one
    /// more waits: a connected engine must still be able to read the snapshot.
    #[test]
    fn test_the_snapshot_of_a_large_fleet_still_encodes() -> R {
        let engine = Engine::builder().memory().workers(1).serve_any().build()?;
        engine.pipeline(Pipeline::new("p").on("p.in").step(Step::new("h")))?;
        let inner = engine.inner();
        const N: usize = 1_000;
        for i in 0..N {
            let name = format!("ab12-{i}-1");
            let _ = inner.serve_open(1, 1, &["h"], Some(&name), Arc::new(Frames::default()));
        }
        let runs = (0..=N)
            .map(|_| engine.emit("p.in", b"").map(|e| e.runs[0]))
            .collect::<Result<Vec<_>, _>>()?;
        for r in &runs[..N] {
            engine.cancel(*r)?;
        }
        let s = engine.monitor().snapshot()?;
        let rooms = s
            .health
            .iter()
            .find(|h| h.component == "remote rooms")
            .ok_or("no part")?;
        println!("queued {}, detail {} bytes", s.queued, rooms.detail.len());
        let r = crate::remote::view::encode_snapshot(&s)
            .map(|b| b.len())
            .map_err(|e| e.reason);
        engine.shutdown(Duration::from_secs(1))?;
        assert!(r.is_ok(), "{r:?}");
        Ok(())
    }

    /// Every task pushed to `f` so far, in order.
    #[cfg(not(events_io_loom))]
    fn tasks(f: &Frames) -> Result<Vec<TaskRef>, Box<dyn std::error::Error>> {
        let frames = f.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::new();
        for frame in frames.iter() {
            if let Msg::Task { task, .. } = Msg::decode(frame).map_err(|e| format!("{e:?}"))? {
                out.push(task);
            }
        }
        Ok(out)
    }

    /// A remote worker runs the release of a cancelled trip, and the
    /// payment succeeds meanwhile, so its refund comes first in the order.
    /// An older version opens the directory and starts the refund too. At
    /// the next open the refund goes on, first in the order, and the
    /// release waits again, though its remote attempt still runs: that
    /// attempt's result comes from a life whose leases are gone, and is
    /// refused, not taken for another attempt; the release is sent again,
    /// once the refund is done, never beside it. A compensation runs at
    /// least once, under its idempotency key.
    #[test]
    #[cfg(not(events_io_loom))]
    fn test_a_late_result_of_a_remote_undo_put_back_is_refused_and_the_undo_runs_in_its_turn() -> R
    {
        use crate::engine::alone_tests::kill;
        let dir = crate::ledger::tests::TempDir::new("remote-put-back");
        let open = || -> Result<Engine, Box<dyn std::error::Error>> {
            let e = crate::ledger::tests::reopened(|| {
                Engine::builder()
                    .dir(dir.path())
                    .workers(2)
                    .serve_any()
                    .build()
            })?;
            e.handler("reserve", |_| Ok(()))?;
            e.pipeline(
                Pipeline::new("trip")
                    .on("go")
                    .compensate_on_cancel(true)
                    .step(Step::new("reserve").compensate("release"))
                    .step(
                        Step::new("pay")
                            .after(["reserve"])
                            .effect(crate::Effect::AtMostOnce)
                            .compensate("refund"),
                    ),
            )?;
            Ok(e)
        };
        let wait = |what: &str, mut cond: Box<dyn FnMut() -> bool + '_>| -> R {
            let until = std::time::Instant::now() + Duration::from_secs(20);
            while !cond() {
                if std::time::Instant::now() > until {
                    return Err(format!("timed out waiting for {what}").into());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        };
        let ask = |inner: &super::Inner, from, t: &TaskRef, a: OwnedAsk| {
            status(&inner.link_task(from, t, &a).0)
        };
        let compensated = || OwnedAsk::Compensated { micros: 1 };
        let e = open()?;
        let inner = Arc::clone(e.inner());
        let sink = Arc::new(Frames::default());
        let from = inner.serve_open(1, 4, &["pay", "release", "refund"], None, sink.clone());
        greet(&inner, from, &sink)?;
        let run = e.emit("go", b"")?.runs[0];
        wait(
            "the payment",
            Box::new(|| tasks(&sink).is_ok_and(|t| t.len() == 1)),
        )?;
        let pay = tasks(&sink)?[0];
        assert_eq!(ask(&inner, from, &pay, OwnedAsk::Hold), None);
        assert_eq!(
            ask(&inner, from, &pay, OwnedAsk::EffectStarted),
            Some(Status::Recorded)
        );
        e.cancel(run)?;
        wait(
            "the release",
            Box::new(|| tasks(&sink).is_ok_and(|t| t.len() == 2)),
        )?;
        let release = tasks(&sink)?[1];
        let _ = ask(&inner, from, &release, OwnedAsk::Hold);
        let done = OwnedAsk::Complete {
            output: None,
            emits: Vec::new(),
            micros: 1,
        };
        assert_eq!(ask(&inner, from, &pay, done), Some(Status::Recorded));
        let refund = release.step + 1;
        let older =
            crate::id::Token::from_u64((u64::from(inner.ledger.epoch()) + 1) << 32 | (1 << 31) | 1);
        let t = inner
            .ledger
            .submit(&[crate::ledger::entry::Entry::TaskStarted {
                run,
                step: refund,
                attempt: 1,
                token: older,
                worker: 0,
                at_ms: 0,
            }])?;
        inner.ledger.wait(t)?;
        drop(inner);
        kill(e, &[])?;

        let e = open()?;
        let inner = Arc::clone(e.inner());
        let sink = Arc::new(Frames::default());
        let from = inner.serve_open(1, 4, &["release", "refund"], None, sink.clone());
        greet(&inner, from, &sink)?;
        wait(
            "the refund",
            Box::new(|| tasks(&sink).is_ok_and(|t| !t.is_empty())),
        )?;
        std::thread::sleep(Duration::from_millis(300));
        let sent = tasks(&sink)?;
        assert_eq!(
            sent.iter().map(|t| t.step).collect::<Vec<_>>(),
            [refund],
            "sent beside the refund"
        );
        // The release's attempt from the life before ends now.
        assert_eq!(
            ask(&inner, from, &release, compensated()),
            Some(Status::Refused)
        );
        let undone = |e: &Engine| -> Result<bool, Box<dyn std::error::Error>> {
            Ok(e.monitor().run(run)?.is_some_and(|d| {
                d.steps.iter().any(|s| {
                    s.compensation && s.name == "reserve" && s.state == crate::StepStatus::Done
                })
            }))
        };
        assert!(!undone(&e)?, "the refused result was taken");
        assert_eq!(
            tasks(&sink)?.len(),
            1,
            "the release was sent beside the refund"
        );
        let _ = ask(&inner, from, &sent[0], OwnedAsk::Hold);
        assert_eq!(
            ask(&inner, from, &sent[0], compensated()),
            Some(Status::Recorded)
        );
        wait(
            "the release again",
            Box::new(|| tasks(&sink).is_ok_and(|t| t.len() == 2)),
        )?;
        let again = tasks(&sink)?[1];
        assert_eq!(again.step, release.step);
        assert_ne!(again.token, release.token);
        let _ = ask(&inner, from, &again, OwnedAsk::Hold);
        assert_eq!(
            ask(&inner, from, &again, compensated()),
            Some(Status::Recorded)
        );
        wait(
            "the end",
            Box::new(|| {
                e.monitor()
                    .run(run)
                    .is_ok_and(|d| d.is_some_and(|d| d.status == crate::RunStatus::Cancelled))
            }),
        )?;
        drop(inner);
        e.shutdown(Duration::from_secs(5))?;
        Ok(())
    }
}
