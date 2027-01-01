//! The link between the engine core and its peers (PLAN-0.6 section 2,
//! D-066).
//!
//! A peer is whatever emits events or runs tasks: the local runner's worker
//! threads today, remote processes from 0.6.0 on. It reaches the core only
//! through [`ToCore`], one method per message of the remote protocol, and the
//! core hands it tasks only through [`ToPeer`]. In a single node both sides
//! are in one process and every call is a plain function call: a cluster of
//! one over an in-process link (WASP W-36), so the path a remote worker takes
//! is the path every local step takes.

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::Instant,
};

use super::{
    Accept, Holds, Inner, MonitorEvent,
    ctx::{self, Ctx, FollowUp, Task, panic_message},
    monitor::WorkerSlot,
    queue::Queue,
};
use crate::{
    Emitted, StepError,
    error::{CtxError, EmitError},
    pipeline::Effect,
};

/// What a peer may ask of the core. Each method is one request of the
/// remote protocol and its reply; the in-process link is the core itself.
///
/// Task methods take the task the peer was given and the worker it runs on,
/// which the core checks against what it recorded (the token fences stale
/// attempts).
pub(super) trait ToCore: Send + Sync {
    /// Records an event and starts its runs.
    fn emit(&self, a: &Accept<'_>) -> Result<Emitted, EmitError>;

    /// Whether the task still holds its step, and whether its run is live.
    /// A task whose run went to the dead-letter queue while it waited is
    /// recorded by the core as not run, and no longer holds its step.
    fn hold(&self, task: &Task, worker: &WorkerSlot) -> (bool, bool);

    /// Records, durably, that an at-most-once step's effect is starting.
    /// False if the task no longer holds its step, its run went to the
    /// dead-letter queue meanwhile (it is recorded as not run), or nothing
    /// could be recorded: the handler must not run.
    fn effect_started(&self, task: &Task, worker: &WorkerSlot) -> bool;

    /// Records a checkpoint, durably; its sequence number.
    fn checkpoint(&self, task: &Task, worker: &WorkerSlot, state: &[u8]) -> Result<u64, CtxError>;

    /// A sub-task's output, if one was recorded since the task was sent.
    fn subtask_recorded(&self, task: &Task, name: &str) -> Result<Option<Arc<[u8]>>, CtxError>;

    /// Records a sub-task's output, durably; the output kept.
    fn subtask_done(&self, task: &Task, name: &str, output: Vec<u8>)
    -> Result<Arc<[u8]>, CtxError>;

    /// Records a step's completion.
    fn complete(
        &self,
        task: &Task,
        worker: &WorkerSlot,
        output: Option<&[u8]>,
        emits: &[FollowUp],
        micros: u64,
    );

    /// Records a compensation's completion.
    fn compensated(&self, task: &Task, worker: &WorkerSlot, micros: u64);

    /// Records a failed attempt.
    fn fail(&self, task: &Task, worker: &WorkerSlot, err: &StepError);

    /// Records that the step's condition is false.
    fn skip(&self, task: &Task);

    /// A monitor event a step raised (a refused HTTP destination). Only
    /// the HTTP step raises one today.
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    fn event(&self, event: MonitorEvent);

    /// The peer's monotonic clock, in milliseconds, for its leases.
    fn mono(&self) -> u64;

    /// The condition or handler of `task` starts on `worker`: a durable
    /// engine notes the step in the worker's slot of its slot file
    /// (D-088). Nothing for a peer in another process, which cannot end
    /// the engine's.
    fn handler_starts(&self, _task: &Task, _worker: &WorkerSlot) {}

    /// The condition or handler of `task` returned or panicked: its slot
    /// is cleared, before the result is recorded.
    fn handler_ended(&self, _task: &Task, _worker: &WorkerSlot) {}

    /// The condition of at-most-once `task` passed, and its effect record
    /// is about to be flushed: a durable engine empties the worker's slot
    /// for that wait, keeping a marked suspect's mark, so a death there is
    /// not counted against a step whose handler has not run. The slot is
    /// written again before the handler ([`handler_starts`](Self::handler_starts)).
    fn effect_waits(&self, _task: &Task, _worker: &WorkerSlot) {}
}

/// How the core hands a task to a peer.
pub(super) trait ToPeer: Send + Sync {
    /// Sends a task to be run.
    fn deliver(&self, task: Task);
}

/// The local runner: its workers take tasks from this queue.
impl ToPeer for Queue<Task> {
    fn deliver(&self, task: Task) {
        self.push(task);
    }
}

/// The in-process link: the core answers its own peers directly.
impl ToCore for Inner {
    fn emit(&self, a: &Accept<'_>) -> Result<Emitted, EmitError> {
        self.accept(a, None)
    }

    fn hold(&self, task: &Task, worker: &WorkerSlot) -> (bool, bool) {
        let holds = self.holds(task, worker) == Holds::Yes;
        (holds, holds)
    }

    fn effect_started(&self, task: &Task, worker: &WorkerSlot) -> bool {
        self.mark_effect(task, worker) == Holds::Yes
    }

    fn checkpoint(&self, task: &Task, worker: &WorkerSlot, state: &[u8]) -> Result<u64, CtxError> {
        Inner::checkpoint(self, task, worker, state)
    }

    fn subtask_recorded(&self, task: &Task, name: &str) -> Result<Option<Arc<[u8]>>, CtxError> {
        Inner::subtask_recorded(self, task, name)
    }

    fn subtask_done(
        &self,
        task: &Task,
        name: &str,
        output: Vec<u8>,
    ) -> Result<Arc<[u8]>, CtxError> {
        Inner::subtask_done(self, task, name, output)
    }

    fn complete(
        &self,
        task: &Task,
        worker: &WorkerSlot,
        output: Option<&[u8]>,
        emits: &[FollowUp],
        micros: u64,
    ) {
        Inner::complete(self, task, worker, output, emits, micros);
    }

    fn compensated(&self, task: &Task, worker: &WorkerSlot, micros: u64) {
        Inner::compensated(self, task, worker, micros);
    }

    fn fail(&self, task: &Task, worker: &WorkerSlot, err: &StepError) {
        Inner::fail(self, task, worker, err);
    }

    fn skip(&self, task: &Task) {
        Inner::skip(self, task);
    }

    fn event(&self, event: MonitorEvent) {
        self.publish(|| event);
    }

    fn mono(&self) -> u64 {
        Inner::mono(self)
    }

    fn handler_starts(&self, task: &Task, worker: &WorkerSlot) {
        self.slot_set(task, worker);
    }

    fn handler_ended(&self, task: &Task, worker: &WorkerSlot) {
        self.slot_clear(task, worker);
    }

    fn effect_waits(&self, task: &Task, worker: &WorkerSlot) {
        self.slot_pause(task, worker);
    }
}

/// Runs one task on a peer and reports its result to the core. A task that
/// no longer holds its step is dropped without running its handler. So is
/// one whose run went to the dead-letter queue while it waited: the core
/// records it as not run when it asks to hold its step.
pub(super) fn execute(core: &dyn ToCore, task: &Task, slot: &WorkerSlot) {
    match asking(core, slot, || core.hold(task, slot)) {
        (true, true) => {}
        // Only an engine before 0.7.3 on the other end of a link answers so:
        // it leaves the record to its worker, and a replay that comes before
        // this failure does is ended by it. Without the failure the step
        // would stay started, with nobody running it.
        (true, false) => {
            asking(core, slot, || {
                core.fail(
                    task,
                    slot,
                    &StepError::permanent(
                        "not run: the run went to the dead-letter queue while this step waited",
                    ),
                );
            });
            return;
        }
        (false, _) => return,
    }
    // The condition is the application's code too: it runs inside the
    // slot (D-088).
    starts(core, task, slot);
    if let Some(c) = &task.spec.steps[usize::from(task.step)].when {
        let check = ctx::Check::new(task);
        match catch_unwind(AssertUnwindSafe(|| check.passes(c, task.check.as_ref()))) {
            Ok(true) => {}
            Ok(false) => {
                ended(core, task, slot);
                asking(core, slot, || core.skip(task));
                return;
            }
            Err(p) => {
                ended(core, task, slot);
                let reason = format!("the step's condition panicked: {}", panic_message(&*p));
                asking(core, slot, || {
                    core.fail(task, slot, &StepError::retry(reason))
                });
                return;
            }
        }
    }
    let at_most_once = task.spec.steps[usize::from(task.step)].effect == Effect::AtMostOnce;
    if at_most_once {
        // Only the time in the condition and the handler is watched: the
        // slot is empty while the effect record is flushed, and written
        // again before the handler.
        slot.leave();
        core.effect_waits(task, slot);
        if !asking(core, slot, || core.effect_started(task, slot)) {
            ended(core, task, slot);
            return;
        }
        starts(core, task, slot);
        // Taken away since the mark was recorded: fenced by the monitor
        // here, or on a connected worker by a cancel or a lease that lapsed
        // while the answer came. Its letter says the effect may have
        // happened; the handler must not make it now.
        if !slot.holds(task.token.get()) {
            ended(core, task, slot);
            return;
        }
    }
    let started = Instant::now();
    let mut ctx = Ctx::new(task, core, slot);
    let result = catch_unwind(AssertUnwindSafe(|| (task.handler)(&mut ctx)));
    ended(core, task, slot);
    let outcome = match result {
        Ok(Ok(())) => Ok((ctx.output.take(), std::mem::take(&mut ctx.emits))),
        Ok(Err(e)) => Err(e),
        // A handler that panicked may have had its effect.
        Err(p) if at_most_once => Err(StepError::unknown(format!(
            "the handler panicked: {}",
            panic_message(&*p)
        ))),
        Err(p) => Err(StepError::retry(panic_message(&*p))),
    };
    drop(ctx);
    let micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let _asking = Asking::new(core, slot);
    match outcome {
        Ok(_) if task.spec.steps[usize::from(task.step)].undoes.is_some() => {
            core.compensated(task, slot, micros);
        }
        Ok((output, emits)) => core.complete(task, slot, output.as_deref(), &emits, micros),
        Err(e) => core.fail(task, slot, &e),
    }
}

/// The condition or the handler of `task` is about to run.
fn starts(core: &dyn ToCore, task: &Task, slot: &WorkerSlot) {
    slot.enter(task.token.get());
    core.handler_starts(task, slot);
}

/// It returned or panicked; its result is not recorded yet.
fn ended(core: &dyn ToCore, task: &Task, slot: &WorkerSlot) {
    slot.leave();
    core.handler_ended(task, slot);
}

/// A request the worker waits on, counted on its slot from before it goes
/// out until its answer is back: the time is the engine's, not the
/// handler's, so the task's heartbeat window stands still (D-087). Ended
/// when dropped, so an error or a panic cannot leave it held. The inline
/// runner's slot (number 0) is not counted: nothing judges its tasks.
pub(super) struct Asking<'a> {
    core: &'a dyn ToCore,
    slot: Option<&'a WorkerSlot>,
}

impl<'a> Asking<'a> {
    pub(super) fn new(core: &'a dyn ToCore, slot: &'a WorkerSlot) -> Self {
        let slot = (slot.id != 0).then_some(slot);
        if let Some(s) = slot {
            s.asks.begin();
        }
        Self { core, slot }
    }
}

impl Drop for Asking<'_> {
    fn drop(&mut self) {
        if let Some(s) = self.slot {
            s.asks.end(self.core.mono());
        }
    }
}

/// Runs `f`, a request to the core, as an [`Asking`].
pub(super) fn asking<T>(core: &dyn ToCore, slot: &WorkerSlot, f: impl FnOnce() -> T) -> T {
    let _asking = Asking::new(core, slot);
    f()
}

#[cfg(test)]
pub(super) mod tests {
    use crate::locks::Mutex;

    use super::*;
    use crate::{Condition, Engine, Pipeline, Step};

    type R = Result<(), Box<dyn std::error::Error>>;

    /// The in-process link, with every message a peer sends written down.
    pub(in crate::engine) struct Recorder<'a> {
        core: &'a Inner,
        said: Mutex<Vec<&'static str>>,
        /// A slot fenced once the effect mark is answered: a cancel, or a
        /// lease that lapsed, while the answer came back.
        cut: Option<&'a WorkerSlot>,
        /// Done once, just before the message it names reaches the core.
        before: Mutex<Option<Before<'a>>>,
    }

    type Before<'a> = (&'static str, Box<dyn FnOnce() + Send + 'a>);

    impl<'a> Recorder<'a> {
        pub(in crate::engine) fn new(core: &'a Inner) -> Self {
            Self {
                core,
                said: Mutex::default(),
                cut: None,
                before: Mutex::default(),
            }
        }

        fn say(&self, what: &'static str) {
            self.said
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(what);
            let f = self
                .before
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take_if(|(at, _)| *at == what);
            if let Some((_, f)) = f {
                f();
            }
        }

        /// Does `f` once, just before the next message `at` reaches the core:
        /// something that comes between two of the peer's messages.
        #[cfg(not(events_io_loom))]
        pub(in crate::engine) fn before(&self, at: &'static str, f: impl FnOnce() + Send + 'a) {
            *self
                .before
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((at, Box::new(f)));
        }

        pub(in crate::engine) fn said(&self) -> Vec<&'static str> {
            self.said
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }
    }

    impl ToCore for Recorder<'_> {
        fn emit(&self, a: &Accept<'_>) -> Result<Emitted, EmitError> {
            self.say("emit");
            self.core.emit(a)
        }
        fn hold(&self, task: &Task, worker: &WorkerSlot) -> (bool, bool) {
            self.say("hold");
            self.core.hold(task, worker)
        }
        fn effect_started(&self, task: &Task, worker: &WorkerSlot) -> bool {
            self.say("effect_started");
            let marked = ToCore::effect_started(self.core, task, worker);
            if let Some(s) = self.cut {
                s.fence(task.token.get());
            }
            marked
        }
        fn checkpoint(
            &self,
            task: &Task,
            worker: &WorkerSlot,
            state: &[u8],
        ) -> Result<u64, CtxError> {
            self.say("checkpoint");
            ToCore::checkpoint(self.core, task, worker, state)
        }
        fn subtask_recorded(&self, task: &Task, name: &str) -> Result<Option<Arc<[u8]>>, CtxError> {
            self.say("subtask_recorded");
            ToCore::subtask_recorded(self.core, task, name)
        }
        fn subtask_done(
            &self,
            task: &Task,
            name: &str,
            output: Vec<u8>,
        ) -> Result<Arc<[u8]>, CtxError> {
            self.say("subtask_done");
            ToCore::subtask_done(self.core, task, name, output)
        }
        fn complete(
            &self,
            task: &Task,
            worker: &WorkerSlot,
            output: Option<&[u8]>,
            emits: &[FollowUp],
            micros: u64,
        ) {
            self.say("complete");
            ToCore::complete(self.core, task, worker, output, emits, micros);
        }
        fn compensated(&self, task: &Task, worker: &WorkerSlot, micros: u64) {
            self.say("compensated");
            ToCore::compensated(self.core, task, worker, micros);
        }
        fn fail(&self, task: &Task, worker: &WorkerSlot, err: &StepError) {
            self.say("fail");
            ToCore::fail(self.core, task, worker, err);
        }
        fn skip(&self, task: &Task) {
            self.say("skip");
            ToCore::skip(self.core, task);
        }
        fn event(&self, event: MonitorEvent) {
            self.say("event");
            ToCore::event(self.core, event);
        }
        fn mono(&self) -> u64 {
            ToCore::mono(self.core)
        }
    }

    /// Emits `topic` through the recorder, then runs the one task it makes
    /// through the recorder too, as a worker would: what the peer said, in
    /// order.
    fn run_one(
        engine: &Engine,
        topic: &str,
    ) -> Result<Vec<&'static str>, Box<dyn std::error::Error>> {
        let inner = engine.inner();
        let rec = Recorder::new(inner);
        rec.emit(&Accept {
            topic,
            payload: b"in",
            key: None,
            headers: Vec::new(),
            strict: true,
            capacity: true,
            cron: None,
        })?;
        let task = inner.queue.try_pop().ok_or("no task was delivered")?;
        let slot = WorkerSlot::new(0);
        slot.take_bare(task.token.get(), ToCore::mono(&**inner), 0);
        execute(&rec, &task, &slot);
        slot.release(task.token.get());
        Ok(rec.said())
    }

    fn engine() -> Result<Engine, Box<dyn std::error::Error>> {
        let engine = Engine::builder().inline().build()?;
        engine.handler("ok", |ctx| ctx.set_output(b"out").map_err(StepError::from))?;
        engine.handler("work", |ctx| {
            ctx.checkpoint(b"half")?;
            ctx.subtask("part", |_| Ok(b"p".to_vec()))?;
            Ok(())
        })?;
        engine.handler("bad", |_| Err(StepError::retry("not yet")))?;
        engine.pipeline(Pipeline::new("plain").on("t.plain").step(Step::new("ok")))?;
        engine.pipeline(
            Pipeline::new("once")
                .on("t.once")
                .step(Step::new("work").effect(Effect::AtMostOnce)),
        )?;
        engine.pipeline(
            Pipeline::new("skipped")
                .on("t.skip")
                .step(Step::new("ok").when(Condition::header("tier").exists())),
        )?;
        engine.pipeline(Pipeline::new("failing").on("t.bad").step(Step::new("bad")))?;
        engine.pipeline(
            Pipeline::new("working")
                .on("t.work")
                .step(Step::new("work")),
        )?;
        Ok(engine)
    }

    #[test]
    fn test_each_outcome_crosses_the_link_in_protocol_order() -> R {
        let engine = engine()?;
        assert_eq!(run_one(&engine, "t.plain")?, ["emit", "hold", "complete"]);
        // The effect is recorded before the handler runs: the handler's
        // checkpoint comes after the mark.
        assert_eq!(
            run_one(&engine, "t.once")?,
            [
                "emit",
                "hold",
                "effect_started",
                "checkpoint",
                "subtask_recorded",
                "subtask_done",
                "complete"
            ]
        );
        assert_eq!(run_one(&engine, "t.skip")?, ["emit", "hold", "skip"]);
        assert_eq!(run_one(&engine, "t.bad")?, ["emit", "hold", "fail"]);
        assert_eq!(
            run_one(&engine, "t.work")?,
            [
                "emit",
                "hold",
                "checkpoint",
                "subtask_recorded",
                "subtask_done",
                "complete"
            ]
        );
        Ok(())
    }

    #[test]
    fn test_a_stale_task_says_nothing_after_hold() -> R {
        let engine = engine()?;
        let inner = engine.inner();
        engine.emit_with("t.plain", b"").strict().send()?;
        let task = inner.queue.try_pop().ok_or("no task")?;
        // Run it once through the core; the copy is now stale.
        inner.run_inline(&task);
        let rec = Recorder::new(inner);
        execute(&rec, &task, &WorkerSlot::new(0));
        assert_eq!(rec.said(), ["hold"]);
        Ok(())
    }

    /// The task is taken away while the answer to its effect mark comes
    /// back (on a connected worker, a cancel or a lease that lapsed): the
    /// handler does not start, and nothing more is said.
    #[test]
    fn test_an_at_most_once_task_taken_away_after_its_mark_never_starts() -> R {
        let engine = engine()?;
        let inner = engine.inner();
        let slot = WorkerSlot::new(0);
        let rec = Recorder {
            cut: Some(&slot),
            ..Recorder::new(inner)
        };
        rec.emit(&Accept {
            topic: "t.once",
            payload: b"in",
            key: None,
            headers: Vec::new(),
            strict: true,
            capacity: true,
            cron: None,
        })?;
        let task = inner.queue.try_pop().ok_or("no task was delivered")?;
        slot.take_bare(task.token.get(), ToCore::mono(&**inner), 0);
        execute(&rec, &task, &slot);
        assert_eq!(rec.said(), ["emit", "hold", "effect_started"]);
        Ok(())
    }
}
