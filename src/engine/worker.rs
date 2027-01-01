//! The worker side of a connected engine (D-072, feature `remote`): the
//! handlers a connected process registers are served to the engine that
//! owns the ledger, which pushes their tasks over the link.
//!
//! A pushed task is rebuilt here as the same [`Task`] a local worker takes,
//! with this process's handler, and run by the same `execute` through a
//! [`ToCore`] that is the link: each call is one request, answered once the
//! engine has made it durable. The step's condition was checked by the
//! engine before it sent the task (conditions are the engine's), so the
//! definitions kept here have none.
//!
//! Leases (PLAN-0.6 section 5.2): a task's lease belongs to its token and
//! secret, not to a connection. While the handler heartbeats, a timer sends
//! the engine a `Heartbeat` for it each round, then a `Ping`; the `Pong`
//! proves the heartbeats arrived, and renews the lease here from when the
//! ping went out. A task whose lease could not be renewed for its length (a
//! split, or a handler that stopped heartbeating) is fenced here, as the
//! engine fences it there: `Ctx::is_fenced` turns true and its result is
//! dropped. A result is sent again on each new connection until the engine
//! answers it, or until the task is fenced here.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use super::{
    Accept, MonitorEvent,
    ctx::{ErrorKind, FollowUp, HandlerFn, Task},
    link::{ToCore, asking, execute},
    monitor::WorkerSlot,
    queue::Queue,
    rounds::Rounds,
};
use crate::locks::{Mutex, MutexGuard};
use crate::{
    Emitted, IdempotencyKey, StepError,
    core::Event,
    error::{CtxError, EmitError},
    id::EventId,
    pipeline::Spec,
    remote::{
        client::{Client, ClientError, Reply, Served, WORKER_PING},
        wire::{FailKind, Msg, Status, TaskRef},
    },
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The longest wait between two rounds of the heartbeat timer.
const ROUND_MAX: Duration = Duration::from_secs(1);

/// The shortest.
const ROUND_MIN: Duration = Duration::from_millis(10);

/// Definitions by pipeline and version.
type Specs = HashMap<(Box<str>, u32), Arc<Spec>>;

/// A task as the engine pushed it, with its definition looked up.
struct Pushed {
    task: TaskRef,
    attempt: u32,
    key_step: u16,
    version: u32,
    /// `None` when this process has no definition of the version (the
    /// engine sends it with the first task of each version).
    spec: Option<Arc<Spec>>,
    event: EventId,
    topic: Box<str>,
    headers: Vec<(Box<str>, Box<[u8]>)>,
    payload: Arc<[u8]>,
    outputs: Vec<(u16, Arc<[u8]>)>,
    resume: Option<(u64, Arc<[u8]>)>,
    subtasks: Vec<(Box<str>, Arc<[u8]>)>,
    lease_ms: u64,
}

/// A task running here, as the heartbeat timer sees it.
struct Running {
    task: TaskRef,
    slot: Arc<WorkerSlot>,
    lease_ms: u64,
    /// When the lease was last renewed (the engine heard from the task).
    renewed: u64,
    /// The handler's last heartbeat that was sent to the engine.
    beat_sent: u64,
}

/// A probe's answer: every task whose handler is still inside it, fenced
/// here or not. This worker fences a task itself once its lease lapses
/// unrenewed, on the same clock the engine probes on, so a stuck handler's
/// slot may already be fenced when the probe comes; the handler is still
/// stuck in the task, which is what `Frozen` means.
fn probed(held: &Held<Running>) -> Vec<crate::Token> {
    held.running.values().map(|r| r.task.token).collect()
}

/// The most cancelled tokens kept for tasks that had not started.
const CANCELLED_MAX: usize = 1024;

/// The tasks running here, and the tokens cancelled before their task
/// started. Kept under one lock, so a cancel that races a task's start is
/// never lost: either the task starts first and the cancel fences it, or
/// the cancel comes first and the task never starts.
struct Held<R> {
    running: HashMap<u64, R>,
    cancelled: VecDeque<u64>,
}

impl<R> Held<R> {
    fn new() -> Self {
        Self {
            running: HashMap::new(),
            cancelled: VecDeque::new(),
        }
    }

    /// Starts the task `token`; `false` (and the token forgotten) when it
    /// was cancelled first.
    fn start(&mut self, token: u64, r: R) -> bool {
        if let Some(i) = self.cancelled.iter().position(|t| *t == token) {
            self.cancelled.remove(i);
            return false;
        }
        self.running.insert(token, r);
        true
    }

    /// Cancels the task `token`: its entry if it runs; otherwise the token is
    /// kept (the most recent [`CANCELLED_MAX`]), in case its task is still
    /// queued. Tokens are never reused, so one kept for a task that already
    /// ended stops nothing.
    fn cancel(&mut self, token: u64) -> Option<&R> {
        if !self.running.contains_key(&token) {
            if self.cancelled.len() >= CANCELLED_MAX {
                self.cancelled.pop_front();
            }
            self.cancelled.push_back(token);
        }
        self.running.get(&token)
    }
}

/// The pings in flight, and the tasks whose heartbeats each one covers.
struct Ping {
    nonce: u64,
    at: u64,
    tokens: Vec<u64>,
}

/// A connected engine's worker.
pub(crate) struct Worker {
    /// Itself, for the client's calls.
    me: std::sync::Weak<Self>,
    client: Arc<Client>,
    capacity: u32,
    /// The instance a supervisor started this process as, from
    /// `EVENTS_IO_INSTANCE`; sent with every `Serve`.
    instance: Option<String>,
    handlers: Mutex<HashMap<Arc<str>, HandlerFn>>,
    /// Held while the engine is told what is served, so the last word is
    /// the whole list. Lock order: this, then `handlers`.
    telling: Mutex<()>,
    /// The definitions the engine sent, by pipeline and version.
    specs: Mutex<Specs>,
    queue: Queue<Pushed>,
    running: Mutex<Held<Running>>,
    pings: Mutex<VecDeque<Ping>>,
    next_ping: AtomicU64,
    /// What the heartbeat thread sleeps on between its rounds.
    rounds: Rounds,
    threads: Mutex<Vec<JoinHandle<()>>>,
    started: AtomicBool,
    epoch: Instant,
    /// Added to its clock, as Windows adds a sleep, for the tests.
    #[cfg(test)]
    skew: AtomicU64,
}

/// Where the client hands the worker its tasks and pongs.
struct ToWorker(std::sync::Weak<Worker>);

impl Served for ToWorker {
    fn task(&self, msg: &Msg<'_>) {
        if let Some(w) = self.0.upgrade() {
            w.pushed(msg);
        }
    }

    fn pong(&self, nonce: u64) {
        if let Some(w) = self.0.upgrade() {
            w.pong(nonce);
        }
    }

    fn probe(&self, nonce: u64) {
        if let Some(w) = self.0.upgrade() {
            w.probe(nonce);
        }
    }

    fn cancel(&self, task: &TaskRef) {
        if let Some(w) = self.0.upgrade() {
            w.cancel(task);
        }
    }
}

impl Worker {
    pub(crate) fn new(client: Arc<Client>, capacity: u32) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            client,
            capacity: capacity.max(1),
            instance: crate::remote::supervisor::instance_of_env(),
            handlers: Mutex::new(HashMap::new()),
            telling: Mutex::new(()),
            specs: Mutex::new(HashMap::new()),
            queue: Queue::new(),
            running: Mutex::new(Held::new()),
            pings: Mutex::new(VecDeque::new()),
            next_ping: AtomicU64::new(0),
            rounds: Rounds::new(),
            threads: Mutex::new(Vec::new()),
            started: AtomicBool::new(false),
            epoch: Instant::now(),
            #[cfg(test)]
            skew: AtomicU64::new(0),
        })
    }

    /// Monotonic milliseconds since the worker was made.
    fn mono(&self) -> u64 {
        let mono = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        #[cfg(test)]
        let mono = mono.saturating_add(self.skew.load(Ordering::Acquire));
        mono
    }

    /// Moves its clock on by `ms` at once, as Windows' does over a sleep,
    /// for the tests.
    #[cfg(test)]
    pub(crate) fn jump(&self, ms: u64) {
        self.skew.fetch_add(ms, Ordering::AcqRel);
        self.rounds.wake();
    }

    /// Serves `name` with `f` from now on. The first handler starts the
    /// worker's threads; each one restates to the engine what is served.
    /// `false` if the name is taken.
    pub(crate) fn add(self: &Arc<Self>, name: &str, f: HandlerFn) -> std::io::Result<bool> {
        {
            let mut h = lock(&self.handlers);
            if h.contains_key(name) {
                return Ok(false);
            }
            h.insert(name.into(), f);
        }
        if !self.started.swap(true, Ordering::AcqRel) {
            self.start()?;
        }
        let to: Arc<dyn Served> = Arc::new(ToWorker(self.me.clone()));
        let _telling = lock(&self.telling);
        let mut names: Vec<String> = lock(&self.handlers).keys().map(|k| k.to_string()).collect();
        names.sort();
        self.client
            .serve_as(self.capacity, names, self.instance.clone(), to);
        Ok(true)
    }

    fn start(self: &Arc<Self>) -> std::io::Result<()> {
        let mut threads = lock(&self.threads);
        for n in 0..self.capacity {
            let w = Arc::clone(self);
            let slot = Arc::new(WorkerSlot::new(n + 1));
            threads.push(
                std::thread::Builder::new()
                    .name(format!("events-io-remote-worker-{n}"))
                    .spawn(move || {
                        while let Some(p) = w.queue.pop() {
                            w.run(p, &slot);
                            w.queue.done();
                        }
                    })?,
            );
        }
        let w = Arc::clone(self);
        threads.push(
            std::thread::Builder::new()
                .name("events-io-remote-heartbeat".to_owned())
                .spawn(move || w.beat_loop())?,
        );
        Ok(())
    }

    /// A task the engine pushed: its definition kept (it comes once per
    /// connection and version, ahead of the tasks that need it), and the
    /// task queued for a worker thread.
    fn pushed(&self, msg: &Msg<'_>) {
        let Msg::Task {
            task,
            attempt,
            key_step,
            pipeline,
            version,
            spec,
            event,
            topic,
            headers,
            payload,
            outputs,
            resume,
            subtasks,
            lease_ms,
        } = msg
        else {
            return;
        };
        let spec = {
            let mut specs = lock(&self.specs);
            if let Some(bytes) = spec
                && let Ok(mut s) = Spec::decode(pipeline, bytes)
            {
                // The engine checked every condition before sending.
                for step in &mut s.steps {
                    step.when = None;
                }
                specs.insert(((*pipeline).into(), *version), Arc::new(s));
            }
            specs.get(&(Box::from(*pipeline), *version)).cloned()
        };
        self.queue.push(Pushed {
            task: *task,
            attempt: *attempt,
            key_step: *key_step,
            version: *version,
            spec,
            event: *event,
            topic: (*topic).into(),
            headers: headers
                .iter()
                .map(|(n, v)| (Box::from(*n), Box::from(*v)))
                .collect(),
            payload: Arc::from(*payload),
            outputs: outputs.iter().map(|(i, o)| (*i, Arc::from(*o))).collect(),
            resume: resume.map(|(s, b)| (s, Arc::from(b))),
            subtasks: subtasks
                .iter()
                .map(|(n, o)| (Box::from(*n), Arc::from(*o)))
                .collect(),
            lease_ms: u64::from(*lease_ms),
        });
    }

    /// Runs one pushed task on a worker thread.
    fn run(&self, p: Pushed, slot: &Arc<WorkerSlot>) {
        let link = OnLink {
            worker: self,
            task: p.task,
        };
        let token = p.task.token.get();
        let now = self.mono();
        // The slot holds the token before the task counts as running, so a
        // cancel that finds it running can fence it.
        slot.take_bare(token, now, p.resume.as_ref().map_or(0, |(s, _)| *s));
        let started = lock(&self.running).start(
            token,
            Running {
                task: p.task,
                slot: Arc::clone(slot),
                lease_ms: p.lease_ms,
                renewed: now,
                beat_sent: now,
            },
        );
        if !started {
            // The engine took it away before it started: nothing to say.
            slot.release(token);
            return;
        }
        self.rounds.wake();
        match self.task_of(p) {
            Ok(task) => execute(&link, &task, slot),
            // It counts as running until this is answered, as every task
            // with a result on its way does: an answer to a probe goes
            // before a result that waits to be sent.
            Err(e) => asking(&link, slot, || link.refuse(&e)),
        }
        lock(&self.running).running.remove(&token);
        slot.release(token);
    }

    /// The task as its handler runs it, or why this worker cannot run it.
    fn task_of(&self, p: Pushed) -> Result<Task, StepError> {
        let spec = p.spec.ok_or_else(|| {
            StepError::retry(format!(
                "the worker has no definition of version {} of the pipeline",
                p.version
            ))
        })?;
        let step = spec
            .steps
            .get(usize::from(p.task.step))
            .ok_or_else(|| StepError::permanent("the task's step is not in its pipeline"))?;
        let handler = lock(&self.handlers)
            .get(&*step.handler)
            .cloned()
            .ok_or_else(|| {
                StepError::permanent(format!(
                    "handler {:?} is not served by this worker",
                    step.handler
                ))
            })?;
        let input = match step.input {
            Some(src) => p
                .outputs
                .iter()
                .find(|(i, _)| *i == src)
                .map_or_else(|| Arc::from(&[][..]), |(_, o)| Arc::clone(o)),
            None => Arc::clone(&p.payload),
        };
        Ok(Task {
            run: p.task.run,
            step: p.task.step,
            token: p.task.token,
            attempt: p.attempt,
            spec,
            version: p.version,
            event: Arc::new(Event {
                id: p.event,
                at_ms: 0,
                topic: p.topic,
                key: None,
                headers: p.headers.into_boxed_slice(),
                payload: p.payload,
            }),
            input,
            outputs: p.outputs,
            key: IdempotencyKey::new(p.task.run, p.key_step),
            handler,
            check: None,
            resume: p.resume,
            subtasks: p.subtasks,
            alone: false,
            told: super::ctx::Told::default(),
            asks: super::lease::Asks::default(),
        })
    }

    /// The heartbeat timer: each round, a `Heartbeat` for every task whose
    /// handler beat since the last one, or waits for the engine, then a
    /// `Ping`; and every task whose lease lapsed is fenced.
    fn beat_loop(&self) {
        loop {
            let round = {
                let now = self.mono();
                let mut covered = Vec::new();
                let mut beats = Vec::new();
                let mut round = ROUND_MAX;
                {
                    let mut held = lock(&self.running);
                    for (token, r) in held.running.iter_mut() {
                        let (beat, progress, _) = r.slot.beats();
                        // A request out about the task stands its lease
                        // still, as the engine holds it (D-087). Only an
                        // answer renews it: a request that got none says
                        // nothing of the engine, and checks the lease as
                        // it fails (`lapse`).
                        let waits = r.slot.asks.quiet_since().is_none();
                        if !waits && now.saturating_sub(r.renewed) > r.lease_ms {
                            // The engine has not heard from the task for a
                            // whole lease: it fences it there too.
                            r.slot.fence(*token);
                            continue;
                        }
                        // A handler that waits for the engine cannot beat.
                        // Its request may still be in the queue here, behind
                        // others, where the engine does not know of it.
                        if (beat > r.beat_sent || waits) && r.slot.holds(*token) {
                            r.beat_sent = beat;
                            covered.push(*token);
                            beats.push(Msg::Heartbeat {
                                task: r.task,
                                progress: (progress > 0).then_some(progress),
                            });
                        }
                        round = round.min(Duration::from_millis(r.lease_ms / 3));
                    }
                }
                if !covered.is_empty() {
                    let nonce = WORKER_PING | self.next_ping.fetch_add(1, Ordering::Relaxed);
                    let mut pings = lock(&self.pings);
                    pings.push_back(Ping {
                        nonce,
                        at: now,
                        tokens: covered,
                    });
                    // A ping whose pong never came (the link dropped) is
                    // dropped once later ones are out.
                    while pings.len() > 64 {
                        pings.pop_front();
                    }
                    drop(pings);
                    beats.push(Msg::Ping { nonce });
                    let _ = self.client.send_all_now(&beats);
                }
                round.max(ROUND_MIN)
            };
            if !self.rounds.sleep(round) {
                return;
            }
        }
    }

    /// A pong: the heartbeats sent before its ping reached the engine.
    fn pong(&self, nonce: u64) {
        let ping = {
            let mut pings = lock(&self.pings);
            let Some(i) = pings.iter().position(|p| p.nonce == nonce) else {
                return;
            };
            // Earlier pings were answered or lost; frames are in order.
            pings.drain(..=i).next_back()
        };
        let Some(ping) = ping else { return };
        self.renew(&ping.tokens, ping.at);
    }

    /// The engine asks which tasks run here: answered at once, from the
    /// thread that reads the link, so a worker whose handlers are all stuck
    /// still answers (and its stuck tasks are judged frozen, not dead).
    fn probe(&self, nonce: u64) {
        let tokens = probed(&lock(&self.running));
        let _ = self.client.send_now(&Msg::ProbeReply { nonce, tokens });
    }

    /// The engine took the task away (fenced it, or its run ended): a
    /// running task is fenced here, so `Ctx::is_fenced` turns true and its
    /// result is dropped; a queued one never starts.
    fn cancel(&self, task: &TaskRef) {
        let token = task.token.get();
        let mut held = lock(&self.running);
        if let Some(r) = held.cancel(token)
            && r.task.secret == task.secret
        {
            r.slot.fence(token);
        }
    }

    /// A request about `token` got no answer: the task is fenced here if
    /// its lease lapsed meanwhile, as the heartbeat timer would have while
    /// the request was out (D-087).
    fn lapse(&self, token: u64) {
        let now = self.mono();
        if let Some(r) = lock(&self.running).running.get(&token)
            && now.saturating_sub(r.renewed) > r.lease_ms
        {
            r.slot.fence(token);
        }
    }

    /// The engine heard from these tasks at `at` (or later).
    fn renew(&self, tokens: &[u64], at: u64) {
        let mut held = lock(&self.running);
        for t in tokens {
            if let Some(r) = held.running.get_mut(t) {
                r.renewed = r.renewed.max(at);
            }
        }
    }

    /// Stops taking tasks and waits up to `deadline` for the running ones
    /// to report; the number still running.
    pub(crate) fn stop(&self, deadline: Duration) -> usize {
        if !self.started.load(Ordering::Acquire) {
            return 0;
        }
        let until = Instant::now() + deadline;
        self.queue.stop();
        // The threads in `run`: `running` misses one that has just taken
        // its task.
        let mut busy = self.queue.wait_idle(Duration::ZERO);
        if busy > 0 && !deadline.is_zero() {
            // The engine sends nothing more once it has this, and asks anew
            // what runs here. A task dropped from the queue just now goes to
            // another worker at once. No list of handlers can follow this
            // one: `add` needs a borrow of the engine, and only the end of
            // the engine, which has none left, comes here.
            self.client.serve_as(
                self.capacity,
                Vec::new(),
                self.instance.clone(),
                Arc::new(ToWorker(self.me.clone())),
            );
            busy = self
                .queue
                .wait_idle(until.saturating_duration_since(Instant::now()));
        }
        self.rounds.stop();
        let threads = std::mem::take(&mut *lock(&self.threads));
        for t in threads {
            // A thread still in a handler past the deadline is left to end
            // by itself; its result is refused (the client is closing).
            if t.is_finished() || busy == 0 {
                let _ = t.join();
            }
        }
        busy
    }
}

/// The link, as the core a task's `execute` reports to.
struct OnLink<'a> {
    worker: &'a Worker,
    task: TaskRef,
}

impl OnLink<'_> {
    /// A request about the task; `None` when it got no answer.
    fn ask(&self, encode: impl Fn(u64, TaskRef) -> Msg<'static>) -> Result<Reply, ClientError> {
        let task = self.task;
        self.worker
            .client
            .task_request(|req, out| encode(req, task).encode(out))
    }

    /// The engine answered a request about the task: its lease runs again
    /// from now. The engine ran it again from the moment the answer was
    /// ready (D-087), so this outlasts the engine's by the answer's travel
    /// time.
    fn answered(&self) {
        self.worker
            .renew(&[self.task.token.get()], self.worker.mono());
    }

    /// A result: sent until the engine answers it (`Recorded`, `Already` or
    /// `Refused`), or until the task is fenced here (its lease lapsed);
    /// then dropped either way. An engine that could not answer (its
    /// ledger failed, or it is stopping) is asked again after a pause: the
    /// one that replaces it answers.
    fn report(&self, slot: &WorkerSlot, msg: &dyn Fn(u64, TaskRef, &mut Vec<u8>) -> EncodeResult) {
        let token = self.task.token.get();
        let task = self.task;
        let mut pause = Duration::from_millis(10);
        loop {
            if !slot.holds(token) {
                return;
            }
            match self
                .worker
                .client
                .task_request(|req, out| msg(req, task, out))
            {
                Ok(Reply::Error(_)) => {
                    // The engine held the request and could not record
                    // it: it heard from the task.
                    self.answered();
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(ROUND_MAX);
                }
                Ok(_) | Err(ClientError::Closed | ClientError::Invalid(_)) => return,
                Err(ClientError::Unavailable { .. } | ClientError::Full { .. }) => {
                    self.worker.lapse(token);
                }
            }
        }
    }

    /// A task this worker cannot run: reported as failed.
    fn refuse(&self, err: &StepError) {
        let (kind, reason) = fail_kind(err);
        let task = self.task;
        let _ = self.worker.client.task_request(|req, out| {
            Msg::Fail {
                req,
                task,
                kind,
                reason: &reason,
            }
            .encode(out)
        });
    }

    /// A data request's failure, as the handler sees it.
    fn ctx_error(&self, e: Result<Reply, ClientError>) -> CtxError {
        match e {
            Ok(Reply::Ack {
                status: Status::Refused,
                ..
            }) => CtxError::Fenced,
            Ok(Reply::Error(w)) => {
                // The engine held the request and could not record it: an
                // answer, from which its window runs again (D-087).
                self.answered();
                CtxError::Ledger { reason: w.reason }
            }
            Ok(other) => CtxError::Ledger {
                reason: format!("an unexpected reply from the engine: {other:?}"),
            },
            Err(ClientError::Unavailable { after }) => {
                self.worker.lapse(self.task.token.get());
                CtxError::Ledger {
                    reason: format!("no reply from the engine within {} ms", after.as_millis()),
                }
            }
            Err(ClientError::Full { after }) => {
                self.worker.lapse(self.task.token.get());
                CtxError::Ledger {
                    reason: format!(
                        "the link to the engine is full: the request was not sent within {} ms",
                        after.as_millis()
                    ),
                }
            }
            Err(ClientError::Closed) => CtxError::Ledger {
                reason: "the engine is closed".to_owned(),
            },
            Err(ClientError::Invalid(r)) => CtxError::Ledger {
                reason: r.to_owned(),
            },
        }
    }
}

type EncodeResult = Result<(), crate::ledger::codec::EncodeError>;

/// A step error as the wire carries it.
fn fail_kind(err: &StepError) -> (FailKind, String) {
    let kind = match err.kind {
        ErrorKind::Retry => FailKind::Retry,
        ErrorKind::RetryAfter(d) => {
            FailKind::RetryAfter(u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        }
        ErrorKind::Permanent => FailKind::Permanent,
        ErrorKind::Unknown => FailKind::Unknown,
    };
    (kind, err.reason().to_owned())
}

impl ToCore for OnLink<'_> {
    fn emit(&self, _: &Accept<'_>) -> Result<Emitted, EmitError> {
        // A step's follow-ups go with its result; nothing else emits here.
        Err(EmitError::Remote {
            code: 0,
            reason: "a remote task does not emit directly".to_owned(),
        })
    }

    fn hold(&self, _: &Task, _: &WorkerSlot) -> (bool, bool) {
        match self.ask(|req, task| Msg::Hold { req, task }) {
            Ok(Reply::Held { holds, live }) => {
                if holds {
                    self.answered();
                }
                (holds, live)
            }
            _ => (false, false),
        }
    }

    fn effect_started(&self, _: &Task, _: &WorkerSlot) -> bool {
        let marked = matches!(
            self.ask(|req, task| Msg::EffectStarted { req, task }),
            Ok(Reply::Ack {
                status: Status::Recorded,
                ..
            })
        );
        if marked {
            self.answered();
        }
        marked
    }

    fn checkpoint(&self, task: &Task, slot: &WorkerSlot, state: &[u8]) -> Result<u64, CtxError> {
        if !slot.holds(task.token.get()) {
            return Err(CtxError::Fenced);
        }
        let t = self.task;
        let r = self.worker.client.task_request(|req, out| {
            Msg::Checkpoint {
                req,
                task: t,
                state,
            }
            .encode(out)
        });
        match r {
            Ok(Reply::Ack {
                status: Status::Recorded,
                seq: Some(seq),
                ..
            }) => {
                self.answered();
                Ok(seq)
            }
            other => Err(self.ctx_error(other)),
        }
    }

    fn subtask_recorded(&self, _: &Task, name: &str) -> Result<Option<Arc<[u8]>>, CtxError> {
        let t = self.task;
        let r = self
            .worker
            .client
            .task_request(|req, out| Msg::SubtaskRecorded { req, task: t, name }.encode(out));
        match r {
            Ok(Reply::Ack {
                status: Status::Recorded,
                value,
                ..
            }) => {
                self.answered();
                Ok(value.map(Arc::from))
            }
            other => Err(self.ctx_error(other)),
        }
    }

    fn subtask_done(&self, _: &Task, name: &str, output: Vec<u8>) -> Result<Arc<[u8]>, CtxError> {
        let t = self.task;
        let r = self.worker.client.task_request(|req, out| {
            Msg::SubtaskDone {
                req,
                task: t,
                name,
                output: &output,
            }
            .encode(out)
        });
        match r {
            Ok(Reply::Ack {
                status: Status::Recorded,
                value: Some(v),
                ..
            }) => {
                self.answered();
                Ok(Arc::from(v))
            }
            other => Err(self.ctx_error(other)),
        }
    }

    fn complete(
        &self,
        _: &Task,
        slot: &WorkerSlot,
        output: Option<&[u8]>,
        emits: &[FollowUp],
        micros: u64,
    ) {
        self.report(slot, &|req, task, out| {
            Msg::Complete {
                req,
                task,
                output,
                emits: emits
                    .iter()
                    .map(|f| (f.topic.as_str(), f.payload.as_slice()))
                    .collect(),
                micros,
            }
            .encode(out)
        });
    }

    fn compensated(&self, _: &Task, slot: &WorkerSlot, micros: u64) {
        self.report(slot, &|req, task, out| {
            Msg::Compensated { req, task, micros }.encode(out)
        });
    }

    fn fail(&self, _: &Task, slot: &WorkerSlot, err: &StepError) {
        let (kind, reason) = fail_kind(err);
        self.report(slot, &|req, task, out| {
            Msg::Fail {
                req,
                task,
                kind,
                reason: &reason,
            }
            .encode(out)
        });
    }

    fn skip(&self, _: &Task) {
        // The engine checks conditions before sending; a worker never skips.
        let t = self.task;
        let _ = self
            .worker
            .client
            .task_request(|req, out| Msg::Skip { req, task: t }.encode(out));
    }

    fn event(&self, _: MonitorEvent) {
        // Only built-in steps raise events, and they run on the engine.
    }

    fn mono(&self) -> u64 {
        self.worker.mono()
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod held_tests {
    use std::{
        io,
        sync::Arc,
        time::{Duration, Instant},
    };

    use super::{Held, Pushed, Running, Worker, WorkerSlot, lock, probed};
    use crate::{
        EventId, RunId, Token,
        remote::{
            client::{Client, ClientConfig, Dialer, Halves},
            wire::TaskRef,
        },
    };

    /// No engine answers.
    struct Nobody;

    impl Dialer for Nobody {
        fn dial(&self, _: &str, _: Duration, _: &dyn Fn() -> bool) -> io::Result<Halves> {
            Err(io::ErrorKind::ConnectionRefused.into())
        }
    }

    /// The answer to a probe goes before a result that waits to be sent, so
    /// it must name the task until the result is answered: one this worker
    /// cannot run too.
    #[test]
    fn test_a_refused_task_is_listed_until_its_refusal_is_answered()
    -> Result<(), Box<dyn std::error::Error>> {
        let client = Client::start(
            ClientConfig {
                addrs: vec!["engine".to_owned()],
                key_id: 1,
                secret: crypt_io::Zeroizing::new([7; 32]),
                timeout: Duration::from_secs(1),
                connect_timeout: Duration::from_secs(1),
            },
            Arc::new(Nobody),
        )?;
        let worker = Worker::new(Arc::new(client), 1);
        let slot = Arc::new(WorkerSlot::new(1));
        let task = TaskRef {
            run: RunId::from_bytes([1; 16]),
            step: 0,
            token: Token::from_u64(9),
            secret: 5,
        };
        let pushed = Pushed {
            task,
            attempt: 1,
            key_step: 0,
            version: 1,
            spec: None,
            event: EventId::from_bytes([2; 16]),
            topic: "p.in".into(),
            headers: Vec::new(),
            payload: Arc::from(&[][..]),
            outputs: Vec::new(),
            resume: None,
            subtasks: Vec::new(),
            lease_ms: 60_000,
        };
        let listed = || probed(&lock(&worker.running));
        std::thread::scope(|s| {
            let runs = s.spawn(|| worker.run(pushed, &slot));
            let start = Instant::now();
            while !runs.is_finished() && start.elapsed() < Duration::from_millis(500) {
                if slot.asks.quiet_since().is_none() {
                    assert_eq!(listed(), [task.token]);
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            panic!("the refusal was never seen waiting");
        });
        assert!(listed().is_empty());
        Ok(())
    }

    #[test]
    fn test_a_probe_lists_a_task_whose_handler_is_stuck_even_once_fenced_here() {
        let mut h: Held<Running> = Held::new();
        let slot = Arc::new(WorkerSlot::new(1));
        slot.take_bare(9, 0, 0);
        let task = TaskRef {
            run: RunId::from_bytes([1; 16]),
            step: 0,
            token: Token::from_u64(9),
            secret: 5,
        };
        assert!(h.start(
            9,
            Running {
                task,
                slot: Arc::clone(&slot),
                lease_ms: 150,
                renewed: 0,
                beat_sent: 0,
            },
        ));
        assert_eq!(probed(&h), [task.token]);
        // The lease lapsed here first: the slot is fenced, but the handler
        // has not returned, so the task is still running (frozen), not lost.
        assert!(slot.fence(9));
        assert_eq!(probed(&h), [task.token]);
        // Once the handler returns it is gone.
        h.running.remove(&9);
        assert!(probed(&h).is_empty());
    }

    #[test]
    fn test_a_task_cancelled_before_it_starts_never_starts() {
        let mut h: Held<()> = Held::new();
        assert!(h.cancel(7).is_none());
        assert!(!h.start(7, ()));
        // Forgotten once refused: the token is never reused anyway.
        assert!(h.cancelled.is_empty());
        assert!(h.start(8, ()));
        assert!(h.cancel(8).is_some(), "a running task is found");
    }

    #[test]
    fn test_the_cancelled_tokens_kept_are_bounded() {
        let mut h: Held<()> = Held::new();
        for t in 0..(super::CANCELLED_MAX as u64 + 10) {
            let _ = h.cancel(t);
        }
        assert_eq!(h.cancelled.len(), super::CANCELLED_MAX);
        assert!(h.start(0, ()), "the oldest was let go");
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    use loom::sync::{Arc, Mutex};

    use super::Held;

    /// A cancel that races a task's start is never lost: the task either
    /// never starts, or the cancel finds it running.
    #[test]
    fn loom_a_cancel_that_races_a_start_is_never_lost() {
        loom::model(|| {
            let held = Arc::new(Mutex::new(Held::<()>::new()));
            let h = Arc::clone(&held);
            let canceller = loom::thread::spawn(move || {
                h.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .cancel(1)
                    .is_some()
            });
            let started = held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .start(1, ());
            let found = canceller.join().unwrap_or(false);
            // Started before the cancel came, or never: never both missed.
            assert_eq!(started, found, "a started task missed its cancel");
        });
    }
}
