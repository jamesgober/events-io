//! The task monitor: worker leases, health scans and their verdicts, worker
//! replacement, the monitor's own watchdog, and the read-only [`Monitor`]
//! view with its push-based watch.
//!
//! One monitor thread watches every worker's lease slot. It sleeps until the
//! earliest deadline of the tasks in hand (a heartbeat due, a step timeout,
//! a stall), or until a task with an earlier deadline is taken, a worker
//! thread ends, or the engine stops; with nothing in hand it sleeps without
//! a timeout. While work is in flight it also runs a health check every
//! `health_every`: it looks for steps the ledger says run but no worker
//! holds, and refreshes the health of the engine's parts.
//!
//! A verdict fences the task (dev/PLAN.md 6.6): under the lock of its shard
//! the monitor checks the step still runs under the task's token, swaps the
//! token out of the worker's slot, and records `TaskFenced`. From then on
//! the old worker's heartbeats, checkpoints and result are refused. A
//! worker still inside its handler is abandoned (its thread is left to end
//! on its own) and a new worker starts; the step is dispatched again and
//! resumes from its last checkpoint, with its finished sub-tasks kept.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt, io,
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
        mpsc::Sender,
    },
    thread::JoinHandle,
    time::Duration,
};

use super::{
    Act, Inner, Task,
    lease::{IDLE, Slot, Wake, Woke},
    lock, now_ms,
    sinks::{Delivery, Sinks},
};
use crate::{
    core::StepState,
    error::{CtxError, MonitorError},
    id::{RunId, Token},
    ledger::{
        Ticket,
        entry::{Entry, RunEnd},
    },
    pipeline::{Spec, WatchSpec},
};

pub use crate::ledger::entry::Verdict;

/// How many recent fences and retired workers a snapshot shows.
const RECENT: usize = 256;
/// A worker that failed this many attempts in a row, each of which then
/// succeeded on another worker, is retired as misbehaving.
const MISBEHAVE_AFTER: u32 = 3;
/// The most monitor events queued for the watchers; past it events are
/// dropped and counted.
const WATCH_QUEUE: usize = 65_536;

/// What a worker holds: the task the monitor watches.
#[derive(Clone)]
pub(crate) struct Lease {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) token: u64,
    pub(crate) attempt: u32,
    /// Monotonic milliseconds when the worker took it.
    pub(crate) taken: u64,
    /// Wall-clock milliseconds when the worker took it.
    pub(crate) taken_wall: u64,
    pub(crate) spec: Arc<Spec>,
}

impl Lease {
    fn watch(&self) -> WatchSpec {
        self.spec
            .steps
            .get(usize::from(self.step))
            .map(|s| s.watch)
            .unwrap_or_default()
    }

    fn step_name(&self) -> String {
        self.spec
            .steps
            .get(usize::from(self.step))
            .map_or_else(String::new, |s| s.name.to_string())
    }
}

pub(crate) type WorkerSlot = Slot<Lease>;

/// Handler latency of one shard's runs, by pipeline, then by step.
type Latency = HashMap<Arc<str>, Vec<Hist>>;

/// Faults the tests inject, per engine.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Faults {
    /// The next worker to take a task panics outside its handler.
    pub(crate) crash: AtomicBool,
    /// The next worker to take a task drops it without running it.
    pub(crate) lose: AtomicBool,
    /// The monitor panics at its next wake-up.
    pub(crate) monitor: AtomicBool,
    /// How many times the monitor woke.
    pub(crate) wakes: AtomicU64,
    /// How many sweeps of the tasks out on links named a time already
    /// passed as the next one due: each would wake the monitor at once.
    pub(crate) past_next: AtomicU64,
    /// The next fence, once its entries are applied and the shard is
    /// unlocked, says so on the first channel and waits on the second.
    pub(crate) fence_hold: Mutex<Option<(Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    /// The next worker to crash (with `crash`), its task taken, says so on
    /// the first channel and waits on the second before it panics.
    pub(crate) crash_hold: Mutex<Option<(Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    /// The next scan that judged a worker holding a task says so on the
    /// first channel and waits on the second before it drops the workers
    /// whose threads ended.
    pub(crate) scan_hold: Mutex<Option<(Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

/// The monitor's state, part of the engine.
pub(crate) struct Monitoring {
    pub(crate) wake: Wake,
    generation: AtomicU64,
    /// Monotonic milliseconds of the monitor's last wake-up, on the
    /// judging clock.
    beat: AtomicU64,
    /// The same wake-up on the monotonic clock itself.
    beat_raw: AtomicU64,
    /// The beat the watchdog found late on the monotonic clock, and when
    /// (0: none), so it can tell a hung monitor from one poked awake.
    late_beat: AtomicU64,
    late_since: AtomicU64,
    /// That beat was found late a second time, and poked again.
    late_again: AtomicBool,
    /// The current monitor thread ended (it panicked).
    pub(crate) ended: AtomicBool,
    restarts: AtomicU64,
    handle: Mutex<Option<JoinHandle<()>>>,
    workers: Mutex<Vec<Arc<WorkerSlot>>>,
    handles: Mutex<HashMap<u32, JoinHandle<()>>>,
    next_worker: AtomicU32,
    target: AtomicUsize,
    zombies: AtomicUsize,
    zombie_cap: usize,
    health_every: u64,
    stuck: Mutex<VecDeque<Stuck>>,
    retired: Mutex<VecDeque<RetiredWorker>>,
    health: Mutex<Vec<ComponentHealth>>,
    /// Monotonic milliseconds when the acknowledger last finished an act.
    pub(crate) ack_beat: AtomicU64,
    pub(crate) watchers: Arc<Watchers>,
    latency: Box<[Mutex<Latency>]>,
    #[cfg(test)]
    pub(crate) faults: Faults,
}

impl Monitoring {
    pub(crate) fn new(zombie_cap: usize, health_every: u64, shards: usize) -> Self {
        Self {
            wake: Wake::new(),
            generation: AtomicU64::new(0),
            beat: AtomicU64::new(0),
            beat_raw: AtomicU64::new(0),
            late_beat: AtomicU64::new(0),
            late_since: AtomicU64::new(0),
            late_again: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            restarts: AtomicU64::new(0),
            handle: Mutex::new(None),
            workers: Mutex::new(Vec::new()),
            handles: Mutex::new(HashMap::new()),
            next_worker: AtomicU32::new(1),
            target: AtomicUsize::new(0),
            zombies: AtomicUsize::new(0),
            zombie_cap,
            health_every: health_every.max(1),
            stuck: Mutex::new(VecDeque::new()),
            retired: Mutex::new(VecDeque::new()),
            health: Mutex::new(Vec::new()),
            ack_beat: AtomicU64::new(0),
            watchers: Arc::new(Watchers::new()),
            latency: (0..shards).map(|_| Mutex::new(HashMap::new())).collect(),
            #[cfg(test)]
            faults: Faults::default(),
        }
    }

    /// Records how long a step's handler took, in microseconds.
    pub(crate) fn record_latency(&self, shard: usize, spec: &Spec, step: u16, micros: u64) {
        let mut m = lock(&self.latency[shard]);
        let hists = match m.get_mut(&*spec.name) {
            Some(h) => h,
            None => m
                .entry(Arc::clone(&spec.name))
                .or_insert_with(|| Vec::with_capacity(spec.steps.len())),
        };
        let i = usize::from(step);
        if hists.len() <= i {
            hists.resize_with(i + 1, Hist::default);
        }
        hists[i].record(micros);
    }
}

fn push_recent<T>(q: &Mutex<VecDeque<T>>, item: T) {
    let mut q = lock(q);
    if q.len() >= RECENT {
        q.pop_front();
    }
    q.push_back(item);
}

/// Marks a worker's slot ended when its thread leaves, however it leaves,
/// frees its place in the slot file, and wakes the monitor to see to it.
struct Ended<'a>(&'a WorkerSlot, &'a Wake, &'a super::alone::Alone);

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.2.free_place(self.0.place);
        self.0.ended.store(true, Ordering::Release);
        self.1.poke();
    }
}

/// How many of `workers` are not retired or ended.
fn live(workers: &[Arc<WorkerSlot>]) -> usize {
    workers
        .iter()
        .filter(|w| !w.retired.load(Ordering::Acquire) && !w.ended.load(Ordering::Acquire))
        .count()
}

impl Inner {
    /// Whether some worker's thread has ended and is not yet dropped, for
    /// the tests.
    #[cfg(test)]
    pub(crate) fn a_worker_ended(&self) -> bool {
        lock(&self.mon.workers)
            .iter()
            .any(|w| w.ended.load(Ordering::Acquire))
    }

    /// Monotonic milliseconds since the engine opened, from 1: the clock
    /// delays and retries start from.
    pub(crate) fn raw(&self) -> u64 {
        let raw = u64::try_from(self.epoch.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        #[cfg(test)]
        let raw = raw.saturating_add(self.raw_skew.load(Ordering::Acquire));
        raw
    }

    /// The clock heartbeats, judgments and leases are measured on: the
    /// monotonic clock less the stretches the whole engine stood still,
    /// such as a sleep on Windows (D-085).
    pub(crate) fn mono(&self) -> u64 {
        self.running.at(self.raw())
    }

    pub(crate) fn lease_of(&self, task: &Task) -> Lease {
        Lease {
            run: task.run,
            step: task.step,
            token: task.token.get(),
            attempt: task.attempt,
            taken: self.mono(),
            taken_wall: now_ms(),
            spec: Arc::clone(&task.spec),
        }
    }

    // ------------------------------------------------------------ workers

    /// Starts the worker pool and the monitor.
    pub(crate) fn start_workers(self: &Arc<Self>, n: usize) -> io::Result<()> {
        self.mon.target.store(n, Ordering::Release);
        for _ in 0..n {
            self.spawn_worker()?;
        }
        self.start_monitor()
    }

    /// Starts a worker if the pool is short of one; `false` if it is not.
    fn spawn_worker(self: &Arc<Self>) -> io::Result<bool> {
        let id = self.mon.next_worker.fetch_add(1, Ordering::AcqRel);
        let slot = Arc::new(WorkerSlot::placed(id, self.alone.take_place()));
        {
            // Counted and added under one lock: a monitor that was held up
            // and the one started in its place can both be here, and each
            // would start a worker for the same gap. Nothing takes one that
            // is too many away again.
            let mut workers = lock(&self.mon.workers);
            if live(&workers) >= self.mon.target.load(Ordering::Acquire) {
                drop(workers);
                self.alone.free_place(slot.place);
                return Ok(false);
            }
            workers.push(Arc::clone(&slot));
        }
        let me = Arc::clone(self);
        let s = Arc::clone(&slot);
        match std::thread::Builder::new()
            .name(format!("events-io-worker-{id}"))
            .spawn(move || me.worker_loop(&s))
        {
            Ok(h) => {
                lock(&self.mon.handles).insert(id, h);
                self.publish(|| MonitorEvent::WorkerStarted { worker: id });
                Ok(true)
            }
            Err(e) => {
                lock(&self.mon.workers).retain(|w| w.id != id);
                self.alone.free_place(slot.place);
                Err(e)
            }
        }
    }

    fn worker_loop(self: Arc<Self>, slot: &Arc<WorkerSlot>) {
        let _ended = Ended(slot, &self.mon.wake, &self.alone);
        while let Some(mut task) = self
            .queue
            .pop_unless(|| slot.retired.load(Ordering::Acquire))
        {
            // The suspect that holds the process's mark (D-088), moved to
            // the front of the queue for this worker.
            let suspect = task.alone;
            let lease = self.lease_of(&task);
            let watch = lease.watch();
            let now = lease.taken;
            let token = lease.token;
            slot.take(
                token,
                lease,
                now,
                task.resume.as_ref().map_or(0, |(seq, _)| *seq),
            );
            self.mon
                .wake
                .notice(now.saturating_add(watch.timeout_ms.min(watch.heartbeat_ms)));
            if suspect {
                self.alone_start(&mut task, slot);
            }
            self.watchdog(now);
            self.publish(|| MonitorEvent::StepStarted {
                run: task.run,
                pipeline: task.spec.name.to_string(),
                step: step_name(&task.spec, task.step),
                attempt: task.attempt,
                worker: slot.id,
            });
            #[cfg(test)]
            {
                if self.mon.faults.crash.swap(false, Ordering::AcqRel) {
                    if let Some((reached, release)) = lock(&self.mon.faults.crash_hold).take() {
                        let _ = reached.send(());
                        let _ = release.recv();
                    }
                    panic!("events-io test: a worker crashed outside its handler");
                }
                if self.mon.faults.lose.swap(false, Ordering::AcqRel) {
                    slot.release(token);
                    if slot.pay_done() {
                        self.queue.done();
                    }
                    continue;
                }
            }
            super::link::execute(&*self, &task, slot);
            if suspect {
                self.alone_finish(&task);
            }
            slot.release(token);
            if slot.pay_done() {
                self.queue.done();
            }
            drop(task);
            if slot.retired.load(Ordering::Acquire) {
                break;
            }
        }
    }

    /// Workers that are not retired or ended.
    fn live_workers(&self) -> usize {
        live(&lock(&self.mon.workers))
    }

    /// Asks for a pool of `n`, for the tests: the next
    /// [`top_up`](Self::top_up) fills it.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn want_workers(&self, n: usize) {
        self.mon.target.store(n, Ordering::Release);
    }

    /// Starts workers until the pool is back to its size, unless too many
    /// abandoned workers are still running.
    pub(crate) fn top_up(self: &Arc<Self>) {
        let target = self.mon.target.load(Ordering::Acquire);
        while self.running()
            && self.live_workers() < target
            && self.mon.zombies.load(Ordering::Acquire) <= self.mon.zombie_cap
        {
            if !matches!(self.spawn_worker(), Ok(true)) {
                break;
            }
        }
    }

    fn retire(&self, slot: &WorkerSlot, verdict: Verdict) {
        push_recent(
            &self.mon.retired,
            RetiredWorker {
                worker: slot.id,
                verdict,
                at_ms: now_ms(),
            },
        );
        self.publish(|| MonitorEvent::WorkerRetired {
            worker: slot.id,
            verdict,
        });
    }

    /// A remote worker (a serving connection, by its worker id) was judged
    /// `verdict` and given no more tasks: reported as a local worker's
    /// retirement is.
    #[cfg(feature = "remote")]
    pub(crate) fn remote_retired(&self, worker: u32, verdict: Verdict) {
        push_recent(
            &self.mon.retired,
            RetiredWorker {
                worker,
                verdict,
                at_ms: now_ms(),
            },
        );
        self.publish(|| MonitorEvent::WorkerRetired { worker, verdict });
    }

    /// A step completed on `worker` after failing on `failed_on`: those
    /// workers become more suspect, and `worker` is cleared.
    pub(crate) fn note_success(&self, worker: &WorkerSlot, failed_on: &[u32]) {
        worker.done.fetch_add(1, Ordering::Relaxed);
        worker.suspect.store(0, Ordering::Relaxed);
        if failed_on.is_empty() || worker.id == 0 {
            return;
        }
        self.note_failures(worker.id, failed_on);
    }

    /// The workers a step failed on before it succeeded on `worker`: each
    /// becomes more suspect. Out of line and cold, so the success path above
    /// stays as small as it was before remote workers.
    #[cold]
    #[inline(never)]
    fn note_failures(&self, worker: u32, failed_on: &[u32]) {
        let mut seen: Vec<u32> = Vec::new();
        for w in failed_on {
            if *w == worker || seen.contains(w) {
                continue;
            }
            seen.push(*w);
            #[cfg(feature = "remote")]
            if *w & super::serving::REMOTE_WORKER != 0 {
                self.remote_mark(*w);
                continue;
            }
            let slot = lock(&self.mon.workers).iter().find(|s| s.id == *w).cloned();
            if let Some(s) = slot {
                let n = s.suspect.fetch_add(1, Ordering::AcqRel) + 1;
                if n >= MISBEHAVE_AFTER && !s.retired.swap(true, Ordering::AcqRel) {
                    self.retire(&s, Verdict::Misbehaving);
                    // An idle worker leaves now; the monitor starts its
                    // replacement.
                    self.queue.wake_all();
                    self.mon.wake.poke();
                }
            }
        }
    }

    // ------------------------------------------------------------ the monitor

    fn start_monitor(self: &Arc<Self>) -> io::Result<()> {
        let mut h = lock(&self.mon.handle);
        let generation = self.mon.generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.mon.ended.store(false, Ordering::Release);
        self.mon.beat_raw.store(self.raw(), Ordering::Release);
        self.mon.beat.store(self.mono(), Ordering::Release);
        self.mon.late_since.store(0, Ordering::Release);
        self.mon.late_again.store(false, Ordering::Release);
        let me = Arc::clone(self);
        let t = std::thread::Builder::new()
            .name("events-io-monitor".into())
            .spawn(move || me.monitor_loop(generation))?;
        // A monitor this one replaces is left to see the new generation
        // and leave on its own.
        *h = Some(t);
        Ok(())
    }

    /// Restarts the monitor if its thread ended, or if it overslept its
    /// deadline or has been scanning for longer than two health periods.
    /// Called whenever a worker takes a task and whenever the monitor is
    /// read.
    pub(crate) fn watchdog(self: &Arc<Self>, now: u64) {
        if self.inline || !self.running() {
            return;
        }
        let grace = self.mon.health_every.saturating_mul(2);
        let dead = self.mon.ended.load(Ordering::Acquire)
            || self
                .mon
                .wake
                .overdue(now, self.mon.beat.load(Ordering::Acquire), grace)
            || self.late_on_raw(now, grace);
        if dead {
            // Checked again under the handle's lock, so one caller restarts.
            let h = lock(&self.mon.handle);
            let still = self.mon.ended.load(Ordering::Acquire)
                || self
                    .mon
                    .wake
                    .overdue(self.mono(), self.mon.beat.load(Ordering::Acquire), grace)
                || self.late_on_raw(self.mono(), grace);
            drop(h);
            if still && self.start_monitor().is_ok() {
                self.mon.restarts.fetch_add(1, Ordering::AcqRel);
                self.publish(|| MonitorEvent::Health {
                    component: "monitor",
                    health: Health::Ok,
                    detail: "restarted by the watchdog".into(),
                });
                // The new monitor must not wait on a deadline the old one
                // set: wake it.
                self.mon.wake.poke();
            }
        }
    }

    /// Whether the monitor is late on the monotonic clock itself, where the
    /// judging clock may not show it: it leaves out gaps no thread read it
    /// in (D-085), and a hung monitor beside silent handlers, read by an
    /// operator less often than that, leaves gaps all the time. Late once,
    /// the monitor is poked, as a sleeping monitor whose wait stood still
    /// through a sleep of the machine wakes at that. Still on the same beat
    /// a while later, it is poked once more: the machine may have slept
    /// again before the monitor ran. Still on it a while after that, it is
    /// taken for hung.
    ///
    /// `now` is the judging clock, read just before: with the time left out
    /// added, it bounds the monotonic clock from above, so a monitor on time
    /// costs no read of the clock here.
    fn late_on_raw(&self, now: u64, grace: u64) -> bool {
        let beat = self.mon.beat.load(Ordering::Acquire);
        let Some(after) = self.mon.wake.planned_after(beat) else {
            return false;
        };
        let due = self
            .mon
            .beat_raw
            .load(Ordering::Acquire)
            .saturating_add(after)
            .saturating_add(grace);
        if now.saturating_add(self.running.left_out()) <= due {
            return false;
        }
        let raw = self.raw();
        if raw <= due {
            return false;
        }
        let since = self.mon.late_since.load(Ordering::Acquire);
        if since != 0 && self.mon.late_beat.load(Ordering::Acquire) == beat {
            if raw < since.saturating_add(grace.max(1_000)) {
                return false;
            }
            if self.mon.late_again.load(Ordering::Acquire) {
                return true;
            }
            // The time first, then the flag: a reader at the same moment
            // that sees the flag sees the new time too, and its recheck
            // under the handle's lock finds the monitor not late enough.
            self.mon.late_since.store(raw.max(1), Ordering::Release);
            self.mon.late_again.store(true, Ordering::Release);
            self.mon.wake.poke();
            return false;
        }
        self.mon.late_beat.store(beat, Ordering::Release);
        self.mon.late_since.store(raw.max(1), Ordering::Release);
        self.mon.late_again.store(false, Ordering::Release);
        self.mon.wake.poke();
        false
    }

    fn monitor_loop(self: Arc<Self>, generation: u64) {
        struct Gone<'a>(&'a Monitoring, u64);
        impl Drop for Gone<'_> {
            fn drop(&mut self) {
                if self.0.generation.load(Ordering::Acquire) == self.1 {
                    self.0.ended.store(true, Ordering::Release);
                }
            }
        }
        let _gone = Gone(&self.mon, generation);
        let mut suspects: HashSet<u64> = HashSet::new();
        let mut next_health = 0u64;
        let mut in_flight = false;
        loop {
            if self.mon.generation.load(Ordering::Acquire) != generation {
                return;
            }
            self.mon.wake.begin();
            let now = self.mono();
            self.mon.beat_raw.store(self.raw(), Ordering::Release);
            self.mon.beat.store(now, Ordering::Release);
            #[cfg(test)]
            if self.mon.faults.monitor.swap(false, Ordering::AcqRel) {
                panic!("events-io test: the monitor failed");
            }
            #[cfg(test)]
            self.mon.faults.wakes.fetch_add(1, Ordering::Relaxed);
            let mut next = self.scan(now);
            // Tasks out on links are judged from their leases (D-073).
            #[cfg(feature = "remote")]
            if let Some(d) = self.remote_sweep(now) {
                next = Some(next.map_or(d, |n| n.min(d)));
            }
            // The slot file's header, the quiet wait and the hold (D-088).
            if let Some(d) = self.alone_tick(now) {
                next = Some(next.map_or(d, |n| n.min(d)));
            }
            if next_health == 0 {
                // Woken after sleeping idle: something was taken or ended.
                // Look, and keep looking while work is in flight.
                in_flight = true;
            }
            if (in_flight || next.is_some()) && now >= next_health {
                in_flight = self.health_check(now, &mut suspects);
                next_health = now.saturating_add(self.mon.health_every);
            }
            if in_flight || next.is_some() {
                next = Some(next.map_or(next_health, |n| n.min(next_health)));
            } else {
                suspects.clear();
                next_health = 0;
            }
            if self.mon.wake.sleep(next, || self.mono()) == Woke::Stopped {
                return;
            }
        }
    }

    /// Judges every task in hand; returns the earliest deadline left.
    fn scan(self: &Arc<Self>, now: u64) -> Option<u64> {
        let slots: Vec<Arc<WorkerSlot>> = lock(&self.mon.workers).clone();
        let mut next: Option<u64> = None;
        #[cfg(test)]
        let mut judged_one = false;
        for slot in &slots {
            let token = slot.token();
            if token == IDLE {
                continue;
            }
            #[cfg(test)]
            {
                judged_one = true;
            }
            let Some(lease) = slot.lease(token) else {
                continue;
            };
            let verdict = if slot.ended.load(Ordering::Acquire) {
                Some(Verdict::Crashed)
            } else {
                judge(
                    &lease,
                    slot.asks.quiet_since(),
                    slot.beats(),
                    now,
                    &mut next,
                )
            };
            if let Some(v) = verdict {
                let _ = self.fence(&lease, v, Some(slot));
            }
        }
        #[cfg(test)]
        if judged_one && let Some((reached, release)) = lock(&self.mon.faults.scan_hold).take() {
            let _ = reached.send(());
            let _ = release.recv();
        }
        // Threads that ended: abandoned ones leave the zombie count; one
        // that ended without being retired crashed.
        let mut gone = Vec::new();
        lock(&self.mon.workers).retain(|w| {
            if w.ended.load(Ordering::Acquire) {
                gone.push(Arc::clone(w));
                false
            } else {
                true
            }
        });
        for slot in gone {
            // A thread that ended after the judging above, its task still in
            // its slot: once dropped from the workers, no one holds the task,
            // and the health check would judge it lost. It crashed. (A task
            // the judging fenced is not fenced again.)
            let token = slot.token();
            if token != IDLE
                && let Some(lease) = slot.lease(token)
            {
                let _ = self.fence(&lease, Verdict::Crashed, Some(&slot));
            }
            if slot.pay_done() {
                self.queue.done();
            }
            // Taken first: the lock is not held while the thread ends.
            let handle = lock(&self.mon.handles).remove(&slot.id);
            if let Some(h) = handle {
                let _ = h.join();
            }
            if slot.abandoned.load(Ordering::Acquire) {
                self.mon.zombies.fetch_sub(1, Ordering::AcqRel);
            } else if !slot.retired.load(Ordering::Acquire) && self.running() {
                self.retire(&slot, Verdict::Crashed);
            }
        }
        self.top_up();
        next
    }

    /// Finds steps the ledger says run but no worker holds and no queue
    /// carries, twice in a row (a task between the queue and a worker is
    /// seen once at most), and refreshes the parts' health. Returns whether
    /// any step is running or queued.
    fn health_check(self: &Arc<Self>, now: u64, suspects: &mut HashSet<u64>) -> bool {
        #[cfg_attr(not(feature = "remote"), allow(unused_mut))]
        let mut held: HashSet<u64> = lock(&self.mon.workers)
            .iter()
            .map(|w| w.token())
            .filter(|t| *t != IDLE)
            .collect();
        let mut queued: HashSet<u64> = HashSet::new();
        self.queue.for_each(|t| {
            queued.insert(t.token.get());
        });
        // Tasks out on links are held while their leases are live, and
        // queued while they wait for a connection with room (D-072).
        #[cfg(feature = "remote")]
        {
            let (on_links, waiting) = self.remote_health();
            held.extend(on_links);
            queued.extend(waiting);
        }
        let mut running = !queued.is_empty() || !held.is_empty();
        let mut seen: HashSet<u64> = HashSet::new();
        let mut lost: Vec<Lease> = Vec::new();
        for sh in self.shards.iter() {
            let sh = lock(sh);
            for r in sh.live.values() {
                for (i, s) in r.steps.iter().enumerate() {
                    let StepState::Running { token } = s.state else {
                        continue;
                    };
                    // A timer step waits on the timer thread: no worker
                    // holds it, and it is not work in flight.
                    if r.is_timer(i) {
                        continue;
                    }
                    running = true;
                    let t = token.get();
                    if held.contains(&t) || queued.contains(&t) {
                        continue;
                    }
                    if suspects.contains(&t) {
                        lost.push(Lease {
                            run: r.id,
                            step: u16::try_from(i).unwrap_or(u16::MAX),
                            token: t,
                            attempt: s.attempt(),
                            taken: now,
                            taken_wall: now_ms(),
                            spec: Arc::clone(&r.spec),
                        });
                    } else {
                        seen.insert(t);
                    }
                }
            }
        }
        *suspects = seen;
        for l in &lost {
            let _ = self.fence(l, Verdict::Lost, None);
            #[cfg(feature = "remote")]
            self.remote_fenced(l.token);
        }
        self.refresh_health(now);
        running
    }

    fn refresh_health(&self, now: u64) {
        let fresh = self.health_now(now);
        let mut old = lock(&self.mon.health);
        for h in &fresh {
            let changed = old
                .iter()
                .find(|o| o.component == h.component)
                .is_none_or(|o| o.health != h.health);
            if changed {
                self.publish(|| MonitorEvent::Health {
                    component: h.component,
                    health: h.health,
                    detail: h.detail.clone(),
                });
            }
        }
        *old = fresh;
    }

    fn health_now(&self, now: u64) -> Vec<ComponentHealth> {
        let mut out = Vec::with_capacity(4);
        out.push(match self.ledger.failure() {
            None => ComponentHealth::ok("ledger"),
            Some(why) => ComponentHealth {
                component: "ledger",
                health: Health::Down,
                detail: why,
            },
        });
        out.push(self.unsettled_health());
        if self.inline {
            out.push(self.alone_health());
            return out;
        }
        let target = self.mon.target.load(Ordering::Acquire);
        let live = self.live_workers();
        let zombies = self.mon.zombies.load(Ordering::Acquire);
        out.push(ComponentHealth {
            component: "workers",
            health: if live >= target {
                Health::Ok
            } else if live == 0 {
                Health::Down
            } else {
                Health::Slow
            },
            detail: format!("{live} of {target} workers, {zombies} abandoned still running"),
        });
        let pending = self.acts.len();
        let ack = self.mon.ack_beat.load(Ordering::Acquire);
        let slow = pending > 0 && now.saturating_sub(ack) > self.mon.health_every;
        out.push(ComponentHealth {
            component: "acknowledger",
            health: if slow { Health::Slow } else { Health::Ok },
            detail: format!("{pending} acts waiting"),
        });
        let restarts = self.mon.restarts.load(Ordering::Acquire);
        out.push(ComponentHealth {
            component: "monitor",
            health: if self.mon.ended.load(Ordering::Acquire) {
                Health::Down
            } else {
                Health::Ok
            },
            detail: format!("restarted {restarts} times"),
        });
        out.push(self.alone_health());
        #[cfg(feature = "remote")]
        out.push(self.rooms_health());
        out
    }

    /// The letters of at-most-once effects left unsettled by a run's end by
    /// intent, and how many the open found. Always healthy: the letters
    /// are for an operator, as other dead letters are.
    fn unsettled_health(&self) -> ComponentHealth {
        let mut letters = 0usize;
        for sh in self.shards.iter() {
            let sh = lock(sh);
            letters += sh
                .unsettled
                .values()
                .filter(|r| r.unsettled().any(|(_, l)| l.lettered()))
                .count();
        }
        let mut detail =
            format!("{letters} runs ended by intent with an at-most-once effect left unsettled");
        if self.unsettled_at_open > 0 {
            detail.push_str(&format!(", {} found at the open", self.unsettled_at_open));
        }
        if letters > 0 {
            detail.push_str(
                ": check each letter's effect, undo it if needed, then discard the letter",
            );
        }
        ComponentHealth {
            component: "unsettled effects",
            health: Health::Ok,
            detail,
        }
    }

    /// The rooms on links: slow while tasks wait and a connection serving
    /// their handler has rooms held by tasks taken away whose handlers have
    /// not returned. Only its worker can free them, by returning or by
    /// being restarted. Slow too while a step's tasks keep being taken back
    /// without their worker asking to hold them: a worker may be dying
    /// before it asks.
    #[cfg(feature = "remote")]
    fn rooms_health(&self) -> ComponentHealth {
        // A run another step ended (or the engine let go of) has nothing
        // left to take back: its counts go (not on every run's end, which
        // would take the table's lock on the hot path).
        for run in self.serving.shown_runs() {
            if !self.shard(&run).live.contains_key(&run) {
                self.serving.ended(run);
            }
        }
        let rooms = self.serving.rooms();
        let mut parts = vec![format!("{} tasks waiting for a room", rooms.waiting)];
        if !rooms.held.is_empty() {
            // A few are enough to act on, and a detail has a size limit on a
            // link.
            let more = rooms.held.len().saturating_sub(16);
            let mut workers: Vec<String> = rooms
                .held
                .iter()
                .take(16)
                .map(|h| {
                    let name = h.instance.as_deref().map_or_else(
                        || format!("worker {:#x}", h.worker),
                        |i| format!("worker {i}"),
                    );
                    format!(
                        "{name}: {} of {} rooms held by tasks taken away, {} tasks waiting",
                        h.stopped, h.capacity, h.waiting
                    )
                })
                .collect();
            if more > 0 {
                workers.push(format!("and {more} more workers"));
            }
            parts.push(workers.join("; "));
            parts.push(
                "a handler taken away has not returned: if this lasts, restart its worker".into(),
            );
        }
        if !rooms.taken_back.is_empty() {
            let more = rooms.taken_back.len().saturating_sub(8);
            let mut steps: Vec<String> = rooms
                .taken_back
                .iter()
                .take(8)
                .map(|(pipeline, step, times)| format!("{pipeline}/{step}: {times} times"))
                .collect();
            if more > 0 {
                steps.push(format!("and {more} more steps"));
            }
            parts.push(format!(
                "tasks taken back without their worker asking to hold them: {}; a worker may be ending before it asks, and from {} times in a row each counts against the poison limit",
                steps.join(", "),
                crate::engine::serving::MAX_TAKEN_BACK + 1
            ));
        }
        let slow = !rooms.held.is_empty() || !rooms.taken_back.is_empty();
        ComponentHealth {
            component: "remote rooms",
            health: if slow { Health::Slow } else { Health::Ok },
            detail: parts.join("; "),
        }
    }

    /// Takes back a remote task that never started: its worker never asked
    /// to hold it, so its handler never ran. The step runs again under a new
    /// token, in a run in the dead letters once it is replayed, and no fence
    /// is recorded or counted against the poison limit. Returns whether the
    /// step still ran the task.
    #[cfg(feature = "remote")]
    pub(crate) fn withdraw(self: &Arc<Self>, lease: &Lease) -> bool {
        let ready: Vec<u16> = {
            let mut sh = self.shard(&lease.run);
            // Nothing is recorded: a step the take-back makes ready, such as
            // the next compensation, rests on everything submitted before
            // it, the ticket of this empty submit. A ledger that failed or
            // closed takes nothing back: the step goes at the next open.
            if self.ledger.submit(&[]).is_err() {
                return false;
            }
            if !sh
                .run_mut(&lease.run)
                .is_some_and(|r| r.withdraw(lease.step, Token::from_u64(lease.token)))
            {
                return false;
            }
            sh.live
                .get(&lease.run)
                .map(|r| r.ready().collect())
                .unwrap_or_default()
        };
        // Each step goes once what it rests on is durable (D-089): the
        // taken-back step at once, unless its progress is still on its way.
        self.dispatch(lease.run, &ready);
        true
    }

    /// Takes a task away from its worker with `verdict`: records the fence,
    /// abandons a worker still inside its handler (and starts another), and
    /// dispatches the step again, unless it is a poison task or the zombie
    /// cap is reached, when its run goes to the dead-letter queue. Returns
    /// the fence's ticket, if it recorded one (the dispatch does not wait
    /// for it).
    ///
    /// The run need not be live. In the dead letters it has its end already:
    /// the fence alone is recorded, so its letter and a replay know that the
    /// attempt is over, and nothing goes again before a replay, which starts
    /// the count of verdicts over. Cancelled, or its letter discarded, the
    /// ledger has nothing to say of the attempt, except of an at-most-once
    /// step whose effect started. The worker is taken back in every case.
    pub(crate) fn fence(
        self: &Arc<Self>,
        lease: &Lease,
        verdict: Verdict,
        slot: Option<&Arc<WorkerSlot>>,
    ) -> Option<Ticket> {
        let abandon = slot.is_some()
            && matches!(
                verdict,
                Verdict::Frozen | Verdict::Stalled | Verdict::TimedOut
            );
        let now = now_ms();
        let token = Token::from_u64(lease.token);
        let pipeline = Arc::clone(&lease.spec.name);
        let step = lease.step_name();
        let (ticket, dead, ready) = {
            let mut sh = self.shard(&lease.run);
            // The attempt in flight when its run was cancelled or ended by
            // intent: taken away, its effect may have happened, and its
            // letter says so.
            let late = sh
                .late_step(&lease.run, lease.step)
                .is_some_and(|s| s.mark == crate::core::Mark::Started(token));
            let runs = sh
                .run(&lease.run)
                .and_then(|r| r.steps.get(usize::from(lease.step)))
                .is_some_and(|s| s.state == StepState::Running { token });
            let recorded = late || runs;
            // Nothing to record: only a worker whose thread is still in the
            // handler is taken back. One that came out is about to be free,
            // its result recorded or refused.
            let hung = abandon && slot.is_some_and(|s| s.is_inside(lease.token));
            if !recorded && !hung {
                return None;
            }
            if let Some(s) = slot
                && !self.let_go(lease, verdict, s, abandon)
            {
                return None;
            }
            let live = sh.live.get(&lease.run).filter(|_| runs);
            let end = live.map_or(RunEnd::DeadLettered, |r| poison_end(r, lease.step));
            let why = live.and_then(|r| {
                let zombies = self.mon.zombies.load(Ordering::Acquire);
                if let Some(why) = poison(r, lease.step, verdict) {
                    Some(why)
                } else if abandon && zombies >= self.mon.zombie_cap {
                    Some(format!(
                        "step {step:?} was {verdict} while {zombies} abandoned workers were still \
                         running (the zombie cap)",
                    ))
                } else {
                    None
                }
            });
            let why = letter_reason(why, end);
            let dead_already = sh.dead.contains_key(&lease.run);
            let ticket = if recorded {
                let entries = fence_entries(
                    lease.run,
                    lease.step,
                    token,
                    verdict,
                    now,
                    end,
                    why.as_deref(),
                );
                let ticket = self.ledger.submit(&entries).ok()?;
                for e in &entries {
                    let d = sh.apply(e);
                    self.count(d);
                }
                Some(ticket)
            } else {
                None
            };
            // Recorded before the shard is unlocked: a reader that sees the
            // fence or the dead letter sees the stuck task too (`stuck` is
            // only ever locked after a shard, or alone).
            push_recent(
                &self.mon.stuck,
                Stuck {
                    run: lease.run,
                    pipeline: pipeline.to_string(),
                    step: step.clone(),
                    verdict,
                    worker: slot.map(|s| s.id),
                    at_ms: now,
                    dead_lettered: why.is_some() || dead_already,
                },
            );
            // The step again, or, in an ending run, whatever comes next.
            let ready: Vec<u16> = sh
                .live
                .get(&lease.run)
                .filter(|_| runs)
                .map(|r| r.ready().collect())
                .unwrap_or_default();
            (ticket, why.is_some(), ready)
        };
        #[cfg(test)]
        if let Some((reached, release)) = lock(&self.mon.faults.fence_hold).take() {
            let _ = reached.send(());
            let _ = release.recv();
        }
        // A suspect that holds the process's mark gives it up (D-088).
        if self.alone.hold.held().0 == lease.token {
            self.alone_cut(lease.token, super::alone::Cut::Fenced);
        }
        self.publish(|| MonitorEvent::TaskFenced {
            run: lease.run,
            pipeline: pipeline.to_string(),
            step,
            verdict,
            worker: slot.map(|s| s.id),
        });
        if let Some(s) = slot {
            if abandon {
                s.abandoned.store(true, Ordering::Release);
                s.retired.store(true, Ordering::Release);
                self.mon.zombies.fetch_add(1, Ordering::AcqRel);
                self.retire(s, verdict);
                // Its handler may have returned since the shard was
                // unlocked, and the worker be waiting for its next task:
                // told to leave, it leaves now, not when that task comes.
                self.queue.wake_all();
            }
            // The worker's thread is gone or left behind: the queue's count
            // of tasks in hand drops now.
            if s.pay_done() {
                self.queue.done();
            }
        }
        if dead && let Some(ticket) = ticket {
            self.after(Act {
                ticket,
                run: lease.run,
                ready: Vec::new(),
                outbox: false,
                retry: None,
                compact: true,
                finished: Some((Arc::clone(&pipeline), RunStatus::DeadLettered)),
            });
        } else if !ready.is_empty() {
            // The step again without waiting for the fence to be durable
            // (PLAN D-044): the new attempt's `TaskStarted` and everything
            // it records come after `TaskFenced` in the ledger, so none of
            // it is durable before the fence is; after a crash the step is
            // ready again either way. It still waits for its own progress,
            // a checkpoint or sub-task output it will read (D-089). Any
            // other ready step goes once what made it ready is durable; in
            // an ending run, whatever the fence made ready waits for it.
            self.dispatch(lease.run, &ready);
        }
        if abandon {
            self.top_up();
        }
        ticket
    }

    /// The worker's side of a verdict on the task it holds, under the lock
    /// of the task's shard: takes the task out of its slot, and notes that
    /// its thread was left inside, which a replay of a letter written from
    /// now on sees. `false`, and nothing done, if the worker let go of the
    /// task already.
    ///
    /// A task judged silent is taken only if it still is, read under this
    /// lock, which its worker's requests to the core take to check that it
    /// holds its step: either the request sees the fence, or this sees the
    /// request (D-087).
    fn let_go(&self, lease: &Lease, verdict: Verdict, slot: &WorkerSlot, abandon: bool) -> bool {
        if verdict == Verdict::Frozen && !slot.silent_for(self.mono(), lease.watch().heartbeat_ms) {
            return false;
        }
        if !slot.fence(lease.token) {
            return false;
        }
        if abandon {
            slot.left_inside.store(true, Ordering::Release);
        }
        true
    }

    // ------------------------------------------------------------ the ledger

    /// Records a checkpoint for the task, if it still holds its step.
    pub(crate) fn checkpoint(
        &self,
        task: &Task,
        slot: &WorkerSlot,
        state: &[u8],
    ) -> Result<u64, CtxError> {
        let (ticket, seq, new) = {
            let mut sh = self.shard(&task.run);
            let Some(r) = sh.run(&task.run) else {
                return Err(CtxError::Fenced);
            };
            let Some(st) = r.steps.get(usize::from(task.step)) else {
                return Err(CtxError::Fenced);
            };
            if st.state != (StepState::Running { token: task.token })
                || !slot.holds(task.token.get())
            {
                return Err(CtxError::Fenced);
            }
            let seq = st
                .checkpoint
                .as_ref()
                .map_or(1, |(s, _)| s.saturating_add(1));
            let new = st
                .checkpoint
                .as_ref()
                .is_none_or(|(_, old)| **old != *state);
            let e = Entry::Checkpoint {
                run: task.run,
                step: task.step,
                token: task.token,
                seq,
                state,
                sealed: self.sealed_now(&task.spec.name),
            };
            let ticket =
                self.ledger
                    .submit(std::slice::from_ref(&e))
                    .map_err(|e| CtxError::Ledger {
                        reason: e.to_string(),
                    })?;
            sh.apply(&e);
            (ticket, seq, new)
        };
        self.ledger.wait(ticket).map_err(|e| CtxError::Ledger {
            reason: e.to_string(),
        })?;
        slot.checkpoint.store(seq, Ordering::Relaxed);
        // A checkpoint is progress, and a heartbeat.
        slot.progress(task.token.get(), u64::MAX - seq, self.mono());
        // New data is progress: the step loses its suspicions, and a marked
        // suspect its mark (D-088).
        if new {
            self.alone_progress(task);
        }
        Ok(seq)
    }

    /// The output of sub-task `name` of the task's step, if one is recorded
    /// (by any worker, since the task was dispatched too); `Err` if the
    /// task no longer holds its step (fenced, or its run failed or was
    /// discarded), when the sub-task must not run.
    pub(crate) fn subtask_recorded(
        &self,
        task: &Task,
        name: &str,
    ) -> Result<Option<Arc<[u8]>>, CtxError> {
        let sh = self.shard(&task.run);
        let Some(st) = sh
            .run(&task.run)
            .and_then(|r| r.steps.get(usize::from(task.step)))
        else {
            return Err(CtxError::Fenced);
        };
        if let Some(o) = st.subtask(name) {
            // An output another attempt recorded may still be on its way to
            // the disk: it is used once it is there (D-089).
            let (o, at) = (Arc::clone(o), st.progress_ticket);
            drop(sh);
            self.ledger.wait_stamp(at).map_err(|e| CtxError::Ledger {
                reason: e.to_string(),
            })?;
            return Ok(Some(o));
        }
        if st.state == (StepState::Running { token: task.token }) {
            Ok(None)
        } else {
            Err(CtxError::Fenced)
        }
    }

    /// Records a finished sub-task. If one of the same name was recorded
    /// first (by a worker this task replaced), its output is kept and
    /// returned, so every attempt sees one output.
    pub(crate) fn subtask_done(
        &self,
        task: &Task,
        name: &str,
        output: Vec<u8>,
    ) -> Result<Arc<[u8]>, CtxError> {
        let ticket = {
            let mut sh = self.shard(&task.run);
            let Some(st) = sh
                .run(&task.run)
                .and_then(|r| r.steps.get(usize::from(task.step)))
            else {
                return Ok(output.into());
            };
            // Already done, or already recorded: in memory, which runs
            // ahead of the disk, so the answer waits until everything
            // submitted so far is durable (and fails if a sync failed).
            // `Some(None)`: done, and the answer is the output sent.
            let known: Option<Option<Arc<[u8]>>> = if matches!(st.state, StepState::Done { .. }) {
                Some(None)
            } else {
                st.subtask(name).map(|o| Some(Arc::clone(o)))
            };
            if let Some(o) = known {
                let ticket = self.ledger.submit(&[]).map_err(|e| CtxError::Ledger {
                    reason: e.to_string(),
                })?;
                drop(sh);
                self.ledger.wait(ticket).map_err(|e| CtxError::Ledger {
                    reason: e.to_string(),
                })?;
                return Ok(o.unwrap_or_else(|| output.into()));
            }
            let bytes: usize = st.subtasks.iter().map(|(_, o)| o.len()).sum();
            if st.subtasks.len() >= super::MAX_SUBTASKS
                || bytes.saturating_add(output.len()) > super::MAX_SUBTASK_BYTES
            {
                return Err(CtxError::TooLarge {
                    what: "sub-task outputs of one step",
                    size: bytes.saturating_add(output.len()),
                    limit: super::MAX_SUBTASK_BYTES,
                });
            }
            let e = Entry::SubtaskDone {
                run: task.run,
                step: task.step,
                token: task.token,
                name,
                output: &output,
                sealed: self.sealed_now(&task.spec.name),
            };
            let ticket =
                self.ledger
                    .submit(std::slice::from_ref(&e))
                    .map_err(|e| CtxError::Ledger {
                        reason: e.to_string(),
                    })?;
            sh.apply(&e);
            ticket
        };
        self.ledger.wait(ticket).map_err(|e| CtxError::Ledger {
            reason: e.to_string(),
        })?;
        // A sub-task recorded for the first time is progress too (D-088).
        self.alone_progress(task);
        Ok(output.into())
    }

    // ------------------------------------------------------------ watch

    /// Queues a monitor event for the watchers, if there are any. Free
    /// otherwise: `make` is not called.
    pub(crate) fn publish(&self, make: impl FnOnce() -> MonitorEvent) {
        self.mon.watchers.publish(make);
    }

    pub(crate) fn stop_monitor(&self) {
        self.mon.wake.stop();
        let h = lock(&self.mon.handle).take();
        if let Some(h) = h
            && h.thread().id() != std::thread::current().id()
        {
            let _ = h.join();
        }
    }

    /// Ends every watch: after the acts are drained at shutdown, since a
    /// run's `RunFinished` goes out from its act. Waits up to `limit` for
    /// what is queued to be delivered; how many events were not.
    pub(crate) fn stop_watchers(&self, limit: Duration) -> usize {
        self.mon.watchers.stop(limit)
    }

    /// The worker threads to join at shutdown: every one not abandoned.
    /// Abandoned ones may never return and are left to end on their own.
    pub(crate) fn worker_handles(&self) -> Vec<JoinHandle<()>> {
        let abandoned: HashSet<u32> = lock(&self.mon.workers)
            .iter()
            .filter(|w| w.abandoned.load(Ordering::Acquire))
            .map(|w| w.id)
            .collect();
        let mut hs = lock(&self.mon.handles);
        let ids: Vec<u32> = hs.keys().copied().collect();
        ids.into_iter()
            .filter(|id| !abandoned.contains(id))
            .filter_map(|id| hs.remove(&id))
            .collect()
    }

    pub(crate) fn zombies(&self) -> usize {
        self.mon.zombies.load(Ordering::Acquire)
    }

    /// An attempt of an at-most-once step of run `run`, which runs `spec`,
    /// that was taken away and may still make its effect, as far as this
    /// engine knows: the step's name and where it runs. Here, a worker
    /// abandoned inside the step whose thread has not ended; on a link
    /// (feature `remote`), a task taken away that its worker's connection
    /// still lists, or has not been asked about yet. A link that was lost,
    /// and anything before a restart, are not known.
    pub(crate) fn effect_still_running(&self, run: RunId, spec: &Spec) -> Option<(String, String)> {
        let once = |step: u16| {
            spec.steps
                .get(usize::from(step))
                .filter(|s| s.effect == crate::Effect::AtMostOnce)
                .map(|s| s.name.to_string())
        };
        let here = lock(&self.mon.workers).iter().find_map(|w| {
            if !w.left_inside.load(Ordering::Acquire) || w.ended.load(Ordering::Acquire) {
                return None;
            }
            let l = w.last_lease().filter(|l| l.run == run)?;
            once(l.step).map(|name| {
                (
                    name,
                    format!(
                        "worker {} of this process, taken away inside the step",
                        w.id
                    ),
                )
            })
        });
        if here.is_some() {
            return here;
        }
        #[cfg(feature = "remote")]
        if let Some((step, worker, instance)) =
            self.serving.still_running(run, |step| once(step).is_some())
        {
            return once(step).map(|name| {
                (
                    name,
                    instance.map_or_else(
                        || format!("remote worker {worker:#x}"),
                        |i| format!("remote worker {i}"),
                    ),
                )
            });
        }
        None
    }

    /// How many times the monitor has woken, and how many sweeps of the
    /// tasks out on links named a time already passed as the next due.
    #[cfg(test)]
    pub(crate) fn monitor_wakes(&self) -> (u64, u64) {
        let f = &self.mon.faults;
        (
            f.wakes.load(Ordering::Relaxed),
            f.past_next.load(Ordering::Relaxed),
        )
    }

    /// The worker that holds the task of step `step` of run `run`, and its
    /// lease.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn slot_of(&self, run: RunId, step: &str) -> Option<(Arc<WorkerSlot>, Lease)> {
        lock(&self.mon.workers).iter().find_map(|w| {
            let l = w
                .lease(w.token())
                .filter(|l| l.run == run && l.step_name() == step)?;
            Some((Arc::clone(w), l))
        })
    }

    /// Whether dead run `run` has an at-most-once attempt that may still
    /// make its effect, as [`Inner::effect_still_running`] knows.
    #[cfg(test)]
    pub(crate) fn dead_effect_still_runs(&self, run: RunId) -> bool {
        let spec = self.shard(&run).dead.get(&run).map(|r| Arc::clone(&r.spec));
        spec.is_some_and(|s| self.effect_still_running(run, &s).is_some())
    }

    /// A task taken away at open, for the snapshot's recent fences: a
    /// process that died while a suspect held the alone mark (D-088).
    pub(crate) fn note_stuck(&self, stuck: Stuck) {
        push_recent(&self.mon.stuck, stuck);
    }

    /// Counts one abandoned handler more, as a verdict that leaves one
    /// running does, for the tests that have no real one.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn pretend_abandoned(&self) {
        self.mon.zombies.fetch_add(1, Ordering::AcqRel);
    }

    /// Undoes [`Inner::pretend_abandoned`].
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn pretend_returned(&self) {
        self.mon.zombies.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The reason a fence of `step` of run `r` with `verdict` makes it a poison
/// task, if it does: its verdicts in the current attempt series would then
/// pass the step's `max_replacements`. The monitor's fences and the open's
/// count of a process that died while a suspect held the mark (D-088) both
/// check here.
pub(crate) fn poison(r: &crate::core::Run, step: u16, verdict: Verdict) -> Option<String> {
    let st = r.steps.get(usize::from(step))?;
    let spec = r.spec.steps.get(usize::from(step))?;
    // App crashes before the step's last progress are not counted again
    // (D-088).
    let counted = st.counted();
    if !super::rules::poisoned(counted, spec.watch.replacements) {
        return None;
    }
    let fences = counted.saturating_add(1);
    let mut all: Vec<String> = st.fences[st.fence_series..]
        .iter()
        .map(ToString::to_string)
        .collect();
    all.push(verdict.to_string());
    // The timeout the attempts ran under, which their own writes to the
    // disk count against.
    let timed_out =
        verdict == Verdict::TimedOut || st.fences[st.fence_series..].contains(&Verdict::TimedOut);
    let timeout = if timed_out {
        format!(", with a timeout of {}", millis(spec.watch.timeout_ms))
    } else {
        String::new()
    };
    Some(format!(
        "{} {:?} is a poison task: its worker was replaced {} time{} ({}{timeout})",
        if r.is_compensation(step) {
            "the compensation of step"
        } else {
            "step"
        },
        &*spec.name,
        fences,
        if fences == 1 { "" } else { "s" },
        all.join(", ")
    ))
}

/// `ms` as a letter gives it: whole seconds as seconds.
fn millis(ms: u64) -> String {
    if ms >= 1000 && ms % 1000 == 0 {
        format!("{} s", ms / 1000)
    } else {
        format!("{ms} ms")
    }
}

/// What the dead letter of an at-most-once step that may have run tells the
/// operator to do. The attempt that started may still run (a handler taken
/// away, a remote worker cut off or outliving its engine), so the check
/// comes once its worker has stopped.
pub(crate) const SETTLE: &str = "Its attempt may still be running and could make the effect \
     later: once its worker has stopped, check whether it happened, then replay to run it \
     again, or discard.";

/// The reason a last fence records, `why`, for a run that ends as `end`: a
/// started at-most-once step says it may have run, and what to do.
pub(crate) fn letter_reason(why: Option<String>, end: RunEnd) -> Option<String> {
    match (why, end) {
        (Some(w), RunEnd::EffectUnknown) => Some(format!(
            "{w}; it runs at most once and may have run. {SETTLE}"
        )),
        (w, _) => w,
    }
}

/// How the run ends when a fence of `step` is its last: a started
/// at-most-once step may have had its effect.
pub(crate) fn poison_end(r: &crate::core::Run, step: u16) -> RunEnd {
    if r.is_compensation(step) {
        RunEnd::CompensationFailed
    } else if r
        .steps
        .get(usize::from(step))
        .is_some_and(crate::core::StepRun::effect_started)
    {
        RunEnd::EffectUnknown
    } else {
        RunEnd::DeadLettered
    }
}

/// What a fence records: `TaskFenced`, and with `why` the step's permanent
/// failure and its run's end.
pub(crate) fn fence_entries<'a>(
    run: RunId,
    step: u16,
    token: Token,
    verdict: Verdict,
    now: u64,
    end: RunEnd,
    why: Option<&'a str>,
) -> Vec<Entry<'a>> {
    let mut entries = vec![Entry::TaskFenced {
        run,
        step,
        token,
        verdict,
    }];
    if let Some(why) = why {
        entries.push(Entry::StepFailed {
            run,
            step,
            token,
            at_ms: now,
            reason: why,
            retry_at_ms: None,
        });
        entries.push(Entry::RunFinished {
            run,
            at_ms: now,
            end,
            reason: why,
        });
    }
    entries
}

/// The verdict on one task in hand, or its next deadline. `quiet` is its
/// worker's requests to the core: `None` while one is held, when its
/// heartbeat window stands still (D-087), else when the last one ended.
fn judge(
    lease: &Lease,
    quiet: Option<u64>,
    beats: (u64, u64, u64),
    now: u64,
    next: &mut Option<u64>,
) -> Option<Verdict> {
    let w = lease.watch();
    let (beat, _, progress_at) = beats;
    let timeout_at = lease.taken.saturating_add(w.timeout_ms);
    // Held: looked at again a window from now.
    let frozen_at = quiet.map_or(u64::MAX, |q| beat.max(q).saturating_add(w.heartbeat_ms));
    let again = if quiet.is_none() {
        now.saturating_add(w.heartbeat_ms)
    } else {
        u64::MAX
    };
    let stalled_at = if progress_at == 0 {
        u64::MAX
    } else {
        progress_at.saturating_add(w.stall_ms)
    };
    if now >= timeout_at {
        return Some(Verdict::TimedOut);
    }
    if now >= frozen_at {
        return Some(Verdict::Frozen);
    }
    if now >= stalled_at {
        return Some(Verdict::Stalled);
    }
    let d = timeout_at.min(frozen_at).min(stalled_at).min(again);
    *next = Some(next.map_or(d, |n| n.min(d)));
    None
}

/// Tasks waiting for a room on a link: queued too, though not in the local
/// queue.
fn remote_waiting(inner: &Inner) -> usize {
    #[cfg(feature = "remote")]
    let n = inner.serving.rooms().waiting;
    #[cfg(not(feature = "remote"))]
    let n = {
        let _ = inner;
        0
    };
    n
}

fn step_name(spec: &Spec, step: u16) -> String {
    spec.steps
        .get(usize::from(step))
        .map_or_else(String::new, |s| s.name.to_string())
}

// ---------------------------------------------------------------- latency

const SUB: usize = 4;
const BUCKETS: usize = 64 * SUB;

/// A latency histogram in microseconds: four buckets per power of two, so a
/// percentile read from it is within 25% of the true value.
#[derive(Clone)]
pub(crate) struct Hist {
    counts: Box<[u64; BUCKETS]>,
    n: u64,
    max: u64,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            counts: Box::new([0; BUCKETS]),
            n: 0,
            max: 0,
        }
    }
}

impl Hist {
    fn bucket(v: u64) -> usize {
        let v = v.saturating_add(1);
        let o = 63 - v.leading_zeros() as usize;
        let sub = if o >= 2 {
            ((v >> (o - 2)) & 3) as usize
        } else {
            ((v << (2 - o)) & 3) as usize
        };
        (o * SUB + sub).min(BUCKETS - 1)
    }

    /// The highest value bucket `i` holds.
    fn upper(i: usize) -> u64 {
        let o = i / SUB;
        let sub = (i % SUB) as u64;
        let lo = if o >= 2 {
            (4 + sub) << (o - 2)
        } else {
            (4 + sub) >> (2 - o)
        };
        let width = if o >= 2 { 1u64 << (o - 2) } else { 1 };
        lo.saturating_add(width).saturating_sub(2)
    }

    pub(crate) fn record(&mut self, v: u64) {
        self.counts[Self::bucket(v)] += 1;
        self.n += 1;
        self.max = self.max.max(v);
    }

    fn merge(&mut self, o: &Hist) {
        for (a, b) in self.counts.iter_mut().zip(o.counts.iter()) {
            *a += b;
        }
        self.n += o.n;
        self.max = self.max.max(o.max);
    }

    fn percentile(&self, p: f64) -> u64 {
        if self.n == 0 {
            return 0;
        }
        // The rank of the p-th percentile, from 1.
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        let rank = ((p / 100.0) * self.n as f64).ceil().max(1.0) as u64;
        let mut seen = 0u64;
        for (i, c) in self.counts.iter().enumerate() {
            seen += c;
            if seen >= rank {
                return Self::upper(i).min(self.max);
            }
        }
        self.max
    }
}

// ---------------------------------------------------------------- watch

struct WatchQueue {
    events: VecDeque<MonitorEvent>,
    dropped: u64,
    stopped: bool,
}

/// The watchers of an engine and the thread that delivers to them.
pub(crate) struct Watchers {
    queue: Mutex<WatchQueue>,
    cv: Condvar,
    sinks: Sinks<Box<dyn MonitorSink>>,
    /// The delivery thread, once there is one.
    thread: Mutex<Option<std::thread::ThreadId>>,
    delivery: Arc<Delivery>,
    dropped_total: AtomicU64,
}

impl Watchers {
    fn new() -> Self {
        Self {
            queue: Mutex::new(WatchQueue {
                events: VecDeque::new(),
                dropped: 0,
                stopped: false,
            }),
            cv: Condvar::new(),
            sinks: Sinks::new(),
            thread: Mutex::new(None),
            delivery: Arc::default(),
            dropped_total: AtomicU64::new(0),
        }
    }

    fn publish(&self, make: impl FnOnce() -> MonitorEvent) {
        if self.sinks.count() == 0 {
            return;
        }
        let e = make();
        let mut q = lock(&self.queue);
        if q.stopped {
            return;
        }
        if q.events.len() >= WATCH_QUEUE {
            q.dropped += 1;
            self.dropped_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.delivery.waiting().queued();
            q.events.push_back(e);
        }
        drop(q);
        self.cv.notify_one();
    }

    fn add(self: &Arc<Self>, sink: Box<dyn MonitorSink>) -> u64 {
        let id = self.sinks.add(sink).id();
        let mut t = lock(&self.thread);
        if t.is_none() && !lock(&self.queue).stopped {
            let me = Arc::clone(self);
            *t = std::thread::Builder::new()
                .name("events-io-watch".into())
                .spawn(move || {
                    let _delivers = me.delivery.begin();
                    me.deliver();
                })
                .ok()
                .map(|h| h.thread().id());
        }
        id
    }

    /// Takes no more events and waits up to `limit` for the ones queued to
    /// be delivered. A sink that takes longer keeps its thread, which ends
    /// after it. Called from a sink, this does not wait. How many events
    /// were not delivered by then.
    fn stop(&self, limit: Duration) -> usize {
        lock(&self.queue).stopped = true;
        self.cv.notify_all();
        let thread = *lock(&self.thread);
        if thread.is_some_and(|t| t != std::thread::current().id()) {
            self.delivery.wait(limit)
        } else {
            self.delivery.waiting().count()
        }
    }

    /// Delivers queued events until stopped, then what is left.
    fn deliver(&self) {
        loop {
            let (mut batch, dropped, stopped) = {
                let mut q = lock(&self.queue);
                while q.events.is_empty() && q.dropped == 0 && !q.stopped {
                    q = self
                        .cv
                        .wait(q)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                let batch: Vec<MonitorEvent> = q.events.drain(..).collect();
                let dropped = std::mem::take(&mut q.dropped);
                (batch, dropped, q.stopped)
            };
            if dropped > 0 {
                self.delivery.waiting().queued();
                batch.insert(0, MonitorEvent::Dropped { events: dropped });
            }
            // A sink that panics is dropped; the others go on.
            let waiting = self.delivery.waiting();
            self.sinks
                .deliver(&batch, |s, e| s.event(e), || waiting.done());
            if stopped {
                return;
            }
        }
    }
}

// ---------------------------------------------------------------- public view

/// A read-only view of an engine's work: runs, tasks, workers, health and
/// latency, read on demand or pushed as they change. Cheap to clone; it
/// keeps the engine's state alive, not its threads.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let engine = events_io::Engine::builder().inline().build()?;
/// let monitor = engine.monitor();
/// let snap = monitor.snapshot()?;
/// assert_eq!(snap.live_runs, 0);
/// assert!(snap.stuck().is_empty());
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Monitor {
    pub(crate) side: super::Side,
}

impl fmt::Debug for Monitor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Monitor").finish_non_exhaustive()
    }
}

impl Monitor {
    /// The monitor of an engine whose core is `inner`.
    #[cfg(feature = "remote")]
    pub(crate) fn local(inner: Arc<Inner>) -> Self {
        Self {
            side: super::Side::Local(inner),
        }
    }

    /// Everything at once: runs in flight by pipeline, the tasks workers
    /// hold, stuck tasks with their verdicts, workers, dead letters, the
    /// ledger, the health of the engine's parts and per-step latency.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// let snap = engine.monitor().snapshot()?;
    /// let mut json = Vec::new();
    /// snap.write_json(&mut json)?;
    /// assert!(json.starts_with(b"{"));
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Only for a connected engine (feature `remote`): [`MonitorError`] when
    /// the engine that owns the ledger does not answer, or refuses.
    pub fn snapshot(&self) -> Result<Snapshot, MonitorError> {
        match &self.side {
            super::Side::Local(inner) => Ok(Self::snapshot_of(inner)),
            #[cfg(feature = "remote")]
            super::Side::Connected(c) => c.snapshot(),
        }
    }

    /// The snapshot of an engine whose core is in this process.
    pub(crate) fn snapshot_of(inner: &Arc<Inner>) -> Snapshot {
        let now = inner.mono();
        inner.watchdog(now);
        let mut pipelines: HashMap<Arc<str>, PipelineRuns> = HashMap::new();
        let mut dead_letters = 0usize;
        let mut live_runs = 0usize;
        for sh in inner.shards.iter() {
            let sh = lock(sh);
            for r in sh.live.values() {
                live_runs += 1;
                let p = pipelines
                    .entry(Arc::clone(&r.spec.name))
                    .or_insert_with(|| PipelineRuns::new(&r.spec.name));
                p.live += 1;
                for s in r.steps.iter() {
                    match s.state {
                        StepState::Running { .. } => p.running_steps += 1,
                        StepState::Retry { .. } => p.retrying_steps += 1,
                        StepState::Ready => p.ready_steps += 1,
                        _ => {}
                    }
                }
            }
            for r in sh.dead.values() {
                dead_letters += 1;
                pipelines
                    .entry(Arc::clone(&r.spec.name))
                    .or_insert_with(|| PipelineRuns::new(&r.spec.name))
                    .dead += 1;
            }
            for r in &sh.history {
                pipelines
                    .entry(Arc::clone(&r.spec.name))
                    .or_insert_with(|| PipelineRuns::new(&r.spec.name))
                    .completed_kept += 1;
            }
        }
        let mut pipelines: Vec<PipelineRuns> = pipelines.into_values().collect();
        pipelines.sort_by(|a, b| a.pipeline.cmp(&b.pipeline));
        let workers: Vec<WorkerInfo> = lock(&inner.mon.workers)
            .iter()
            .map(|w| WorkerInfo {
                worker: w.id,
                state: if w.abandoned.load(Ordering::Acquire) {
                    WorkerState::Abandoned
                } else if w.retired.load(Ordering::Acquire) {
                    WorkerState::Retiring
                } else if w.token() == IDLE {
                    WorkerState::Idle
                } else {
                    WorkerState::Busy
                },
                completed: w.done.load(Ordering::Relaxed),
                failed: w.failed.load(Ordering::Relaxed),
            })
            .collect();
        let mut latency = Vec::new();
        let mut merged: HashMap<Arc<str>, Vec<Hist>> = HashMap::new();
        for m in inner.mon.latency.iter() {
            for (name, hists) in lock(m).iter() {
                let into = merged.entry(Arc::clone(name)).or_default();
                if into.len() < hists.len() {
                    into.resize_with(hists.len(), Hist::default);
                }
                for (a, b) in into.iter_mut().zip(hists) {
                    a.merge(b);
                }
            }
        }
        let registry = inner
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, hists) in &merged {
            let spec = registry.latest(name).map(|v| Arc::clone(&v.spec));
            for (i, h) in hists.iter().enumerate() {
                if h.n == 0 {
                    continue;
                }
                latency.push(StepLatency {
                    pipeline: name.to_string(),
                    step: spec
                        .as_ref()
                        .map(|s| step_name(s, u16::try_from(i).unwrap_or(u16::MAX)))
                        .unwrap_or_default(),
                    count: h.n,
                    p50_us: h.percentile(50.0),
                    p90_us: h.percentile(90.0),
                    p99_us: h.percentile(99.0),
                    max_us: h.max,
                });
            }
        }
        drop(registry);
        latency.sort_by(|a, b| (&a.pipeline, &a.step).cmp(&(&b.pipeline, &b.step)));
        let stats = inner.ledger.stats();
        // Read before the snapshot is put together: a lock taken inside that
        // expression is held to its end, and the health below takes each
        // shard's lock, while a verdict takes `stuck` under its shard's.
        let stuck: Vec<Stuck> = lock(&inner.mon.stuck).iter().cloned().collect();
        let retired: Vec<RetiredWorker> = lock(&inner.mon.retired).iter().cloned().collect();
        Snapshot {
            at_ms: now_ms(),
            live_runs,
            dead_letters,
            queued: inner.queue.len() + remote_waiting(inner),
            pipelines,
            tasks: Self::tasks_of(inner, &TaskFilter::new()),
            stuck,
            workers,
            retired,
            zombies: inner.mon.zombies.load(Ordering::Acquire),
            ledger: LedgerInfo {
                size: stats.end.saturating_sub(stats.head),
                compacted_size: inner.compacted_size.load(Ordering::Relaxed),
                compaction_wanted: inner.compact_wanted.load(Ordering::Acquire),
                failure: inner.ledger.failure(),
            },
            health: inner.health_now(now),
            monitor_restarts: inner.mon.restarts.load(Ordering::Acquire),
            watch_dropped: inner.mon.watchers.dropped_total.load(Ordering::Relaxed),
            latency,
            #[cfg(feature = "remote")]
            remote_workers: inner.remote_workers(),
            #[cfg(not(feature = "remote"))]
            remote_workers: Vec::new(),
        }
    }

    /// One run in detail, live, dead-lettered or finished (finished runs
    /// are kept for the engine's retention, up to its history size). `None`
    /// if the engine does not know it.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// engine.on("a.b", |_| Ok(()))?;
    /// let sent = engine.emit("a.b", b"")?;
    /// engine.run_until_idle()?;
    /// let run = engine.monitor().run(sent.runs[0])?.ok_or("no run")?;
    /// assert_eq!(run.status, events_io::RunStatus::Completed);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Only for a connected engine (feature `remote`): [`MonitorError`] when
    /// the engine that owns the ledger does not answer, or refuses.
    pub fn run(&self, id: RunId) -> Result<Option<RunDetail>, MonitorError> {
        match &self.side {
            super::Side::Local(inner) => Ok(Self::run_of(inner, id)),
            #[cfg(feature = "remote")]
            super::Side::Connected(c) => c.run(id),
        }
    }

    /// A run of an engine whose core is in this process.
    pub(crate) fn run_of(inner: &Arc<Inner>, id: RunId) -> Option<RunDetail> {
        let sh = inner.shard(&id);
        let r = sh.find(&id)?;
        let status = match &r.end {
            None if r.ending.is_some() => RunStatus::Compensating,
            None => RunStatus::Running,
            Some(e) => RunStatus::of(e.kind),
        };
        let steps = r
            .steps
            .iter()
            .zip(r.spec.steps.iter())
            .map(|(s, spec)| StepDetail {
                name: spec.name.to_string(),
                compensation: spec.undoes.is_some(),
                state: match s.state {
                    StepState::Waiting => StepStatus::Waiting,
                    StepState::Ready => StepStatus::Ready,
                    StepState::Running { .. } => StepStatus::Running,
                    StepState::Retry { at_ms } => StepStatus::Retrying { at_ms },
                    StepState::Done { .. } => StepStatus::Done,
                    StepState::Skipped => StepStatus::Skipped,
                    StepState::Failed => StepStatus::Failed,
                },
                attempts: if s.state == StepState::Waiting {
                    0
                } else {
                    s.attempt().saturating_sub(u32::from(matches!(
                        s.state,
                        StepState::Ready | StepState::Retry { .. } | StepState::Failed
                    )))
                },
                failures: s
                    .failures
                    .iter()
                    .map(|f| AttemptFailure {
                        at_ms: f.at_ms,
                        reason: f.reason.to_string(),
                        retry_at_ms: f.retry_at_ms,
                    })
                    .collect(),
                verdicts: s.fences.clone(),
                checkpoint: s.checkpoint.as_ref().map(|(seq, _)| *seq),
                subtasks: s.subtasks.iter().map(|(n, _)| n.to_string()).collect(),
                done_ms: matches!(s.state, StepState::Done { .. }).then_some(s.done_at_ms),
            })
            .collect();
        Some(RunDetail {
            run: r.id,
            pipeline: r.spec.name.to_string(),
            version: r.version,
            topic: r.event.topic.to_string(),
            event: r.event.id,
            started_ms: r.started_ms,
            status,
            ended_ms: r.end.as_ref().map(|e| e.at_ms),
            reason: r
                .end
                .as_ref()
                .map(|e| e.reason.to_string())
                .or_else(|| r.ending.as_ref().map(|e| e.reason.to_string()))
                .filter(|s| !s.is_empty()),
            steps,
            unsettled: r
                .unsettled()
                .map(|(i, _)| r.spec.steps[usize::from(i)].name.to_string())
                .collect(),
        })
    }

    /// The tasks workers hold now, filtered.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use std::time::Duration;
    /// use events_io::TaskFilter;
    ///
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// let slow = engine.monitor().tasks(&TaskFilter::new().older_than(Duration::from_secs(60)))?;
    /// assert!(slow.is_empty());
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Only for a connected engine (feature `remote`): [`MonitorError`] when
    /// the engine that owns the ledger does not answer, or refuses.
    pub fn tasks(&self, filter: &TaskFilter) -> Result<Vec<TaskInfo>, MonitorError> {
        match &self.side {
            super::Side::Local(inner) => Ok(Self::tasks_of(inner, filter)),
            #[cfg(feature = "remote")]
            super::Side::Connected(c) => c.tasks(filter),
        }
    }

    /// The tasks of an engine whose core is in this process.
    pub(crate) fn tasks_of(inner: &Arc<Inner>, filter: &TaskFilter) -> Vec<TaskInfo> {
        let now = inner.mono();
        let mut out = Vec::new();
        for w in lock(&inner.mon.workers).iter() {
            let token = w.token();
            if token == IDLE {
                continue;
            }
            let Some(l) = w.lease(token) else { continue };
            let (beat, progress, progress_at) = w.beats();
            let age = now.saturating_sub(l.taken);
            if filter
                .pipeline
                .as_deref()
                .is_some_and(|p| p != &*l.spec.name)
                || age < filter.older_than_ms
            {
                continue;
            }
            let cp = w.checkpoint.load(Ordering::Relaxed);
            out.push(TaskInfo {
                run: l.run,
                pipeline: l.spec.name.to_string(),
                step: l.step_name(),
                attempt: l.attempt,
                worker: w.id,
                started_ms: l.taken_wall,
                age_ms: age,
                since_heartbeat_ms: now.saturating_sub(beat),
                progress: (progress_at != 0 && progress < u64::MAX / 2).then_some(progress),
                checkpoint: (cp != 0).then_some(cp),
            });
        }
        out.sort_by_key(|t| std::cmp::Reverse(t.age_ms));
        out
    }

    /// Calls `sink` with every monitor event from now on, on a thread of the
    /// engine's, in order. Events are pushed as they happen; nothing polls.
    /// A sink that falls more than 65,536 events behind loses the excess
    /// and is told how many with [`MonitorEvent::Dropped`]. A sink that
    /// panics is dropped. Stops when the handle is dropped or the engine
    /// shuts down.
    ///
    /// A sink may start and stop watches, its own included, and use the
    /// engine. A watch started in a sink gets the events after the one it
    /// was started at. Stopping a watch waits for a call of its sink under
    /// way, so no call comes after, except in a sink, where nothing is
    /// waited for: the call under way is the last. So do not stop a watch
    /// while you hold a lock its sink takes. A sink that blocks holds up
    /// the others; a shutdown waits for it up to its deadline, and dropping
    /// the engine without one up to a second. Events not delivered by then
    /// still are while the program runs on; the shutdown's report counts
    /// them ([`ShutdownReport::undelivered_events`]).
    ///
    /// [`ShutdownReport::undelivered_events`]: crate::ShutdownReport::undelivered_events
    ///
    /// [`MonitorEvent::RunFinished`] comes once the run's end is durable,
    /// after every event of the run published before its end was recorded.
    /// An event another thread publishes at about the same time, such as
    /// the `TaskFenced` of a fence recorded just before a cancel, can come
    /// after it; so, rarely, can the end before it, when a run that ended
    /// is replayed and ends again at once. If the ledger fails first, it never
    /// comes: watch for [`MonitorEvent::Health`] with the component
    /// `"ledger"` going [`Health::Down`] as well. The other events, and the
    /// monitor's snapshots and run details, show the state in memory, which
    /// can be a flush ahead of the disk: a step can be reported done whose
    /// result a crash then loses, and the step runs again at the next
    /// start. Shut the engine down, with time for what is still on its way
    /// to the disk, before the program exits.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use std::sync::mpsc;
    /// let engine = events_io::Engine::builder().inline().build()?;
    /// let (tx, rx) = mpsc::channel();
    /// let _watch = engine.monitor().watch(tx);
    /// engine.on("a.b", |_| Ok(()))?;
    /// engine.emit("a.b", b"")?;
    /// engine.run_until_idle()?;
    /// let first = rx.recv_timeout(std::time::Duration::from_secs(5))?;
    /// assert!(matches!(first, events_io::MonitorEvent::RunStarted { .. }));
    /// # Ok(()) }
    /// ```
    #[cfg_attr(not(feature = "remote"), allow(clippy::infallible_destructuring_match))]
    pub fn watch(&self, sink: impl MonitorSink) -> WatchHandle {
        let inner = match &self.side {
            super::Side::Local(inner) => inner,
            #[cfg(feature = "remote")]
            super::Side::Connected(c) => {
                return WatchHandle {
                    id: c.watch(Box::new(sink)),
                    from: WatchFrom::Connected(Arc::downgrade(c)),
                };
            }
        };
        let watchers = &inner.mon.watchers;
        WatchHandle {
            id: watchers.add(Box::new(sink)),
            from: WatchFrom::Local(Arc::downgrade(watchers)),
        }
    }
}

/// Receives monitor events: implemented for closures and for
/// `std::sync::mpsc::Sender<MonitorEvent>`.
pub trait MonitorSink: Send + 'static {
    /// One event, in the order they happened.
    fn event(&mut self, event: &MonitorEvent);
}

impl<F: FnMut(&MonitorEvent) + Send + 'static> MonitorSink for F {
    fn event(&mut self, event: &MonitorEvent) {
        self(event);
    }
}

impl MonitorSink for Sender<MonitorEvent> {
    fn event(&mut self, event: &MonitorEvent) {
        let _ = self.send(event.clone());
    }
}

/// Stops a watch when dropped.
pub struct WatchHandle {
    id: u64,
    from: WatchFrom,
}

enum WatchFrom {
    Local(Weak<Watchers>),
    #[cfg(feature = "remote")]
    Connected(Weak<super::connected::Connected>),
}

impl fmt::Debug for WatchHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchHandle")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl WatchHandle {
    /// Stops the watch now (as dropping the handle does).
    pub fn stop(self) {
        drop(self);
    }
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        match &self.from {
            WatchFrom::Local(w) => {
                if let Some(w) = w.upgrade() {
                    drop(w.sinks.take(self.id));
                }
            }
            #[cfg(feature = "remote")]
            WatchFrom::Connected(c) => {
                if let Some(c) = c.upgrade() {
                    c.unwatch(self.id);
                }
            }
        }
    }
}

/// Something that happened, as a watcher receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MonitorEvent {
    /// An event started a run.
    RunStarted {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
    },
    /// A worker took a step.
    StepStarted {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
        /// The attempt, from 1.
        attempt: u32,
        /// The worker that took it.
        worker: u32,
    },
    /// A step completed.
    StepCompleted {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
        /// How long its handler ran, in microseconds.
        micros: u64,
    },
    /// A step's condition was false, so the step was skipped.
    StepSkipped {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
    },
    /// An attempt of a step failed.
    StepFailed {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
        /// The attempt that failed, from 1.
        attempt: u32,
        /// The handler's reason.
        reason: String,
        /// When it is tried again, if it is.
        retry_at_ms: Option<u64>,
    },
    /// The monitor took a step away from its worker.
    TaskFenced {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
        /// Why.
        verdict: Verdict,
        /// The worker it was taken from, if one held it.
        worker: Option<u32>,
    },
    /// A run is ending: a step failed for good with completed steps to
    /// compensate, or the run was cancelled. No step of it runs forward
    /// any more.
    Compensating {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// Why it is ending.
        reason: String,
    },
    /// A step's compensation completed.
    StepCompensated {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step that was undone.
        step: String,
    },
    /// A run finished. Sent once its end is durable: a program that exits
    /// on it finds the run ended at its next start. Never sent if the
    /// ledger fails before the end is durable; the ledger's
    /// [`MonitorEvent::Health`] says so.
    RunFinished {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// How it ended.
        status: RunStatus,
    },
    /// A worker thread started (at open, or to replace one).
    WorkerStarted {
        /// Its number.
        worker: u32,
    },
    /// A worker was retired, abandoned, or found ended. A remote worker
    /// (feature `remote`) is retired when it answers no probe (`Dead`; its
    /// connection is closed) or is quarantined (`Misbehaving`).
    WorkerRetired {
        /// Its number. A remote worker's, one per connection, has the top
        /// bit set (`0x8000_0000`).
        worker: u32,
        /// Why.
        verdict: Verdict,
    },
    /// A part of the engine changed health.
    Health {
        /// `ledger`, `workers`, `acknowledger` or `monitor`.
        component: &'static str,
        /// Its health now.
        health: Health,
        /// A line about it.
        detail: String,
    },
    /// This many events were dropped because the watchers fell behind.
    Dropped {
        /// How many.
        events: u64,
    },
    /// An HTTP step's destination was refused (PLAN-0.5 D-h). The same
    /// event goes to the engine's security sink as a security signal.
    SecurityRefusal {
        /// The run.
        run: RunId,
        /// Its pipeline.
        pipeline: String,
        /// The step.
        step: String,
        /// The host as the step's URL names it.
        host: String,
        /// The port.
        port: u16,
        /// The refused address, when one address was the reason.
        addr: Option<std::net::IpAddr>,
        /// Why, in words.
        reason: String,
    },
    /// A link was refused (remote mode, PLAN-0.6 section 4): at the door,
    /// in the handshake, or for a frame. The same event goes to the
    /// engine's security sink as a security signal.
    LinkRefusal {
        /// What was refused, as the security signal's path names it, such
        /// as `"remote.handshake.failed"`.
        path: &'static str,
        /// The link's address, when it has one (a local link has none).
        peer: Option<std::net::SocketAddr>,
        /// The key id the link named, if it got that far.
        key_id: Option<u32>,
        /// The name of the engine's key with that id, when it holds one.
        key_name: Option<String>,
        /// Why, in words.
        reason: String,
    },
    /// A pipeline was defined over a link (remote mode, D-069). The same
    /// event goes to the security sink as a `remote.define` signal, and a
    /// new version is recorded in the ledger with the key that defined it.
    RemoteDefine {
        /// The pipeline.
        pipeline: String,
        /// Its version after the define.
        version: u32,
        /// Whether the define made that version (`false` when the
        /// definition was already the latest).
        new: bool,
        /// The link's address, when it has one.
        peer: Option<std::net::SocketAddr>,
        /// The key that defined it.
        key_id: u32,
        /// That key's name.
        key_name: String,
    },
    /// A connection started serving handlers (feature `remote`): a remote
    /// worker. A connection that restates what it serves joins again
    /// under a new number.
    RemoteWorkerJoined {
        /// Its number, with the top bit set (`0x8000_0000`).
        worker: u32,
        /// The key it authenticated with.
        key_id: u32,
        /// The instance a `Supervisor` started its
        /// process as, if one did.
        instance: Option<String>,
    },
    /// A remote worker's connection closed, or it restated what it serves.
    /// Its tasks keep their leases until they lapse or move to its next
    /// connection.
    RemoteWorkerLeft {
        /// Its number.
        worker: u32,
    },
}

/// How a run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RunStatus {
    /// In flight.
    Running,
    /// Ending: running its compensations, or sending its last follow-ups,
    /// after a step failed for good or a cancel.
    Compensating,
    /// Every step completed and every follow-up was sent.
    Completed,
    /// A step failed for good, and every completed step with a compensation
    /// was compensated.
    Compensated,
    /// Cancelled ([`Engine::cancel`](crate::Engine::cancel)).
    Cancelled,
    /// In the dead-letter queue: a step, or a compensation, failed for good.
    DeadLettered,
}

impl RunStatus {
    /// The status of a run that ended this way.
    pub(crate) fn of(end: RunEnd) -> Self {
        match end {
            RunEnd::Completed => Self::Completed,
            RunEnd::Compensated => Self::Compensated,
            RunEnd::Cancelled => Self::Cancelled,
            _ => Self::DeadLettered,
        }
    }
}

/// How a step of a run stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StepStatus {
    /// A step it comes after is not complete.
    Waiting,
    /// Ready, waiting for a worker (or for its handler to be registered).
    Ready,
    /// A worker holds it.
    Running,
    /// Failed; tried again at this wall-clock time.
    Retrying {
        /// Milliseconds since the Unix epoch.
        at_ms: u64,
    },
    /// Completed.
    Done,
    /// Its condition was false.
    Skipped,
    /// Failed for good.
    Failed,
}

/// The health of a part of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Health {
    /// Working.
    Ok,
    /// Working, but behind or short of threads.
    Slow,
    /// Not working.
    Down,
}

/// The health of one part of the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ComponentHealth {
    /// `ledger`, `workers`, `acknowledger`, `monitor`, `local alone`,
    /// `remote rooms` or `unsettled effects` (since 0.7.3).
    pub component: &'static str,
    /// Its health.
    pub health: Health,
    /// A line about it.
    pub detail: String,
}

impl ComponentHealth {
    fn ok(component: &'static str) -> Self {
        Self {
            component,
            health: Health::Ok,
            detail: String::new(),
        }
    }
}

/// Runs of one pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineRuns {
    /// The pipeline.
    pub pipeline: String,
    /// Runs in flight.
    pub live: usize,
    /// Steps of those runs a worker holds.
    pub running_steps: usize,
    /// Steps waiting for a worker.
    pub ready_steps: usize,
    /// Steps waiting to be tried again.
    pub retrying_steps: usize,
    /// Runs in the dead-letter queue.
    pub dead: usize,
    /// Finished runs kept for their detail.
    pub completed_kept: usize,
}

impl PipelineRuns {
    fn new(name: &str) -> Self {
        Self {
            pipeline: name.to_owned(),
            live: 0,
            running_steps: 0,
            ready_steps: 0,
            retrying_steps: 0,
            dead: 0,
            completed_kept: 0,
        }
    }
}

/// A task a worker holds.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TaskInfo {
    /// The run.
    pub run: RunId,
    /// Its pipeline.
    pub pipeline: String,
    /// The step.
    pub step: String,
    /// The attempt, from 1.
    pub attempt: u32,
    /// The worker holding it.
    pub worker: u32,
    /// When the worker took it, in milliseconds since the Unix epoch.
    pub started_ms: u64,
    /// How long the worker has held it.
    pub age_ms: u64,
    /// Since its last heartbeat (or since it was taken).
    pub since_heartbeat_ms: u64,
    /// The last progress it reported, if any.
    pub progress: Option<u64>,
    /// The sequence number of its last checkpoint, if any.
    pub checkpoint: Option<u64>,
}

/// Which tasks [`Monitor::tasks`] returns.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// let f = events_io::TaskFilter::new().pipeline("orders").older_than(Duration::from_secs(30));
/// # let _ = f;
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskFilter {
    pub(crate) pipeline: Option<String>,
    pub(crate) older_than_ms: u64,
}

impl TaskFilter {
    /// Every task.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Only tasks of this pipeline.
    #[must_use]
    pub fn pipeline(mut self, name: &str) -> Self {
        self.pipeline = Some(name.to_owned());
        self
    }

    /// Only tasks held for at least this long.
    #[must_use]
    pub fn older_than(mut self, d: std::time::Duration) -> Self {
        self.older_than_ms = u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
        self
    }
}

/// A task the monitor took away from its worker.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stuck {
    /// The run.
    pub run: RunId,
    /// Its pipeline.
    pub pipeline: String,
    /// The step.
    pub step: String,
    /// Why it was taken away.
    pub verdict: Verdict,
    /// The worker it was taken from, if one held it.
    pub worker: Option<u32>,
    /// When, in milliseconds since the Unix epoch.
    pub at_ms: u64,
    /// Whether its run went to the dead-letter queue (a poison task, or the
    /// zombie cap) instead of being dispatched again, or was there already.
    pub dead_lettered: bool,
}

/// What a worker is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkerState {
    /// Waiting for a task.
    Idle,
    /// Running a task.
    Busy,
    /// Leaving after its task in hand (retired by a verdict).
    Retiring,
    /// Taken away from its task; its thread is left to end on its own.
    Abandoned,
}

/// One worker thread.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerInfo {
    /// Its number.
    pub worker: u32,
    /// What it is doing.
    pub state: WorkerState,
    /// Steps it completed.
    pub completed: u64,
    /// Attempts it failed.
    pub failed: u64,
}

/// A worker the monitor retired.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetiredWorker {
    /// Its number. A remote worker's, one per connection, has the top bit
    /// set (`0x8000_0000`).
    pub worker: u32,
    /// Why.
    pub verdict: Verdict,
    /// When, in milliseconds since the Unix epoch.
    pub at_ms: u64,
}

/// The ledger, as a snapshot shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LedgerInfo {
    /// Bytes in the log.
    pub size: u64,
    /// Bytes in the log after the last compaction.
    pub compacted_size: u64,
    /// Whether a compaction is wanted and not yet done.
    pub compaction_wanted: bool,
    /// What made the ledger fail, if it failed.
    pub failure: Option<String>,
}

/// How long one step's handler takes, in microseconds, since the engine
/// opened. Percentiles are within 25% of the true value.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StepLatency {
    /// The pipeline.
    pub pipeline: String,
    /// The step.
    pub step: String,
    /// Completions measured.
    pub count: u64,
    /// Median.
    pub p50_us: u64,
    /// 90th percentile.
    pub p90_us: u64,
    /// 99th percentile.
    pub p99_us: u64,
    /// Slowest.
    pub max_us: u64,
}

/// Everything the monitor shows at one moment. See [`Monitor::snapshot`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Snapshot {
    /// When, in milliseconds since the Unix epoch.
    pub at_ms: u64,
    /// Runs in flight.
    pub live_runs: usize,
    /// Runs in the dead-letter queue.
    pub dead_letters: usize,
    /// Tasks waiting for a worker: in the local queue, and waiting for a
    /// room on a link.
    pub queued: usize,
    /// Runs by pipeline.
    pub pipelines: Vec<PipelineRuns>,
    /// Tasks workers hold, longest held first.
    pub tasks: Vec<TaskInfo>,
    /// The last 256 tasks the monitor took away, oldest first.
    pub stuck: Vec<Stuck>,
    /// Worker threads.
    pub workers: Vec<WorkerInfo>,
    /// The last 256 workers retired, oldest first.
    pub retired: Vec<RetiredWorker>,
    /// Abandoned workers still running their handler.
    pub zombies: usize,
    /// The ledger.
    pub ledger: LedgerInfo,
    /// The health of the engine's parts.
    pub health: Vec<ComponentHealth>,
    /// How often the watchdog restarted the monitor.
    pub monitor_restarts: u64,
    /// Monitor events dropped because watchers fell behind.
    pub watch_dropped: u64,
    /// Per-step handler latency.
    pub latency: Vec<StepLatency>,
    /// The connections serving handlers (feature `remote`; empty without
    /// it), by worker number.
    pub remote_workers: Vec<RemoteWorker>,
}

/// A connection serving handlers, as a snapshot shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RemoteWorker {
    /// Its number, with the top bit set (`0x8000_0000`).
    pub worker: u32,
    /// The key it authenticated with.
    pub key_id: u32,
    /// The instance a `Supervisor` started its process
    /// as, if one did.
    pub instance: Option<String>,
    /// The handlers it serves.
    pub handlers: Vec<String>,
    /// How many tasks it runs at once.
    pub capacity: u32,
    /// How many it holds now.
    pub held: u32,
    /// It is given no tasks for a while: one of its tasks froze or stalled.
    pub suspect: bool,
    /// It is quarantined: its failures kept succeeding elsewhere.
    pub quarantined: bool,
}

impl Snapshot {
    /// The tasks the monitor took away, with their verdicts.
    #[must_use]
    pub fn stuck(&self) -> &[Stuck] {
        &self.stuck
    }

    /// Writes the snapshot as one JSON object.
    ///
    /// # Errors
    ///
    /// Whatever `w` returns.
    pub fn write_json(&self, w: &mut dyn io::Write) -> io::Result<()> {
        let mut j = Json::new(w);
        j.open('{')?;
        j.num("at_ms", self.at_ms)?;
        j.num("live_runs", self.live_runs as u64)?;
        j.num("dead_letters", self.dead_letters as u64)?;
        j.num("queued", self.queued as u64)?;
        j.num("zombies", self.zombies as u64)?;
        j.num("monitor_restarts", self.monitor_restarts)?;
        j.num("watch_dropped", self.watch_dropped)?;
        j.key("pipelines")?;
        j.open('[')?;
        for p in &self.pipelines {
            j.open('{')?;
            j.str("pipeline", &p.pipeline)?;
            j.num("live", p.live as u64)?;
            j.num("running_steps", p.running_steps as u64)?;
            j.num("ready_steps", p.ready_steps as u64)?;
            j.num("retrying_steps", p.retrying_steps as u64)?;
            j.num("dead", p.dead as u64)?;
            j.num("completed_kept", p.completed_kept as u64)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("tasks")?;
        j.open('[')?;
        for t in &self.tasks {
            j.open('{')?;
            j.str("run", &t.run.to_string())?;
            j.str("pipeline", &t.pipeline)?;
            j.str("step", &t.step)?;
            j.num("attempt", u64::from(t.attempt))?;
            j.num("worker", u64::from(t.worker))?;
            j.num("started_ms", t.started_ms)?;
            j.num("age_ms", t.age_ms)?;
            j.num("since_heartbeat_ms", t.since_heartbeat_ms)?;
            j.opt("progress", t.progress)?;
            j.opt("checkpoint", t.checkpoint)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("stuck")?;
        j.open('[')?;
        for s in &self.stuck {
            j.open('{')?;
            j.str("run", &s.run.to_string())?;
            j.str("pipeline", &s.pipeline)?;
            j.str("step", &s.step)?;
            j.str("verdict", &s.verdict.to_string())?;
            j.opt("worker", s.worker.map(u64::from))?;
            j.num("at_ms", s.at_ms)?;
            j.bool("dead_lettered", s.dead_lettered)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("workers")?;
        j.open('[')?;
        for w in &self.workers {
            j.open('{')?;
            j.num("worker", u64::from(w.worker))?;
            j.str(
                "state",
                match w.state {
                    WorkerState::Idle => "idle",
                    WorkerState::Busy => "busy",
                    WorkerState::Retiring => "retiring",
                    WorkerState::Abandoned => "abandoned",
                },
            )?;
            j.num("completed", w.completed)?;
            j.num("failed", w.failed)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("retired")?;
        j.open('[')?;
        for r in &self.retired {
            j.open('{')?;
            j.num("worker", u64::from(r.worker))?;
            j.str("verdict", &r.verdict.to_string())?;
            j.num("at_ms", r.at_ms)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("remote_workers")?;
        j.open('[')?;
        for r in &self.remote_workers {
            j.open('{')?;
            j.num("worker", u64::from(r.worker))?;
            j.num("key_id", u64::from(r.key_id))?;
            match &r.instance {
                Some(i) => j.str("instance", i)?,
                None => j.null("instance")?,
            }
            j.key("handlers")?;
            j.open('[')?;
            for h in &r.handlers {
                j.item(h)?;
            }
            j.close(']')?;
            j.num("capacity", u64::from(r.capacity))?;
            j.num("held", u64::from(r.held))?;
            j.bool("suspect", r.suspect)?;
            j.bool("quarantined", r.quarantined)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("ledger")?;
        j.open('{')?;
        j.num("size", self.ledger.size)?;
        j.num("compacted_size", self.ledger.compacted_size)?;
        j.bool("compaction_wanted", self.ledger.compaction_wanted)?;
        match &self.ledger.failure {
            Some(f) => j.str("failure", f)?,
            None => j.null("failure")?,
        }
        j.close('}')?;
        j.key("health")?;
        j.open('[')?;
        for h in &self.health {
            j.open('{')?;
            j.str("component", h.component)?;
            j.str(
                "health",
                match h.health {
                    Health::Ok => "ok",
                    Health::Slow => "slow",
                    Health::Down => "down",
                },
            )?;
            j.str("detail", &h.detail)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.key("latency")?;
        j.open('[')?;
        for l in &self.latency {
            j.open('{')?;
            j.str("pipeline", &l.pipeline)?;
            j.str("step", &l.step)?;
            j.num("count", l.count)?;
            j.num("p50_us", l.p50_us)?;
            j.num("p90_us", l.p90_us)?;
            j.num("p99_us", l.p99_us)?;
            j.num("max_us", l.max_us)?;
            j.close('}')?;
        }
        j.close(']')?;
        j.close('}')
    }
}

/// A run in detail. See [`Monitor::run`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunDetail {
    /// The run.
    pub run: RunId,
    /// Its pipeline.
    pub pipeline: String,
    /// The pipeline version it runs.
    pub version: u32,
    /// The topic of the event that started it.
    pub topic: String,
    /// The event that started it.
    pub event: crate::id::EventId,
    /// When it started, in milliseconds since the Unix epoch.
    pub started_ms: u64,
    /// How it stands.
    pub status: RunStatus,
    /// When it finished, if it did.
    pub ended_ms: Option<u64>,
    /// Why it is ending or ended, if not by completing: the failure that
    /// dead-lettered it or that it compensated for, or its cancel.
    pub reason: Option<String>,
    /// Its steps, in definition order, then the compensations of those
    /// that have one ([`StepDetail::compensation`]).
    pub steps: Vec<StepDetail>,
    /// For a run that ended by intent (cancelled, or compensated): its
    /// [`Effect::AtMostOnce`](crate::Effect::AtMostOnce) steps whose effect
    /// record was written and whose result was not, while it stays so.
    /// Each is still running, or has a letter
    /// ([`DeadLetterKind::EffectUnsettled`](crate::DeadLetterKind::EffectUnsettled))
    /// until it is discarded. Empty for any other run. A connected engine
    /// (feature `remote`) does not receive it, and lists none: read the
    /// dead letters there. Since 0.7.3.
    pub unsettled: Vec<String>,
}

/// One step of a run in detail.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StepDetail {
    /// The step.
    pub name: String,
    /// Whether this is the compensation of the step of that name. A run
    /// lists its pipeline's steps, then the compensation of each step that
    /// has one; a compensation stays `Waiting` unless its run compensates.
    pub compensation: bool,
    /// How it stands.
    pub state: StepStatus,
    /// Attempts made in the current attempt series (a dead-letter replay
    /// starts a new series). A worker replacement is not an attempt.
    pub attempts: u32,
    /// Every failed attempt kept (up to 256), oldest first. Only the last
    /// one keeps its reason across a compaction.
    pub failures: Vec<AttemptFailure>,
    /// Every verdict that took this step away from a worker, oldest first.
    pub verdicts: Vec<Verdict>,
    /// The sequence number of its last checkpoint, while it runs.
    pub checkpoint: Option<u64>,
    /// The sub-tasks it finished, while it runs.
    pub subtasks: Vec<String>,
    /// When it completed.
    pub done_ms: Option<u64>,
}

/// One failed attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AttemptFailure {
    /// When, in milliseconds since the Unix epoch.
    pub at_ms: u64,
    /// The handler's reason (empty for all but the last one after a
    /// compaction).
    pub reason: String,
    /// When it was to be tried again, if it was.
    pub retry_at_ms: Option<u64>,
}

/// A small JSON writer: objects, arrays, strings and numbers.
struct Json<'a> {
    w: &'a mut dyn io::Write,
    /// Whether the open container needs a comma before its next item.
    comma: Vec<bool>,
    /// A key was just written: the next container is its value.
    after_key: bool,
}

impl<'a> Json<'a> {
    fn new(w: &'a mut dyn io::Write) -> Self {
        Self {
            w,
            comma: Vec::new(),
            after_key: false,
        }
    }

    fn sep(&mut self) -> io::Result<()> {
        if let Some(c) = self.comma.last_mut() {
            if *c {
                self.w.write_all(b",")?;
            }
            *c = true;
        }
        Ok(())
    }

    fn open(&mut self, c: char) -> io::Result<()> {
        if !std::mem::take(&mut self.after_key) {
            self.sep()?;
        }
        write!(self.w, "{c}")?;
        self.comma.push(false);
        Ok(())
    }

    fn close(&mut self, c: char) -> io::Result<()> {
        self.comma.pop();
        write!(self.w, "{c}")
    }

    fn key(&mut self, k: &str) -> io::Result<()> {
        self.sep()?;
        write_str(self.w, k)?;
        self.w.write_all(b":")?;
        self.after_key = true;
        Ok(())
    }

    fn str(&mut self, k: &str, v: &str) -> io::Result<()> {
        self.key(k)?;
        self.after_key = false;
        write_str(self.w, v)
    }

    fn num(&mut self, k: &str, v: u64) -> io::Result<()> {
        self.key(k)?;
        self.after_key = false;
        write!(self.w, "{v}")
    }

    fn opt(&mut self, k: &str, v: Option<u64>) -> io::Result<()> {
        match v {
            Some(v) => self.num(k, v),
            None => self.null(k),
        }
    }

    fn bool(&mut self, k: &str, v: bool) -> io::Result<()> {
        self.key(k)?;
        self.after_key = false;
        self.w.write_all(if v { b"true" } else { b"false" })
    }

    fn null(&mut self, k: &str) -> io::Result<()> {
        self.key(k)?;
        self.after_key = false;
        self.w.write_all(b"null")
    }
    /// A string as an element of the array open now.
    fn item(&mut self, v: &str) -> io::Result<()> {
        self.sep()?;
        write_str(self.w, v)
    }
}

fn write_str(w: &mut dyn io::Write, s: &str) -> io::Result<()> {
    w.write_all(b"\"")?;
    for c in s.chars() {
        match c {
            '"' => w.write_all(b"\\\"")?,
            '\\' => w.write_all(b"\\\\")?,
            '\n' => w.write_all(b"\\n")?,
            '\r' => w.write_all(b"\\r")?,
            '\t' => w.write_all(b"\\t")?,
            c if (c as u32) < 0x20 => write!(w, "\\u{:04x}", c as u32)?,
            c => write!(w, "{c}")?,
        }
    }
    w.write_all(b"\"")
}
