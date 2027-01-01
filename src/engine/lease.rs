//! Lease slots and the monitor's wake-up.
//!
//! Each worker thread owns one [`Slot`]. Taking a task publishes the task's
//! token in the slot; a heartbeat or a progress report is a load of that
//! token and two relaxed stores, with no lock, no allocation and no disk.
//! The monitor fences a task by swapping its token out of the slot, under
//! the lock of the task's shard, so a fence and the task's completion (also
//! checked under that lock) are ordered: one of them wins, and the other
//! sees it.
//!
//! Under `--cfg events_io_loom` the atomics and locks are loom's, for the
//! models at the end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Condvar, Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Condvar, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::{sync::PoisonError, time::Duration};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// No task: the token a slot holds when idle or after a fence.
pub(crate) const IDLE: u64 = 0;

/// The requests about one task that the engine holds (D-087): while one
/// is held, the task's heartbeat window stands still, since the time is
/// the engine's (a durable wait, a busy job thread, a shard lock), not the
/// handler's. When the last one ends, the window starts again from then.
///
/// A request counts from [`begin`](Self::begin) to [`end`](Self::end); a
/// judge reads [`quiet_since`](Self::quiet_since) and then decides under
/// the lock the request's record is checked under, so either the judge
/// sees the request, or the request sees the judge's fence and records
/// nothing.
#[derive(Default)]
pub(crate) struct Asks {
    held: AtomicU32,
    /// When the last request ended, on the clock its holder judges on (0
    /// before the first).
    ended: AtomicU64,
}

impl Asks {
    pub(crate) fn begin(&self) {
        self.held.fetch_add(1, Ordering::SeqCst);
    }

    /// The request ended at `now`. The time is stored first, so a judge
    /// that sees the count drop sees the time too.
    pub(crate) fn end(&self, now: u64) {
        self.ended.fetch_max(now.max(1), Ordering::Release);
        self.held.fetch_sub(1, Ordering::SeqCst);
    }

    /// `None` while a request is held; otherwise when the last one ended
    /// (0 if none has).
    pub(crate) fn quiet_since(&self) -> Option<u64> {
        if self.held.load(Ordering::SeqCst) > 0 {
            None
        } else {
            Some(self.ended.load(Ordering::Acquire))
        }
    }
}

/// The task requests a serving connection received and has not answered
/// yet, by the lease each names: its token and secret (D-087). The sweep
/// holds those leases and no other, so a request about nothing holds
/// nothing, and a busy connection does not hold its silent tasks. The lock
/// is the connection's own: its thread takes it as a request arrives, the
/// job that answers it as the answer is ready, and the sweep once a round.
#[cfg(feature = "remote")]
#[derive(Default)]
pub(crate) struct Arrivals(Mutex<Vec<(u64, u64)>>);

#[cfg(feature = "remote")]
impl Arrivals {
    /// A request about the lease `task` (token, secret) arrived.
    pub(crate) fn arrived(&self, task: (u64, u64)) {
        lock(&self.0).push(task);
    }

    /// Its answer is ready, after its task's [`Asks::end`] if it found its
    /// lease, so the sweep sees one or the other throughout.
    pub(crate) fn answered(&self, task: (u64, u64)) {
        let mut v = lock(&self.0);
        if let Some(i) = v.iter().position(|t| *t == task) {
            v.swap_remove(i);
        }
    }

    /// Adds the leases asked about to `out`.
    pub(crate) fn add_to(&self, out: &mut std::collections::HashSet<(u64, u64)>) {
        out.extend(lock(&self.0).iter().copied());
    }
}

/// One worker's lease slot.
pub(crate) struct Slot<L> {
    /// The worker's number, as the monitor reports it. 0 for the inline
    /// runner.
    pub(crate) id: u32,
    /// The worker's slot in the slot file (D-088), or `u32::MAX` for none.
    pub(crate) place: u32,
    /// The token of the task the worker holds, or [`IDLE`].
    token: AtomicU64,
    /// Monotonic milliseconds of the last heartbeat (or of the take).
    beat: AtomicU64,
    /// The last progress value reported.
    progress: AtomicU64,
    /// When progress last moved; 0 if the task never reported any.
    progress_at: AtomicU64,
    /// The last checkpoint's sequence number.
    pub(crate) checkpoint: AtomicU64,
    /// Whether the queue's `done` for the task in hand is still owed. The
    /// worker pays it when the task ends, or the monitor when it abandons
    /// the worker: whoever swaps it first.
    owes_done: AtomicBool,
    /// Leave after the task in hand.
    pub(crate) retired: AtomicBool,
    /// Taken away from its task by the monitor; the thread may never return.
    pub(crate) abandoned: AtomicBool,
    /// Taken away while its thread may be inside the task's condition or
    /// handler: set under the task's shard lock, with the fence, so a dead
    /// letter written there sees it at once (`abandoned` comes after).
    pub(crate) left_inside: AtomicBool,
    /// The token of the task whose condition or handler the thread is in, or
    /// [`IDLE`]: set after `token`, and back to [`IDLE`] before a result of
    /// the task is recorded and before its effect record is flushed.
    inside: AtomicU64,
    /// The thread has ended.
    pub(crate) ended: AtomicBool,
    /// Attempts this worker failed that later succeeded on another worker,
    /// in a row.
    pub(crate) suspect: AtomicU32,
    pub(crate) done: AtomicU64,
    pub(crate) failed: AtomicU64,
    /// The requests its task's worker is waiting on: the engine's time.
    pub(crate) asks: Asks,
    /// What the task in hand is: written before the token is published.
    lease: Mutex<Option<L>>,
}

impl<L: Clone> Slot<L> {
    #[cfg(any(test, feature = "remote"))]
    pub(crate) fn new(id: u32) -> Self {
        Self::placed(id, u32::MAX)
    }

    /// A slot for worker `id`, whose handlers are noted in slot `place` of
    /// the slot file (D-088).
    pub(crate) fn placed(id: u32, place: u32) -> Self {
        Self {
            id,
            place,
            token: AtomicU64::new(IDLE),
            beat: AtomicU64::new(0),
            progress: AtomicU64::new(0),
            progress_at: AtomicU64::new(0),
            checkpoint: AtomicU64::new(0),
            owes_done: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            left_inside: AtomicBool::new(false),
            inside: AtomicU64::new(IDLE),
            ended: AtomicBool::new(false),
            suspect: AtomicU32::new(0),
            done: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            asks: Asks::default(),
            lease: Mutex::new(None),
        }
    }

    /// Takes a task: records its lease, then publishes its token. The store
    /// is sequentially consistent so that the monitor's wake-up check that
    /// follows it (see [`Wake::notice`]) cannot be ordered before it.
    pub(crate) fn take(&self, token: u64, lease: L, now: u64, checkpoint: u64) {
        self.owes_done.store(true, Ordering::Relaxed);
        self.beat.store(now, Ordering::Relaxed);
        self.progress.store(0, Ordering::Relaxed);
        self.progress_at.store(0, Ordering::Relaxed);
        self.checkpoint.store(checkpoint, Ordering::Relaxed);
        *lock(&self.lease) = Some(lease);
        self.token.store(token, Ordering::SeqCst);
    }

    /// Takes a task without recording a lease: for a slot no monitor reads.
    pub(crate) fn take_bare(&self, token: u64, now: u64, checkpoint: u64) {
        self.owes_done.store(true, Ordering::Relaxed);
        self.beat.store(now, Ordering::Relaxed);
        self.progress.store(0, Ordering::Relaxed);
        self.progress_at.store(0, Ordering::Relaxed);
        self.checkpoint.store(checkpoint, Ordering::Relaxed);
        self.token.store(token, Ordering::SeqCst);
    }

    /// Lets go of the task, if the slot still holds it.
    pub(crate) fn release(&self, token: u64) {
        let _ = self
            .token
            .compare_exchange(token, IDLE, Ordering::AcqRel, Ordering::Relaxed);
    }

    /// Whether the queue's `done` for the task in hand is still owed; the
    /// first caller pays it.
    pub(crate) fn pay_done(&self) -> bool {
        self.owes_done.swap(false, Ordering::AcqRel)
    }

    /// The token the slot holds.
    pub(crate) fn token(&self) -> u64 {
        self.token.load(Ordering::Acquire)
    }

    pub(crate) fn holds(&self, token: u64) -> bool {
        self.token() == token
    }

    /// A heartbeat from the task holding `token`. Refused once it was fenced.
    pub(crate) fn heartbeat(&self, token: u64, now: u64) -> bool {
        if !self.holds(token) {
            return false;
        }
        self.beat.store(now, Ordering::Relaxed);
        true
    }

    /// A progress report, which is also a heartbeat.
    pub(crate) fn progress(&self, token: u64, n: u64, now: u64) -> bool {
        if !self.holds(token) {
            return false;
        }
        if self.progress.swap(n, Ordering::Relaxed) != n
            || self.progress_at.load(Ordering::Relaxed) == 0
        {
            self.progress_at.store(now, Ordering::Relaxed);
        }
        self.beat.store(now, Ordering::Relaxed);
        true
    }

    /// The thread goes into the condition or the handler of the task holding
    /// `token`.
    pub(crate) fn enter(&self, token: u64) {
        self.inside.store(token, Ordering::Release);
    }

    /// It came out, by returning or by a panic.
    pub(crate) fn leave(&self) {
        self.inside.store(IDLE, Ordering::Release);
    }

    /// Whether the thread is in the condition or the handler of the task
    /// holding `token`. Asked under the lock of the task's shard, which a
    /// result is recorded under after [`leave`](Self::leave), a yes says
    /// that no result of the task is recorded.
    pub(crate) fn is_inside(&self, token: u64) -> bool {
        token != IDLE && self.inside.load(Ordering::Acquire) == token
    }

    /// The monitor takes the task away. Called under the lock of the task's
    /// shard, after checking the step still runs under `token`, or that the
    /// thread [is inside](Self::is_inside) a task the ledger has nothing
    /// more to say of.
    pub(crate) fn fence(&self, token: u64) -> bool {
        token != IDLE
            && self
                .token
                .compare_exchange(token, IDLE, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    /// The lease of the task the slot holds, if the slot still holds `token`
    /// once it is read.
    pub(crate) fn lease(&self, token: u64) -> Option<L> {
        let l = lock(&self.lease).clone();
        if self.holds(token) { l } else { None }
    }

    /// The lease of the last task the slot took, whether or not it still
    /// holds it.
    pub(crate) fn last_lease(&self) -> Option<L> {
        lock(&self.lease).clone()
    }

    /// Whether the task in hand was silent for `window` at `now`: no
    /// heartbeat, and no request to the core held or answered, in that
    /// time (D-087).
    pub(crate) fn silent_for(&self, now: u64, window: u64) -> bool {
        self.asks.quiet_since().is_some_and(|q| {
            now >= self
                .beat
                .load(Ordering::Relaxed)
                .max(q)
                .saturating_add(window)
        })
    }

    /// (last heartbeat, last progress value, when progress last moved).
    pub(crate) fn beats(&self) -> (u64, u64, u64) {
        (
            self.beat.load(Ordering::Relaxed),
            self.progress.load(Ordering::Relaxed),
            self.progress_at.load(Ordering::Relaxed),
        )
    }
}

/// Sleeping: the monitor scans the slots now.
const SCANNING: u64 = u64::MAX;
/// Sleeping with nothing to watch: any new task wakes it.
const IDLE_SLEEP: u64 = u64::MAX - 1;

struct WakeState {
    stopped: bool,
    poked: bool,
}

/// What the monitor sleeps on. It wakes at its next deadline, when a task
/// with an earlier deadline is taken, when something pokes it (a worker
/// ended, a worker was retired), or when it is stopped. It never polls.
pub(crate) struct Wake {
    state: Mutex<WakeState>,
    cv: Condvar,
    /// When the monitor will wake next ([`SCANNING`] while it scans).
    at: AtomicU64,
}

/// Why [`Wake::sleep`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Woke {
    /// A deadline passed or something poked it: scan again.
    Scan,
    Stopped,
}

impl Wake {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(WakeState {
                stopped: false,
                poked: false,
            }),
            cv: Condvar::new(),
            at: AtomicU64::new(IDLE_SLEEP),
        }
    }

    /// A task with this deadline was taken (after its token was published).
    /// Wakes the monitor if it would otherwise sleep past the deadline, or
    /// if it is scanning and may have missed the task.
    pub(crate) fn notice(&self, deadline: u64) {
        if deadline < self.at.load(Ordering::SeqCst) {
            self.poke();
        }
    }

    pub(crate) fn poke(&self) {
        lock(&self.state).poked = true;
        self.cv.notify_all();
    }

    pub(crate) fn stop(&self) {
        lock(&self.state).stopped = true;
        self.cv.notify_all();
    }

    /// The monitor starts a scan. Every task taken from here on pokes it,
    /// until it goes to sleep again.
    pub(crate) fn begin(&self) {
        self.at.store(SCANNING, Ordering::SeqCst);
    }

    /// When the monitor said it would wake, and whether it is scanning.
    pub(crate) fn planned(&self) -> u64 {
        self.at.load(Ordering::SeqCst)
    }

    /// Sleeps until `until` (in the units of `now`), without a timeout if
    /// `None`. Returns at once if poked during the scan.
    pub(crate) fn sleep(&self, until: Option<u64>, now: impl Fn() -> u64) -> Woke {
        let mut st = lock(&self.state);
        loop {
            if st.stopped {
                return Woke::Stopped;
            }
            if st.poked {
                st.poked = false;
                return Woke::Scan;
            }
            match until {
                None => {
                    self.at.store(IDLE_SLEEP, Ordering::SeqCst);
                    st = self.cv.wait(st).unwrap_or_else(PoisonError::into_inner);
                }
                Some(at) => {
                    let n = now();
                    if at <= n {
                        return Woke::Scan;
                    }
                    self.at.store(at, Ordering::SeqCst);
                    st = self
                        .cv
                        .wait_timeout(st, Duration::from_millis(at - n))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0;
                    if !st.poked && !st.stopped && now() >= at {
                        return Woke::Scan;
                    }
                }
            }
        }
    }

    /// How long after `beat` the monitor said it would wake: nothing while
    /// it sleeps idle, no time while it scans.
    pub(crate) fn planned_after(&self, beat: u64) -> Option<u64> {
        match self.planned() {
            SCANNING => Some(0),
            IDLE_SLEEP => None,
            at => Some(at.saturating_sub(beat)),
        }
    }

    /// Whether a monitor that is asleep has overslept its deadline by more
    /// than `grace`, or one that is scanning has been at it since before
    /// `beat + grace`.
    pub(crate) fn overdue(&self, now: u64, beat: u64, grace: u64) -> bool {
        match self.planned() {
            SCANNING => now > beat.saturating_add(grace),
            IDLE_SLEEP => false,
            at => now > at.saturating_add(grace),
        }
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.

    use loom::{sync::Arc, thread};

    use super::*;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum State {
        Running(u64),
        Ready,
        Done,
    }

    /// A heartbeat racing a fence never revives the task, and a completion
    /// racing the fence is either recorded (and the fence refused) or
    /// refused (and the fence recorded), never both.
    #[test]
    fn loom_fence_heartbeat_and_completion_are_ordered() {
        loom::model(|| {
            let slot: Arc<Slot<u64>> = Arc::new(Slot::new(1));
            let shard = Arc::new(Mutex::new(State::Running(7)));
            slot.take(7, 7, 1, 0);

            let s = Arc::clone(&slot);
            let sh = Arc::clone(&shard);
            let worker = thread::spawn(move || {
                let beat = s.heartbeat(7, 2);
                // Completion: recorded only while the step still runs under
                // the worker's token.
                let completed = {
                    let mut st = lock(&sh);
                    if *st == State::Running(7) {
                        *st = State::Done;
                        true
                    } else {
                        false
                    }
                };
                s.release(7);
                (beat, completed)
            });

            let fenced = {
                let mut st = lock(&shard);
                if *st == State::Running(7) && slot.fence(7) {
                    *st = State::Ready;
                    true
                } else {
                    false
                }
            };
            let (_, completed) = worker.join().unwrap_or((false, false));
            assert!(fenced != completed, "exactly one of fence and completion");
            assert_eq!(slot.token(), IDLE);
            assert!(!slot.heartbeat(7, 3), "a fenced task stays fenced");
            assert_eq!(
                *lock(&shard),
                if fenced { State::Ready } else { State::Done }
            );
        });
    }

    /// A worker's request to the core racing a fence for silence: either
    /// the fence, rechecked under the shard lock, sees the request (held,
    /// or ended within the window) and is refused, or the request sees the
    /// fence there and records nothing (D-087).
    #[test]
    fn loom_a_request_and_a_fence_for_silence_are_ordered() {
        loom::model(|| {
            let slot: Arc<Slot<u64>> = Arc::new(Slot::new(1));
            let shard = Arc::new(Mutex::new(State::Running(7)));
            // Taken at 1, with a window of 10: silent by 20.
            slot.take(7, 7, 1, 0);

            let s = Arc::clone(&slot);
            let sh = Arc::clone(&shard);
            let worker = thread::spawn(move || {
                s.asks.begin();
                let recorded = {
                    let st = lock(&sh);
                    *st == State::Running(7) && s.holds(7)
                };
                s.asks.end(15);
                recorded
            });

            let fenced = {
                let mut st = lock(&shard);
                if *st == State::Running(7) && slot.silent_for(20, 10) && slot.fence(7) {
                    *st = State::Ready;
                    true
                } else {
                    false
                }
            };
            let recorded = worker.join().unwrap_or(false);
            assert!(!(fenced && recorded), "a request recorded under a fence");
            assert!(fenced || recorded, "a silent task neither fenced nor heard");
        });
    }

    /// The sweep's view of the leases asked about on a connection, as
    /// `Serving::sweep` builds it.
    #[cfg(feature = "remote")]
    fn asked(a: &Arrivals) -> std::collections::HashSet<(u64, u64)> {
        let mut out = std::collections::HashSet::new();
        a.add_to(&mut out);
        out
    }

    /// Two leases on one connection, A (token 1, secret 11) asked about and
    /// B (token 2, secret 12) silent. A request about A found its lease and
    /// ends while the sweep looks: the sweep sees it held, or sees when it
    /// ended, never neither. B is never held by it: a busy connection does
    /// not hold its silent tasks (D-087).
    #[test]
    #[cfg(feature = "remote")]
    fn loom_the_sweep_sees_every_request_held_and_no_other() {
        loom::model(|| {
            let arrivals = Arc::new(Arrivals::default());
            let a_asks = Arc::new(Asks::default());
            let b_asks = Asks::default();
            let table = Arc::new(Mutex::new(()));
            arrivals.arrived((1, 11));
            {
                let _t = lock(&table);
                a_asks.begin();
            }

            let (a, k) = (Arc::clone(&arrivals), Arc::clone(&a_asks));
            let first = thread::spawn(move || {
                k.end(5);
                a.answered((1, 11));
            });

            {
                let _t = lock(&table);
                let asked = asked(&arrivals);
                let a_held = asked.contains(&(1, 11)) || a_asks.quiet_since().is_none();
                assert!(
                    a_held || a_asks.quiet_since() == Some(5),
                    "an ended request was missed"
                );
                let b_held = asked.contains(&(2, 12)) || b_asks.quiet_since().is_none();
                assert!(!b_held, "a silent lease held by another's request");
            }
            first.join().ok();
            assert_eq!(a_asks.quiet_since(), Some(5));
            assert!(asked(&arrivals).is_empty());
        });
    }

    /// A request about lease A arriving while the sweep judges both leases
    /// of its connection: either the sweep sees it and judges A not, or A
    /// is gone when the request looks for it, and it is refused. B, which
    /// nothing asks about, is judged either way (D-087).
    #[test]
    #[cfg(feature = "remote")]
    fn loom_a_request_arriving_during_a_sweep_is_seen_or_refused() {
        loom::model(|| {
            let arrivals = Arc::new(Arrivals::default());
            let asks = Arc::new(Asks::default());
            // Lease A: present until judged.
            let table = Arc::new(Mutex::new(true));

            let (a, k, t) = (Arc::clone(&arrivals), Arc::clone(&asks), Arc::clone(&table));
            let request = thread::spawn(move || {
                a.arrived((1, 11));
                let found = {
                    let lease = lock(&t);
                    if *lease {
                        k.begin();
                    }
                    *lease
                };
                if found {
                    k.end(5);
                }
                a.answered((1, 11));
                found
            });

            let (judged_a, judged_b) = {
                let mut lease = lock(&table);
                let asked = asked(&arrivals);
                let silent = !asked.contains(&(1, 11)) && asks.quiet_since() == Some(0);
                if *lease && silent {
                    *lease = false;
                }
                (silent, !asked.contains(&(2, 12)))
            };
            let found = request.join().unwrap_or(false);
            assert!(!(judged_a && found), "a lease judged under a request");
            assert!(judged_b, "a silent lease held by another's request");
        });
    }

    /// A request about lease A that has arrived and not yet found its lease,
    /// waiting for a link thread, while the sweep looks: once the line has
    /// put it on the list, the sweep sees A held, whether the request is
    /// still waiting, holding A, or ended since. Fails if the sweep sees no
    /// waiting request at all (D-087).
    #[test]
    #[cfg(feature = "remote")]
    fn loom_a_request_waiting_for_a_link_thread_holds_its_lease() {
        loom::model(|| {
            let arrivals = Arc::new(Arrivals::default());
            let asks = Arc::new(Asks::default());
            let table = Arc::new(Mutex::new(()));
            let queued = Arc::new(loom::sync::atomic::AtomicBool::new(false));

            let (a, k, t, q) = (
                Arc::clone(&arrivals),
                Arc::clone(&asks),
                Arc::clone(&table),
                Arc::clone(&queued),
            );
            let request = thread::spawn(move || {
                a.arrived((1, 11));
                q.store(true, Ordering::Release);
                {
                    let _t = lock(&t);
                    k.begin();
                }
                k.end(5);
                a.answered((1, 11));
            });

            {
                let _t = lock(&table);
                let was_queued = queued.load(Ordering::Acquire);
                let held = asked(&arrivals).contains(&(1, 11)) || asks.quiet_since() != Some(0);
                assert!(!was_queued || held, "a waiting request was missed");
            }
            request.join().ok();
            assert!(asked(&arrivals).is_empty());
        });
    }

    /// A task taken while the monitor scans, or after it planned its sleep,
    /// is never slept through: either the scan sees its token, or the
    /// monitor is poked. loom's `wait_timeout` never times out, so a missed
    /// task shows as a deadlock.
    #[test]
    fn loom_a_task_taken_during_a_scan_wakes_the_monitor() {
        loom::model(|| {
            let slot: Arc<Slot<u64>> = Arc::new(Slot::new(1));
            let wake = Arc::new(Wake::new());

            let s = Arc::clone(&slot);
            let w = Arc::clone(&wake);
            let worker = thread::spawn(move || {
                s.take(9, 9, 1, 0);
                w.notice(100);
            });

            // The monitor: scan, then sleep with no deadline if it saw
            // nothing; if it saw the task, it would sleep until 100 and is
            // done here.
            let mut seen = false;
            for _ in 0..2 {
                wake.begin();
                if slot.token() == 9 {
                    seen = true;
                    break;
                }
                if wake.sleep(None, || 0) == Woke::Stopped {
                    break;
                }
            }
            worker.join().ok();
            assert!(seen, "the monitor missed a task");
        });
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn test_a_slot_knows_whose_handler_its_thread_is_in() {
        let s: Slot<()> = Slot::new(1);
        assert!(!s.is_inside(4) && !s.is_inside(super::IDLE));
        s.take(4, (), 0, 0);
        assert!(!s.is_inside(4), "taken, and not started");
        s.enter(4);
        assert!(s.is_inside(4) && !s.is_inside(5));
        // Taken away inside: the thread is where it was.
        assert!(s.fence(4) && s.is_inside(4));
        s.leave();
        s.take(5, (), 0, 0);
        assert!(!s.is_inside(4) && !s.is_inside(5));
    }

    #[test]
    fn test_heartbeats_and_progress_stop_at_a_fence() {
        let s: Slot<()> = Slot::new(3);
        assert!(!s.heartbeat(5, 10));
        s.take(5, (), 10, 0);
        assert!(s.pay_done());
        assert!(!s.pay_done());
        assert!(s.heartbeat(5, 20));
        assert_eq!(s.beats(), (20, 0, 0));
        assert!(s.progress(5, 1, 30));
        assert!(s.progress(5, 1, 40));
        assert_eq!(s.beats(), (40, 1, 30), "the same value is not progress");
        assert!(s.progress(5, 2, 50));
        assert_eq!(s.beats(), (50, 2, 50));
        assert!(s.lease(5).is_some());
        assert!(!s.fence(4));
        assert!(s.fence(5));
        assert!(!s.fence(5));
        assert!(!s.heartbeat(5, 60));
        assert!(!s.progress(5, 3, 60));
        assert!(s.lease(5).is_none());
    }

    #[test]
    fn test_release_only_lets_go_of_its_own_token() {
        let s: Slot<()> = Slot::new(1);
        s.take(5, (), 0, 0);
        s.release(4);
        assert!(s.holds(5));
        s.release(5);
        assert_eq!(s.token(), IDLE);
    }

    #[test]
    fn test_the_monitor_wakes_for_an_earlier_deadline_and_stops() {
        let w = Arc::new(Wake::new());
        w.begin();
        assert_eq!(w.planned(), SCANNING);
        // A deadline noticed during a scan pokes: the next sleep returns.
        w.notice(5);
        assert_eq!(w.sleep(None, || 0), Woke::Scan);
        // A deadline already passed returns at once.
        assert_eq!(w.sleep(Some(10), || 20), Woke::Scan);
        let w2 = Arc::clone(&w);
        let h = std::thread::spawn(move || w2.sleep(None, || 0));
        while w.planned() != IDLE_SLEEP {
            std::thread::yield_now();
        }
        w.notice(1_000);
        assert_eq!(h.join().ok(), Some(Woke::Scan));
        w.stop();
        assert_eq!(w.sleep(None, || 0), Woke::Stopped);
    }

    #[test]
    fn test_overdue_reads_the_plan() {
        let w = Wake::new();
        assert!(!w.overdue(1_000_000, 0, 10), "idle is never overdue");
        w.begin();
        assert!(!w.overdue(105, 100, 10));
        assert!(w.overdue(111, 100, 10));
        w.at.store(200, Ordering::SeqCst);
        assert!(!w.overdue(205, 0, 10));
        assert!(w.overdue(211, 0, 10));
    }
}
