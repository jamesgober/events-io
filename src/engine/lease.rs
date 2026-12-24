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

#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Condvar, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::{
    Condvar, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};
use std::{sync::PoisonError, time::Duration};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// No task: the token a slot holds when idle or after a fence.
pub(crate) const IDLE: u64 = 0;

/// One worker's lease slot.
pub(crate) struct Slot<L> {
    /// The worker's number, as the monitor reports it. 0 for the inline
    /// runner.
    pub(crate) id: u32,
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
    /// The thread has ended.
    pub(crate) ended: AtomicBool,
    /// Attempts this worker failed that later succeeded on another worker,
    /// in a row.
    pub(crate) suspect: AtomicU32,
    pub(crate) done: AtomicU64,
    pub(crate) failed: AtomicU64,
    /// What the task in hand is: written before the token is published.
    lease: Mutex<Option<L>>,
}

impl<L: Clone> Slot<L> {
    pub(crate) fn new(id: u32) -> Self {
        Self {
            id,
            token: AtomicU64::new(IDLE),
            beat: AtomicU64::new(0),
            progress: AtomicU64::new(0),
            progress_at: AtomicU64::new(0),
            checkpoint: AtomicU64::new(0),
            owes_done: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            suspect: AtomicU32::new(0),
            done: AtomicU64::new(0),
            failed: AtomicU64::new(0),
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

    /// The monitor takes the task away. Called under the lock of the task's
    /// shard, after checking the step still runs under `token`.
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

    /// Whether a monitor that is asleep has overslept its deadline by more
    /// than `grace`, or one that is scanning has been at it since before
    /// `beat + grace`.
    /// How long after `beat` the monitor said it would wake: nothing while
    /// it sleeps idle, no time while it scans.
    pub(crate) fn planned_after(&self, beat: u64) -> Option<u64> {
        match self.planned() {
            SCANNING => Some(0),
            IDLE_SLEEP => None,
            at => Some(at.saturating_sub(beat)),
        }
    }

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
