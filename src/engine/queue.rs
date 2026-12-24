//! The ready queue the workers take tasks from, and the retry timers.
//!
//! Both block on a condition variable and wake only when there is something
//! to do: an idle engine makes no wake-ups (FR-9). Under
//! `--cfg events_io_loom` they run on loom's primitives, for the models at
//! the end of this file.

// loom is a dev-dependency: only the test build of the models uses it.
#[cfg(all(test, events_io_loom))]
use loom::sync::{Condvar, Mutex, MutexGuard};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::{Condvar, Mutex, MutexGuard};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
    sync::PoisonError,
    time::{Duration, Instant},
};

use crate::id::RunId;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

struct QueueState<T> {
    items: VecDeque<T>,
    stopped: bool,
    /// Tasks taken by `pop` and not yet `done`.
    active: usize,
    /// Workers waiting in `pop_unless`, for the tests.
    #[cfg(test)]
    waiting: usize,
}

/// A first-in, first-out queue of tasks for the worker threads.
pub(crate) struct Queue<T> {
    state: Mutex<QueueState<T>>,
    ready: Condvar,
    idle: Condvar,
}

impl<T> Queue<T> {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                stopped: false,
                active: 0,
                #[cfg(test)]
                waiting: 0,
            }),
            ready: Condvar::new(),
            idle: Condvar::new(),
        }
    }

    /// Adds a task. Ignored once the queue is stopped: the task stays
    /// recorded as started and resumes at the next open.
    pub(crate) fn push(&self, item: T) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        st.items.push_back(item);
        drop(st);
        self.ready.notify_one();
    }

    /// Takes the next task, waiting for one; `None` once stopped. Every task
    /// taken counts as active until [`done`](Self::done).
    pub(crate) fn pop(&self) -> Option<T> {
        self.pop_unless(|| false)
    }

    /// As [`pop`](Self::pop), but returns `None` without taking a task once
    /// `leave` is true (checked on each wake-up; see [`wake_all`]). A
    /// wake-up meant for a task is passed on to another waiter.
    ///
    /// [`wake_all`]: Self::wake_all
    pub(crate) fn pop_unless(&self, leave: impl Fn() -> bool) -> Option<T> {
        let mut st = lock(&self.state);
        loop {
            if st.stopped {
                return None;
            }
            if leave() {
                let pass = !st.items.is_empty();
                drop(st);
                if pass {
                    self.ready.notify_one();
                }
                return None;
            }
            if let Some(item) = st.items.pop_front() {
                st.active += 1;
                return Some(item);
            }
            #[cfg(test)]
            {
                st.waiting += 1;
            }
            st = self.ready.wait(st).unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            {
                st.waiting -= 1;
            }
        }
    }

    /// How many workers wait in [`pop_unless`](Self::pop_unless), for the
    /// tests.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        lock(&self.state).waiting
    }

    /// Wakes every waiting worker, so one told to leave sees it.
    pub(crate) fn wake_all(&self) {
        let _st = lock(&self.state);
        self.ready.notify_all();
    }

    /// Marks a task taken by `pop` as finished.
    pub(crate) fn done(&self) {
        let mut st = lock(&self.state);
        st.active = st.active.saturating_sub(1);
        let idle = st.active == 0;
        drop(st);
        if idle {
            self.idle.notify_all();
        }
    }

    /// Takes the next task without waiting (the inline runner).
    pub(crate) fn try_pop(&self) -> Option<T> {
        let mut st = lock(&self.state);
        if st.stopped {
            return None;
        }
        st.items.pop_front()
    }

    /// Stops the queue: waiting workers return, queued tasks are dropped.
    pub(crate) fn stop(&self) {
        let mut st = lock(&self.state);
        st.stopped = true;
        st.items.clear();
        drop(st);
        self.ready.notify_all();
    }

    /// Waits until the queue is empty and no task is active, or `deadline`
    /// passes; returns whether it drained.
    pub(crate) fn wait_empty(&self, deadline: Duration) -> bool {
        let until = Instant::now() + deadline;
        let mut st = lock(&self.state);
        while st.active > 0 || !st.items.is_empty() {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() || st.stopped {
                return false;
            }
            st = self
                .idle
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    /// Waits until no task is active or `deadline` passes; returns the
    /// number still active.
    pub(crate) fn wait_idle(&self, deadline: Duration) -> usize {
        let until = Instant::now() + deadline;
        let mut st = lock(&self.state);
        while st.active > 0 {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            st = self
                .idle
                .wait_timeout(st, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        st.active
    }

    pub(crate) fn len(&self) -> usize {
        lock(&self.state).items.len()
    }

    /// Visits every queued task (not the ones taken).
    pub(crate) fn for_each(&self, mut f: impl FnMut(&T)) {
        for t in &lock(&self.state).items {
            f(t);
        }
    }
}

/// What the timer thread should do next.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// A retry is due: (its time, run, step).
    Due(u64, RunId, u16),
    /// Something asked for attention (a compaction).
    Poked,
    /// A cron trigger is due.
    Cron,
    /// The engine is stopping.
    Stopped,
}

struct TimerState {
    heap: BinaryHeap<Reverse<(u64, RunId, u16)>>,
    /// When the next cron trigger is due; `u64::MAX` for none.
    cron_at: u64,
    stopped: bool,
    poked: bool,
}

/// Retry deadlines, in wall-clock milliseconds, earliest first.
pub(crate) struct Timers {
    state: Mutex<TimerState>,
    wake: Condvar,
}

impl Timers {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(TimerState {
                heap: BinaryHeap::new(),
                cron_at: u64::MAX,
                stopped: false,
                poked: false,
            }),
            wake: Condvar::new(),
        }
    }

    /// Arms a retry of `step` of `run` at `at_ms`.
    pub(crate) fn add(&self, at_ms: u64, run: RunId, step: u16) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        let earliest = st.heap.peek().is_none_or(|Reverse(e)| at_ms < e.0);
        st.heap.push(Reverse((at_ms, run, step)));
        drop(st);
        if earliest {
            self.wake.notify_all();
        }
    }

    /// Sets when the next cron trigger is due (`u64::MAX` for none).
    pub(crate) fn set_cron(&self, at_ms: u64) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        st.cron_at = at_ms;
        drop(st);
        self.wake.notify_all();
    }

    /// Wakes the timer thread for other work.
    pub(crate) fn poke(&self) {
        lock(&self.state).poked = true;
        self.wake.notify_all();
    }

    pub(crate) fn stop(&self) {
        let mut st = lock(&self.state);
        st.stopped = true;
        st.heap.clear();
        drop(st);
        self.wake.notify_all();
    }

    /// Blocks until a retry is due, a poke arrives, or the timers stop. With
    /// nothing armed it waits without a timeout.
    pub(crate) fn next(&self, now_ms: impl Fn() -> u64) -> Next {
        let mut st = lock(&self.state);
        loop {
            if st.stopped {
                return Next::Stopped;
            }
            if st.poked {
                st.poked = false;
                return Next::Poked;
            }
            let first = st.heap.peek().map(|Reverse((at, _, _))| *at);
            let earliest = first.unwrap_or(u64::MAX).min(st.cron_at);
            let wait = if earliest == u64::MAX {
                None
            } else {
                let now = now_ms();
                if st.cron_at <= now {
                    st.cron_at = u64::MAX;
                    return Next::Cron;
                }
                if first.is_some_and(|at| at <= now) {
                    if let Some(Reverse((at, run, step))) = st.heap.pop() {
                        return Next::Due(at, run, step);
                    }
                    continue;
                }
                Some(Duration::from_millis(earliest - now))
            };
            st = match wait {
                None => self.wake.wait(st).unwrap_or_else(PoisonError::into_inner),
                Some(d) => {
                    self.wake
                        .wait_timeout(st, d)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
            };
        }
    }

    /// The retries due at `now_ms`, taken, and whether a cron trigger is
    /// due (taken too): one lock for the inline loop's every task.
    pub(crate) fn take_all_due(&self, now_ms: u64) -> (Vec<(u64, RunId, u16)>, bool) {
        let mut st = lock(&self.state);
        let mut out = Vec::new();
        while st.heap.peek().is_some_and(|Reverse(e)| e.0 <= now_ms) {
            if let Some(Reverse(e)) = st.heap.pop() {
                out.push(e);
            }
        }
        let cron = st.cron_at <= now_ms;
        if cron {
            st.cron_at = u64::MAX;
        }
        (out, cron)
    }

    /// The earliest armed retry, if any.
    #[cfg(test)]
    pub(crate) fn earliest(&self) -> Option<u64> {
        lock(&self.state).heap.peek().map(|Reverse(e)| e.0)
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.
    //! loom's `wait_timeout` never times out, so a wake-up the code forgets
    //! to send shows as a deadlock in the model.

    use loom::{sync::Arc, thread};

    use super::*;

    fn rid(n: u8) -> RunId {
        RunId::from_bytes([n; 16])
    }

    /// A worker told to leave never takes a task, and a wake-up it receives
    /// for a task is passed on: the worker that stays gets the task.
    #[test]
    fn loom_a_leaving_worker_passes_its_wake_up_on() {
        use loom::sync::atomic::{AtomicBool, Ordering};
        loom::model(|| {
            let q = Arc::new(Queue::new());
            let leave = Arc::new(AtomicBool::new(false));
            let (q1, l1) = (Arc::clone(&q), Arc::clone(&leave));
            let leaving = thread::spawn(move || q1.pop_unless(|| l1.load(Ordering::Acquire)));
            let q2 = Arc::clone(&q);
            let staying = thread::spawn(move || q2.pop());
            // Told to leave but not yet woken: the push's one wake-up may
            // reach the leaving worker, which must pass it on, or the
            // staying worker never gets the task (a deadlock in the model).
            leave.store(true, Ordering::Release);
            q.push(7u8);
            assert_eq!(staying.join().ok(), Some(Some(7)));
            q.wake_all();
            assert_eq!(
                leaving.join().ok(),
                Some(None),
                "a leaving worker took a task"
            );
        });
    }

    /// A worker told to leave while it waits with nothing queued leaves at
    /// the wake-up that follows: told without one, it waits for the next
    /// task (a deadlock in the model).
    #[test]
    fn loom_a_worker_told_to_leave_while_it_waits_leaves() {
        use loom::sync::atomic::{AtomicBool, Ordering};
        loom::model(|| {
            let q: Arc<Queue<u8>> = Arc::new(Queue::new());
            let leave = Arc::new(AtomicBool::new(false));
            let (q1, l1) = (Arc::clone(&q), Arc::clone(&leave));
            let worker = thread::spawn(move || q1.pop_unless(|| l1.load(Ordering::Acquire)));
            leave.store(true, Ordering::Release);
            q.wake_all();
            assert_eq!(worker.join().ok(), Some(None));
        });
    }

    #[test]
    fn loom_queue_hands_each_task_to_one_worker_and_stop_wakes_them_all() {
        loom::model(|| {
            let q = Arc::new(Queue::new());
            let workers: Vec<_> = (0..2)
                .map(|_| {
                    let q = Arc::clone(&q);
                    thread::spawn(move || {
                        let got = q.pop();
                        if got.is_some() {
                            q.done();
                        }
                        got
                    })
                })
                .collect();
            q.push(7u8);
            // Waits for a taken task to finish: a lost wake-up deadlocks.
            let _ = q.wait_idle(Duration::from_secs(3600));
            q.stop();
            let got: Vec<Option<u8>> = workers
                .into_iter()
                .map(|w| w.join().ok().flatten())
                .collect();
            assert!(got.iter().filter(|g| g.is_some()).count() <= 1);
        });
    }

    #[test]
    fn loom_wait_idle_wakes_when_the_last_task_is_done() {
        loom::model(|| {
            let q = Arc::new(Queue::new());
            q.push(1u8);
            let task = q.pop();
            assert_eq!(task, Some(1));
            let q2 = Arc::clone(&q);
            let worker = thread::spawn(move || q2.done());
            assert_eq!(q.wait_idle(Duration::from_secs(3600)), 0);
            let _ = worker.join();
        });
    }

    #[test]
    fn loom_an_earlier_deadline_or_stop_wakes_the_timer_thread() {
        loom::model(|| {
            let t = Arc::new(Timers::new());
            // Armed far ahead: the timer thread waits on it.
            t.add(1_000, rid(9), 0);
            let t2 = Arc::clone(&t);
            let timer = thread::spawn(move || t2.next(|| 0));
            t.add(0, rid(1), 3);
            let first = timer.join().ok();
            assert!(
                matches!(first, Some(Next::Due(0, r, 3)) if r == rid(1)),
                "{first:?}"
            );
            let t3 = Arc::clone(&t);
            let timer = thread::spawn(move || t3.next(|| 0));
            t.stop();
            assert_eq!(timer.join().ok(), Some(Next::Stopped));
        });
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::{sync::Arc, thread};

    use super::*;

    fn rid(n: u8) -> RunId {
        RunId::from_bytes([n; 16])
    }

    #[test]
    fn test_queue_is_fifo_counts_active_and_stops() {
        let q = Arc::new(Queue::new());
        q.push(1);
        q.push(2);
        assert_eq!(q.len(), 2);
        assert_eq!(q.pop(), Some(1));
        assert_eq!(q.try_pop(), Some(2));
        assert_eq!(q.wait_idle(Duration::from_millis(10)), 1);
        q.done();
        assert_eq!(q.wait_idle(Duration::ZERO), 0);
        assert!(q.wait_empty(Duration::ZERO));
        q.push(9);
        assert!(!q.wait_empty(Duration::from_millis(5)));
        assert_eq!(q.try_pop(), Some(9));
        let q2 = Arc::clone(&q);
        let h = thread::spawn(move || q2.pop());
        thread::sleep(Duration::from_millis(20));
        q.stop();
        assert_eq!(h.join().ok().flatten(), None);
        q.push(3);
        assert_eq!(q.try_pop(), None);
    }

    #[test]
    fn test_timers_fire_in_deadline_order() {
        let t = Timers::new();
        t.add(30, rid(3), 0);
        t.add(10, rid(1), 0);
        t.add(20, rid(2), 1);
        assert_eq!(t.earliest(), Some(10));
        assert_eq!(t.take_all_due(15).0, vec![(10, rid(1), 0)]);
        assert_eq!(t.next(|| 100), Next::Due(20, rid(2), 1));
        assert_eq!(t.next(|| 100), Next::Due(30, rid(3), 0));
        t.poke();
        assert_eq!(t.next(|| 100), Next::Poked);
        t.stop();
        assert_eq!(t.next(|| 100), Next::Stopped);
        t.add(1, rid(1), 0);
        assert_eq!(t.earliest(), None);
    }

    #[test]
    fn test_timer_thread_wakes_for_an_earlier_deadline() {
        let t = Arc::new(Timers::new());
        let start = Instant::now();
        let clock = move || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        t.add(60_000, rid(9), 0);
        let t2 = Arc::clone(&t);
        let h = thread::spawn(move || t2.next(clock));
        thread::sleep(Duration::from_millis(20));
        t.add(30, rid(1), 2);
        assert_eq!(h.join().ok(), Some(Next::Due(30, rid(1), 2)));
        assert!(start.elapsed() < Duration::from_secs(30));
    }
    #[test]
    fn test_a_cron_deadline_wakes_the_timer_thread_before_later_retries() {
        let t = Timers::new();
        t.add(50, rid(1), 0);
        t.set_cron(40);
        assert!(!t.take_all_due(39).1);
        assert_eq!(t.next(|| 45), Next::Cron);
        assert_eq!(t.next(|| 60), Next::Due(50, rid(1), 0));
        t.set_cron(70);
        assert!(t.take_all_due(70).1);
        assert!(!t.take_all_due(u64::MAX - 1).1);
    }
}
