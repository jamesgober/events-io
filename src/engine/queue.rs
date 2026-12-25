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

// How long the timer thread sleeps at most while anything is armed: a wall
// clock set forward, or a suspend the wait clock counts (D-084), is seen
// within it. The thread's own sleep stands still through a suspend on most
// systems, so it cannot be left to time out.
use super::clock::CHECK_MS;
use crate::id::RunId;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

struct QueueState<T> {
    items: VecDeque<T>,
    stopped: bool,
    /// Tasks taken by `pop` and not yet `done`.
    active: usize,
    /// Suspects held aside until they may run alone (D-088), in the order
    /// they became suspects.
    aside: VecDeque<(u64, T)>,
    gate: Gate,
    /// Workers waiting in `pop_unless`, for the tests.
    #[cfg(test)]
    waiting: usize,
}

/// Whether workers may take tasks (D-088). Read under the queue's lock, so
/// an open gate costs a task nothing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gate {
    /// Tasks go to workers as they come.
    Open,
    /// A suspect is next: no task is taken until every task taken is done,
    /// and then the suspect goes to one worker.
    Draining,
    /// A suspect runs alone: no task is taken until [`Queue::reopen`].
    Alone,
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
                aside: VecDeque::new(),
                gate: Gate::Open,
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
        self.take_unless(leave).map(|(item, _)| item)
    }

    /// As [`pop_unless`](Self::pop_unless), through the gate (D-088): with
    /// a suspect next, no task is taken until every task taken is done; the
    /// suspect then goes to one worker, marked `true`, and no other task is
    /// taken until [`reopen`](Self::reopen).
    pub(crate) fn take_unless(&self, leave: impl Fn() -> bool) -> Option<(T, bool)> {
        let mut st = lock(&self.state);
        loop {
            if st.stopped {
                return None;
            }
            if leave() {
                let pass = !st.items.is_empty() || st.gate == Gate::Draining;
                drop(st);
                if pass {
                    self.ready.notify_one();
                }
                return None;
            }
            match st.gate {
                Gate::Open => {
                    if let Some(item) = st.items.pop_front() {
                        st.active += 1;
                        return Some((item, false));
                    }
                }
                Gate::Draining if st.active == 0 => match st.aside.pop_front() {
                    Some((_, item)) => {
                        st.gate = Gate::Alone;
                        st.active += 1;
                        return Some((item, true));
                    }
                    None => {
                        st.gate = Gate::Open;
                        continue;
                    }
                },
                Gate::Draining | Gate::Alone => {}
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
        // The last task done before a suspect: a worker takes it.
        let suspect = idle && st.gate == Gate::Draining;
        drop(st);
        if idle {
            self.idle.notify_all();
        }
        if suspect {
            self.ready.notify_one();
        }
    }

    /// Holds a suspect aside (D-088), in the place `order` gives it among
    /// the others; it waits there until [`drain`](Self::drain) and a worker
    /// takes it, or the inline runner does. Ignored once the queue is
    /// stopped, as [`push`](Self::push) is.
    pub(crate) fn push_aside(&self, order: u64, item: T) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        let at = st.aside.partition_point(|(o, _)| *o <= order);
        st.aside.insert(at, (order, item));
    }

    /// The first suspect held aside is next: workers take no task until
    /// every task taken is done, then one takes the suspect. Nothing
    /// changes unless the gate is open and a suspect waits; true if the
    /// gate closed.
    pub(crate) fn drain(&self) -> bool {
        let mut st = lock(&self.state);
        if st.gate != Gate::Open || st.aside.is_empty() {
            return false;
        }
        st.gate = Gate::Draining;
        let now = st.active == 0;
        drop(st);
        if now {
            self.ready.notify_one();
        }
        true
    }

    /// The drain took too long: tasks go to workers again, the suspect
    /// still held aside. True if the gate was draining.
    pub(crate) fn give_up(&self) -> bool {
        let mut st = lock(&self.state);
        if st.gate != Gate::Draining {
            return false;
        }
        st.gate = Gate::Open;
        drop(st);
        self.ready.notify_all();
        true
    }

    /// The suspect no longer runs alone: tasks go to workers again. True
    /// if the gate was closed for it.
    pub(crate) fn reopen(&self) -> bool {
        let mut st = lock(&self.state);
        if st.gate != Gate::Alone {
            return false;
        }
        st.gate = Gate::Open;
        drop(st);
        self.ready.notify_all();
        true
    }

    /// Whether the gate holds tasks back (draining, or a suspect alone).
    pub(crate) fn closed(&self) -> bool {
        lock(&self.state).gate != Gate::Open
    }

    /// Whether the gate drains for a suspect.
    pub(crate) fn draining(&self) -> bool {
        lock(&self.state).gate == Gate::Draining
    }

    /// Drops the suspects held aside for which `stale` is true. A drain
    /// left with no suspect opens the gate.
    pub(crate) fn remove_aside(&self, stale: impl Fn(&T) -> bool) {
        let mut st = lock(&self.state);
        st.aside.retain(|(_, t)| !stale(t));
        let open = st.aside.is_empty() && st.gate == Gate::Draining;
        if open {
            st.gate = Gate::Open;
        }
        drop(st);
        if open {
            self.ready.notify_all();
        }
    }

    /// `f` of every suspect held aside, in order.
    pub(crate) fn aside_keys<K>(&self, f: impl Fn(&T) -> K) -> Vec<K> {
        lock(&self.state).aside.iter().map(|(_, t)| f(t)).collect()
    }

    /// How many tasks are taken and not done.
    pub(crate) fn active(&self) -> usize {
        lock(&self.state).active
    }

    /// Takes the first suspect held aside without waiting (the inline
    /// runner, where every step runs alone).
    pub(crate) fn take_aside(&self) -> Option<T> {
        let mut st = lock(&self.state);
        if st.stopped {
            return None;
        }
        st.aside.pop_front().map(|(_, item)| item)
    }

    /// How many suspects are held aside.
    pub(crate) fn aside_len(&self) -> usize {
        lock(&self.state).aside.len()
    }

    /// `f` of the first suspect held aside, if any.
    pub(crate) fn peek_aside<R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
        lock(&self.state).aside.front().map(|(_, item)| f(item))
    }

    /// Whether any task is queued, held aside or taken and not done.
    pub(crate) fn busy(&self) -> bool {
        let st = lock(&self.state);
        st.active > 0 || !st.items.is_empty() || !st.aside.is_empty()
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
        st.aside.clear();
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

    /// Tasks queued, suspects held aside included.
    pub(crate) fn len(&self) -> usize {
        let st = lock(&self.state);
        st.items.len() + st.aside.len()
    }

    /// Visits every queued task, suspects held aside included (not the ones
    /// taken).
    pub(crate) fn for_each(&self, mut f: impl FnMut(&T)) {
        let st = lock(&self.state);
        for t in st.items.iter().chain(st.aside.iter().map(|(_, t)| t)) {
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
    /// Relative waits (retries, delays), by when they are due on the
    /// engine's wait clock: (due, recorded deadline, run, step). A wall
    /// clock set back or forward does not move them.
    heap: BinaryHeap<Reverse<(u64, u64, RunId, u16)>>,
    /// Waits anchored to the wall clock (a cron wait), by recorded deadline.
    wall: BinaryHeap<Reverse<(u64, RunId, u16)>>,
    /// When the next cron trigger is due, on the wall clock; `u64::MAX` for
    /// none.
    cron_at: u64,
    stopped: bool,
    poked: bool,
}

/// Retry and timer-step deadlines, earliest first, and the next cron
/// trigger. Each wait fires with its recorded wall-clock deadline, which is
/// what the run's state is matched against.
pub(crate) struct Timers {
    state: Mutex<TimerState>,
    wake: Condvar,
}

impl Timers {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(TimerState {
                heap: BinaryHeap::new(),
                wall: BinaryHeap::new(),
                cron_at: u64::MAX,
                stopped: false,
                poked: false,
            }),
            wake: Condvar::new(),
        }
    }

    /// Arms a relative wait of `step` of `run`, due at `due` on the wait
    /// clock, recorded as ending at `at_ms`.
    pub(crate) fn add(&self, due: u64, at_ms: u64, run: RunId, step: u16) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        let earliest = st.heap.peek().is_none_or(|Reverse(e)| due < e.0);
        st.heap.push(Reverse((due, at_ms, run, step)));
        drop(st);
        if earliest {
            self.wake.notify_all();
        }
    }

    /// Arms a wait of `step` of `run` that ends when the wall clock reaches
    /// `at_ms`.
    pub(crate) fn add_wall(&self, at_ms: u64, run: RunId, step: u16) {
        let mut st = lock(&self.state);
        if st.stopped {
            return;
        }
        let earliest = st.wall.peek().is_none_or(|Reverse(e)| at_ms < e.0);
        st.wall.push(Reverse((at_ms, run, step)));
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
        st.wall.clear();
        drop(st);
        self.wake.notify_all();
    }

    /// Blocks until a wait is due, a poke arrives, or the timers stop, with
    /// `mono` the wait clock and `wall` the wall clock, in milliseconds.
    /// With nothing armed it waits without a timeout; while anything is
    /// armed, it looks at the clocks at least every [`CHECK_MS`].
    pub(crate) fn next(&self, mono: impl Fn() -> u64, wall: impl Fn() -> u64) -> Next {
        let mut st = lock(&self.state);
        loop {
            if st.stopped {
                return Next::Stopped;
            }
            if st.poked {
                st.poked = false;
                return Next::Poked;
            }
            let first = st.heap.peek().map(|Reverse(e)| e.0);
            let first_wall = st
                .wall
                .peek()
                .map_or(u64::MAX, |Reverse(e)| e.0)
                .min(st.cron_at);
            let wait = if first.is_none() && first_wall == u64::MAX {
                None
            } else {
                let mut ms = u64::MAX;
                if first_wall != u64::MAX {
                    let now = wall();
                    if st.cron_at <= now {
                        st.cron_at = u64::MAX;
                        return Next::Cron;
                    }
                    if first_wall <= now {
                        if let Some(Reverse((at, run, step))) = st.wall.pop() {
                            return Next::Due(at, run, step);
                        }
                        continue;
                    }
                    ms = (first_wall - now).min(CHECK_MS);
                }
                if let Some(due) = first {
                    let now = mono();
                    if due <= now {
                        if let Some(Reverse((_, at, run, step))) = st.heap.pop() {
                            return Next::Due(at, run, step);
                        }
                        continue;
                    }
                    ms = ms.min(due - now).min(CHECK_MS);
                }
                Some(Duration::from_millis(ms))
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

    /// The waits due, taken as (recorded deadline, run, step), and whether a
    /// cron trigger is due (taken too): one lock for the inline loop's every
    /// task. Each clock is read only when a wait on it is armed, so a loop
    /// with nothing armed reads none.
    pub(crate) fn take_all_due(
        &self,
        mono: impl Fn() -> u64,
        wall: impl Fn() -> u64,
    ) -> (Vec<(u64, RunId, u16)>, bool) {
        let mut st = lock(&self.state);
        let mut out = Vec::new();
        if !st.heap.is_empty() {
            let now = mono();
            while st.heap.peek().is_some_and(|Reverse(e)| e.0 <= now) {
                if let Some(Reverse((_, at, run, step))) = st.heap.pop() {
                    out.push((at, run, step));
                }
            }
        }
        let mut cron = false;
        if !st.wall.is_empty() || st.cron_at != u64::MAX {
            let now = wall();
            while st.wall.peek().is_some_and(|Reverse(e)| e.0 <= now) {
                if let Some(Reverse(e)) = st.wall.pop() {
                    out.push(e);
                }
            }
            cron = st.cron_at <= now;
            if cron {
                st.cron_at = u64::MAX;
            }
        }
        (out, cron)
    }

    /// The earliest recorded deadline armed, if any.
    #[cfg(test)]
    pub(crate) fn earliest(&self) -> Option<u64> {
        let st = lock(&self.state);
        let relative = st.heap.iter().map(|Reverse(e)| e.1).min();
        let wall = st.wall.peek().map(|Reverse(e)| e.0);
        relative.into_iter().chain(wall).min()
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

    /// The gate (D-088): with a suspect next, no task is taken while one
    /// taken is not done; the suspect goes to one worker once every task
    /// taken is done, and no other task is taken until the gate reopens. A
    /// lost wake-up deadlocks the model.
    #[test]
    fn loom_a_suspect_runs_alone_and_the_others_wait_for_it() {
        use loom::sync::atomic::{AtomicUsize, Ordering};
        loom::model(|| {
            let q = Arc::new(Queue::new());
            // How many tasks run now.
            let running = Arc::new(AtomicUsize::new(1));
            q.push(1u8);
            assert_eq!(q.pop(), Some(1));
            q.push_aside(0, 9u8);
            q.push(2u8);
            q.drain();
            let workers: Vec<_> = (0..2)
                .map(|_| {
                    let (q, running) = (Arc::clone(&q), Arc::clone(&running));
                    thread::spawn(move || {
                        let got = q.take_unless(|| false);
                        let beside = running.fetch_add(1, Ordering::AcqRel);
                        if let Some((t, suspect)) = got {
                            assert_eq!(suspect, t == 9);
                            assert_eq!(beside, 0, "{t} ran beside another task");
                            running.fetch_sub(1, Ordering::AcqRel);
                            if suspect {
                                q.reopen();
                            }
                            q.done();
                        }
                        got.map(|(t, _)| t)
                    })
                })
                .collect();
            // Task 1 ends.
            running.fetch_sub(1, Ordering::AcqRel);
            q.done();
            let mut all: Vec<u8> = workers
                .into_iter()
                .filter_map(|w| w.join().ok().flatten())
                .collect();
            all.sort_unstable();
            assert_eq!(all, vec![2, 9]);
        });
    }

    /// A task abandoned by a verdict is done before its handler returns:
    /// the suspect may then be taken while that handler still runs, so the
    /// worker reads the abandoned count, raised before `done`, and starts
    /// it marked `alone` only if no abandoned handler runs.
    #[test]
    fn loom_a_suspect_is_marked_alone_only_with_no_abandoned_handler() {
        use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        loom::model(|| {
            let q = Arc::new(Queue::new());
            let zombies = Arc::new(AtomicUsize::new(0));
            let handler = Arc::new(AtomicBool::new(true));
            q.push(1u8);
            assert_eq!(q.pop(), Some(1));
            q.push_aside(0, 9u8);
            q.drain();
            // The worker takes the suspect once the abandoned task is done.
            let (q1, z1, h1) = (Arc::clone(&q), Arc::clone(&zombies), Arc::clone(&handler));
            let worker = thread::spawn(move || {
                let got = q1.take_unless(|| false);
                assert!(matches!(got, Some((9, true))), "{got:?}");
                let marked = z1.load(Ordering::Acquire) == 0;
                if marked {
                    assert!(
                        !h1.load(Ordering::Acquire),
                        "marked beside a running handler"
                    );
                }
            });
            // The fence: the count goes up before the task is done.
            zombies.fetch_add(1, Ordering::AcqRel);
            q.done();
            // The abandoned handler returns later.
            handler.store(false, Ordering::Release);
            zombies.fetch_sub(1, Ordering::AcqRel);
            let _ = worker.join();
        });
    }

    #[test]
    fn loom_an_earlier_deadline_or_stop_wakes_the_timer_thread() {
        loom::model(|| {
            let t = Arc::new(Timers::new());
            // Armed far ahead: the timer thread waits on it.
            t.add(1_000, 1_000, rid(9), 0);
            let t2 = Arc::clone(&t);
            let timer = thread::spawn(move || t2.next(|| 0, || 0));
            t.add(0, 0, rid(1), 3);
            let first = timer.join().ok();
            assert!(
                matches!(first, Some(Next::Due(0, r, 3)) if r == rid(1)),
                "{first:?}"
            );
            let t3 = Arc::clone(&t);
            let timer = thread::spawn(move || t3.next(|| 0, || 0));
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
    fn test_a_suspect_waits_for_the_tasks_taken_then_runs_alone() {
        let q = Arc::new(Queue::new());
        q.push(1);
        assert_eq!(q.take_unless(|| false), Some((1, false)));
        // Suspects wait in their order, whatever order they come in.
        q.push_aside(5, 50);
        q.push_aside(3, 30);
        q.push(2);
        assert_eq!(q.len(), 3);
        assert_eq!(q.aside_len(), 2);
        assert_eq!(q.peek_aside(|t| *t), Some(30));
        q.drain();
        // One task is still taken: nothing is handed out.
        let q2 = Arc::clone(&q);
        let h = thread::spawn(move || q2.take_unless(|| false));
        thread::sleep(Duration::from_millis(30));
        assert!(!h.is_finished());
        q.done();
        assert_eq!(h.join().ok().flatten(), Some((30, true)));
        // Alone: no task is taken until the gate reopens.
        let q3 = Arc::clone(&q);
        let h = thread::spawn(move || q3.take_unless(|| false));
        thread::sleep(Duration::from_millis(30));
        assert!(!h.is_finished());
        assert!(q.busy());
        q.reopen();
        assert_eq!(h.join().ok().flatten(), Some((2, false)));
        q.done();
        q.done();
        // The next suspect, after the next drain.
        assert_eq!(q.aside_len(), 1);
        q.drain();
        assert_eq!(q.take_unless(|| false), Some((50, true)));
        q.reopen();
        q.done();
        assert!(!q.busy());
        // The inline runner takes them without the gate.
        q.push_aside(1, 7);
        assert_eq!(q.take_aside(), Some(7));
        q.push_aside(1, 8);
        q.stop();
        assert_eq!(q.aside_len(), 0);
    }

    #[test]
    fn test_timers_fire_in_deadline_order() {
        let t = Timers::new();
        // Due on the monotonic clock at 30, 10 and 20; recorded deadlines
        // on a wall clock 1,000 ahead.
        t.add(30, 1_030, rid(3), 0);
        t.add(10, 1_010, rid(1), 0);
        t.add(20, 1_020, rid(2), 1);
        assert_eq!(t.earliest(), Some(1_010));
        assert_eq!(t.take_all_due(|| 15, || 0).0, vec![(1_010, rid(1), 0)]);
        assert_eq!(t.next(|| 100, || 0), Next::Due(1_020, rid(2), 1));
        assert_eq!(t.next(|| 100, || 0), Next::Due(1_030, rid(3), 0));
        t.poke();
        assert_eq!(t.next(|| 100, || 0), Next::Poked);
        t.stop();
        assert_eq!(t.next(|| 100, || 0), Next::Stopped);
        t.add(1, 1, rid(1), 0);
        assert_eq!(t.earliest(), None);
    }

    #[test]
    fn test_relative_waits_follow_the_monotonic_clock_and_wall_waits_the_wall_clock() {
        let t = Timers::new();
        t.add(50, 1_050, rid(1), 0);
        t.add_wall(2_000, rid(2), 0);
        // The wall clock set back an hour, or forward an hour: the relative
        // wait is due at 50 on the monotonic clock all the same.
        assert!(t.take_all_due(|| 49, || 0).0.is_empty());
        assert_eq!(t.take_all_due(|| 50, || 0).0, vec![(1_050, rid(1), 0)]);
        // The wall wait is not due before the wall clock reaches it,
        // whatever the monotonic clock says.
        assert!(t.take_all_due(|| u64::MAX - 1, || 1_999).0.is_empty());
        assert_eq!(t.next(|| 0, || 2_000), Next::Due(2_000, rid(2), 0));
    }

    #[test]
    fn test_a_wall_clock_set_forward_is_seen_within_a_second() {
        // A cron trigger an hour ahead on the wall clock: the timer thread
        // looks at the wall clock again within CHECK_MS, so a clock
        // set forward past it fires it then, not an hour later.
        let t = Arc::new(Timers::new());
        let start = Instant::now();
        let skew = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let s2 = Arc::clone(&skew);
        let wall = move || {
            u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
                + s2.load(std::sync::atomic::Ordering::Acquire)
        };
        t.set_cron(3_600_000);
        let t2 = Arc::clone(&t);
        let h = thread::spawn(move || t2.next(|| 0, wall));
        thread::sleep(Duration::from_millis(50));
        skew.store(3_600_000, std::sync::atomic::Ordering::Release);
        assert_eq!(h.join().ok(), Some(Next::Cron));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn test_a_suspend_the_wait_clock_counts_is_seen_within_a_second() {
        // A delay an hour ahead on the wait clock. The thread's own sleep
        // stands still through a suspend, so it looks again within
        // CHECK_MS: a wait clock that jumped an hour fires it then.
        let t = Arc::new(Timers::new());
        let start = Instant::now();
        let skew = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let s2 = Arc::clone(&skew);
        let clock = move || {
            u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
                + s2.load(std::sync::atomic::Ordering::Acquire)
        };
        t.add(3_600_000, 7, rid(3), 0);
        let t2 = Arc::clone(&t);
        let h = thread::spawn(move || t2.next(clock, || 0));
        thread::sleep(Duration::from_millis(50));
        skew.store(3_600_000, std::sync::atomic::Ordering::Release);
        assert_eq!(h.join().ok(), Some(Next::Due(7, rid(3), 0)));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn test_timer_thread_wakes_for_an_earlier_deadline() {
        let t = Arc::new(Timers::new());
        let start = Instant::now();
        let clock = move || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        t.add(60_000, 60_000, rid(9), 0);
        let t2 = Arc::clone(&t);
        let h = thread::spawn(move || t2.next(clock, || 0));
        thread::sleep(Duration::from_millis(20));
        t.add(30, 30, rid(1), 2);
        assert_eq!(h.join().ok(), Some(Next::Due(30, rid(1), 2)));
        assert!(start.elapsed() < Duration::from_secs(30));
    }
    #[test]
    fn test_a_cron_deadline_wakes_the_timer_thread_before_later_retries() {
        let t = Timers::new();
        t.add(50, 50, rid(1), 0);
        t.set_cron(40);
        assert!(!t.take_all_due(|| 0, || 39).1);
        assert_eq!(t.next(|| 0, || 45), Next::Cron);
        assert_eq!(t.next(|| 60, || 60), Next::Due(50, rid(1), 0));
        t.set_cron(70);
        assert!(t.take_all_due(|| 0, || 70).1);
        assert!(!t.take_all_due(|| 0, || u64::MAX - 1).1);
    }
}
