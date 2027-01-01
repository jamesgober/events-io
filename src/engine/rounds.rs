//! What the heartbeat thread of a connected engine's worker sleeps on
//! between its rounds. A task that starts while the thread works out how
//! long to sleep is seen before it sleeps, so the task's first heartbeat is
//! never a whole round late.
//!
//! Under `--cfg events_io_loom` the lock is loom's, for the model at the end
//! of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Condvar, Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::sync::{Condvar, Mutex, MutexGuard};
use std::{sync::PoisonError, time::Duration};

#[derive(Default)]
struct State {
    stopped: bool,
    /// Something changed since the last sleep.
    woken: bool,
}

pub(crate) struct Rounds {
    state: Mutex<State>,
    change: Condvar,
}

impl Rounds {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State::default()),
            change: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next round is due now: a task started, or the clock moved.
    pub(crate) fn wake(&self) {
        self.lock().woken = true;
        self.change.notify_all();
    }

    pub(crate) fn stop(&self) {
        self.lock().stopped = true;
        self.change.notify_all();
    }

    /// Sleeps for `round`, or until woken; `false` once stopped.
    pub(crate) fn sleep(&self, round: Duration) -> bool {
        let mut st = self.lock();
        if !st.stopped && !st.woken {
            st = self
                .change
                .wait_timeout(st, round)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        st.woken = false;
        !st.stopped
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn test_a_wake_before_the_sleep_is_not_lost() {
        const LONG: Duration = Duration::from_secs(20);
        let r = Rounds::new();
        let start = Instant::now();
        r.wake();
        assert!(r.sleep(LONG));
        assert!(start.elapsed() < LONG / 2);
        // Taken: the next sleep is a whole one. The system may end a wait
        // early by itself, so one of a few is.
        assert!((0..5).any(|_| {
            let start = Instant::now();
            r.sleep(Duration::from_millis(30)) && start.elapsed() >= Duration::from_millis(20)
        }));
        r.stop();
        assert!(!r.sleep(LONG));
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release
    //! --features remote --lib loom`. Loom's waits have no timeout, so a
    //! wake that is lost stands still there and fails the model.

    use loom::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    use super::*;

    #[test]
    fn loom_a_task_started_before_the_sleep_wakes_the_round() {
        loom::model(|| {
            let r = Arc::new(Rounds::new());
            let task = Arc::new(AtomicBool::new(false));
            let t = {
                let (r, task) = (Arc::clone(&r), Arc::clone(&task));
                loom::thread::spawn(move || {
                    task.store(true, Ordering::SeqCst);
                    r.wake();
                })
            };
            while !task.load(Ordering::SeqCst) {
                assert!(r.sleep(Duration::from_secs(1)));
            }
            assert!(t.join().is_ok());
            r.stop();
            assert!(!r.sleep(Duration::from_secs(1)));
        });
    }
}
