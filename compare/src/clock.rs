//! The clock a run is timed on: the machine's monotonic clock, or a virtual
//! one that moves only when a sender waits on it, so the generator can be
//! checked against a fake system to the nanosecond.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

/// Nanoseconds since the run's clock started.
pub type Nanos = u64;

/// A clock one sender is timed on.
pub trait Clock: Send {
    /// Now, in nanoseconds since the clock started.
    fn now(&self) -> Nanos;
    /// Returns at `at` or later. A virtual clock moves to `at`.
    fn sleep_until(&self, at: Nanos);
}

/// The machine's monotonic clock, from a start every sender shares.
#[derive(Clone, Copy)]
pub struct RealClock {
    start: Instant,
}

impl RealClock {
    /// A clock starting now.
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for RealClock {
    fn default() -> Self {
        Self::new()
    }
}

/// How close to the target time a sender sleeps before it spins: the
/// operating system's sleep is coarser than the schedule.
const SPIN: Duration = Duration::from_micros(200);

impl Clock for RealClock {
    fn now(&self) -> Nanos {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    fn sleep_until(&self, at: Nanos) {
        loop {
            let now = self.now();
            if now >= at {
                return;
            }
            let left = Duration::from_nanos(at - now);
            if left > SPIN {
                std::thread::sleep(left - SPIN);
            } else {
                std::hint::spin_loop();
            }
        }
    }
}

/// A clock that moves only by `sleep_until`: the generator's waits for
/// each intended time, and a fake system's wait for its reply.
#[derive(Default)]
pub struct VirtualClock {
    now: AtomicU64,
}

impl VirtualClock {
    /// A clock at 0.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Clock for VirtualClock {
    fn now(&self) -> Nanos {
        self.now.load(Ordering::Acquire)
    }

    fn sleep_until(&self, at: Nanos) {
        self.now.fetch_max(at, Ordering::AcqRel);
    }
}
