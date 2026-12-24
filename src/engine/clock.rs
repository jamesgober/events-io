//! The clock relative waits (delays and retries) are measured on (D-084):
//! the engine's monotonic clock plus the time the machine spent suspended
//! since the engine opened, where the system lets it be seen.
//!
//! - Windows: the monotonic clock counts sleep and hibernation already;
//!   nothing is added.
//! - Linux and Android: the monotonic clock stands still while the machine
//!   is suspended. `/proc/uptime` counts on the boot-time clock, which runs
//!   through a suspend, so the difference between the two is the suspend.
//! - macOS and the rest: no suspend is seen without calling the system
//!   directly, which this crate does not do. A wait there stands still
//!   while the machine sleeps.
//!
//! Heartbeats, stall and timeout judgments and leases stay on the plain
//! monotonic clock, so a machine waking up does not see every task as
//! silent for the length of the suspend.

use std::sync::atomic::{AtomicU64, Ordering};

/// How old a suspend count may be when a wait is checked, in milliseconds.
/// A wait that begins always reads a fresh count, so it never ends early.
pub(crate) const CHECK_MS: u64 = 1_000;

/// The time the machine spent suspended since the engine opened.
pub(crate) struct Suspended {
    /// The boot-time clock and the monotonic clock when the engine opened,
    /// in milliseconds; `None` where the boot-time clock cannot be read.
    base: Option<(u64, u64)>,
    /// The most suspend seen so far, in milliseconds. It only grows.
    seen: AtomicU64,
    /// The monotonic clock when the count was last read.
    read_at: AtomicU64,
    /// Added for the tests, as if the machine had been suspended that long.
    #[cfg(test)]
    skew: AtomicU64,
}

impl Suspended {
    /// Counts from now, with `mono` the engine's monotonic clock.
    pub(crate) fn new(mono: u64) -> Self {
        Self {
            base: boot_ms().map(|b| (b, mono)),
            seen: AtomicU64::new(0),
            read_at: AtomicU64::new(mono),
            #[cfg(test)]
            skew: AtomicU64::new(0),
        }
    }

    /// The suspend seen by `mono`, in milliseconds. `fresh` reads the
    /// system's count now; otherwise a count up to [`CHECK_MS`] old serves.
    pub(crate) fn at(&self, mono: u64, fresh: bool) -> u64 {
        if let Some((boot0, mono0)) = self.base
            && (fresh || mono.saturating_sub(self.read_at.load(Ordering::Acquire)) >= CHECK_MS)
        {
            self.read_at.store(mono, Ordering::Release);
            if let Some(boot) = boot_ms() {
                let gap = boot
                    .saturating_sub(boot0)
                    .saturating_sub(mono.saturating_sub(mono0));
                self.seen.fetch_max(gap, Ordering::AcqRel);
            }
        }
        let seen = self.seen.load(Ordering::Acquire);
        #[cfg(test)]
        let seen = seen.saturating_add(self.skew.load(Ordering::Acquire));
        seen
    }

    /// Counts `ms` more of suspend, for the tests.
    #[cfg(test)]
    pub(crate) fn add(&self, ms: u64) {
        self.skew.fetch_add(ms, Ordering::AcqRel);
    }
}

/// The boot-time clock, in milliseconds, where it can be read.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn boot_ms() -> Option<u64> {
    uptime_ms(&std::fs::read_to_string("/proc/uptime").ok()?)
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn boot_ms() -> Option<u64> {
    None
}

/// The first field of `/proc/uptime` ("12345.67 54321.00"), in
/// milliseconds.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "android", test)),
    allow(dead_code)
)]
fn uptime_ms(text: &str) -> Option<u64> {
    let field = text.split_ascii_whitespace().next()?;
    let (secs, frac) = field.split_once('.').unwrap_or((field, ""));
    let secs: u64 = secs.parse().ok()?;
    let mut ms = 0u64;
    let mut scale = 100u64;
    for c in frac.chars().take(3) {
        ms += u64::from(c.to_digit(10)?) * scale;
        scale /= 10;
    }
    secs.checked_mul(1_000)?.checked_add(ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_uptime_is_read_in_milliseconds() {
        assert_eq!(uptime_ms("12345.67 54321.00\n"), Some(12_345_670));
        assert_eq!(uptime_ms("7.5 1.0"), Some(7_500));
        assert_eq!(uptime_ms("42"), Some(42_000));
        assert_eq!(uptime_ms("1.2345 0"), Some(1_234));
        assert_eq!(uptime_ms(""), None);
        assert_eq!(uptime_ms("x.1 2"), None);
        assert_eq!(uptime_ms("1.x 2"), None);
    }

    #[test]
    fn test_no_suspend_is_seen_while_the_machine_runs() {
        let start = std::time::Instant::now();
        let mono = || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX) + 1;
        let s = Suspended::new(mono());
        std::thread::sleep(std::time::Duration::from_millis(50));
        // The two clocks are read a moment apart, and /proc/uptime has a
        // resolution of 10 ms.
        let seen = s.at(mono(), true);
        assert!(seen < 40, "{seen}");
    }

    #[test]
    fn test_the_suspend_seen_only_grows_and_a_stale_count_serves_between_reads() {
        let s = Suspended::new(1);
        s.add(500);
        assert!(s.at(2, false) >= 500);
        s.add(1_000);
        assert!(s.at(3, false) >= 1_500);
    }
}
