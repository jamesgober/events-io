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
//! Heartbeats, stall and timeout judgments and leases are measured on a
//! second clock, [`Running`]: the monotonic clock less any stretch in which
//! the whole engine stood still, so a machine waking up does not see every
//! task as silent for the length of its sleep. On Linux, Android and macOS
//! the monotonic clock already stands still through a suspend. On Windows
//! it runs on through sleep and hibernation, and [`Running`] leaves that
//! time out (D-085).
//!
//! Under `--cfg events_io_loom` the atomics and locks of [`Running`] are
//! loom's, for the model at the end of this file.

#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Mutex,
    atomic::{AtomicU64 as RunAtomic, Ordering as RunOrdering},
};
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::{
    Mutex,
    atomic::{AtomicU64 as RunAtomic, Ordering as RunOrdering},
};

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

/// How far the clock must have moved since it was last noted before a read
/// notes it again, in milliseconds: most reads are a load and a subtraction.
const NOTE_MS: u64 = 50;

/// The clock judgments are made on (D-085): the monotonic clock less every
/// gap longer than `gap` in which nothing in the engine read it.
///
/// While any task, lease or connection is being judged, the monitor reads
/// the clock at least every health period, and `gap` is twice that and a
/// second more. A longer gap means every thread of the engine stood still:
/// the machine slept, or the process was paused or starved. The whole gap
/// is left out. The engine may have run for part of it, before the sleep
/// and after the wake, so a judgment can come up to `gap` late, never
/// early. A thread of the engine that runs on (a monitor that hangs while
/// workers beat) keeps the clock moving, so the watchdog still sees it.
///
/// While nothing is judged the clock may go unread for long stretches, and
/// those are left out as well. Nothing is measured across them: a deadline
/// on this clock is only ever set while the monitor reads it.
pub(crate) struct Running {
    gap: u64,
    /// The monotonic clock when the clock was last noted.
    noted: RunAtomic,
    /// The time left out so far. Written before `noted`, so a read that
    /// sees a new `noted` sees what was left out with it.
    paused: RunAtomic,
    /// Held while noting, so a gap is left out once.
    noting: Mutex<()>,
}

impl Running {
    /// A clock that leaves out gaps longer than `gap` milliseconds, from
    /// the monotonic clock `raw`.
    pub(crate) fn new(gap: u64, raw: u64) -> Self {
        Self {
            gap: gap.max(1),
            noted: RunAtomic::new(raw),
            paused: RunAtomic::new(0),
            noting: Mutex::new(()),
        }
    }

    /// The gap a health period of `health_every` milliseconds allows.
    pub(crate) fn gap_for(health_every: u64) -> u64 {
        health_every.saturating_mul(2).saturating_add(1_000)
    }

    /// The judging clock when the monotonic clock reads `raw`.
    pub(crate) fn at(&self, raw: u64) -> u64 {
        let mut noted = self.noted.load(RunOrdering::Acquire);
        if raw.saturating_sub(noted) >= NOTE_MS {
            self.note(raw);
            noted = self.noted.load(RunOrdering::Acquire);
        }
        // A read taken before another noted a later time counts from that
        // time, so the clock does not go back across a gap left out.
        raw.max(noted)
            .saturating_sub(self.paused.load(RunOrdering::Acquire))
    }

    fn note(&self, raw: u64) {
        let _held = self
            .noting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let noted = self.noted.load(RunOrdering::Acquire);
        if raw <= noted {
            // Another read noted a later time first.
            return;
        }
        let gap = raw - noted;
        if gap > self.gap {
            self.paused.fetch_add(gap, RunOrdering::AcqRel);
        }
        self.noted.store(raw, RunOrdering::Release);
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
    not(any(
        target_os = "linux",
        target_os = "android",
        all(test, not(events_io_loom))
    )),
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

#[cfg(all(test, not(events_io_loom)))]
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

    #[test]
    fn test_the_running_clock_follows_the_monotonic_clock_while_it_is_read() {
        let r = Running::new(Running::gap_for(5_000), 1);
        assert_eq!(Running::gap_for(5_000), 11_000);
        // Read every 10 s, under the 11 s gap: nothing is left out.
        for raw in (1..=100_001).step_by(10_000) {
            assert_eq!(r.at(raw), raw);
        }
        // Read often.
        for raw in 100_001..100_500 {
            assert_eq!(r.at(raw), raw);
        }
    }

    #[test]
    fn test_the_running_clock_leaves_out_what_a_gap_has_beyond_its_length() {
        let r = Running::new(2_000, 1);
        assert_eq!(r.at(1_001), 1_001);
        // An hour asleep: the first read after it is 3,600,000 ms on, and
        // the whole gap is left out. The clock goes on from where it was.
        let woke = 1_001 + 3_600_000;
        assert_eq!(r.at(woke), 1_001);
        assert_eq!(r.at(woke + 500), 1_001 + 500);
        // A read taken before the wake that arrives after it counts from
        // the latest time noted, so the clock does not go back.
        assert_eq!(r.at(woke - 10), 1_001 + 500);
        // A gap exactly as long as allowed leaves nothing out.
        assert_eq!(r.at(woke + 2_500), 1_001 + 2_500);
        // One a millisecond longer is left out whole.
        assert_eq!(r.at(woke + 4_501), 1_001 + 2_500);
    }

    #[test]
    fn test_a_gap_is_left_out_once_however_many_threads_see_it() {
        let r = std::sync::Arc::new(Running::new(1_000, 1));
        r.at(1);
        let woke = 1 + 10_000_000;
        let seen: Vec<u64> = std::thread::scope(|s| {
            let hs: Vec<_> = (0..8)
                .map(|i| {
                    let r = std::sync::Arc::clone(&r);
                    s.spawn(move || r.at(woke + i))
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap_or(0)).collect()
        });
        // The reads were up to 7 ms apart, so which one noted the wake moves
        // each result by that much at most; none falls inside the gap or
        // before it.
        for at in &seen {
            assert!((1..=1 + 7).contains(at), "{seen:?}");
        }
        let left_out = r.paused.load(RunOrdering::Acquire);
        assert!((10_000_000..=10_000_000 + 7).contains(&left_out));
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.

    use loom::{sync::Arc, thread};

    use super::*;

    /// Two reads after a long gap leave it out once, and neither returns a
    /// time inside the gap.
    #[test]
    fn loom_a_gap_seen_by_two_reads_is_left_out_once() {
        loom::model(|| {
            let r = Arc::new(Running::new(1_000, 1));
            let woke = 1 + 100_000;
            let a = {
                let r = Arc::clone(&r);
                thread::spawn(move || r.at(woke))
            };
            let b = {
                let r = Arc::clone(&r);
                thread::spawn(move || r.at(woke + 60))
            };
            let ta = a.join().unwrap_or(0);
            let tb = b.join().unwrap_or(0);
            let paused = r.paused.load(RunOrdering::Acquire);
            // The gap noted first is 100,000 or 100,060 ms; the other read is
            // then under the gap allowed and adds nothing.
            assert!(paused == 100_000 || paused == 100_060, "paused {paused}");
            for t in [ta, tb] {
                assert!((1..=1 + 60).contains(&t), "a read inside the gap: {t}");
            }
        });
    }
}
