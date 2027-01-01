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

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::Mutex;
#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Mutex,
    atomic::{AtomicU64 as RunAtomic, Ordering as RunOrdering, fence},
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::atomic::{AtomicU64 as RunAtomic, Ordering as RunOrdering, fence};

/// How old a suspend count may be when a wait is checked, in milliseconds.
/// A wait that begins always reads a fresh count of its own
/// ([`Suspended::begin`]), so it never ends early.
pub(crate) const CHECK_MS: u64 = 1_000;

/// How much of a suspend reading is held back when a wait is checked, in
/// milliseconds. See [`BEGIN_SLACK_MS`] for the arithmetic.
const SLACK_MS: u64 = 30;

/// How much of a suspend reading is held back when a wait begins, in
/// milliseconds.
///
/// `/proc/uptime` steps in hundredths and the monotonic clock in whole
/// milliseconds, so a reading of the gap between them (taken against the
/// same pair at open) is within 11 ms of the true suspend S: above S - 11
/// and below S + 11. A wait begun with count b is due at `raw + b + d`, and
/// a check with count c ends it once `raw' + c` reaches that, so it never
/// ends early as long as c - b is at most the suspend during the wait. That
/// holds if every check counts at most S - k and every begin at least
/// S - k, for one k:
///
/// - a check holds back 30: at most S + 11 - 30 = S - 19;
/// - a begin holds back 8: at least S - 11 - 8 = S - 19.
///
/// So k = 19. Readings in between only make a begin larger (a wait later)
/// or a check smaller (a wait later). With nothing suspended a begin counts
/// under 11 - 8 = 3 ms, so a wait is at most that much longer; after a
/// suspend a wait may end up to 11 + 30 = 41 ms late. A thread held up
/// between the two reads has the same effect: a begin reads the monotonic
/// clock first, so the pause makes its count larger, and a check reads
/// uptime first, so the pause makes its count smaller.
const BEGIN_SLACK_MS: u64 = 8;

/// The time the machine spent suspended since the engine opened.
///
/// Two counts: one to check a wait by, never larger than the suspend (less
/// a fixed amount), and one to begin a wait on, never smaller (less the
/// same amount); see [`BEGIN_SLACK_MS`]. To check, the boot-time clock is
/// read before the monotonic clock, so a thread held up between the two
/// reads makes the count smaller; to begin, the other way round. Only the change since the engine opened
/// counts, so a container's own uptime serves as well as the machine's. A
/// boot-time clock that is missing, unreadable, or behind where it started
/// counts nothing from then on.
pub(crate) struct Suspended {
    /// Reads the boot-time clock, in milliseconds.
    boot: fn() -> Option<u64>,
    /// The boot-time clock and the monotonic clock when the engine opened,
    /// in milliseconds; `None` where the boot-time clock cannot be read.
    base: Option<(u64, u64)>,
    /// The boot-time clock was found unfit: nothing more is counted.
    unfit: AtomicBool,
    /// The most suspend seen so far, in milliseconds. It only grows.
    seen: AtomicU64,
    /// The monotonic clock when the count was last read.
    read_at: AtomicU64,
    /// Added for the tests, as if the machine had been suspended that long.
    #[cfg(test)]
    skew: AtomicU64,
    /// Added for the tests to the count a wait begins on only, as when a
    /// suspend lies between the two slacks.
    #[cfg(test)]
    begin_ahead: AtomicU64,
}

impl Suspended {
    /// Counts from now, with `mono` the engine's monotonic clock, read
    /// before this call.
    pub(crate) fn new(mono: u64) -> Self {
        Self::with(boot_ms, mono)
    }

    /// Counts from now on the boot-time clock `boot`.
    pub(crate) fn with(boot: fn() -> Option<u64>, mono: u64) -> Self {
        Self {
            boot,
            base: boot().map(|b| (b, mono)),
            unfit: AtomicBool::new(false),
            seen: AtomicU64::new(0),
            read_at: AtomicU64::new(mono),
            #[cfg(test)]
            skew: AtomicU64::new(0),
            #[cfg(test)]
            begin_ahead: AtomicU64::new(0),
        }
    }

    /// The monotonic clock read by `mono`, and the suspend seen by then, in
    /// milliseconds: the count a wait is checked by, never larger than the
    /// suspend less 19 ms. `fresh` reads the boot-time clock now (first,
    /// then the monotonic clock); otherwise a count up to [`CHECK_MS`] old
    /// serves.
    pub(crate) fn at(&self, mono: impl Fn() -> u64, fresh: bool) -> (u64, u64) {
        let now = match self.base {
            Some((boot0, mono0))
                if !self.unfit.load(Ordering::Acquire)
                    && (fresh
                        || self
                            .read_at
                            .load(Ordering::Acquire)
                            .saturating_add(CHECK_MS)
                            <= mono()) =>
            {
                let boot = (self.boot)();
                let now = mono();
                self.read_at.store(now, Ordering::Release);
                match boot.and_then(|b| b.checked_sub(boot0)) {
                    Some(boot) => self.count(boot, now.saturating_sub(mono0)),
                    // Gone, or behind where it started: not a boot-time
                    // clock to count on.
                    None => self.unfit.store(true, Ordering::Release),
                }
                now
            }
            _ => mono(),
        };
        let seen = self.seen.load(Ordering::Acquire);
        #[cfg(test)]
        let seen = seen.saturating_add(self.skew.load(Ordering::Acquire));
        (now, seen)
    }

    /// The monotonic clock read by `mono`, and a suspend count to begin a
    /// wait on: never smaller than what any later check counts would allow
    /// for (see [`BEGIN_SLACK_MS`]). The monotonic clock is read first, then
    /// the boot-time clock, so a pause between them makes the count larger.
    /// It is the larger of that reading and the suspend seen, and it is
    /// kept for this wait only: never stored, so a pause here makes only
    /// this wait late. A suspend between the two reads is such a pause: the
    /// wait ends late by the whole suspend.
    pub(crate) fn begin(&self, mono: impl Fn() -> u64) -> (u64, u64) {
        let now = mono();
        let mut count = self.seen.load(Ordering::Acquire);
        if let Some((boot0, mono0)) = self.base
            && !self.unfit.load(Ordering::Acquire)
        {
            match (self.boot)().and_then(|b| b.checked_sub(boot0)) {
                Some(boot) => {
                    let gap = boot.saturating_sub(now.saturating_sub(mono0));
                    count = count.max(gap.saturating_sub(BEGIN_SLACK_MS));
                }
                None => self.unfit.store(true, Ordering::Release),
            }
        }
        #[cfg(test)]
        let count = count
            .saturating_add(self.skew.load(Ordering::Acquire))
            .saturating_add(self.begin_ahead.load(Ordering::Acquire));
        (now, count)
    }

    /// Counts a reading: the boot-time clock moved `boot` while the
    /// monotonic clock moved `mono`, both since the engine opened.
    /// A boot-time clock that seems slower than the monotonic clock (a
    /// thread held up between the reads, or a clock that is not boot time)
    /// counts nothing.
    fn count(&self, boot: u64, mono: u64) {
        let gap = boot.saturating_sub(mono);
        if gap > SLACK_MS {
            self.seen.fetch_max(gap - SLACK_MS, Ordering::AcqRel);
        }
    }

    /// Counts `ms` more of suspend, for the tests.
    #[cfg(test)]
    pub(crate) fn add(&self, ms: u64) {
        self.skew.fetch_add(ms, Ordering::AcqRel);
    }

    /// Counts `ms` more in the count a wait begins on than in the count it
    /// is checked by, as the two slacks allow (up to 22 ms), for the tests.
    #[cfg(test)]
    pub(crate) fn begin_ahead(&self, ms: u64) {
        self.begin_ahead.store(ms, Ordering::Release);
    }
}

/// How far the clock must have moved since it was last noted before a read
/// notes it again, in milliseconds: most reads are a load and a subtraction.
const NOTE_MS: u64 = 50;

/// How many times a read tries the pair while a note is under way before it
/// waits for the note on its lock. Few under loom, so the model takes that
/// path too.
#[cfg(not(all(test, events_io_loom)))]
const SPINS: u32 = 64;
#[cfg(all(test, events_io_loom))]
const SPINS: u32 = 2;

/// The clock judgments are made on (D-085): the monotonic clock less every
/// gap longer than `gap` in which nothing in the engine read it.
///
/// While any task, lease or connection is being judged, the monitor reads
/// the clock at least every health period, and `gap` is twice that and a
/// second more. A longer gap means every thread of the engine stood still:
/// the machine slept, or the process was paused or starved. The gap is left
/// out but for [`NOTE_MS`]: reads within that of the last note did not note,
/// so the clock may already have shown up to that much of it, and it never
/// goes back. The engine may have run for part of the gap, before the sleep
/// and after the wake, so a judgment can come up to `gap` late. A sleep no
/// longer than `gap` is not seen and counts in full, as it does on the
/// monotonic clock. A thread of the engine that runs on (a monitor that
/// hangs while workers beat) keeps the clock moving.
///
/// While nothing is judged the clock may go unread for long stretches, and
/// those are left out as well. Nothing is measured across them: a deadline
/// on this clock is only ever set while the monitor reads it.
pub(crate) struct Running {
    gap: u64,
    /// The monotonic clock when the clock was last noted.
    noted: RunAtomic,
    /// The time left out so far.
    paused: RunAtomic,
    /// Odd while `noted` and `paused` are being changed: a read takes the
    /// two as a pair, from one even count to the same count again.
    seq: RunAtomic,
    /// Held while noting, so a gap is left out once.
    noting: Mutex<()>,
}

impl Running {
    /// A clock that leaves out gaps longer than `gap` milliseconds, from
    /// the monotonic clock `raw`.
    pub(crate) fn new(gap: u64, raw: u64) -> Self {
        Self {
            gap: gap.max(NOTE_MS),
            noted: RunAtomic::new(raw),
            paused: RunAtomic::new(0),
            seq: RunAtomic::new(0),
            noting: Mutex::new(()),
        }
    }

    /// The gap a health period of `health_every` milliseconds allows.
    pub(crate) fn gap_for(health_every: u64) -> u64 {
        health_every.saturating_mul(2).saturating_add(1_000)
    }

    /// The judging clock when the monotonic clock reads `raw`.
    pub(crate) fn at(&self, raw: u64) -> u64 {
        loop {
            let (noted, paused) = self.pair();
            if raw.saturating_sub(noted) >= NOTE_MS {
                self.note(raw);
                continue;
            }
            // A read taken before another noted a later time counts from
            // that time, so the clock does not go back across a gap.
            return raw.max(noted).saturating_sub(paused);
        }
    }

    /// The time left out so far: a judging time plus this is no earlier on
    /// the monotonic clock than when it was read.
    pub(crate) fn left_out(&self) -> u64 {
        self.paused.load(RunOrdering::Acquire)
    }

    /// `noted` and `paused` as one pair, never one from before a note and
    /// the other from after it. A read that finds a note under way
    /// [`SPINS`] times waits for it on its lock: a writer held up between
    /// its stores (preempted, or on one core under real-time priorities)
    /// then finishes instead of being spun against without end.
    fn pair(&self) -> (u64, u64) {
        for _ in 0..SPINS {
            let before = self.seq.load(RunOrdering::Acquire);
            if before & 1 == 0 {
                let noted = self.noted.load(RunOrdering::Relaxed);
                let paused = self.paused.load(RunOrdering::Relaxed);
                fence(RunOrdering::Acquire);
                if self.seq.load(RunOrdering::Relaxed) == before {
                    return (noted, paused);
                }
            }
            std::hint::spin_loop();
            #[cfg(all(test, events_io_loom))]
            loom::thread::yield_now();
        }
        // A note changes the pair only while holding this lock.
        let _held = self
            .noting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (
            self.noted.load(RunOrdering::Relaxed),
            self.paused.load(RunOrdering::Relaxed),
        )
    }

    fn note(&self, raw: u64) {
        let _held = self
            .noting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let noted = self.noted.load(RunOrdering::Relaxed);
        if raw <= noted {
            // Another read noted a later time first.
            return;
        }
        let gap = raw - noted;
        let paused = self.paused.load(RunOrdering::Relaxed);
        let seq = self.seq.load(RunOrdering::Relaxed);
        self.seq.store(seq.wrapping_add(1), RunOrdering::Relaxed);
        fence(RunOrdering::Release);
        if gap > self.gap {
            self.paused
                .store(paused.saturating_add(gap - NOTE_MS), RunOrdering::Relaxed);
        }
        self.noted.store(raw, RunOrdering::Relaxed);
        self.seq.store(seq.wrapping_add(2), RunOrdering::Release);
    }
}

/// The boot-time clock, in milliseconds, where it can be read.
///
/// `/proc/uptime` is opened once and read from its start each time, which
/// makes the kernel write it afresh. A read costs a few microseconds, and
/// more on machines with many cores: the kernel sums every core's idle time
/// for the second field, which is read and ignored. The file is opened at
/// the first read, which an engine makes when it opens, and stays open for
/// the life of the process, so a shortage of file descriptors later does
/// not matter. An engine opening while the file cannot be opened counts no
/// suspend; the next read tries the open again.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn boot_ms() -> Option<u64> {
    use std::os::unix::fs::FileExt;
    static UPTIME: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();
    let file = match UPTIME.get() {
        Some(f) => f,
        None => {
            let f = std::fs::File::open("/proc/uptime").ok()?;
            UPTIME.get_or_init(|| f)
        }
    };
    let mut buf = [0u8; 128];
    let n = file.read_at(&mut buf, 0).ok()?;
    uptime_ms(std::str::from_utf8(buf.get(..n)?).ok()?)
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

    /// The gap between the boot-time and the monotonic clock, each against
    /// the pair at the start, read 2,000 times a millisecond apart in both
    /// orders: uptime then monotonic (as a check reads), and monotonic then
    /// uptime (as a begin reads). With nothing suspended it shows how far a
    /// reading strays from nothing: a check holds back 30 ms, so a check
    /// reading over 30 would be counted as a suspend. Printed by CI's
    /// measurement job.
    #[test]
    #[ignore = "a measurement, run by CI on Linux"]
    fn measure_the_raw_gap_between_the_boot_and_monotonic_clocks() {
        fn summary(name: &str, mut v: Vec<i64>) {
            v.sort_unstable();
            let at = |q: usize| v.get((v.len() - 1) * q / 100).copied().unwrap_or(0);
            let over = v.iter().filter(|g| **g > 30).count();
            println!(
                "{name}: min {} p50 {} p99 {} max {} ms; {over} of {} over 30 ms",
                at(0),
                at(50),
                at(99),
                at(100),
                v.len()
            );
        }
        let start = std::time::Instant::now();
        let mono = || i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);
        let Some(boot0) = boot_ms().and_then(|b| i64::try_from(b).ok()) else {
            println!("no boot-time clock here");
            return;
        };
        let boot = || {
            boot_ms()
                .and_then(|b| i64::try_from(b).ok())
                .map_or(0, |b| b - boot0)
        };
        let (mut check, mut begin) = (Vec::new(), Vec::new());
        for _ in 0..2_000 {
            let b = boot();
            check.push(b - mono());
            let m = mono();
            begin.push(boot() - m);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        println!("over {:?}:", start.elapsed());
        summary("check order (uptime, then monotonic)", check);
        summary("begin order (monotonic, then uptime)", begin);
    }

    /// The cost of one read of the boot-time clock, which every wait that
    /// begins pays on Linux. Printed by CI's Linux job.
    #[test]
    #[ignore = "a measurement, run by CI on Linux"]
    fn measure_the_cost_of_reading_uptime() {
        let n: u32 = 20_000;
        let start = std::time::Instant::now();
        for _ in 0..n {
            let _ = std::hint::black_box(boot_ms());
        }
        let per = start.elapsed() / n;
        let cores = std::thread::available_parallelism().map_or(0, std::num::NonZeroUsize::get);
        let per_s = 1_000_000_000 / per.as_nanos().max(1);
        println!("uptime read: {per:?} per read, {per_s} reads/s, {cores} cores");
    }

    #[test]
    fn test_no_suspend_is_seen_while_the_machine_runs() {
        let start = std::time::Instant::now();
        let mono = || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX) + 1;
        let s = Suspended::new(mono());
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(15));
            // On Linux the real /proc/uptime, with its 10 ms steps: held
            // back, the count stays at nothing.
            assert_eq!(s.at(mono, true).1, 0);
        }
    }

    #[test]
    fn test_the_suspend_seen_only_grows_and_a_stale_count_serves_between_reads() {
        let s = Suspended::new(1);
        s.add(500);
        assert!(s.at(|| 2, false).1 >= 500);
        s.add(1_000);
        assert!(s.at(|| 3, false).1 >= 1_500);
    }

    // A boot-time clock and a monotonic clock the tests move, one pair per
    // test, since tests run at once.
    macro_rules! clocks {
        ($boot:ident, $mono:ident, $read:ident) => {
            static $boot: AtomicU64 = AtomicU64::new(0);
            static $mono: AtomicU64 = AtomicU64::new(0);
            fn $read() -> Option<u64> {
                Some($boot.load(Ordering::SeqCst))
            }
        };
    }

    #[test]
    fn test_a_suspend_is_counted_less_the_slack() {
        clocks!(BOOT, MONO, boot);
        BOOT.store(5_000_000, Ordering::SeqCst);
        MONO.store(1, Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        let mono = || MONO.load(Ordering::SeqCst);
        // Running: both clocks move together.
        BOOT.fetch_add(10_000, Ordering::SeqCst);
        MONO.fetch_add(10_000, Ordering::SeqCst);
        assert_eq!(s.at(mono, true).1, 0);
        // A gap within the slack (the clocks' steps) is not counted.
        BOOT.fetch_add(SLACK_MS, Ordering::SeqCst);
        assert_eq!(s.at(mono, true).1, 0);
        // An hour suspended: only the boot-time clock moves. The count is
        // the whole gap less the slack, and stays that much short.
        BOOT.fetch_add(3_600_000, Ordering::SeqCst);
        assert_eq!(s.at(mono, true), (10_001, 3_600_000));
        BOOT.fetch_add(1_000, Ordering::SeqCst);
        assert_eq!(s.at(mono, true).1, 3_601_000);
    }

    /// A thread held up between the two reads: both clocks move on while
    /// it waits. The boot-time clock is read first, so the pause makes the
    /// count smaller, never larger. Read the other way round, as before, the
    /// pause would be counted as a suspend for good.
    #[test]
    fn test_a_pause_between_the_two_reads_is_not_counted_as_a_suspend() {
        clocks!(BOOT, MONO, boot);
        BOOT.store(1_000_000, Ordering::SeqCst);
        MONO.store(1, Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        let paused = || {
            // Called after the boot-time clock was read.
            BOOT.fetch_add(500, Ordering::SeqCst);
            MONO.fetch_add(500, Ordering::SeqCst) + 500
        };
        assert_eq!(s.at(paused, true).1, 0);
        // Later reads see both clocks where they are: still nothing.
        assert_eq!(s.at(|| MONO.load(Ordering::SeqCst), true).1, 0);
        // The order the old code read in counts the pause.
        let (b0, m0) = (BOOT.load(Ordering::SeqCst), MONO.load(Ordering::SeqCst));
        let mono_first = MONO.load(Ordering::SeqCst);
        BOOT.fetch_add(500, Ordering::SeqCst);
        MONO.fetch_add(500, Ordering::SeqCst);
        let boot_after = BOOT.load(Ordering::SeqCst);
        assert_eq!((boot_after - b0) - (mono_first - m0), 500);
    }

    #[test]
    fn test_a_missing_or_odd_boot_time_clock_counts_nothing() {
        fn missing() -> Option<u64> {
            None
        }
        let s = Suspended::with(missing, 1);
        assert_eq!(s.at(|| 3_600_000, true).1, 0);
        // Readable at open, then gone: nothing more is counted.
        clocks!(BOOT, MONO, boot);
        BOOT.store(10_000, Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        BOOT.store(3_610_000, Ordering::SeqCst);
        assert_eq!(s.at(|| 2, true).1, 3_600_000 - 1 - SLACK_MS);
        // Behind where it started (not a boot-time clock): nothing more,
        // and what was seen stays, so waits do not jump back.
        BOOT.store(5_000, Ordering::SeqCst);
        assert_eq!(s.at(|| 3, true).1, 3_600_000 - 1 - SLACK_MS);
        BOOT.store(99_999_999, Ordering::SeqCst);
        assert_eq!(s.at(|| 4, true).1, 3_600_000 - 1 - SLACK_MS);
        let _ = &MONO;
    }

    /// After a suspend, two readings of the same gap differ by up to
    /// uptime's 10 ms step and the monotonic clock's 1 ms. A wait begun on
    /// a low reading and checked on a higher one must not end early.
    #[test]
    fn test_a_wait_begun_on_a_low_reading_does_not_end_early_on_a_higher_one() {
        static BOOT: AtomicU64 = AtomicU64::new(1_000_000);
        static MONO: AtomicU64 = AtomicU64::new(1);
        static LOW: AtomicU64 = AtomicU64::new(0);
        fn boot() -> Option<u64> {
            Some(BOOT.load(Ordering::SeqCst) - LOW.load(Ordering::SeqCst))
        }
        let mono = || MONO.load(Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        // An hour suspended.
        BOOT.fetch_add(3_600_000, Ordering::SeqCst);
        // A 100 ms wait begins on an uptime read 9 ms low.
        LOW.store(9, Ordering::SeqCst);
        let (raw, suspended) = s.begin(mono);
        let due = raw + suspended + 100;
        // 95 ms on, with nothing suspended, uptime reads exactly.
        LOW.store(0, Ordering::SeqCst);
        BOOT.fetch_add(95, Ordering::SeqCst);
        MONO.fetch_add(95, Ordering::SeqCst);
        let (raw, suspended) = s.at(mono, true);
        assert!(
            raw + suspended < due,
            "the wait ended {} ms early",
            raw + suspended + 5 - due
        );
        // It does end, a little late.
        BOOT.fetch_add(100, Ordering::SeqCst);
        MONO.fetch_add(100, Ordering::SeqCst);
        let (raw, suspended) = s.at(mono, true);
        assert!(raw + suspended >= due);
    }

    /// The first read after a suspend begins a wait, and the thread is held
    /// up 500 ms between its two reads. The pause may make that wait late,
    /// and must make nothing early: not this wait, and not a later one.
    #[test]
    fn test_a_wait_begun_across_a_pause_does_not_end_early() {
        static BOOT: AtomicU64 = AtomicU64::new(1_000_000);
        static MONO: AtomicU64 = AtomicU64::new(1);
        static PAUSE: AtomicBool = AtomicBool::new(false);
        // The first of the two reads is followed by a 500 ms pause, which
        // both clocks see, whichever is read first.
        fn pause() {
            if PAUSE.swap(false, Ordering::SeqCst) {
                BOOT.fetch_add(500, Ordering::SeqCst);
                MONO.fetch_add(500, Ordering::SeqCst);
            }
        }
        fn boot() -> Option<u64> {
            let b = BOOT.load(Ordering::SeqCst);
            pause();
            Some(b)
        }
        let mono = || {
            let m = MONO.load(Ordering::SeqCst);
            pause();
            m
        };
        let s = Suspended::with(boot, 1);
        BOOT.fetch_add(3_600_000, Ordering::SeqCst);
        // A one-second wait begins on the first read after the suspend.
        PAUSE.store(true, Ordering::SeqCst);
        let (raw, suspended) = s.begin(mono);
        let due = raw + suspended + 1_000;
        // 600 ms after the begin returned, a clean read.
        BOOT.fetch_add(600, Ordering::SeqCst);
        MONO.fetch_add(600, Ordering::SeqCst);
        let (raw, suspended) = s.at(mono, true);
        assert!(
            raw + suspended < due,
            "the wait ended {} ms early",
            raw + suspended + 400 - due
        );
        // A wait begun now, on a clean read, is not early either.
        let (raw, suspended) = s.begin(mono);
        let later = raw + suspended + 1_000;
        BOOT.fetch_add(990, Ordering::SeqCst);
        MONO.fetch_add(990, Ordering::SeqCst);
        let (raw, suspended) = s.at(mono, true);
        assert!(raw + suspended < later);
        assert!(raw + suspended >= due, "the first wait never ended");
    }

    /// With nothing suspended, beginning a wait adds at most a few
    /// milliseconds, whatever the readings' steps.
    #[test]
    fn test_with_no_suspend_a_wait_begins_at_most_3_ms_long() {
        static BOOT: AtomicU64 = AtomicU64::new(1_000_000);
        static MONO: AtomicU64 = AtomicU64::new(1);
        static HIGH: AtomicU64 = AtomicU64::new(0);
        fn boot() -> Option<u64> {
            Some(BOOT.load(Ordering::SeqCst) + HIGH.load(Ordering::SeqCst))
        }
        let mono = || MONO.load(Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        for high in 0..10 {
            HIGH.store(high, Ordering::SeqCst);
            BOOT.fetch_add(1_000, Ordering::SeqCst);
            MONO.fetch_add(1_000, Ordering::SeqCst);
            assert!(s.begin(mono).1 <= 3, "{high}");
            assert_eq!(s.at(mono, true).1, 0);
        }
    }

    /// A container may show its own uptime, which starts near nothing: only
    /// the change since the engine opened counts, so it serves the same.
    #[test]
    fn test_only_the_change_in_uptime_since_open_counts() {
        clocks!(BOOT, MONO, boot);
        BOOT.store(12, Ordering::SeqCst);
        let s = Suspended::with(boot, 1);
        BOOT.store(12 + 1_000 + 60_000, Ordering::SeqCst);
        assert_eq!(s.at(|| 1_001, true).1, 60_000 - SLACK_MS);
        let _ = &MONO;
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
        // all of the gap is left out but the 50 ms a read could have shown
        // without noting. The clock goes on from there.
        let woke = 1_001 + 3_600_000;
        assert_eq!(r.at(woke), 1_001 + NOTE_MS);
        assert_eq!(r.at(woke + 500), 1_001 + NOTE_MS + 500);
        // A read taken before the wake that arrives after it counts from
        // the latest time noted, so the clock does not go back.
        assert_eq!(r.at(woke - 10), 1_001 + NOTE_MS + 500);
        // A gap exactly as long as allowed leaves nothing out.
        assert_eq!(r.at(woke + 2_500), 1_001 + NOTE_MS + 2_500);
        // One a millisecond longer is left out but for 50 ms.
        assert_eq!(r.at(woke + 4_501), 1_001 + NOTE_MS + 2_500 + NOTE_MS);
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
            assert!((1 + NOTE_MS..=1 + NOTE_MS + 7).contains(at), "{seen:?}");
        }
        let left_out = r.paused.load(RunOrdering::Acquire);
        assert!((10_000_000 - NOTE_MS..=10_000_000 - NOTE_MS + 7).contains(&left_out));
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.

    use loom::{sync::Arc, thread};

    use super::*;

    /// A read whose monotonic time was taken before the gap, racing the read
    /// that notes the gap: it must not come out a whole gap back.
    #[test]
    fn loom_a_read_from_before_a_gap_does_not_go_back_by_the_gap() {
        loom::model(|| {
            let r = Arc::new(Running::new(1_000, 1));
            let early = {
                let r = Arc::clone(&r);
                thread::spawn(move || r.at(20))
            };
            let woke = {
                let r = Arc::clone(&r);
                thread::spawn(move || r.at(100_001))
            };
            let te = early.join().unwrap_or(0);
            let tw = woke.join().unwrap_or(0);
            assert!(te >= 20, "a read from before the gap went back: {te}");
            assert!(tw >= 20, "the read after the gap went back: {tw}");
        });
    }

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
            assert!(
                paused == 100_000 - NOTE_MS || paused == 100_060 - NOTE_MS,
                "paused {paused}"
            );
            for t in [ta, tb] {
                assert!(
                    (1 + NOTE_MS..=1 + NOTE_MS + 60).contains(&t),
                    "a read inside the gap: {t}"
                );
            }
        });
    }
}
