//! Where submitted units wait for the committer: one buffer per stripe, so
//! emitters on different cores do not take turns on one lock.
//!
//! With one buffer under one lock, 64 emitters spread over both halves of a
//! two-die processor spent about 270 us waiting for that lock for each
//! record the committer wrote, and the committer itself waited about 11 us
//! a record behind them; on one die the same lock cost 0.1 us. Here a thread
//! appends to its own stripe, under that stripe's lock.
//!
//! The log still has one order. Each unit takes a sequence number from one
//! counter, inside its stripe's critical section, and the committer writes
//! units in that order, so a unit submitted after another returned comes
//! after it. A cut takes every unit numbered up to the counter as it read
//! it; such a unit is always there to take:
//!
//! - its stripe's bit in `mask` was set before its number was taken, so the
//!   committer, reading the counter and then taking the mask, sees the bit;
//! - its number was taken under its stripe's lock, so once the committer
//!   holds that lock the unit is in the buffer.
//!
//! So the cut's highest number is also the durable mark: every unit up to
//! it is in this record or an earlier one. Units numbered above it stay for
//! the next cut, and their stripes keep their bits.
//!
//! The committer sleeps on `mask` itself: it turns it from empty to
//! `ASLEEP` in one step and parks, and the append that sets a stripe's bit
//! sees `ASLEEP` in the value it replaced and unparks it. Waking through the
//! ledger's state lock instead moved a third cache line between cores on
//! every append when one emitter fed the committer.
//!
//! Under `--cfg events_io_loom` it runs on loom's primitives, for the models
//! at the end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Condvar, Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::{
    sync::{
        Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, Thread},
};
#[cfg(not(all(test, events_io_loom)))]
use std::{
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, Thread},
};

/// The most stripes: one bit each in `mask`, below `ASLEEP`.
pub(crate) const STRIPES_MAX: usize = 63;

/// How many rounds the committer spins before it parks, each twice the
/// last up to 32 spin hints. One emitter sends its next unit a moment after
/// the committer publishes the last; parking for that moment, and being
/// unparked by the append, held one emitter across two dies at about
/// 950,000 events/s where spinning first gives 1.25 million. Under loom,
/// one, so the models stay small.
#[cfg(not(all(test, events_io_loom)))]
const SPINS: u32 = 10;
#[cfg(all(test, events_io_loom))]
const SPINS: u32 = 1;

/// The bit in `mask` that says the committer is parked, or about to.
const ASLEEP: u64 = 1 << 63;

/// The committer's thread, set once when it starts. Under loom, a mutex in
/// place of `OnceLock`, which loom does not model.
#[cfg(not(all(test, events_io_loom)))]
#[derive(Default)]
struct Committer(OnceLock<Thread>);
#[cfg(not(all(test, events_io_loom)))]
impl Committer {
    fn set(&self, t: Thread) {
        let _ = self.0.set(t);
    }
    fn unpark(&self) {
        if let Some(t) = self.0.get() {
            t.unpark();
        }
    }
}
#[cfg(all(test, events_io_loom))]
#[derive(Default)]
struct Committer(Mutex<Option<Thread>>);
#[cfg(all(test, events_io_loom))]
impl Committer {
    fn set(&self, t: Thread) {
        *self.0.lock().unwrap() = Some(t);
    }
    fn unpark(&self) {
        if let Some(t) = self.0.lock().unwrap().as_ref() {
            t.unpark();
        }
    }
}

/// Why an append was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The ledger failed.
    Failed,
    /// The ledger is closing.
    Closing,
}

/// One stripe: units back to back, each with its start and its number.
#[derive(Default)]
struct Buffer {
    bytes: Vec<u8>,
    units: Vec<(usize, u64)>,
    /// Appenders waiting for room.
    waiting: usize,
}

/// A stripe on a cache line of its own, so two stripes' locks never share
/// one.
#[repr(align(128))]
struct Stripe {
    buffer: Mutex<Buffer>,
    /// Appenders wait here for room; the committer signals it after a cut.
    room: Condvar,
}

/// The counter and the mask, which every append writes, together on a
/// cache line of their own: one line moves per append, not two.
#[repr(align(128))]
struct Counters {
    /// The last number handed out.
    next: AtomicU64,
    /// A bit per stripe that may hold units not yet cut.
    mask: AtomicU64,
}

/// The units a cut took, in number order, and the highest number.
#[derive(Default)]
pub(crate) struct Cut {
    /// The units' bytes, in number order.
    pub(crate) bytes: Vec<u8>,
    /// Each unit's start in `bytes`.
    pub(crate) bounds: Vec<usize>,
    /// Every unit numbered up to this is in this cut or an earlier one.
    pub(crate) upto: u64,
    /// Per stripe taken: its buffer, swapped out, and how far into it the
    /// merge has got. Kept between cuts for their allocations.
    taken: Vec<(usize, Buffer, usize)>,
    spare: Vec<Buffer>,
}

/// The stripes, their counters, and the flags an append checks.
pub(crate) struct Stripes {
    stripes: Box<[Stripe]>,
    counters: Counters,
    /// Bytes a stripe may hold before an append waits.
    limit: usize,
    /// Set under every stripe's lock, so an append either sees it or is in
    /// the cut the committer takes after.
    closing: AtomicBool,
    failed: AtomicBool,
    committer: Committer,
    /// The last cut's mark, to check in debug builds that every cut holds
    /// the units numbered since it, no more and no fewer. Not a loom
    /// atomic: only the committer touches it.
    #[cfg(debug_assertions)]
    last_cut: std::sync::atomic::AtomicU64,
}

/// Which stripe a thread appends to: handed out in turn as threads first
/// submit, so threads spread over the stripes.
fn stripe_of_thread(n: usize) -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    std::thread_local! {
        static MINE: usize = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    // Read during this thread's teardown too (an emit from a thread-local
    // destructor), where any stripe will do.
    MINE.try_with(|m| *m % n).unwrap_or(0)
}

impl Stripes {
    /// `n` stripes, at least one and at most [`STRIPES_MAX`]; each holds up
    /// to `limit` bytes before an append to it waits for the committer.
    pub(crate) fn new(n: usize, limit: usize) -> Self {
        let n = n.clamp(1, STRIPES_MAX);
        Self {
            stripes: (0..n)
                .map(|_| Stripe {
                    buffer: Mutex::new(Buffer::default()),
                    room: Condvar::new(),
                })
                .collect(),
            counters: Counters {
                next: AtomicU64::new(0),
                mask: AtomicU64::new(0),
            },
            limit,
            closing: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            committer: Committer::default(),
            #[cfg(debug_assertions)]
            last_cut: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Debug builds: `cut` holds exactly the units numbered after the last
    /// cut's mark, up to its own.
    #[cfg(debug_assertions)]
    fn check_numbered(&self, cut: &Cut) {
        let last = self.last_cut.swap(cut.upto, Ordering::Relaxed);
        debug_assert_eq!(
            cut.bounds.len() as u64,
            cut.upto - last,
            "a cut to {} after one to {last} must hold every unit numbered between",
            cut.upto
        );
    }

    fn lock(&self, i: usize) -> MutexGuard<'_, Buffer> {
        // Nothing panics while holding it, and the buffer is valid at every
        // step, so a poisoned lock's data is usable.
        self.stripes[i]
            .buffer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Appends one encoded unit, not empty, to this thread's stripe and
    /// returns its number, waking the committer if it sleeps.
    pub(crate) fn append(&self, unit: &[u8]) -> Result<u64, Refused> {
        self.append_waking(stripe_of_thread(self.stripes.len()), unit)
    }

    fn append_waking(&self, i: usize, unit: &[u8]) -> Result<u64, Refused> {
        let (n, asleep) = self.append_to(i, unit)?;
        // After the stripe's lock is released, so the committer does not
        // wake to wait for it. Of the appends that saw `ASLEEP`, the one
        // that clears it unparks.
        if asleep && self.counters.mask.fetch_and(!ASLEEP, Ordering::AcqRel) & ASLEEP != 0 {
            self.committer.unpark();
        }
        Ok(n)
    }

    /// Records the calling thread as the committer, before it first sleeps.
    pub(crate) fn register_committer(&self) {
        self.committer.set(thread::current());
    }

    /// The committer found nothing to do: spins a little, then parks until
    /// an append or [`Stripes::wake`], unless a unit came first. May return
    /// early.
    pub(crate) fn sleep(&self) {
        for round in 0..SPINS {
            for _ in 0..1u32 << round.min(5) {
                std::hint::spin_loop();
            }
            if self.any() {
                return;
            }
        }
        if self
            .counters
            .mask
            .compare_exchange(0, ASLEEP, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            thread::park();
            self.counters.mask.fetch_and(!ASLEEP, Ordering::AcqRel);
        }
    }

    /// Wakes the committer for something besides a unit: a command, or the
    /// close. Its park returns at once if it has not parked yet.
    pub(crate) fn wake(&self) {
        self.counters.mask.fetch_and(!ASLEEP, Ordering::AcqRel);
        self.committer.unpark();
    }

    fn append_to(&self, i: usize, unit: &[u8]) -> Result<(u64, bool), Refused> {
        let mut b = self.lock(i);
        loop {
            if self.failed.load(Ordering::Acquire) {
                return Err(Refused::Failed);
            }
            if self.closing.load(Ordering::Acquire) {
                return Err(Refused::Closing);
            }
            if b.bytes.len() <= self.limit {
                break;
            }
            b.waiting += 1;
            b = self.stripes[i]
                .room
                .wait(b)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            b.waiting -= 1;
        }
        // The bit first, then the number: a cut that reads the counter at or
        // past this number then finds the bit (see the module notes).
        //
        // A number, once taken, is always pushed: no return between the two
        // lines below and the push. A cut's units are then numbered without
        // gaps, from the last cut's mark to its own, and the committer relies
        // on that when a later record fails: the units it synced end at the
        // mark less the rest (`publish_synced`). The cut checks it in debug
        // builds.
        let before = self.counters.mask.fetch_or(1 << i, Ordering::AcqRel);
        let n = self.counters.next.fetch_add(1, Ordering::AcqRel) + 1;
        let start = b.bytes.len();
        b.bytes.extend_from_slice(unit);
        b.units.push((start, n));
        Ok((n, before & ASLEEP != 0))
    }

    /// The last number handed out, read with a read-modify-write so that it
    /// is at least the number of every append that returned before.
    pub(crate) fn last(&self) -> u64 {
        self.counters.next.fetch_add(0, Ordering::AcqRel)
    }

    /// Whether a stripe may hold units not yet cut.
    pub(crate) fn any(&self) -> bool {
        self.counters.mask.load(Ordering::Acquire) & !ASLEEP != 0
    }

    /// Takes every unit numbered up to the counter as read now, in number
    /// order, into `cut`.
    pub(crate) fn cut(&self, cut: &mut Cut) {
        cut.bytes.clear();
        cut.bounds.clear();
        // The counter, then the mask (see the module notes).
        let upto = self.counters.next.load(Ordering::Acquire);
        // `ASLEEP` is clear here: only the committer sets it, and clears it
        // before it cuts.
        let mask = self.counters.mask.swap(0, Ordering::AcqRel) & !ASLEEP;
        cut.upto = upto;
        if mask == 0 {
            #[cfg(debug_assertions)]
            self.check_numbered(cut);
            return;
        }
        if mask.is_power_of_two() && self.cut_whole(mask.trailing_zeros() as usize, cut) {
            #[cfg(debug_assertions)]
            self.check_numbered(cut);
            return;
        }
        let mut left = 0u64;
        for i in 0..self.stripes.len() {
            if mask & (1 << i) == 0 {
                continue;
            }
            let mut fresh = cut.spare.pop().unwrap_or_default();
            let waiting = {
                let mut b = self.lock(i);
                // Units numbered past `upto` stay; they are at the end, as
                // numbers are taken in order under this lock.
                let keep = b.units.partition_point(|&(_, n)| n <= upto);
                if keep < b.units.len() {
                    let from = b.units[keep].0;
                    fresh.bytes.extend_from_slice(&b.bytes[from..]);
                    fresh
                        .units
                        .extend(b.units[keep..].iter().map(|&(s, n)| (s - from, n)));
                    b.bytes.truncate(from);
                    b.units.truncate(keep);
                    left |= 1 << i;
                }
                fresh.waiting = b.waiting;
                std::mem::swap(&mut *b, &mut fresh);
                b.waiting
            };
            if waiting > 0 {
                self.stripes[i].room.notify_all();
            }
            cut.taken.push((i, fresh, 0));
        }
        if left != 0 {
            self.counters.mask.fetch_or(left, Ordering::AcqRel);
        }
        merge(cut);
        #[cfg(debug_assertions)]
        self.check_numbered(cut);
    }

    /// The cut when one stripe holds units and every one of them is numbered
    /// up to `cut.upto`: its bytes become the cut's by a swap, as one
    /// emitter alone needs nothing merged. Returns false, having changed
    /// nothing, when the stripe also holds later units.
    fn cut_whole(&self, i: usize, cut: &mut Cut) -> bool {
        let mut b = self.lock(i);
        if b.units.last().is_some_and(|&(_, n)| n > cut.upto) {
            return false;
        }
        std::mem::swap(&mut b.bytes, &mut cut.bytes);
        cut.bounds.extend(b.units.iter().map(|&(start, _)| start));
        b.units.clear();
        let waiting = b.waiting > 0;
        drop(b);
        if waiting {
            self.stripes[i].room.notify_all();
        }
        true
    }

    /// The ledger is closing: refuses appends from now on. Taken under every
    /// stripe's lock, so an append that got in is in a later cut.
    pub(crate) fn close(&self) {
        let guards: Vec<_> = (0..self.stripes.len()).map(|i| self.lock(i)).collect();
        self.closing.store(true, Ordering::Release);
        drop(guards);
        self.wake_all();
    }

    /// Whether the ledger failed: one atomic read, no lock.
    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// The ledger failed: refuses appends from now on.
    pub(crate) fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.wake_all();
    }

    /// Wakes appenders waiting for room, to see a flag.
    fn wake_all(&self) {
        for s in self.stripes.iter() {
            // Under the stripe's lock, so a waiter between its check and its
            // wait is not missed.
            let _held = s
                .buffer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            s.room.notify_all();
        }
    }
}

/// Merges the taken stripes' units into `cut`, in number order, and keeps
/// their buffers for the next cut.
fn merge(cut: &mut Cut) {
    let Cut {
        bytes,
        bounds,
        taken,
        spare,
        ..
    } = cut;
    if let [(_, b, _)] = taken.as_mut_slice() {
        // One stripe: its units are already in number order, so its buffer
        // becomes the cut's, with no copy.
        std::mem::swap(bytes, &mut b.bytes);
        bounds.extend(b.units.iter().map(|&(start, _)| start));
    } else {
        loop {
            // The stripe whose next unit has the lowest number. Few stripes are
            // taken in one cut, so a scan beats a heap.
            let mut best: Option<(usize, u64)> = None;
            for (k, (_, b, at)) in taken.iter().enumerate() {
                if let Some(&(_, n)) = b.units.get(*at)
                    && best.is_none_or(|(_, m)| n < m)
                {
                    best = Some((k, n));
                }
            }
            let Some((k, _)) = best else { break };
            let (_, b, at) = &mut taken[k];
            let start = b.units[*at].0;
            let end = b.units.get(*at + 1).map_or(b.bytes.len(), |&(s, _)| s);
            bounds.push(bytes.len());
            bytes.extend_from_slice(&b.bytes[start..end]);
            *at += 1;
        }
    }
    for (_, mut b, _) in taken.drain(..) {
        b.bytes.clear();
        b.units.clear();
        b.waiting = 0;
        spare.push(b);
    }
}

#[cfg(test)]
impl Stripes {
    /// The stripe a test appends to, chosen.
    pub(crate) fn append_at(&self, i: usize, unit: &[u8]) -> Result<u64, Refused> {
        self.append_waking(i, unit)
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.

    use loom::{sync::Arc, thread};

    use super::*;

    /// Every cut, as (numbers in it, its mark).
    fn numbers(cut: &Cut) -> Vec<u8> {
        cut.bounds.iter().map(|&b| cut.bytes[b]).collect()
    }

    #[test]
    fn test_loom_stripes_a_cut_holds_every_unit_up_to_its_mark_in_order() {
        // Two appenders on two stripes, a cut at any point: what the cut
        // holds is exactly the units numbered up to its mark, in number
        // order, and the rest come in the next cut.
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1 << 20));
            let (a, b) = (Arc::clone(&s), Arc::clone(&s));
            // Each unit is one byte: the stripe that sent it.
            let first = thread::spawn(move || a.append_at(0, &[0]).unwrap());
            let second = thread::spawn(move || b.append_at(1, &[1]).unwrap());
            let mut cut = Cut::default();
            s.cut(&mut cut);
            let early = numbers(&cut);
            let early_mark = cut.upto;
            let n0 = first.join().unwrap();
            let n1 = second.join().unwrap();
            let mut seen = early.clone();
            s.cut(&mut cut);
            seen.extend(numbers(&cut));
            assert_eq!(cut.upto, 2);
            // Each unit once, and in number order.
            let mut by_number = [(n0, 0u8), (n1, 1u8)];
            by_number.sort();
            assert_eq!(seen, [by_number[0].1, by_number[1].1]);
            // The first cut's units are exactly those numbered up to its mark.
            let expected: Vec<u8> = by_number
                .iter()
                .filter(|(n, _)| *n <= early_mark)
                .map(|&(_, u)| u)
                .collect();
            assert_eq!(early, expected);
            assert!(!s.any());
        });
    }

    #[test]
    fn test_loom_stripes_an_append_after_another_returned_comes_after_it() {
        // The second appender starts only after the first returned, on
        // another stripe: whatever the cuts, it comes second.
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1 << 20));
            let s2 = Arc::clone(&s);
            let appender = thread::spawn(move || {
                s2.append_at(0, &[0]).unwrap();
                s2.append_at(1, &[1]).unwrap();
            });
            let mut cut = Cut::default();
            let mut seen = Vec::new();
            s.cut(&mut cut);
            seen.extend(numbers(&cut));
            appender.join().unwrap();
            s.cut(&mut cut);
            seen.extend(numbers(&cut));
            assert_eq!(seen, [0, 1]);
        });
    }

    #[test]
    fn test_loom_stripes_a_committer_going_to_sleep_never_misses_an_append() {
        // The committer looks, finds nothing and parks, in any order with
        // two appends on two stripes: it always wakes and finds both.
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1 << 20));
            let (a, b) = (Arc::clone(&s), Arc::clone(&s));
            s.register_committer();
            let first = thread::spawn(move || a.append_at(0, &[0]).unwrap());
            let second = thread::spawn(move || b.append_at(1, &[1]).unwrap());
            let mut cut = Cut::default();
            let mut got = 0;
            while got < 2 {
                if !s.any() {
                    s.sleep();
                    continue;
                }
                s.cut(&mut cut);
                got += cut.bounds.len();
            }
            first.join().unwrap();
            second.join().unwrap();
        });
    }

    #[test]
    fn test_loom_stripes_a_wake_reaches_a_committer_about_to_sleep() {
        // A command's wake, in any order with the committer's look and park:
        // the committer returns.
        loom::model(|| {
            let s = Arc::new(Stripes::new(1, 1 << 20));
            let flag = Arc::new(AtomicBool::new(false));
            s.register_committer();
            let (s2, f2) = (Arc::clone(&s), Arc::clone(&flag));
            let waker = thread::spawn(move || {
                f2.store(true, Ordering::Release);
                s2.wake();
            });
            while !flag.load(Ordering::Acquire) {
                s.sleep();
            }
            waker.join().unwrap();
        });
    }

    #[test]
    fn test_loom_stripes_an_append_after_close_is_refused_or_cut() {
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1 << 20));
            let s2 = Arc::clone(&s);
            let appender = thread::spawn(move || s2.append_at(1, &[1]));
            s.close();
            let mut cut = Cut::default();
            s.cut(&mut cut);
            match appender.join().unwrap() {
                Ok(_) => assert_eq!(numbers(&cut), [1]),
                Err(e) => {
                    assert_eq!(e, Refused::Closing);
                    assert!(cut.bounds.is_empty());
                }
            }
        });
    }

    #[test]
    fn test_loom_stripes_a_cut_of_several_stripes_frees_a_thread_waiting_for_room() {
        // Stripe 0 is past its limit, so an append to it waits for room.
        // Stripe 1 holds a unit too, so the cut takes both (not the one
        // stripe swap): it must hand the waiter's count to the stripe's new
        // buffer and signal it, or the appender waits for good.
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1));
            s.append_at(0, &[0, 0]).unwrap();
            s.append_at(1, &[1]).unwrap();
            let s2 = Arc::clone(&s);
            let appender = thread::spawn(move || s2.append_at(0, &[2]).unwrap());
            let mut cut = Cut::default();
            s.cut(&mut cut);
            let mut seen = numbers(&cut);
            let n = appender.join().unwrap();
            assert_eq!(n, 3);
            s.cut(&mut cut);
            seen.extend(numbers(&cut));
            assert_eq!(seen, [0, 1, 2]);
            assert!(!s.any());
        });
    }

    #[test]
    fn test_loom_stripes_a_failure_frees_a_thread_waiting_for_room() {
        // Nothing cuts: only the failure can release the appender, which is
        // then refused.
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1));
            s.append_at(0, &[0, 0]).unwrap();
            s.append_at(1, &[1]).unwrap();
            let s2 = Arc::clone(&s);
            let appender = thread::spawn(move || s2.append_at(0, &[2]));
            s.fail();
            assert_eq!(appender.join().unwrap(), Err(Refused::Failed));
        });
    }

    #[test]
    fn test_loom_stripes_a_close_frees_a_thread_waiting_for_room() {
        loom::model(|| {
            let s = Arc::new(Stripes::new(2, 1));
            s.append_at(0, &[0, 0]).unwrap();
            s.append_at(1, &[1]).unwrap();
            let s2 = Arc::clone(&s);
            let appender = thread::spawn(move || s2.append_at(0, &[2]));
            s.close();
            assert_eq!(appender.join().unwrap(), Err(Refused::Closing));
        });
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::{sync::Arc, thread};

    use super::*;

    fn numbers(cut: &Cut) -> Vec<u8> {
        cut.bounds.iter().map(|&b| cut.bytes[b]).collect()
    }

    #[test]
    fn test_stripes_a_cut_merges_stripes_in_number_order() {
        let s = Stripes::new(4, 1 << 20);
        // Numbers 1..=6 across stripes 2, 0, 3, 0, 1, 2.
        for (byte, stripe) in [(1u8, 2), (2, 0), (3, 3), (4, 0), (5, 1), (6, 2)] {
            s.append_at(stripe, &[byte, byte]).unwrap();
        }
        let mut cut = Cut::default();
        s.cut(&mut cut);
        assert_eq!(numbers(&cut), [1, 2, 3, 4, 5, 6]);
        assert_eq!(cut.bytes, [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6]);
        assert_eq!(cut.upto, 6);
        assert!(!s.any());
        s.cut(&mut cut);
        assert!(cut.bounds.is_empty());
        assert_eq!(cut.upto, 6);
    }

    #[test]
    fn test_stripes_an_append_wakes_a_sleeping_committer() {
        let s = Arc::new(Stripes::new(2, 1 << 20));
        let committer = {
            let s = Arc::clone(&s);
            thread::spawn(move || {
                s.register_committer();
                while !s.any() {
                    s.sleep();
                }
            })
        };
        thread::sleep(std::time::Duration::from_millis(20));
        s.append_at(1, &[1]).unwrap();
        committer.join().unwrap();
        // A sleep with a unit waiting returns at once.
        s.sleep();
        assert!(s.any());
    }

    #[test]
    fn test_stripes_a_full_stripe_waits_for_a_cut() {
        let s = Arc::new(Stripes::new(1, 4));
        s.append_at(0, &[0; 8]).unwrap();
        let s2 = Arc::clone(&s);
        let waiter = thread::spawn(move || s2.append_at(0, &[1]).unwrap());
        thread::sleep(std::time::Duration::from_millis(20));
        assert!(!waiter.is_finished());
        let mut cut = Cut::default();
        s.cut(&mut cut);
        assert_eq!(waiter.join().unwrap(), 2);
    }

    #[test]
    fn test_stripes_close_and_fail_refuse_appends_and_free_waiters() {
        let s = Arc::new(Stripes::new(1, 4));
        s.append_at(0, &[0; 8]).unwrap();
        let s2 = Arc::clone(&s);
        let waiter = thread::spawn(move || s2.append_at(0, &[1]));
        thread::sleep(std::time::Duration::from_millis(20));
        s.close();
        assert_eq!(waiter.join().unwrap(), Err(Refused::Closing));
        let f = Stripes::new(1, 1 << 20);
        f.fail();
        assert_eq!(f.append_at(0, &[1]), Err(Refused::Failed));
    }

    #[test]
    fn test_stripes_many_threads_each_unit_cut_once_in_number_order() {
        let s = Arc::new(Stripes::new(8, 1 << 16));
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let threads: Vec<_> = (0..16u32)
            .map(|t| {
                let s = Arc::clone(&s);
                thread::spawn(move || {
                    let mut mine = Vec::new();
                    for i in 0..2_000u32 {
                        let unit = [t.to_le_bytes(), i.to_le_bytes()].concat();
                        mine.push(s.append(&unit).unwrap());
                    }
                    mine
                })
            })
            .collect();
        let cutter = {
            let (s, done) = (Arc::clone(&s), Arc::clone(&done));
            thread::spawn(move || {
                let mut cut = Cut::default();
                let mut out: Vec<(u32, u32)> = Vec::new();
                let mut last_mark = 0;
                loop {
                    let finished = done.load(std::sync::atomic::Ordering::Acquire);
                    s.cut(&mut cut);
                    assert!(cut.upto >= last_mark);
                    last_mark = cut.upto;
                    for (k, &b) in cut.bounds.iter().enumerate() {
                        let end = cut.bounds.get(k + 1).copied().unwrap_or(cut.bytes.len());
                        let u = &cut.bytes[b..end];
                        let t = u32::from_le_bytes(u[..4].try_into().unwrap());
                        let i = u32::from_le_bytes(u[4..].try_into().unwrap());
                        out.push((t, i));
                    }
                    if finished && !s.any() {
                        return out;
                    }
                }
            })
        };
        let numbers: Vec<Vec<u64>> = threads.into_iter().map(|h| h.join().unwrap()).collect();
        done.store(true, std::sync::atomic::Ordering::Release);
        let out = cutter.join().unwrap();
        assert_eq!(out.len(), 16 * 2_000);
        // Each thread's units come in its own order, and the numbers handed
        // out are 1..=32,000 once each.
        let mut next = [0u32; 16];
        for (t, i) in &out {
            assert_eq!(*i, next[*t as usize]);
            next[*t as usize] += 1;
        }
        let mut all: Vec<u64> = numbers.into_iter().flatten().collect();
        all.sort_unstable();
        assert_eq!(all, (1..=32_000).collect::<Vec<u64>>());
    }
}
