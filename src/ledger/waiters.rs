//! Who waits for durability, and waking only the ones whose ticket is
//! durable.
//!
//! Every emit waits for its ticket. With one condition variable for all of
//! them, each record the committer wrote woke every waiter, and each took
//! the ledger's lock again only to find, most of the time, that its own
//! ticket was not durable yet: with 64 emitters, about 64 lock acquisitions
//! per record, while the committer fought the same lock and wrote records of
//! three or four entries.
//!
//! Here a waiter first spins, then yields, reading the durable mark without
//! a lock: a memory engine's record is written in about a microsecond, so
//! most waits end there and nobody has to wake them. A waiter still not
//! durable parks with its ticket. The committer moves the ones a record
//! made durable to a hand-off list and unparks two; each woken waiter
//! unparks two more, so 64 parked waiters are woken in six rounds rather
//! than by 64 calls on the committer's thread, which would hold up the next
//! record.
//!
//! Under `--cfg events_io_loom` it runs on loom's primitives, for the models
//! at the end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::{
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, Thread},
};
#[cfg(not(all(test, events_io_loom)))]
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, Thread},
};

/// Rounds of spinning before a waiter yields; round `i` spins `2^min(i, 5)`
/// times, a few microseconds in all. Under loom, one: another look at the
/// same mark changes nothing the models check, and each is a step they
/// would have to explore.
#[cfg(not(all(test, events_io_loom)))]
const SPINS: u32 = 10;
#[cfg(all(test, events_io_loom))]
const SPINS: u32 = 1;

/// Then rounds of yielding, which hand the processor to the committer when
/// there are more threads than processors. Fewer let that case fall back to
/// parking on every wait (B-3 on one core, 8 emitters: 342,000 events/s
/// with none, 1.3 million with eight); more only spend processor time.
/// Under loom, one, as for `SPINS`.
#[cfg(not(all(test, events_io_loom)))]
const YIELDS: u32 = 8;
#[cfg(all(test, events_io_loom))]
const YIELDS: u32 = 1;

/// How many threads each woken waiter unparks, and the fewest a publish
/// unparks. Under loom, one, so that two waiters already make a chain.
#[cfg(not(all(test, events_io_loom)))]
const WAKE_FAN: usize = 2;
#[cfg(all(test, events_io_loom))]
const WAKE_FAN: usize = 1;

/// A publish unparks one thread itself for each `WAKE_COST` the record's
/// write took, and leaves the rest to the chain.
///
/// Unparking a thread costs the committer a few microseconds, and while it
/// unparks it is not cutting the next record. After a memory write of about
/// a microsecond, unparking all 64 waiters itself cut B-3 at 64 emitters
/// from 1.2 million events/s to 530,000. But each step of the chain waits
/// for a thread to wake, and after a 350 us device flush every waiter is
/// parked: leaving all but two to the chain cut B-2 by a quarter, as the
/// next record was cut before most of them had submitted again. Tying the
/// count to the write's time keeps the unparking a small share of each
/// record either way.
const WAKE_COST: std::time::Duration = std::time::Duration::from_micros(8);

/// How a wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Woke {
    /// The ticket is durable.
    Durable,
    /// The ledger failed or closed before it was.
    Ended,
}

/// One parked thread.
struct Slot {
    thread: Thread,
    /// Whether the slot is on `parked` or `handoff`. Read and written only
    /// under the lock.
    listed: AtomicBool,
    /// Whether the committer's wait after a record counts this thread among
    /// those a record released (D-082). The engine's acknowledger is not
    /// counted: it waits on every run's step, so with it counted one
    /// emitter was two threads, and the committer waited after its records
    /// for nobody.
    counted: bool,
}

/// The lists, under one lock.
#[derive(Default)]
struct Lists {
    /// Threads waiting for a ticket not yet durable.
    parked: Vec<(u64, Arc<Slot>)>,
    /// Threads whose ticket is durable, not yet unparked.
    handoff: Vec<Arc<Slot>>,
}

impl Lists {
    /// Takes up to `WAKE_FAN` threads off the hand-off list, to be unparked
    /// once the lock is let go.
    fn take_fan(&mut self) -> [Option<Thread>; WAKE_FAN] {
        std::array::from_fn(|_| {
            self.handoff.pop().map(|s| {
                s.listed.store(false, Ordering::Relaxed);
                s.thread.clone()
            })
        })
    }
}

fn unpark(fan: [Option<Thread>; WAKE_FAN]) {
    for t in fan.into_iter().flatten() {
        t.unpark();
    }
}

/// While the committer waits after a record for the threads it released
/// (D-082), the waits that begin. On a cache line of its own, apart from
/// the durable mark and the lists, so a count written by one die never
/// takes the line every wait reads from the others. Boxed, so its alignment
/// leaves the layout of `Waiters`, and of the ledger state around it, as it
/// was before the count existed.
#[repr(align(128))]
struct Back {
    /// Set while the committer waits, and cleared when it cuts.
    lingering: AtomicBool,
    /// While `lingering`, how many waits began for a ticket not yet
    /// durable: each is a thread that submitted and now needs the next
    /// record. Units alone cannot say this, as a worker's completion is a
    /// unit nobody waits on.
    returned: AtomicU64,
}

/// The durable mark and the threads parked until it passes their ticket.
pub(crate) struct Waiters {
    /// The highest ticket on stable storage. Only grows.
    durable: AtomicU64,
    /// The ledger failed or closed: nothing more becomes durable.
    ended: AtomicBool,
    /// Set once, by the first write long enough for the committer to wait
    /// after it. Until then no wait looks at `back`: a memory ledger never
    /// sets it, and its waits run as they did before the count existed.
    counts: AtomicBool,
    /// The count of threads coming back while the committer waits.
    back: Box<Back>,
    /// Taken by `publish` and `end` after they move the marks, and by a
    /// waiter to check the marks before it parks, so a mark moved after
    /// that check finds the waiter listed.
    lists: Mutex<Lists>,
    /// Models only: the first this many parks of a wait return at once, as
    /// `park` may without an unpark. (loom's `unpark` cannot stand in: sent
    /// to a thread blocked on a mutex, it breaks the model.)
    #[cfg(all(test, events_io_loom))]
    stray_wakes: u32,
}

impl Waiters {
    pub(crate) fn new() -> Self {
        Self {
            durable: AtomicU64::new(0),
            ended: AtomicBool::new(false),
            counts: AtomicBool::new(false),
            back: Box::new(Back {
                lingering: AtomicBool::new(false),
                returned: AtomicU64::new(0),
            }),
            lists: Mutex::new(Lists::default()),
            #[cfg(all(test, events_io_loom))]
            stray_wakes: 0,
        }
    }

    /// Parks; `parks` is how many times this wait parked before.
    #[cfg(not(all(test, events_io_loom)))]
    fn park(&self, _parks: u32) {
        thread::park();
    }

    /// A park that returns at once, as a left-over unpark or an executor's
    /// waker makes a real one do, for the first `stray_wakes` parks. It
    /// returns without yielding: a yield would let loom run the other
    /// threads first and so hide what this thread does between two reads.
    #[cfg(all(test, events_io_loom))]
    fn park(&self, parks: u32) {
        if parks >= self.stray_wakes {
            thread::park();
        }
    }

    fn lock(&self) -> MutexGuard<'_, Lists> {
        // Nothing panics while holding it, and the lists are valid at every
        // step, so a poisoned lock's data is usable.
        self.lists
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether `ticket` is durable.
    pub(crate) fn is_durable(&self, ticket: u64) -> bool {
        self.durable.load(Ordering::Acquire) >= ticket
    }

    /// How a wait that found `ticket` not yet durable ends, if the ledger
    /// ended: the mark is read again after the end. The committer publishes
    /// and then ends, and the end's Release pairs with this Acquire, so a
    /// ticket published before the end is seen durable here even when the
    /// first read missed it.
    fn after_end(&self, ticket: u64) -> Option<Woke> {
        if !self.ended.load(Ordering::Acquire) {
            return None;
        }
        Some(if self.is_durable(ticket) {
            Woke::Durable
        } else {
            Woke::Ended
        })
    }

    /// Blocks until `ticket` is durable or the ledger ended. A ticket that
    /// became durable before the ledger ended is reported durable.
    pub(crate) fn wait(&self, ticket: u64) -> Woke {
        self.wait_as::<true>(ticket)
    }

    /// As [`Waiters::wait`], for a thread the committer does not wait for
    /// after a record: its waits are not counted back, and a publish that
    /// releases it does not count it.
    pub(crate) fn wait_uncounted(&self, ticket: u64) -> Woke {
        self.wait_as::<false>(ticket)
    }

    fn wait_as<const COUNTED: bool>(&self, ticket: u64) -> Woke {
        #[cfg(all(test, events_io_lock_order))]
        crate::locks::waits("the ledger");
        if COUNTED && self.counts.load(Ordering::Relaxed) {
            self.count_back(ticket);
        }
        for round in 0..SPINS {
            if self.is_durable(ticket) {
                return Woke::Durable;
            }
            for _ in 0..1u32 << round.min(5) {
                std::hint::spin_loop();
            }
        }
        for _ in 0..YIELDS {
            if self.is_durable(ticket) {
                return Woke::Durable;
            }
            thread::yield_now();
        }
        let slot = Arc::new(Slot {
            thread: thread::current(),
            listed: AtomicBool::new(true),
            counted: COUNTED,
        });
        {
            let mut lists = self.lock();
            if self.is_durable(ticket) {
                return Woke::Durable;
            }
            if let Some(woke) = self.after_end(ticket) {
                return woke;
            }
            lists.parked.push((ticket, Arc::clone(&slot)));
        }
        let mut parks = 0;
        let woke = loop {
            // `park` may return without an `unpark`; the marks decide.
            self.park(parks);
            parks += 1;
            if self.is_durable(ticket) {
                break Woke::Durable;
            }
            if let Some(woke) = self.after_end(ticket) {
                break woke;
            }
        };
        // Then wake the next ones. Every thread moved to the hand-off list
        // reaches this point after the move and takes `WAKE_FAN` more off
        // it, so the list empties. A thread that woke without an unpark
        // may get here still on a list. Still parked: it must come off, or
        // `publish` would move it after its turn here and the pop it is
        // owed would be lost. On the hand-off list: it comes off so that
        // nobody spends an unpark on it.
        let fan = {
            let mut lists = self.lock();
            if slot.listed.load(Ordering::Relaxed) {
                slot.listed.store(false, Ordering::Relaxed);
                if let Some(i) = lists.handoff.iter().position(|s| Arc::ptr_eq(s, &slot)) {
                    lists.handoff.swap_remove(i);
                } else if let Some(i) = lists.parked.iter().position(|(_, s)| Arc::ptr_eq(s, &slot))
                {
                    lists.parked.swap_remove(i);
                }
            }
            lists.take_fan()
        };
        unpark(fan);
        woke
    }

    /// Counts a wait for a ticket not yet durable while the committer
    /// lingers, so no wait writes `back` otherwise. Acquire pairs with
    /// `linger_begin`: a wait that sees the flag counts after its reset.
    /// Out of line: a memory ledger's waits never reach it.
    #[cold]
    #[inline(never)]
    fn count_back(&self, ticket: u64) {
        if !self.is_durable(ticket) && self.back.lingering.load(Ordering::Acquire) {
            self.back.returned.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Starts counting the waits that begin from now: called before the
    /// `publish` whose released threads the committer may wait for.
    pub(crate) fn linger_begin(&self) {
        if !self.counts.load(Ordering::Relaxed) {
            self.counts.store(true, Ordering::Relaxed);
        }
        self.back.returned.store(0, Ordering::Relaxed);
        self.back.lingering.store(true, Ordering::Release);
    }

    /// How many waits for a ticket not yet durable began since
    /// `linger_begin`.
    pub(crate) fn returned(&self) -> u64 {
        self.back.returned.load(Ordering::Relaxed)
    }

    /// Stops counting.
    pub(crate) fn linger_end(&self) {
        self.back.lingering.store(false, Ordering::Relaxed);
    }

    /// Everything up to `upto` is durable: moves the threads that waited for
    /// it to the hand-off list and unparks some of them, who unpark the
    /// rest. `took` is how long the record's write took (see
    /// [`WAKE_COST`]). Returns how many counted parked threads it released.
    pub(crate) fn publish(&self, upto: u64, took: std::time::Duration) -> usize {
        self.durable.store(upto, Ordering::Release);
        let direct = usize::try_from(took.as_nanos() / WAKE_COST.as_nanos()).unwrap_or(usize::MAX);
        // More than the fan only after a long write, where this allocation
        // is a small share of it.
        let mut more = Vec::new();
        let mut released = 0;
        let fan = {
            let mut lists = self.lock();
            let Lists { parked, handoff } = &mut *lists;
            parked.retain(|(ticket, s)| {
                if *ticket <= upto {
                    released += usize::from(s.counted);
                    handoff.push(Arc::clone(s));
                    false
                } else {
                    true
                }
            });
            if direct > WAKE_FAN {
                let from = lists.handoff.len().saturating_sub(direct);
                more.extend(lists.handoff.drain(from..).map(|s| {
                    s.listed.store(false, Ordering::Relaxed);
                    s.thread.clone()
                }));
            }
            lists.take_fan()
        };
        unpark(fan);
        for t in more {
            t.unpark();
        }
        released
    }

    /// The ledger failed or closed: wakes every waiter.
    pub(crate) fn end(&self) {
        self.ended.store(true, Ordering::Release);
        let all: Vec<Arc<Slot>> = {
            let mut lists = self.lock();
            let Lists { parked, handoff } = &mut *lists;
            let all: Vec<Arc<Slot>> = parked
                .drain(..)
                .map(|(_, s)| s)
                .chain(handoff.drain(..))
                .collect();
            for s in &all {
                s.listed.store(false, Ordering::Relaxed);
            }
            all
        };
        for s in all {
            s.thread.unpark();
        }
    }

    /// How many threads are parked or waiting to be unparked.
    #[cfg(test)]
    fn listed(&self) -> usize {
        let lists = self.lock();
        lists.parked.len() + lists.handoff.len()
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.
    //! A wake-up the code forgets to send shows as a deadlock in the model.

    use std::time::Duration;

    use loom::{sync::Arc, thread};

    use super::*;

    #[test]
    fn test_loom_waiters_a_waiter_wakes_once_its_ticket_is_published() {
        loom::model(|| {
            let w = Arc::new(Waiters::new());
            let w2 = Arc::clone(&w);
            let waiter = thread::spawn(move || w2.wait(1));
            w.publish(1, Duration::ZERO);
            assert_eq!(waiter.join().unwrap(), Woke::Durable);
            assert_eq!(w.listed(), 0);
        });
    }

    #[test]
    fn test_loom_waiters_one_publish_wakes_a_chain_of_two() {
        // With a fan of one, the committer unparks one waiter and that
        // waiter unparks the other.
        loom::model(|| {
            let w = Arc::new(Waiters::new());
            let (a, b) = (Arc::clone(&w), Arc::clone(&w));
            let first = thread::spawn(move || a.wait(1));
            let second = thread::spawn(move || b.wait(2));
            w.publish(2, Duration::ZERO);
            assert_eq!(first.join().unwrap(), Woke::Durable);
            assert_eq!(second.join().unwrap(), Woke::Durable);
            assert_eq!(w.listed(), 0);
        });
    }

    #[test]
    fn test_loom_waiters_wakes_without_an_unpark_leave_nobody_parked() {
        // The first parks return at once, so a waiter can see its ticket
        // durable while still on the parked list (before the publish takes
        // the lock) or on the hand-off list (after it, the fan being one):
        // it takes itself off and wakes the next.
        loom::model(|| {
            let mut waiters = Waiters::new();
            waiters.stray_wakes = 2;
            let w = Arc::new(waiters);
            let (a, b) = (Arc::clone(&w), Arc::clone(&w));
            let first = thread::spawn(move || a.wait(1));
            let second = thread::spawn(move || b.wait(1));
            w.publish(1, Duration::ZERO);
            assert_eq!(first.join().unwrap(), Woke::Durable);
            assert_eq!(second.join().unwrap(), Woke::Durable);
            assert_eq!(w.listed(), 0);
        });
    }

    #[test]
    fn test_loom_waiters_a_waiter_back_before_the_publish_costs_nobody_a_wake() {
        // Three waiters, a fan of one: one may see the mark before the
        // publish takes the lock and return while still parked. Left there,
        // it would be moved to the hand-off list after its turn and a pop
        // would go to it, so the last waiter would never be unparked.
        let mut model = loom::model::Builder::new();
        model.preemption_bound = Some(2);
        model.check(|| {
            let mut waiters = Waiters::new();
            waiters.stray_wakes = 1;
            let w = Arc::new(waiters);
            let threads: Vec<_> = (0..3)
                .map(|_| {
                    let w = Arc::clone(&w);
                    thread::spawn(move || w.wait(1))
                })
                .collect();
            w.publish(1, Duration::ZERO);
            for t in threads {
                assert_eq!(t.join().unwrap(), Woke::Durable);
            }
            assert_eq!(w.listed(), 0);
        });
    }

    #[test]
    fn test_loom_waiters_an_end_wakes_a_waiter_whose_ticket_never_came() {
        loom::model(|| {
            let w = Arc::new(Waiters::new());
            let w2 = Arc::clone(&w);
            let waiter = thread::spawn(move || w2.wait(2));
            w.publish(1, Duration::ZERO);
            w.end();
            assert_eq!(waiter.join().unwrap(), Woke::Ended);
        });
    }

    #[test]
    fn test_loom_waiters_a_ticket_durable_before_the_end_stays_durable() {
        loom::model(|| {
            let w = Arc::new(Waiters::new());
            let w2 = Arc::clone(&w);
            let publisher = thread::spawn(move || {
                w2.publish(1, Duration::ZERO);
                w2.end();
            });
            let woke = w.wait(1);
            publisher.join().unwrap();
            assert_eq!(woke, Woke::Durable);
        });
    }

    #[test]
    fn test_loom_waiters_a_ticket_published_then_ended_after_a_stray_wake_is_durable() {
        // The park returns early, then the committer publishes the ticket and
        // ends the ledger between the waiter's read of the mark and its read
        // of the end. The ticket is durable and must be reported so.
        loom::model(|| {
            let mut waiters = Waiters::new();
            waiters.stray_wakes = 1;
            let w = Arc::new(waiters);
            let w2 = Arc::clone(&w);
            let publisher = thread::spawn(move || {
                w2.publish(1, Duration::ZERO);
                w2.end();
            });
            let woke = w.wait(1);
            publisher.join().unwrap();
            assert_eq!(woke, Woke::Durable);
        });
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::Duration,
    };

    use super::*;

    /// Waits until `n` threads are listed.
    fn until_listed(w: &Waiters, n: usize) {
        while w.listed() < n {
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn test_waiters_a_ticket_published_then_ended_is_durable_under_stray_unparks() {
        // Real threads: one sends stray unparks to the waiter all along (as a
        // late unpark from an earlier wait, or an executor's waker, would),
        // so its parks return early, while the committer publishes its
        // ticket and ends the ledger. Before the mark was read again after
        // the end, about one round in 40,000 reported a durable ticket ended.
        let rounds = 40_000u32;
        let ws: Vec<Arc<Waiters>> = (0..rounds).map(|_| Arc::new(Waiters::new())).collect();
        let round = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let stray = {
            let (me, stop) = (thread::current(), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    me.unpark();
                }
            })
        };
        let publisher = {
            let (ws, round) = (ws.clone(), Arc::clone(&round));
            thread::spawn(move || {
                for (i, w) in (1..).zip(&ws) {
                    while round.load(Ordering::Acquire) != i {
                        std::hint::spin_loop();
                    }
                    while w.listed() == 0 {
                        std::hint::spin_loop();
                    }
                    w.publish(1, Duration::ZERO);
                    w.end();
                }
            })
        };
        let mut ended = 0u32;
        for (i, w) in (1..).zip(&ws) {
            round.store(i, Ordering::Release);
            if w.wait(1) == Woke::Ended {
                ended += 1;
            }
        }
        publisher.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        stray.join().unwrap();
        assert_eq!(
            ended, 0,
            "of {rounds} durable tickets, {ended} reported ended"
        );
    }

    #[test]
    fn test_waiters_a_published_ticket_returns_at_once() {
        let w = Waiters::new();
        w.publish(3, Duration::ZERO);
        assert_eq!(w.wait(2), Woke::Durable);
        assert_eq!(w.wait(3), Woke::Durable);
        assert!(!w.is_durable(4));
    }

    #[test]
    fn test_waiters_count_only_waits_for_a_ticket_not_durable_while_lingering() {
        let w = Arc::new(Waiters::new());
        w.publish(2, Duration::ZERO);
        // Not lingering: a wait that has to wait is not counted.
        let before = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.wait(3))
        };
        until_listed(&w, 1);
        assert_eq!(w.returned(), 0);
        w.linger_begin();
        // A durable ticket returns at once and is not a thread coming back.
        assert_eq!(w.wait(2), Woke::Durable);
        assert_eq!(w.returned(), 0);
        let back = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.wait(4))
        };
        until_listed(&w, 2);
        assert_eq!(w.returned(), 1);
        w.linger_end();
        let after = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.wait(5))
        };
        until_listed(&w, 3);
        assert_eq!(w.returned(), 1);
        // The next linger counts from nothing.
        w.linger_begin();
        assert_eq!(w.returned(), 0);
        w.linger_end();
        w.publish(5, Duration::ZERO);
        for t in [before, back, after] {
            assert_eq!(t.join().unwrap(), Woke::Durable);
        }
    }

    #[test]
    fn test_waiters_publish_wakes_only_the_tickets_it_covers() {
        let w = Arc::new(Waiters::new());
        let low = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.wait(1))
        };
        let high = {
            let w = Arc::clone(&w);
            thread::spawn(move || w.wait(5))
        };
        until_listed(&w, 2);
        w.publish(1, Duration::ZERO);
        assert_eq!(low.join().unwrap(), Woke::Durable);
        // The higher ticket is still parked, and only it.
        let parked: Vec<u64> = w.lock().parked.iter().map(|(t, _)| *t).collect();
        assert_eq!(parked, [5]);
        w.publish(5, Duration::ZERO);
        assert_eq!(high.join().unwrap(), Woke::Durable);
        assert_eq!(w.listed(), 0);
    }

    #[test]
    fn test_waiters_one_publish_wakes_many_parked_threads_through_each_other() {
        let w = Arc::new(Waiters::new());
        let waiters: Vec<_> = (1..=40)
            .map(|t| {
                let w = Arc::clone(&w);
                thread::spawn(move || w.wait(t))
            })
            .collect();
        until_listed(&w, 40);
        w.publish(40, Duration::ZERO);
        for h in waiters {
            assert_eq!(h.join().unwrap(), Woke::Durable);
        }
        assert_eq!(w.listed(), 0);
    }

    #[test]
    fn test_waiters_after_a_long_write_the_publish_unparks_every_waiter_itself() {
        let w = Arc::new(Waiters::new());
        let waiters: Vec<_> = (1..=6)
            .map(|t| {
                let w = Arc::clone(&w);
                thread::spawn(move || w.wait(t))
            })
            .collect();
        until_listed(&w, 6);
        // Six wakes' worth of write: none is left on the hand-off list for
        // the chain.
        w.publish(6, WAKE_COST * 6);
        assert_eq!(w.listed(), 0);
        for h in waiters {
            assert_eq!(h.join().unwrap(), Woke::Durable);
        }
    }

    #[test]
    fn test_waiters_end_wakes_every_waiter_and_refuses_new_ones() {
        let w = Arc::new(Waiters::new());
        let waiters: Vec<_> = (1..=8)
            .map(|t| {
                let w = Arc::clone(&w);
                thread::spawn(move || w.wait(t))
            })
            .collect();
        until_listed(&w, 8);
        w.end();
        for h in waiters {
            assert_eq!(h.join().unwrap(), Woke::Ended);
        }
        assert_eq!(w.wait(9), Woke::Ended);
    }

    #[test]
    fn test_waiters_stray_unparks_never_strand_a_waiter() {
        // Threads woken without an unpark take themselves off the lists;
        // a stray waker unparks every waiter over and over while tickets
        // are published one at a time.
        let w = Arc::new(Waiters::new());
        let handles: Arc<crate::locks::Mutex<Vec<Thread>>> = Arc::default();
        let threads: Vec<_> = (0..16u64)
            .map(|i| {
                let w = Arc::clone(&w);
                let handles = Arc::clone(&handles);
                thread::spawn(move || {
                    handles.lock().unwrap().push(thread::current());
                    for round in 0..300u64 {
                        let ticket = round * 16 + i + 1;
                        assert_eq!(w.wait(ticket), Woke::Durable);
                        assert!(w.is_durable(ticket));
                    }
                })
            })
            .collect();
        let stop = Arc::new(AtomicBool::new(false));
        let stray = {
            let (handles, stop) = (Arc::clone(&handles), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    for t in handles.lock().unwrap().iter() {
                        t.unpark();
                    }
                    thread::yield_now();
                }
            })
        };
        for upto in 1..=16 * 300 {
            w.publish(upto, Duration::ZERO);
            if upto % 64 == 0 {
                thread::sleep(Duration::from_micros(200));
            }
        }
        for h in threads {
            h.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        stray.join().unwrap();
        assert_eq!(w.listed(), 0);
    }
}
