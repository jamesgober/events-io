//! The open-loop load generator (RULES.md section 4).
//!
//! Event `seq` of a run at `rate` events a second is meant to be sent at
//! `lead + seq / rate`, fixed before the run. Senders share the events
//! round-robin: sender k sends `seq` k, k + n, k + 2n, and so on. A sender
//! waits for each event's intended time, publishes it, and records the time
//! from the intended time to the acknowledgement. A sender behind its
//! schedule sends at once and skips nothing, so its lateness counts in every
//! latency after it, as a client's would.

use std::{
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};

use hdrhistogram::Histogram;

use crate::{
    adapter::{Error, Event, Sink, System},
    clock::{Clock, Nanos, RealClock, VirtualClock},
    payload::{self, STAMP, Seeded},
};

/// One run's schedule and messages.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Events a second, over the whole run.
    pub rate: u64,
    /// Events in the run.
    pub events: u64,
    /// Sender threads.
    pub senders: usize,
    /// Bytes in each payload, at least [`STAMP`].
    pub payload_len: usize,
    /// Distinct keys (RULES.md section 3: 10,000).
    pub keys: u32,
    /// The seed of payloads and keys.
    pub seed: u64,
    /// From the run's start to the first intended send.
    pub lead: Nanos,
    /// Keep every latency, by event, beside the histograms.
    pub keep_raw: bool,
    /// How long to wait after the last acknowledgement for deliveries.
    pub drain: Duration,
}

impl Plan {
    /// When event `seq` is meant to be sent.
    pub fn intended(&self, seq: u64) -> Nanos {
        let at = u128::from(seq) * 1_000_000_000 / u128::from(self.rate.max(1));
        self.lead
            .saturating_add(u64::try_from(at).unwrap_or(u64::MAX))
    }

    /// From the first intended send to the last.
    pub fn length(&self) -> Nanos {
        self.intended(self.events.saturating_sub(1)) - self.lead
    }
}

/// How a run is timed.
#[derive(Clone, Copy)]
pub enum Timing {
    /// The machine's clock, shared by every sender and the subscriber.
    Real(RealClock),
    /// A virtual clock per sender, moved only by waits: for fake systems.
    Virtual,
}

/// What a run measured.
pub struct Report {
    /// The system's name.
    pub system: String,
    /// Nanoseconds from each event's intended time to its acknowledgement.
    pub acks: Histogram<u64>,
    /// Nanoseconds from each event's intended time to its handler's start,
    /// when the run delivers.
    pub started: Option<Histogram<u64>>,
    /// Every acknowledgement latency, by event, when the plan keeps them.
    pub raw: Vec<Nanos>,
    /// Events acknowledged.
    pub acked: u64,
    /// Events the system refused or failed, and the first error.
    pub errors: u64,
    pub first_error: Option<Error>,
    /// How late the last send of the slowest sender began: a run that ends
    /// more than 1% of its length behind could not sustain its rate.
    pub behind_at_end: Nanos,
    /// The most any send began after its intended time.
    pub behind_most: Nanos,
    /// The run's length, first intended send to last.
    pub length: Nanos,
    /// When delivering: acknowledged events never delivered, and events
    /// delivered more than once.
    pub missing: u64,
    pub duplicates: u64,
}

impl Report {
    /// Whether the generator kept to the schedule (RULES.md section 4).
    pub fn sustained(&self) -> bool {
        self.behind_at_end.saturating_mul(100) <= self.length
    }

    /// Whether the run counts (RULES.md section 7): no error, no loss, the
    /// schedule kept.
    pub fn valid(&self) -> bool {
        self.errors == 0 && self.missing == 0 && self.sustained()
    }
}

/// The highest latency a histogram records: an hour.
const HIGHEST: u64 = 3_600_000_000_000;

fn histogram() -> Result<Histogram<u64>, Error> {
    Histogram::new_with_bounds(1, HIGHEST, 3).map_err(Error::of)
}

/// What one sender measured.
struct Lane {
    acks: Histogram<u64>,
    raw: Vec<(u64, Nanos)>,
    acked: u64,
    errors: u64,
    first_error: Option<Error>,
    behind_at_end: Nanos,
    behind_most: Nanos,
}

/// Runs `plan` against `system`.
///
/// # Errors
///
/// The plan is not runnable, or the system could not give a sender or
/// start delivering. An event the system refuses is counted in the report,
/// not returned.
pub fn run(
    plan: &Plan,
    system: &dyn System,
    timing: Timing,
    deliver: bool,
) -> Result<Report, Error> {
    if plan.rate == 0 || plan.senders == 0 || plan.payload_len < STAMP {
        return Err(Error(format!(
            "a plan needs a rate, a sender, and payloads of at least {STAMP} bytes"
        )));
    }
    let recorder = match (deliver, timing) {
        (false, _) => None,
        (true, Timing::Real(clock)) => {
            let r = Arc::new(Recorder::new(clock, plan.events)?);
            system.subscribe(Arc::clone(&r) as Arc<dyn Sink>)?;
            Some(r)
        }
        (true, Timing::Virtual) => {
            return Err(Error("delivery is timed on the real clock only".into()));
        }
    };
    let mut senders = Vec::with_capacity(plan.senders);
    for _ in 0..plan.senders {
        senders.push(system.sender()?);
    }
    let lanes: Vec<Result<Lane, Error>> = std::thread::scope(|s| {
        let handles: Vec<_> = senders
            .into_iter()
            .enumerate()
            .map(|(k, sender)| {
                let clock: Box<dyn Clock> = match timing {
                    Timing::Real(c) => Box::new(c),
                    Timing::Virtual => Box::new(VirtualClock::new()),
                };
                s.spawn(move || lane(plan, k, sender, clock.as_ref()))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(Error("a sender panicked".into())))
            })
            .collect()
    });
    let mut acks = histogram()?;
    let mut raw: Vec<(u64, Nanos)> = Vec::new();
    let mut report_acked = 0;
    let mut errors = 0;
    let mut first_error = None;
    let mut behind_at_end = 0;
    let mut behind_most = 0;
    for l in lanes {
        let l = l?;
        acks.add(&l.acks).map_err(Error::of)?;
        raw.extend(l.raw);
        report_acked += l.acked;
        errors += l.errors;
        if first_error.is_none() {
            first_error = l.first_error;
        }
        behind_at_end = behind_at_end.max(l.behind_at_end);
        behind_most = behind_most.max(l.behind_most);
    }
    raw.sort_unstable_by_key(|(seq, _)| *seq);
    let (started, missing, duplicates) = match recorder {
        Some(r) => {
            r.wait_for(report_acked, plan.drain);
            let (h, missing, duplicates) = r.finish()?;
            (Some(h), missing, duplicates)
        }
        None => (None, 0, 0),
    };
    Ok(Report {
        system: system.name(),
        acks,
        started,
        raw: raw.into_iter().map(|(_, l)| l).collect(),
        acked: report_acked,
        errors,
        first_error,
        behind_at_end,
        behind_most,
        length: plan.length(),
        missing,
        duplicates,
    })
}

/// Sender `k`'s share of the run.
fn lane(
    plan: &Plan,
    k: usize,
    mut sender: Box<dyn crate::adapter::Sender>,
    clock: &dyn Clock,
) -> Result<Lane, Error> {
    let mut out = Lane {
        acks: histogram()?,
        raw: Vec::new(),
        acked: 0,
        errors: 0,
        first_error: None,
        behind_at_end: 0,
        behind_most: 0,
    };
    let mut body = vec![0u8; plan.payload_len];
    let step = u64::try_from(plan.senders).unwrap_or(u64::MAX);
    let mut seq = u64::try_from(k).unwrap_or(u64::MAX);
    while seq < plan.events {
        let intended = plan.intended(seq);
        // Payload bytes depend on the event alone, not on which sender has
        // it, so every system and every split sends the same bytes.
        Seeded::new(plan.seed ^ seq.wrapping_mul(0xd6e8_feb8_6659_fd93)).fill(&mut body);
        payload::stamp(&mut body, seq, intended);
        let key = payload::key(plan.seed, plan.keys, seq);
        clock.sleep_until(intended);
        let began = clock.now();
        let late = began.saturating_sub(intended);
        out.behind_most = out.behind_most.max(late);
        out.behind_at_end = late;
        let event = Event {
            seq,
            intended,
            key: &key,
            payload: &body,
        };
        match sender.publish(&event, clock) {
            Ok(()) => {
                let latency = clock.now().saturating_sub(intended);
                out.acks
                    .record(latency.clamp(1, HIGHEST))
                    .map_err(Error::of)?;
                if plan.keep_raw {
                    out.raw.push((seq, latency));
                }
                out.acked += 1;
            }
            Err(e) => {
                out.errors += 1;
                if out.first_error.is_none() {
                    out.first_error = Some(e);
                }
            }
        }
        seq = seq.saturating_add(step);
    }
    Ok(out)
}

/// Records the start of each delivered event's handler.
struct Recorder {
    clock: RealClock,
    started: Mutex<Histogram<u64>>,
    /// How many times each event was delivered.
    seen: Vec<AtomicU32>,
    delivered: AtomicU64,
}

impl Recorder {
    fn new(clock: RealClock, events: u64) -> Result<Self, Error> {
        let n = usize::try_from(events).map_err(Error::of)?;
        Ok(Self {
            clock,
            started: Mutex::new(histogram()?),
            seen: (0..n).map(|_| AtomicU32::new(0)).collect(),
            delivered: AtomicU64::new(0),
        })
    }

    /// Waits until `acked` events were delivered, or `limit` passed.
    fn wait_for(&self, acked: u64, limit: Duration) {
        let until = self
            .clock
            .now()
            .saturating_add(u64::try_from(limit.as_nanos()).unwrap_or(u64::MAX));
        while self.delivered.load(Ordering::Acquire) < acked && self.clock.now() < until {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The histogram, the events never delivered, the events delivered more
    /// than once.
    fn finish(&self) -> Result<(Histogram<u64>, u64, u64), Error> {
        let mut missing = 0;
        let mut duplicates = 0;
        for s in &self.seen {
            match s.load(Ordering::Acquire) {
                0 => missing += 1,
                1 => {}
                _ => duplicates += 1,
            }
        }
        let h = self
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Ok((h, missing, duplicates))
    }
}

impl Sink for Recorder {
    fn started(&self, seq: u64, intended: Nanos) {
        let latency = self.clock.now().saturating_sub(intended);
        let _ = self
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record(latency.clamp(1, HIGHEST));
        if let Some(s) = usize::try_from(seq).ok().and_then(|i| self.seen.get(i)) {
            s.fetch_add(1, Ordering::AcqRel);
        }
        self.delivered.fetch_add(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake::Fake;

    const MS: Nanos = 1_000_000;
    const US: Nanos = 1_000;

    fn plan(rate: u64, events: u64, senders: usize) -> Plan {
        Plan {
            rate,
            events,
            senders,
            payload_len: 100,
            keys: 10_000,
            seed: 7,
            lead: 10 * MS,
            keep_raw: true,
            drain: Duration::from_secs(5),
        }
    }

    /// The latencies the fake must give, worked out apart from the
    /// generator: each sender starts an event at its intended time or when
    /// its previous reply came, whichever is later.
    fn expected(plan: &Plan, fake: &Fake) -> Vec<Nanos> {
        let n = u64::try_from(plan.senders).unwrap_or(1);
        let mut free = vec![0; plan.senders];
        (0..plan.events)
            .map(|seq| {
                let lane = usize::try_from(seq % n).unwrap_or(0);
                let start = plan.intended(seq).max(free[lane]);
                let answered = fake.answered(start);
                free[lane] = answered;
                answered - plan.intended(seq)
            })
            .collect()
    }

    #[test]
    fn test_a_known_delay_and_stall_come_out_exactly_with_one_sender() -> Result<(), Error> {
        // 1,000 events a second, a 100 us reply, and a 250 ms stall that
        // begins exactly when event 1,000 is meant to be sent.
        let p = plan(1_000, 3_000, 1);
        let fake = Fake {
            delay: 100 * US,
            stall_at: p.intended(1_000),
            stall_for: 250 * MS,
        };
        let r = run(&p, &fake, Timing::Virtual, false)?;
        assert_eq!(r.raw, expected(&p, &fake), "every latency");
        assert_eq!((r.acked, r.errors), (3_000, 0));
        // The event sent into the stall waits all of it, then the reply.
        assert_eq!(r.raw.iter().max(), Some(&(250 * MS + 100 * US)));
        assert_eq!(r.raw.iter().min(), Some(&(100 * US)));
        // It delays every event meant to be sent while it lasted (250), and
        // those until the sender has caught up: at 100 us a reply it gains
        // 900 us a millisecond, so 27 more. 278 in all.
        let delayed = r.raw.iter().filter(|l| **l > 100 * US).count();
        assert_eq!(delayed, 278);
        // Timed from when each call was made, the stall would show in one
        // event only: the error open-loop timing exists to avoid.
        let mut free = 0;
        let from_call = (0..p.events)
            .filter(|seq| {
                let start = p.intended(*seq).max(free);
                free = fake.answered(start);
                free - start > 100 * US
            })
            .count();
        assert_eq!(from_call, 1);
        // The histogram holds the same within its 3 significant digits.
        assert_eq!(r.acks.len(), 3_000);
        assert!(r.acks.equivalent(r.acks.max(), 250 * MS + 100 * US));
        assert!(r.acks.equivalent(r.acks.min(), 100 * US));
        assert!(r.sustained(), "caught up by the end");
        // The event meant for the stall's start goes out on time and is
        // held; the next, meant 1 ms later, begins when that reply comes,
        // 250.1 ms after the stall began: the most any send was late.
        assert_eq!(r.behind_most, 250 * MS + 100 * US - MS);
        Ok(())
    }

    #[test]
    fn test_a_known_delay_and_stall_come_out_exactly_with_four_senders() -> Result<(), Error> {
        let p = plan(1_000, 4_000, 4);
        let fake = Fake {
            delay: 300 * US,
            stall_at: p.intended(1_002) + 50 * US,
            stall_for: 100 * MS,
        };
        let r = run(&p, &fake, Timing::Virtual, false)?;
        assert_eq!(r.raw, expected(&p, &fake), "every latency");
        // The first event each sender sends inside the stall waits for the
        // rest of it: the longest is the one that met it first.
        assert_eq!(
            r.raw.iter().max(),
            Some(&(fake.stall_at + fake.stall_for + 300 * US - p.intended(1_003)))
        );
        assert_eq!(r.raw.iter().min(), Some(&(300 * US)));
        Ok(())
    }

    #[test]
    fn test_a_rate_the_system_cannot_keep_up_with_is_not_sustained() -> Result<(), Error> {
        // Replies of 2 ms against a send every millisecond on one sender:
        // the schedule slips 1 ms an event.
        let p = plan(1_000, 500, 1);
        let fake = Fake {
            delay: 2 * MS,
            stall_at: u64::MAX / 2,
            stall_for: 0,
        };
        let r = run(&p, &fake, Timing::Virtual, false)?;
        assert_eq!(r.raw, expected(&p, &fake));
        assert_eq!(r.behind_at_end, 499 * MS);
        assert!(!r.sustained() && !r.valid());
        Ok(())
    }

    #[test]
    fn test_the_same_events_go_out_whatever_the_number_of_senders() -> Result<(), Error> {
        use std::collections::BTreeMap;
        /// Each event's key and payload, by number.
        type Sent = Arc<Mutex<BTreeMap<u64, (Vec<u8>, Vec<u8>)>>>;
        struct Keep(Sent);
        impl crate::adapter::Sender for Keep {
            fn publish(&mut self, e: &Event<'_>, _: &dyn Clock) -> Result<(), Error> {
                self.0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(e.seq, (e.key.to_vec(), e.payload.to_vec()));
                Ok(())
            }
        }
        struct Keeper(Sent);
        impl System for Keeper {
            fn name(&self) -> String {
                "keeper".into()
            }
            fn sender(&self) -> Result<Box<dyn crate::adapter::Sender>, Error> {
                Ok(Box::new(Keep(Arc::clone(&self.0))))
            }
        }
        let one = Keeper(Arc::default());
        let three = Keeper(Arc::default());
        run(&plan(1_000, 200, 1), &one, Timing::Virtual, false)?;
        run(&plan(1_000, 200, 3), &three, Timing::Virtual, false)?;
        let a = one.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let b = three
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(a.len(), 200);
        assert_eq!(a, b);
        Ok(())
    }

    #[test]
    fn test_a_known_delay_and_stall_show_on_the_real_clock() -> Result<(), Error> {
        // A short check that real timing agrees with the virtual proof:
        // 2 ms replies, a 100 ms stall at event 100, 200 events a second.
        let p = plan(200, 300, 1);
        let clock = RealClock::new();
        let fake = Fake {
            delay: 2 * MS,
            stall_at: p.intended(100),
            stall_for: 100 * MS,
        };
        let r = run(&p, &fake, Timing::Real(clock), false)?;
        let min = r.raw.iter().min().copied().unwrap_or(0);
        let max = r.raw.iter().max().copied().unwrap_or(0);
        // A machine's sleep only ever runs long, so the delay and the stall
        // show at least as large as they were made. A busy machine can make
        // them any amount larger: the exact figures are checked on the
        // virtual clock above, and the ceiling here only catches a hang.
        assert!(min >= 2 * MS, "min {min}");
        assert!((102 * MS..30_000 * MS).contains(&max), "max {max}");
        assert_eq!((r.acked, r.errors), (300, 0));
        Ok(())
    }
}
