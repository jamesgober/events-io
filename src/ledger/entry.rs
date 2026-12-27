//! The durable facts the ledger records (dev/PLAN.md section 6.5).
//!
//! Entries borrow their bytes: an entry decoded from a record points into the
//! record's buffer, and an entry being written points at the caller's data, so
//! neither direction copies payloads.

use crate::id::{EventId, RunId, Token};

/// One durable fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry<'a> {
    /// The ledger opened (or its token counter ran out) and every token from
    /// here on carries this epoch.
    Epoch { epoch: u32 },
    /// A pipeline version was defined; `spec` is its encoded definition.
    PipelineDefined {
        name: &'a str,
        version: u32,
        spec: &'a [u8],
    },
    /// Who defined a pipeline version over a link: written in the same unit
    /// as its `PipelineDefined`, and only for a remote define (D-069).
    PipelineDefinedBy {
        name: &'a str,
        version: u32,
        key_id: u32,
        key_name: &'a str,
    },
    /// An event was accepted, or (`restated`) a snapshot restates one.
    EventAccepted {
        id: EventId,
        at_ms: u64,
        topic: &'a str,
        key: Option<&'a [u8]>,
        headers: Vec<Header<'a>>,
        payload: &'a [u8],
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
        /// Whether a snapshot restates it, so the event log does not take
        /// it as new (format 3, tag 31; EVENT-LOG.md section 2). Never set
        /// in a ledger with no kept topic.
        restated: bool,
    },
    /// A run started.
    RunStarted {
        run: RunId,
        at_ms: u64,
        pipeline: &'a str,
        version: u32,
        event: EventId,
    },
    /// A cron tick of a pipeline fired (written with the run it starts).
    CronTick { pipeline: &'a str, tick_ms: u64 },
    /// A task was dispatched to a worker. Not waited on for durability.
    TaskStarted {
        run: RunId,
        step: u16,
        attempt: u32,
        token: Token,
        worker: u32,
        at_ms: u64,
    },
    /// An at-most-once step is about to perform its effect.
    EffectStarted { run: RunId, step: u16, token: Token },
    /// Durable progress inside a step.
    Checkpoint {
        run: RunId,
        step: u16,
        token: Token,
        seq: u64,
        state: &'a [u8],
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
    },
    /// A named sub-task finished; its output is kept for later attempts.
    SubtaskDone {
        run: RunId,
        step: u16,
        token: Token,
        name: &'a str,
        output: &'a [u8],
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
    },
    /// A step completed, with its output and the follow-ups it asked for.
    StepCompleted {
        run: RunId,
        step: u16,
        token: Token,
        at_ms: u64,
        output: &'a [u8],
        outbox: Vec<Outbox<'a>>,
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
    },
    /// A step failed: `retry_at_ms` is when it runs again, `None` for a
    /// permanent failure.
    StepFailed {
        run: RunId,
        step: u16,
        token: Token,
        at_ms: u64,
        reason: &'a str,
        retry_at_ms: Option<u64>,
    },
    /// A step's condition was false.
    StepSkipped { run: RunId, step: u16 },
    /// The monitor took a task away from its worker.
    TaskFenced {
        run: RunId,
        step: u16,
        token: Token,
        verdict: Verdict,
    },
    /// An outbox entry of a step was acknowledged by its target.
    OutboxDone { run: RunId, step: u16, index: u16 },
    /// A run reached a terminal state.
    RunFinished {
        run: RunId,
        at_ms: u64,
        end: RunEnd,
        reason: &'a str,
    },
    /// A run is ending: no step of it runs forward any more. Its completed
    /// steps' compensations run (in reverse order of completion), its
    /// follow-ups are sent, and then it ends with `end` (`Compensated` or
    /// `Cancelled`) and `reason`. Never written before 0.4.0.
    Compensating {
        run: RunId,
        at_ms: u64,
        end: RunEnd,
        reason: &'a str,
    },
    /// A compensation completed. `step` is the compensation's own step
    /// number (after the pipeline's steps). Never written before 0.4.0.
    CompensationDone {
        run: RunId,
        step: u16,
        token: Token,
        at_ms: u64,
    },
    /// A dead-lettered run was replayed as `new_run`.
    DeadLetterReplayed { run: RunId, new_run: RunId },
    /// A dead-lettered run was discarded by an operator.
    DeadLetterDiscarded { run: RunId, actor: &'a str },
    /// A snapshot starts here (written as its own record).
    SnapshotBegin { epoch: u32 },
    /// The snapshot that began at log position `begin` is complete. With
    /// `events`, the event log's next position and kept set at `begin`
    /// (format 3, tag 32); without, tag 21 as before, which is all a ledger
    /// with no `EventsStarted` ever holds.
    SnapshotEnd {
        begin: u64,
        events: Option<SnapshotEvents<'a>>,
    },
    /// A dedupe key still inside its window, restated by a snapshot: the
    /// event it was accepted with and the runs that event started.
    DedupeKept {
        key: &'a [u8],
        event: EventId,
        at_ms: u64,
        runs: Vec<RunId>,
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
    },
    // The format 3 entries (EVENT-LOG.md section 10). A record holding one
    // is written in format 3; every other record stays format 2.
    /// The topics the event log keeps from here on, and its limits. An
    /// empty list of patterns stops keeping.
    EventsKept(Kept<'a>),
    /// The event log's identity and secret, written once when it is created
    /// and restated in snapshots.
    EventsStarted { id: [u8; 16], secret: LogSecret },
    /// The bound of an earlier term's event log, recorded by the engine that
    /// took over: where that term's next event would have been, or `None`
    /// when the term wrote no event log. `end.next` is in `term`; the
    /// ledger position may be in an earlier term (one that died halfway
    /// through its catch-up), never a later one. The codec refuses either.
    EventsBound { term: u64, end: Option<BoundEnd> },
    /// A subscriber's committed position.
    SubscriberAt {
        scope: Scope,
        name: &'a str,
        /// The reader's index within the subscriber: 0 in this version.
        reader: u16,
        position: EventPos,
    },
    /// A subscriber was removed.
    SubscriberRemoved { scope: Scope, name: &'a str },
    /// `count` kept events, numbered from `first`, were given up. `first`
    /// and `count` decide; the ledger positions only locate the range:
    /// `from` is where its first event is, `to` where the events after it
    /// resume. Several events share a ledger position, so `from` may equal
    /// `to` when `count` is above 0. The codec refuses `from` after `to`,
    /// `from` equal to `to` with no events, and numbers that pass 64 bits
    /// (`first + count`).
    EventsSkipped {
        from: LedgerPos,
        to: LedgerPos,
        first: u64,
        count: u64,
        /// The anchor of the position after the range, number `first +
        /// count`: the id of the last event before it, skipped or not. All
        /// zeros exactly when `first + count` is 0, as in a position.
        anchor: [u8; 16],
        reason: SkipReason,
        /// The operator's reason for `SkipEvents`; empty for the engine's
        /// own codes.
        note: &'a str,
        /// Who gave the events up: `operator` for a local call, the key's
        /// name for a remote one, empty for the engine's own codes.
        actor: &'a str,
        /// When, on the wall clock.
        at_ms: u64,
    },
    /// Events whose `header` digests to one of `digests` (one per key that
    /// may have digested it), at or before `upto`, are erased. At least one
    /// digest: the codec refuses an erasure with none.
    EventsErased {
        header: &'a str,
        digests: &'a [[u8; 32]],
        upto: LedgerPos,
        /// Who asked: `operator` for a local call, the key's name for a
        /// remote one.
        actor: &'a str,
        /// When, on the wall clock.
        at_ms: u64,
    },
}

/// A ledger position: a term's ledger, and a position in it. Each term's
/// ledger is a log of its own that starts at 0 (EVENT-LOG.md section 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LedgerPos {
    pub(crate) term: u64,
    pub(crate) position: u64,
}

/// A position in the event log as the ledger records it: the term that
/// wrote it, the event's number, and the anchor, the id of the event just
/// before that number. Number 0 has no event before it, and its anchor is
/// all zeros; every other number has an anchor that is not, since the
/// engine never makes the all-zero id. The codec refuses either mismatch.
/// The log id is not repeated: the ledger names it once, in
/// `EventsStarted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EventPos {
    pub(crate) term: u64,
    pub(crate) number: u64,
    pub(crate) anchor: [u8; 16],
}

/// Where an earlier term's event log ends: the position its next event would
/// have had, and the ledger position that matches it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundEnd {
    pub(crate) next: EventPos,
    pub(crate) ledger: LedgerPos,
}

/// The topics the event log keeps, and its limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Kept<'a> {
    pub(crate) patterns: Vec<&'a str>,
    /// `max_age`, in milliseconds.
    pub(crate) max_age_ms: u64,
    pub(crate) max_bytes: u64,
    /// The name of the header that identifies a person, for erasure.
    pub(crate) erase_by: Option<&'a str>,
}

/// What a `SnapshotEnd` says of the event log at its snapshot's beginning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SnapshotEvents<'a> {
    /// The position the event log's next event takes: its term, its number
    /// and the anchor, so the next chunk's header and a reader at this
    /// position can be checked from the ledger alone, also when the event
    /// log ends before it or is gone.
    pub(crate) next: EventPos,
    /// The kept set in force.
    pub(crate) kept: Kept<'a>,
}

/// Whose subscriber: the engine's own process, or a remote key's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    Local,
    Key(u32),
}

/// The event log's secret. Its `Debug` prints no byte of it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct LogSecret(pub(crate) [u8; 32]);

impl std::fmt::Debug for LogSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LogSecret(..)")
    }
}

/// Why events were skipped. A code this version does not know reads as
/// `Other` with its number, and is written back as it was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SkipReason {
    /// An operator called `skip_events`.
    SkipEvents,
    /// Lost at takeover.
    LostAtTakeover,
    /// Restored without these events.
    RestoredWithout,
    /// A seal key a chunk needs is missing.
    SealKeyMissing,
    /// A code this version does not know: never 1 to 4.
    Other(u8),
}

impl SkipReason {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::SkipEvents => 1,
            Self::LostAtTakeover => 2,
            Self::RestoredWithout => 3,
            Self::SealKeyMissing => 4,
            Self::Other(code) => code,
        }
    }

    /// Every code reads: the known ones as themselves, any other as
    /// `Other`.
    pub(crate) const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::SkipEvents,
            2 => Self::LostAtTakeover,
            3 => Self::RestoredWithout,
            4 => Self::SealKeyMissing,
            other => Self::Other(other),
        }
    }

    /// Whether this value has a form: `Other` only with a number this
    /// version does not know.
    pub(crate) const fn is_canonical(self) -> bool {
        !matches!(self, Self::Other(1..=4))
    }
}

/// One event header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header<'a> {
    pub(crate) name: &'a str,
    pub(crate) value: &'a [u8],
}

/// One follow-up a step asked for, recorded with its completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Outbox<'a> {
    pub(crate) kind: OutboxKind,
    /// A topic for `Emit`, a channel or table or URL name for the others.
    pub(crate) target: &'a str,
    pub(crate) key: Option<&'a [u8]>,
    pub(crate) body: &'a [u8],
}

/// What an outbox entry is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutboxKind {
    Emit,
    Email,
    Notify,
    Db,
    Http,
}

impl OutboxKind {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Emit => 1,
            Self::Email => 2,
            Self::Notify => 3,
            Self::Db => 4,
            Self::Http => 5,
        }
    }

    pub(crate) const fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Emit,
            2 => Self::Email,
            3 => Self::Notify,
            4 => Self::Db,
            5 => Self::Http,
            _ => return None,
        })
    }
}

/// The task monitor's verdict on a worker: why it took a task away from the
/// worker, or retired the worker.
///
/// # Examples
///
/// ```
/// use events_io::Verdict;
/// assert_eq!(Verdict::TimedOut.to_string(), "timed out");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Verdict {
    /// The worker is running the task but sent no heartbeat within the
    /// step's heartbeat timeout.
    Frozen,
    /// Heartbeats arrive, but the progress the task reports has not moved
    /// within the step's stall timeout.
    Stalled,
    /// The worker's thread ended outside its handler, holding the task. Or
    /// the engine's process ended while the step held the alone mark, as a
    /// suspect, recorded at the next open of a durable engine
    /// ([`Builder::crash_window`](crate::Builder::crash_window)).
    Crashed,
    /// A remote worker answered no probe in time, or its connection is
    /// gone (feature `remote`).
    Dead,
    /// The ledger says the task runs, but no worker holds it.
    Lost,
    /// The worker keeps failing tasks that then succeed on another worker.
    Misbehaving,
    /// The task ran past the step's timeout.
    TimedOut,
}

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Frozen => "frozen",
            Self::Stalled => "stalled",
            Self::Crashed => "crashed",
            Self::Dead => "dead",
            Self::Lost => "lost",
            Self::Misbehaving => "misbehaving",
            Self::TimedOut => "timed out",
        })
    }
}

impl Verdict {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Frozen => 1,
            Self::Stalled => 2,
            Self::Crashed => 3,
            Self::Dead => 4,
            Self::Lost => 5,
            Self::Misbehaving => 6,
            Self::TimedOut => 7,
        }
    }

    pub(crate) const fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Frozen,
            2 => Self::Stalled,
            3 => Self::Crashed,
            4 => Self::Dead,
            5 => Self::Lost,
            6 => Self::Misbehaving,
            7 => Self::TimedOut,
            _ => return None,
        })
    }
}

/// How a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunEnd {
    Completed,
    Compensated,
    Failed,
    Cancelled,
    DeadLettered,
    CompensationFailed,
    EffectUnknown,
}

impl RunEnd {
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Completed => 1,
            Self::Compensated => 2,
            Self::Failed => 3,
            Self::Cancelled => 4,
            Self::DeadLettered => 5,
            Self::CompensationFailed => 6,
            Self::EffectUnknown => 7,
        }
    }

    pub(crate) const fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Completed,
            2 => Self::Compensated,
            3 => Self::Failed,
            4 => Self::Cancelled,
            5 => Self::DeadLettered,
            6 => Self::CompensationFailed,
            7 => Self::EffectUnknown,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_codes_round_trip_and_unknown_codes_fail() {
        for code in 0..=u8::MAX {
            if let Some(k) = OutboxKind::from_code(code) {
                assert_eq!(k.code(), code);
            }
            if let Some(v) = Verdict::from_code(code) {
                assert_eq!(v.code(), code);
            }
            if let Some(e) = RunEnd::from_code(code) {
                assert_eq!(e.code(), code);
            }
        }
        assert_eq!(OutboxKind::from_code(0), None);
        assert_eq!(Verdict::from_code(8), None);
        assert_eq!(RunEnd::from_code(200), None);
    }

    #[test]
    fn test_every_skip_reason_code_reads_and_writes_back_the_same_byte() {
        for code in 0..=u8::MAX {
            let r = SkipReason::from_code(code);
            assert_eq!(r.code(), code);
            assert!(r.is_canonical());
            assert_eq!(matches!(r, SkipReason::Other(_)), !(1..=4).contains(&code));
        }
        assert!(!SkipReason::Other(2).is_canonical());
    }

    #[test]
    fn test_the_log_secret_is_not_in_debug_output() {
        let s = format!("{:?}", LogSecret([0xab; 32]));
        assert!(
            !s.contains("171") && !s.to_lowercase().contains("ab"),
            "{s}"
        );
    }
}
