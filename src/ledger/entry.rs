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
    /// An event was accepted.
    EventAccepted {
        id: EventId,
        at_ms: u64,
        topic: &'a str,
        key: Option<&'a [u8]>,
        headers: Vec<Header<'a>>,
        payload: &'a [u8],
        /// Whether its payload bytes are sealed in the ledger (D-062).
        sealed: bool,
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
    /// The snapshot that began at log position `begin` is complete.
    SnapshotEnd { begin: u64 },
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
}
