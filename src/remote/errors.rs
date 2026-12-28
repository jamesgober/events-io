//! Errors across a link (D-070). The engine sends each error as a stable
//! code, a number (a limit, a ledger failure's kind or a table index) and a
//! subject (a topic, a tenant, a step or a name), with the reason as text;
//! the connected side rebuilds the typed error from them.
//!
//! An error whose fields the connected side cannot rebuild exactly (a
//! fixed reason the engine's version chose, or a code this version does
//! not know) comes back as the type's `Remote { code, reason }`. The
//! connected side runs the same checks on what it sends before sending it,
//! so the errors that come from the data itself (a bad topic, a header,
//! a size, a definition that does not resolve) are raised there, exactly as
//! a local engine raises them.

use std::io;

use crate::{
    RunId,
    error::{CancelError, DeadLetterError, DefineError, EmitError, LedgerError, MonitorError},
};

/// Error codes on the wire. Stable: a code keeps its meaning across
/// versions, and new ones are only added.
pub(crate) mod code {
    /// The topic is not a valid topic.
    pub(crate) const INVALID_TOPIC: u16 = 1;
    /// The payload, key or a header value is over its limit.
    pub(crate) const TOO_LARGE: u16 = 2;
    /// A header is invalid.
    pub(crate) const INVALID_HEADER: u16 = 3;
    /// A strict emit matched no pipeline.
    pub(crate) const NO_PIPELINE: u16 = 4;
    /// The event would start too many runs.
    pub(crate) const TOO_MANY_RUNS: u16 = 5;
    /// The engine, or its dead-letter replays, are at their limit.
    pub(crate) const BUSY: u16 = 6;
    /// The tenant is at its in-flight limit.
    pub(crate) const TENANT_BUSY: u16 = 7;
    /// The engine is shutting down.
    pub(crate) const SHUTTING_DOWN: u16 = 8;
    /// The ledger failed; the number is the failure's kind.
    pub(crate) const LEDGER: u16 = 9;
    /// The definition was refused; the reason says why.
    pub(crate) const DEFINE_REFUSED: u16 = 10;
    /// The key may not do this, or the engine takes no definitions from
    /// links.
    pub(crate) const NOT_ALLOWED: u16 = 11;
    /// The connection has as many requests in flight as it may.
    pub(crate) const TOO_MANY_REQUESTS: u16 = 12;
    /// The definition did not decode.
    pub(crate) const BAD_DEFINITION: u16 = 13;
    /// No such run (or no such dead letter).
    pub(crate) const UNKNOWN_RUN: u16 = 14;
    /// The run has already finished.
    pub(crate) const FINISHED: u16 = 15;
    /// A built-in step is not configured on the engine; the number indexes
    /// what it needs (`steps::NEEDS`).
    pub(crate) const NOT_CONFIGURED: u16 = 16;
    /// A named condition is not registered on the engine.
    pub(crate) const UNKNOWN_CONDITION: u16 = 17;
    /// An effect letter's attempt may still run; the subject is the step,
    /// the reason where it runs.
    pub(crate) const STILL_RUNNING: u16 = 18;
    /// A replay of a letter whose run ended by intent; the subject is the
    /// step it names.
    pub(crate) const ENDED_BY_INTENT: u16 = 19;
}

/// A ledger failure's kind, as `code::LEDGER` carries it.
mod ledger {
    pub(super) const IO: u64 = 1;
    pub(super) const FAILED: u64 = 2;
    pub(super) const TOO_LARGE: u64 = 3;
    pub(super) const EPOCHS_EXHAUSTED: u64 = 4;
    pub(super) const CLOSED: u64 = 5;
}

/// An error as the wire carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireError {
    pub(crate) code: u16,
    pub(crate) value: u64,
    pub(crate) subject: String,
    pub(crate) reason: String,
}

impl WireError {
    pub(crate) fn new(code: u16, reason: impl Into<String>) -> Self {
        Self {
            code,
            value: 0,
            subject: String::new(),
            reason: reason.into(),
        }
    }

    fn with(mut self, value: u64, subject: &str) -> Self {
        self.value = value;
        subject.clone_into(&mut self.subject);
        self
    }
}

fn wide(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

fn narrow(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn ledger_kind(e: &LedgerError) -> u64 {
    match e {
        LedgerError::Io { .. } => ledger::IO,
        LedgerError::Failed => ledger::FAILED,
        LedgerError::TooLarge { .. } => ledger::TOO_LARGE,
        LedgerError::EpochsExhausted => ledger::EPOCHS_EXHAUSTED,
        _ => ledger::CLOSED,
    }
}

/// The ledger failure a `code::LEDGER` error names (its kind, and its text
/// as the subject). The kinds that carry nothing come back as they were;
/// the others as an I/O error on the engine's ledger with the engine's
/// text.
fn ledger_of(w: &WireError) -> LedgerError {
    match w.value {
        ledger::FAILED => LedgerError::Failed,
        ledger::EPOCHS_EXHAUSTED => LedgerError::EpochsExhausted,
        ledger::CLOSED => LedgerError::Closed,
        _ => LedgerError::Io {
            context: "the engine's ledger",
            source: io::Error::other(w.subject.clone()),
        },
    }
}

/// An emit's error for the wire.
pub(crate) fn of_emit(e: &EmitError) -> WireError {
    let w = WireError::new(0, e.to_string());
    match e {
        EmitError::InvalidTopic { topic, .. } => WireError {
            code: code::INVALID_TOPIC,
            ..w
        }
        .with(0, topic),
        EmitError::TooLarge { limit, .. } => WireError {
            code: code::TOO_LARGE,
            ..w
        }
        .with(wide(*limit), ""),
        EmitError::InvalidHeader { .. } => WireError {
            code: code::INVALID_HEADER,
            ..w
        },
        EmitError::NoPipeline { topic } => WireError {
            code: code::NO_PIPELINE,
            ..w
        }
        .with(0, topic),
        EmitError::TooManyRuns { limit } => WireError {
            code: code::TOO_MANY_RUNS,
            ..w
        }
        .with(wide(*limit), ""),
        EmitError::Busy { limit } => WireError {
            code: code::BUSY,
            ..w
        }
        .with(wide(*limit), ""),
        EmitError::TenantBusy { tenant, limit } => WireError {
            code: code::TENANT_BUSY,
            ..w
        }
        .with(wide(*limit), tenant),
        EmitError::ShuttingDown => WireError {
            code: code::SHUTTING_DOWN,
            ..w
        },
        EmitError::Ledger(l) => WireError {
            code: code::LEDGER,
            ..w
        }
        .with(ledger_kind(l), &l.to_string()),
        EmitError::NotAllowed { reason } => WireError::new(code::NOT_ALLOWED, reason.clone()),
        EmitError::Remote { code, reason } => WireError::new(*code, reason.clone()),
        _ => w,
    }
}

/// The emit error an error from the wire is.
pub(crate) fn emit(w: &WireError) -> EmitError {
    match w.code {
        code::NO_PIPELINE => EmitError::NoPipeline {
            topic: w.subject.clone(),
        },
        code::TOO_MANY_RUNS => EmitError::TooManyRuns {
            limit: narrow(w.value),
        },
        code::BUSY => EmitError::Busy {
            limit: narrow(w.value),
        },
        code::TENANT_BUSY => EmitError::TenantBusy {
            tenant: w.subject.clone(),
            limit: narrow(w.value),
        },
        code::SHUTTING_DOWN => EmitError::ShuttingDown,
        code::LEDGER => EmitError::Ledger(ledger_of(w)),
        code::NOT_ALLOWED => EmitError::NotAllowed {
            reason: w.reason.clone(),
        },
        code => EmitError::Remote {
            code,
            reason: w.reason.clone(),
        },
    }
}

/// A define's error for the wire.
pub(crate) fn of_define(e: &DefineError) -> WireError {
    let w = WireError::new(code::DEFINE_REFUSED, e.to_string());
    match e {
        DefineError::NotConfigured { step, needs } => {
            let at = crate::steps::NEEDS
                .iter()
                .position(|n| n == needs)
                .unwrap_or(crate::steps::NEEDS.len() - 1);
            WireError {
                code: code::NOT_CONFIGURED,
                ..w
            }
            .with(wide(at), step)
        }
        DefineError::UnknownCondition { name } => WireError {
            code: code::UNKNOWN_CONDITION,
            ..w
        }
        .with(0, name),
        DefineError::ShuttingDown => WireError {
            code: code::SHUTTING_DOWN,
            ..w
        },
        DefineError::Ledger(l) => WireError {
            code: code::LEDGER,
            ..w
        }
        .with(ledger_kind(l), &l.to_string()),
        DefineError::NotAllowed { reason } => WireError::new(code::NOT_ALLOWED, reason.clone()),
        DefineError::Remote { code, reason } => WireError::new(*code, reason.clone()),
        // Raised in a connected process only, never by the engine; carried
        // as a refusal with its text.
        DefineError::NotOwner { .. } => WireError::new(code::DEFINE_REFUSED, e.to_string()),
        _ => w,
    }
}

/// The define error an error from the wire is.
pub(crate) fn define(w: &WireError) -> DefineError {
    match w.code {
        code::NOT_CONFIGURED => DefineError::NotConfigured {
            step: w.subject.clone(),
            needs: crate::steps::NEEDS
                .get(narrow(w.value))
                .copied()
                .unwrap_or(crate::steps::NEEDS[crate::steps::NEEDS.len() - 1]),
        },
        code::UNKNOWN_CONDITION => DefineError::UnknownCondition {
            name: w.subject.clone(),
        },
        code::SHUTTING_DOWN => DefineError::ShuttingDown,
        code::LEDGER => DefineError::Ledger(ledger_of(w)),
        code::NOT_ALLOWED => DefineError::NotAllowed {
            reason: w.reason.clone(),
        },
        code => DefineError::Remote {
            code,
            reason: w.reason.clone(),
        },
    }
}

/// A cancel's error for the wire. The run is the one the request named, so
/// it is not sent back.
pub(crate) fn of_cancel(e: &CancelError) -> WireError {
    let w = WireError::new(code::SHUTTING_DOWN, e.to_string());
    match e {
        CancelError::UnknownRun { .. } => WireError {
            code: code::UNKNOWN_RUN,
            ..w
        },
        CancelError::Finished { .. } => WireError {
            code: code::FINISHED,
            ..w
        },
        CancelError::Ledger(l) => WireError {
            code: code::LEDGER,
            ..w
        }
        .with(ledger_kind(l), &l.to_string()),
        CancelError::NotAllowed { reason } => WireError::new(code::NOT_ALLOWED, reason.clone()),
        CancelError::Remote { code, reason } => WireError::new(*code, reason.clone()),
        _ => w,
    }
}

/// The cancel error an error from the wire is, for a request about `run`.
pub(crate) fn cancel(w: &WireError, run: RunId) -> CancelError {
    match w.code {
        code::UNKNOWN_RUN => CancelError::UnknownRun { run },
        code::FINISHED => CancelError::Finished { run },
        code::SHUTTING_DOWN => CancelError::ShuttingDown,
        code::LEDGER => CancelError::Ledger(ledger_of(w)),
        code::NOT_ALLOWED => CancelError::NotAllowed {
            reason: w.reason.clone(),
        },
        code => CancelError::Remote {
            code,
            reason: w.reason.clone(),
        },
    }
}

/// A replay's or a discard's error for the wire.
pub(crate) fn of_dead(e: &DeadLetterError) -> WireError {
    let w = WireError::new(code::SHUTTING_DOWN, e.to_string());
    match e {
        DeadLetterError::UnknownRun { .. } => WireError {
            code: code::UNKNOWN_RUN,
            ..w
        },
        DeadLetterError::Busy { limit } => WireError {
            code: code::BUSY,
            ..w
        }
        .with(wide(*limit), ""),
        DeadLetterError::Ledger(l) => WireError {
            code: code::LEDGER,
            ..w
        }
        .with(ledger_kind(l), &l.to_string()),
        DeadLetterError::NotAllowed { reason } => WireError::new(code::NOT_ALLOWED, reason.clone()),
        // The whole sentence, which a connected process that does not know
        // the code shows as it is; the worker is read back from it.
        DeadLetterError::StillRunning { step, .. } => {
            WireError::new(code::STILL_RUNNING, e.to_string()).with(0, step)
        }
        DeadLetterError::EndedByIntent { step, .. } => {
            WireError::new(code::ENDED_BY_INTENT, e.to_string()).with(0, step)
        }
        DeadLetterError::Remote { code, reason } => WireError::new(*code, reason.clone()),
        _ => w,
    }
}

/// The dead-letter error an error from the wire is, for a request about
/// `run`.
pub(crate) fn dead(w: &WireError, run: RunId) -> DeadLetterError {
    match w.code {
        code::UNKNOWN_RUN => DeadLetterError::UnknownRun { run },
        code::BUSY => DeadLetterError::Busy {
            limit: narrow(w.value),
        },
        code::SHUTTING_DOWN => DeadLetterError::ShuttingDown,
        code::LEDGER => DeadLetterError::Ledger(ledger_of(w)),
        code::NOT_ALLOWED => DeadLetterError::NotAllowed {
            reason: w.reason.clone(),
        },
        code::ENDED_BY_INTENT => DeadLetterError::EndedByIntent {
            run,
            step: w.subject.clone(),
        },
        code::STILL_RUNNING => DeadLetterError::StillRunning {
            run,
            step: w.subject.clone(),
            worker: still_running_on(&w.reason),
        },
        code => DeadLetterError::Remote {
            code,
            reason: w.reason.clone(),
        },
    }
}

/// Where a `StillRunning` refusal's attempt runs, read back from its
/// sentence (`... may still be running on WORKER, and could still make its
/// effect: ...`), so the error does not say the rest twice. A sentence of
/// another shape is kept whole.
fn still_running_on(reason: &str) -> String {
    reason
        .split_once(" may still be running on ")
        .and_then(|(_, rest)| rest.rsplit_once(", and could still make its effect"))
        .map_or_else(|| reason.to_owned(), |(worker, _)| worker.to_owned())
}

/// A query's or a watch's error from the engine.
pub(crate) fn monitor(w: &WireError) -> MonitorError {
    match w.code {
        code::SHUTTING_DOWN => MonitorError::ShuttingDown,
        code::NOT_ALLOWED => MonitorError::NotAllowed {
            reason: w.reason.clone(),
        },
        code => MonitorError::Remote {
            code,
            reason: w.reason.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> RunId {
        RunId::from_bytes([3; 16])
    }

    /// Every error the engine raises for a request comes back with the
    /// same text, and as the same variant wherever its fields travel.
    #[test]
    fn test_engine_errors_come_back_as_they_left() {
        let emits = [
            EmitError::NoPipeline {
                topic: "order.placed".into(),
            },
            EmitError::TooManyRuns { limit: 64 },
            EmitError::Busy { limit: 10 },
            EmitError::TenantBusy {
                tenant: "acme".into(),
                limit: 5,
            },
            EmitError::TenantBusy {
                tenant: String::new(),
                limit: 5,
            },
            EmitError::ShuttingDown,
            EmitError::Ledger(LedgerError::Failed),
            EmitError::Ledger(LedgerError::Closed),
            EmitError::Ledger(LedgerError::EpochsExhausted),
            EmitError::NotAllowed {
                reason: "key 1 (web) may not emit".into(),
            },
        ];
        for e in &emits {
            let back = emit(&of_emit(e));
            assert_eq!(back.to_string(), e.to_string());
            assert_eq!(
                std::mem::discriminant(&back),
                std::mem::discriminant(e),
                "{e}"
            );
        }
        for (i, needs) in crate::steps::NEEDS.iter().enumerate() {
            let e = DefineError::NotConfigured {
                step: format!("s{i}"),
                needs,
            };
            assert_eq!(define(&of_define(&e)).to_string(), e.to_string());
        }
        let defines = [
            DefineError::UnknownCondition { name: "vip".into() },
            DefineError::ShuttingDown,
            DefineError::Ledger(LedgerError::Failed),
        ];
        for e in &defines {
            assert_eq!(define(&of_define(e)).to_string(), e.to_string());
        }
        let cancels = [
            CancelError::UnknownRun { run: run() },
            CancelError::Finished { run: run() },
            CancelError::ShuttingDown,
            CancelError::Ledger(LedgerError::Closed),
        ];
        for e in &cancels {
            assert_eq!(cancel(&of_cancel(e), run()).to_string(), e.to_string());
        }
        let deads = [
            DeadLetterError::UnknownRun { run: run() },
            DeadLetterError::Busy { limit: 3 },
            DeadLetterError::ShuttingDown,
            DeadLetterError::StillRunning {
                run: run(),
                step: "pay".into(),
                worker: "remote worker w-1".into(),
            },
            DeadLetterError::EndedByIntent {
                run: run(),
                step: "pay".into(),
            },
            DeadLetterError::Ledger(LedgerError::Failed),
        ];
        for e in &deads {
            assert_eq!(dead(&of_dead(e), run()).to_string(), e.to_string());
        }
        // A still-running refusal goes with its whole sentence, which an
        // older process shows as it is, and comes back with its fields.
        let still = &deads[3];
        let w = of_dead(still);
        assert_eq!(w.reason, still.to_string());
        let DeadLetterError::StillRunning { step, worker, .. } = dead(&w, run()) else {
            unreachable!("not a still-running refusal")
        };
        assert_eq!(
            (step.as_str(), worker.as_str()),
            ("pay", "remote worker w-1")
        );
    }

    /// What cannot be rebuilt exactly keeps its code and the engine's
    /// reason; a ledger I/O failure keeps the engine's text.
    #[test]
    fn test_the_rest_comes_back_with_its_code_and_reason() {
        let e = EmitError::InvalidTopic {
            topic: "Bad".into(),
            reason: "upper case",
        };
        match emit(&of_emit(&e)) {
            EmitError::Remote { code: c, reason } => {
                assert_eq!(c, code::INVALID_TOPIC);
                assert_eq!(reason, e.to_string());
            }
            other => panic!("{other:?}"),
        }
        let e = DefineError::NoSteps {
            pipeline: "p".into(),
        };
        assert!(matches!(
            define(&of_define(&e)),
            DefineError::Remote {
                code: code::DEFINE_REFUSED,
                ..
            }
        ));
        let io = EmitError::Ledger(LedgerError::Io {
            context: "syncing the ledger",
            source: io::Error::other("disk full"),
        });
        let back = emit(&of_emit(&io));
        assert!(back.to_string().contains("disk full"), "{back}");
        let future = WireError::new(999, "a newer engine's reason");
        assert!(matches!(
            cancel(&future, run()),
            CancelError::Remote { code: 999, .. }
        ));
        assert!(matches!(
            dead(&future, run()),
            DeadLetterError::Remote { code: 999, .. }
        ));
    }
}
