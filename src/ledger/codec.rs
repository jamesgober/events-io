//! The ledger's record format: a version byte, then entries until the end of
//! the record. Each entry is a tag byte and its fields; integers and lengths
//! are LEB128 (minimal form only), byte strings are a length then the bytes.
//!
//! A record is format 3 when it holds one of the entries format 3 brought
//! (tags 24 to 32, the event log's: dev/EVENT-LOG.md section 10), and format
//! 2 otherwise, so a ledger with no kept topic is one 0.7.0 still opens. The
//! committer chooses: each submitted unit starts with the format its entries
//! need ([`needs_format_3`]), and a record takes the highest of its units'. A
//! format 3 entry in a record of format 2 or 1 is refused.
//!
//! The decoder treats every byte as hostile, although wal-db has already
//! checked the record's checksum: every length is checked against its limit
//! and against what is left of the record before anything is read or
//! allocated, unknown tags and codes are refused, and no input can make it
//! panic (fuzz target `ledger_decode`). The encoder refuses what the decoder
//! would refuse, so nothing written can fail to read back.

#[cfg(any(test, fuzzing))]
use std::borrow::Cow;

use super::entry::{
    BoundEnd, Entry, EventPos, Header, Kept, LedgerPos, LogSecret, Outbox, OutboxKind, RunEnd,
    Scope, SkipReason, SnapshotEvents, Verdict,
};
use crate::id::{EventId, RunId, Token};
use crate::seal::{OVERHEAD, OpenFailure, Place, Sealer};

/// The format of a record with no format 3 entry (D-069): every record
/// 0.7.0 writes, and every record of a ledger that never kept a topic.
pub(crate) const FORMAT: u8 = 2;

/// The format 0.5 and earlier wrote: every entry but `PipelineDefinedBy`.
pub(crate) const FORMAT_1: u8 = 1;

/// The format of a record that holds an entry of the event log (tags 24 to
/// 32). It may hold every older entry too. This version reads all three.
pub(crate) const FORMAT_3: u8 = 3;

/// Longest topic, pipeline, header or sub-task name, in bytes.
pub(crate) const NAME_MAX: usize = 128;
/// Longest outbox target (a topic, channel, table or URL), in bytes.
pub(crate) const TARGET_MAX: usize = 2048;
/// Longest failure reason, in bytes.
pub(crate) const REASON_MAX: usize = 1024;
/// Longest dedupe or outbox key, in bytes.
pub(crate) const KEY_MAX: usize = 256;
/// Largest single byte field (payload, output, checkpoint, spec), in bytes.
pub(crate) const BYTES_MAX: usize = 16 * 1024 * 1024;
/// Most headers on one event.
pub(crate) const HEADERS_MAX: usize = 64;
/// Most outbox entries on one step completion.
pub(crate) const OUTBOX_MAX: usize = 256;
/// The most runs one dedupe key can name (the runs one event started).
pub(crate) const RUNS_MAX: usize = 256;
/// The most patterns in a kept set: four times what one subscription or one
/// grant may hold (EVENT-LOG.md section 10).
pub(crate) const PATTERNS_MAX: usize = 256;
/// The most digests in one `EventsErased`: one for the log's secret and one
/// for each seal key a retained chunk names.
pub(crate) const DIGESTS_MAX: usize = 256;

const TAG_EPOCH: u8 = 1;
const TAG_PIPELINE_DEFINED: u8 = 2;
const TAG_EVENT_ACCEPTED: u8 = 3;
const TAG_RUN_STARTED: u8 = 4;
const TAG_CRON_TICK: u8 = 5;
const TAG_TASK_STARTED: u8 = 6;
const TAG_EFFECT_STARTED: u8 = 7;
const TAG_CHECKPOINT: u8 = 8;
const TAG_SUBTASK_DONE: u8 = 9;
const TAG_STEP_COMPLETED: u8 = 10;
const TAG_STEP_FAILED: u8 = 11;
const TAG_STEP_SKIPPED: u8 = 12;
const TAG_TASK_FENCED: u8 = 13;
const TAG_OUTBOX_DONE: u8 = 14;
const TAG_RUN_FINISHED: u8 = 15;
const TAG_COMPENSATING: u8 = 16;
const TAG_COMPENSATION_DONE: u8 = 17;
const TAG_DEAD_LETTER_REPLAYED: u8 = 18;
const TAG_DEAD_LETTER_DISCARDED: u8 = 19;
const TAG_SNAPSHOT_BEGIN: u8 = 20;
const TAG_SNAPSHOT_END: u8 = 21;
const TAG_DEDUPE_KEPT: u8 = 22;
const TAG_PIPELINE_DEFINED_BY: u8 = 23;
// Format 3 (EVENT-LOG.md section 10).
const TAG_EVENTS_KEPT: u8 = 24;
const TAG_EVENTS_STARTED: u8 = 25;
const TAG_EVENTS_BOUND: u8 = 26;
const TAG_SUBSCRIBER_AT: u8 = 27;
const TAG_SUBSCRIBER_REMOVED: u8 = 28;
const TAG_EVENTS_SKIPPED: u8 = 29;
const TAG_EVENTS_ERASED: u8 = 30;
/// `EventAccepted` restated by a snapshot: tag 3's fields and limits.
const TAG_EVENT_RESTATED: u8 = 31;
/// `SnapshotEnd` with the event log's next number and kept set.
const TAG_SNAPSHOT_END_EVENTS: u8 = 32;
/// Set on the tag of an entry whose payload fields are sealed envelopes
/// (D-062). Only the five entries with payload fields take it.
const SEALED: u8 = 0x80;

/// How `encode` treats an entry marked sealed.
#[derive(Clone, Copy)]
pub(crate) enum Sealing<'s> {
    /// No seal key: a sealed entry is an error.
    Off,
    /// Seal its payload fields under the newest key.
    With(&'s Sealer),
    /// Its payload fields are envelopes already (a decoded entry): write
    /// them as they are.
    #[cfg(any(test, fuzzing))]
    Verbatim,
}

/// Why a record could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// The bytes break the format at byte `at` of the record.
    Malformed { at: usize, reason: &'static str },
    /// The record was written in a newer format.
    Unsupported { version: u8 },
    /// A sealed field would not open.
    Sealed(OpenFailure),
}

impl DecodeError {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Malformed { at, reason } => format!("{reason} at byte {at} of the record"),
            Self::Unsupported { version } => {
                format!("record format {version} is newer than this version reads")
            }
            Self::Sealed(OpenFailure::UnknownKey(id)) => {
                format!("a sealed entry needs seal key {id}, which is not configured")
            }
            Self::Sealed(OpenFailure::NotAnEnvelope) => {
                "a sealed field is not an envelope this version reads".to_owned()
            }
            Self::Sealed(OpenFailure::Tampered(id)) => format!(
                "a sealed field does not open under seal key {id}: the ledger was altered, or the key is not the one it was sealed with"
            ),
        }
    }
}

/// Why an entry could not be encoded: a field is over its limit, or (with
/// `sealing`) a field to seal could not be, or (with `invalid`) the entry
/// breaks a rule of the format whatever its size, such as a range that
/// ends before it begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EncodeError {
    pub(crate) reason: &'static str,
    pub(crate) sealing: bool,
    pub(crate) invalid: bool,
}

// ---------------------------------------------------------------- encoding

pub(crate) fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub(crate) fn put_bytes(
    out: &mut Vec<u8>,
    bytes: &[u8],
    limit: usize,
    what: &'static str,
) -> Result<(), EncodeError> {
    if bytes.len() > limit {
        return Err(EncodeError {
            reason: what,
            sealing: false,
            invalid: false,
        });
    }
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_run(out: &mut Vec<u8>, run: RunId) {
    out.extend_from_slice(&run.to_bytes());
}

fn put_step(out: &mut Vec<u8>, run: RunId, step: u16) {
    put_run(out, run);
    put_varint(out, u64::from(step));
}

/// Writes a payload field: as it is, or sealed for `place`.
fn put_field(
    out: &mut Vec<u8>,
    bytes: &[u8],
    limit: usize,
    what: &'static str,
    sealed: bool,
    sealing: Sealing<'_>,
    place: Place<'_>,
) -> Result<(), EncodeError> {
    if !sealed {
        return put_bytes(out, bytes, limit, what);
    }
    match sealing {
        Sealing::Off => Err(EncodeError {
            reason: "a sealed entry with no seal key",
            sealing: true,
            invalid: false,
        }),
        #[cfg(any(test, fuzzing))]
        Sealing::Verbatim => put_bytes(out, bytes, limit + OVERHEAD, what),
        Sealing::With(s) => {
            if bytes.len() > limit {
                return Err(EncodeError {
                    reason: what,
                    sealing: false,
                    invalid: false,
                });
            }
            let env = s.seal(&place, bytes).map_err(|reason| EncodeError {
                reason,
                sealing: true,
                invalid: false,
            })?;
            put_bytes(out, &env, limit + OVERHEAD, what)
        }
    }
}

/// [`put_field`] for an optional field.
fn put_opt_field(
    out: &mut Vec<u8>,
    bytes: Option<&[u8]>,
    limit: usize,
    what: &'static str,
    sealed: bool,
    sealing: Sealing<'_>,
    place: Place<'_>,
) -> Result<(), EncodeError> {
    match bytes {
        None => {
            out.push(0);
            Ok(())
        }
        Some(b) => {
            out.push(1);
            put_field(out, b, limit, what, sealed, sealing, place)
        }
    }
}

fn place<'a>(entry: u8, id: &'a [u8], step: u16, field: u8) -> Place<'a> {
    Place {
        entry,
        id,
        step,
        field,
        index: 0,
        name: b"",
    }
}

/// Whether `e` is an entry format 3 brought, which only a record of format
/// 3 may hold.
pub(crate) const fn needs_format_3(e: &Entry<'_>) -> bool {
    matches!(
        e,
        Entry::EventsKept(_)
            | Entry::EventsStarted { .. }
            | Entry::EventsBound { .. }
            | Entry::SubscriberAt { .. }
            | Entry::SubscriberRemoved { .. }
            | Entry::EventsSkipped { .. }
            | Entry::EventsErased { .. }
            | Entry::EventAccepted { restated: true, .. }
            | Entry::SnapshotEnd {
                events: Some(_),
                ..
            }
    )
}

/// The format of a record that holds `entries`: [`FORMAT_3`] when one of
/// them needs it, [`FORMAT`] otherwise.
#[cfg(any(test, fuzzing))]
pub(crate) fn record_format(entries: &[Entry<'_>]) -> u8 {
    if entries.iter().any(needs_format_3) {
        FORMAT_3
    } else {
        FORMAT
    }
}

const ANCHOR_AT_ZERO: &str = "a position at number 0 with an anchor";
const ZERO_ANCHOR: &str = "a position past number 0 with the zero anchor";
const SKIP_BACKWARDS: &str = "a skip range that ends before it begins";
const SKIP_EMPTY: &str = "a skip of no events at one ledger position";
const SKIP_PAST_64_BITS: &str = "a skip whose numbers pass 64 bits";
const BOUND_IN_ANOTHER_TERM: &str = "a bound whose next position is in another term";
const BOUND_LEDGER_LATER: &str = "a bound whose ledger position is in a later term";
const ERASED_NOTHING: &str = "an erasure with no digests";

/// Whether an anchor is all zeros, in a `const fn`.
const fn is_zero(anchor: &[u8; 16]) -> bool {
    u128::from_ne_bytes(*anchor) == 0
}

/// Why a format 3 entry whose fields are each within their limits still
/// has no meaning, if it has none. Nothing the engine writes needs one of
/// these, so the encoder refuses to write them and the decoder to read
/// them, and later steps can use the numbers unchecked.
const fn senseless(e: &Entry<'_>) -> Option<&'static str> {
    match e {
        Entry::EventsSkipped {
            from,
            to,
            first,
            count,
            anchor,
            ..
        } => {
            // Several events can share a ledger position (one record holds
            // many), so a range of events may begin and end at the same
            // one; with no events it says nothing.
            if from.term > to.term || (from.term == to.term && from.position > to.position) {
                Some(SKIP_BACKWARDS)
            } else if from.term == to.term && from.position == to.position && *count == 0 {
                Some(SKIP_EMPTY)
            } else if let Some(next) = first.checked_add(*count) {
                // The anchor of the position after the range, by the rule
                // every position follows.
                match (next == 0, is_zero(anchor)) {
                    (true, false) => Some(ANCHOR_AT_ZERO),
                    (false, true) => Some(ZERO_ANCHOR),
                    _ => None,
                }
            } else {
                Some(SKIP_PAST_64_BITS)
            }
        }
        Entry::EventsBound {
            term,
            end: Some(BoundEnd { next, ledger }),
        } => {
            // The next event of a term that died halfway through its
            // catch-up can still come from an earlier term's ledger, never
            // from a later one.
            if next.term != *term {
                Some(BOUND_IN_ANOTHER_TERM)
            } else if ledger.term > *term {
                Some(BOUND_LEDGER_LATER)
            } else {
                None
            }
        }
        Entry::EventsErased { digests: [], .. } => Some(ERASED_NOTHING),
        _ => None,
    }
}

/// An entry that breaks a rule of the format, whatever its size.
const fn invalid(reason: &'static str) -> EncodeError {
    EncodeError {
        reason,
        sealing: false,
        invalid: true,
    }
}

fn over(reason: &'static str) -> EncodeError {
    EncodeError {
        reason,
        sealing: false,
        invalid: false,
    }
}

fn put_ledger_pos(out: &mut Vec<u8>, p: &LedgerPos) {
    put_varint(out, p.term);
    put_varint(out, p.position);
}

/// A position has one form: number 0 has the all-zero anchor, and only
/// number 0 has it.
fn put_event_pos(out: &mut Vec<u8>, p: &EventPos) -> Result<(), EncodeError> {
    if p.number == 0 && p.anchor != [0; 16] {
        return Err(invalid(ANCHOR_AT_ZERO));
    }
    if p.number != 0 && p.anchor == [0; 16] {
        return Err(invalid(ZERO_ANCHOR));
    }
    put_varint(out, p.term);
    put_varint(out, p.number);
    out.extend_from_slice(&p.anchor);
    Ok(())
}

fn put_scope(out: &mut Vec<u8>, scope: Scope) {
    match scope {
        Scope::Local => out.push(0),
        Scope::Key(id) => {
            out.push(1);
            put_varint(out, u64::from(id));
        }
    }
}

/// The four fields of `EventsKept`, which `SnapshotEnd` restates.
fn put_kept(out: &mut Vec<u8>, k: &Kept<'_>) -> Result<(), EncodeError> {
    if k.patterns.len() > PATTERNS_MAX {
        return Err(over("too many kept patterns"));
    }
    put_varint(out, k.patterns.len() as u64);
    for p in &k.patterns {
        put_bytes(out, p.as_bytes(), NAME_MAX, "kept pattern too long")?;
    }
    put_varint(out, k.max_age_ms);
    put_varint(out, k.max_bytes);
    match k.erase_by {
        None => out.push(0),
        Some(h) => {
            out.push(1);
            put_bytes(out, h.as_bytes(), NAME_MAX, "erase_by header name too long")?;
        }
    }
    Ok(())
}

/// Appends `entry`'s encoding to `out`. On error `out` may hold a partial
/// entry; callers truncate it back. It does not check that the record it
/// goes into has the format the entry needs ([`needs_format_3`]).
pub(crate) fn encode(
    entry: &Entry<'_>,
    out: &mut Vec<u8>,
    sealing: Sealing<'_>,
) -> Result<(), EncodeError> {
    if let Some(reason) = senseless(entry) {
        return Err(invalid(reason));
    }
    let tag = |t: u8, sealed: bool| if sealed { t | SEALED } else { t };
    match entry {
        Entry::Epoch { epoch } => {
            out.push(TAG_EPOCH);
            put_varint(out, u64::from(*epoch));
        }
        Entry::PipelineDefined {
            name,
            version,
            spec,
        } => {
            out.push(TAG_PIPELINE_DEFINED);
            put_bytes(out, name.as_bytes(), NAME_MAX, "pipeline name too long")?;
            put_varint(out, u64::from(*version));
            put_bytes(out, spec, BYTES_MAX, "pipeline spec too large")?;
        }
        Entry::PipelineDefinedBy {
            name,
            version,
            key_id,
            key_name,
        } => {
            out.push(TAG_PIPELINE_DEFINED_BY);
            put_bytes(out, name.as_bytes(), NAME_MAX, "pipeline name too long")?;
            put_varint(out, u64::from(*version));
            put_varint(out, u64::from(*key_id));
            put_bytes(out, key_name.as_bytes(), NAME_MAX, "key name too long")?;
        }
        Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
            sealed,
            restated,
        } => {
            let at = id.to_bytes();
            let t = if *restated {
                TAG_EVENT_RESTATED
            } else {
                TAG_EVENT_ACCEPTED
            };
            out.push(tag(t, *sealed));
            out.extend_from_slice(&at);
            put_varint(out, *at_ms);
            put_bytes(out, topic.as_bytes(), NAME_MAX, "topic too long")?;
            put_opt_field(
                out,
                *key,
                KEY_MAX,
                "dedupe key too long",
                *sealed,
                sealing,
                place(t, &at, 0, 1),
            )?;
            if headers.len() > HEADERS_MAX {
                return Err(EncodeError {
                    reason: "too many headers",
                    sealing: false,
                    invalid: false,
                });
            }
            put_varint(out, headers.len() as u64);
            for (i, h) in headers.iter().enumerate() {
                put_bytes(out, h.name.as_bytes(), NAME_MAX, "header name too long")?;
                let p = Place {
                    index: i as u16,
                    ..place(t, &at, 0, 2)
                };
                put_field(
                    out,
                    h.value,
                    KEY_MAX,
                    "header value too long",
                    *sealed,
                    sealing,
                    p,
                )?;
            }
            put_field(
                out,
                payload,
                BYTES_MAX,
                "payload too large",
                *sealed,
                sealing,
                place(t, &at, 0, 3),
            )?;
        }
        Entry::RunStarted {
            run,
            at_ms,
            pipeline,
            version,
            event,
        } => {
            out.push(TAG_RUN_STARTED);
            put_run(out, *run);
            put_varint(out, *at_ms);
            put_bytes(out, pipeline.as_bytes(), NAME_MAX, "pipeline name too long")?;
            put_varint(out, u64::from(*version));
            out.extend_from_slice(&event.to_bytes());
        }
        Entry::CronTick { pipeline, tick_ms } => {
            out.push(TAG_CRON_TICK);
            put_bytes(out, pipeline.as_bytes(), NAME_MAX, "pipeline name too long")?;
            put_varint(out, *tick_ms);
        }
        Entry::TaskStarted {
            run,
            step,
            attempt,
            token,
            worker,
            at_ms,
        } => {
            out.push(TAG_TASK_STARTED);
            put_step(out, *run, *step);
            put_varint(out, u64::from(*attempt));
            put_varint(out, token.get());
            put_varint(out, u64::from(*worker));
            put_varint(out, *at_ms);
        }
        Entry::EffectStarted { run, step, token } => {
            out.push(TAG_EFFECT_STARTED);
            put_step(out, *run, *step);
            put_varint(out, token.get());
        }
        Entry::Checkpoint {
            run,
            step,
            token,
            seq,
            state,
            sealed,
        } => {
            let at = run.to_bytes();
            out.push(tag(TAG_CHECKPOINT, *sealed));
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *seq);
            put_field(
                out,
                state,
                BYTES_MAX,
                "checkpoint too large",
                *sealed,
                sealing,
                place(TAG_CHECKPOINT, &at, *step, 1),
            )?;
        }
        Entry::SubtaskDone {
            run,
            step,
            token,
            name,
            output,
            sealed,
        } => {
            let at = run.to_bytes();
            out.push(tag(TAG_SUBTASK_DONE, *sealed));
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_bytes(out, name.as_bytes(), NAME_MAX, "sub-task name too long")?;
            let p = Place {
                name: name.as_bytes(),
                ..place(TAG_SUBTASK_DONE, &at, *step, 1)
            };
            put_field(
                out,
                output,
                BYTES_MAX,
                "sub-task output too large",
                *sealed,
                sealing,
                p,
            )?;
        }
        Entry::StepCompleted {
            run,
            step,
            token,
            at_ms,
            output,
            outbox,
            sealed,
        } => {
            let at = run.to_bytes();
            let t = TAG_STEP_COMPLETED;
            out.push(tag(t, *sealed));
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *at_ms);
            put_field(
                out,
                output,
                BYTES_MAX,
                "step output too large",
                *sealed,
                sealing,
                place(t, &at, *step, 1),
            )?;
            if outbox.len() > OUTBOX_MAX {
                return Err(EncodeError {
                    reason: "too many outbox entries",
                    sealing: false,
                    invalid: false,
                });
            }
            put_varint(out, outbox.len() as u64);
            for (i, o) in outbox.iter().enumerate() {
                out.push(o.kind.code());
                put_bytes(
                    out,
                    o.target.as_bytes(),
                    TARGET_MAX,
                    "outbox target too long",
                )?;
                let at_i = |field| Place {
                    index: i as u16,
                    ..place(t, &at, *step, field)
                };
                put_opt_field(
                    out,
                    o.key,
                    KEY_MAX,
                    "outbox key too long",
                    *sealed,
                    sealing,
                    at_i(2),
                )?;
                put_field(
                    out,
                    o.body,
                    BYTES_MAX,
                    "outbox body too large",
                    *sealed,
                    sealing,
                    at_i(3),
                )?;
            }
        }
        Entry::StepFailed {
            run,
            step,
            token,
            at_ms,
            reason,
            retry_at_ms,
        } => {
            out.push(TAG_STEP_FAILED);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *at_ms);
            put_bytes(
                out,
                reason.as_bytes(),
                REASON_MAX,
                "failure reason too long",
            )?;
            match retry_at_ms {
                None => out.push(0),
                Some(at) => {
                    out.push(1);
                    put_varint(out, *at);
                }
            }
        }
        Entry::StepSkipped { run, step } => {
            out.push(TAG_STEP_SKIPPED);
            put_step(out, *run, *step);
        }
        Entry::TaskFenced {
            run,
            step,
            token,
            verdict,
        } => {
            out.push(TAG_TASK_FENCED);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            out.push(verdict.code());
        }
        Entry::OutboxDone { run, step, index } => {
            out.push(TAG_OUTBOX_DONE);
            put_step(out, *run, *step);
            put_varint(out, u64::from(*index));
        }
        Entry::RunFinished {
            run,
            at_ms,
            end,
            reason,
        } => {
            out.push(TAG_RUN_FINISHED);
            put_run(out, *run);
            put_varint(out, *at_ms);
            out.push(end.code());
            put_bytes(out, reason.as_bytes(), REASON_MAX, "finish reason too long")?;
        }
        Entry::Compensating {
            run,
            at_ms,
            end,
            reason,
        } => {
            out.push(TAG_COMPENSATING);
            put_run(out, *run);
            put_varint(out, *at_ms);
            out.push(end.code());
            put_bytes(out, reason.as_bytes(), REASON_MAX, "finish reason too long")?;
        }
        Entry::CompensationDone {
            run,
            step,
            token,
            at_ms,
        } => {
            out.push(TAG_COMPENSATION_DONE);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *at_ms);
        }
        Entry::DeadLetterReplayed { run, new_run } => {
            out.push(TAG_DEAD_LETTER_REPLAYED);
            put_run(out, *run);
            put_run(out, *new_run);
        }
        Entry::DeadLetterDiscarded { run, actor } => {
            out.push(TAG_DEAD_LETTER_DISCARDED);
            put_run(out, *run);
            put_bytes(out, actor.as_bytes(), NAME_MAX, "actor name too long")?;
        }
        Entry::SnapshotBegin { epoch } => {
            out.push(TAG_SNAPSHOT_BEGIN);
            put_varint(out, u64::from(*epoch));
        }
        Entry::SnapshotEnd {
            begin,
            events: None,
        } => {
            out.push(TAG_SNAPSHOT_END);
            put_varint(out, *begin);
        }
        Entry::SnapshotEnd {
            begin,
            events: Some(SnapshotEvents { next, kept }),
        } => {
            out.push(TAG_SNAPSHOT_END_EVENTS);
            put_varint(out, *begin);
            put_event_pos(out, next)?;
            put_kept(out, kept)?;
        }
        Entry::EventsKept(kept) => {
            out.push(TAG_EVENTS_KEPT);
            put_kept(out, kept)?;
        }
        Entry::EventsStarted { id, secret } => {
            out.push(TAG_EVENTS_STARTED);
            out.extend_from_slice(id);
            out.extend_from_slice(&secret.0);
        }
        Entry::EventsBound { term, end } => {
            out.push(TAG_EVENTS_BOUND);
            put_varint(out, *term);
            match end {
                None => out.push(0),
                Some(BoundEnd { next, ledger }) => {
                    out.push(1);
                    put_event_pos(out, next)?;
                    put_ledger_pos(out, ledger);
                }
            }
        }
        Entry::SubscriberAt {
            scope,
            name,
            reader,
            position,
        } => {
            out.push(TAG_SUBSCRIBER_AT);
            put_scope(out, *scope);
            put_bytes(out, name.as_bytes(), NAME_MAX, "subscriber name too long")?;
            put_varint(out, u64::from(*reader));
            put_event_pos(out, position)?;
        }
        Entry::SubscriberRemoved { scope, name } => {
            out.push(TAG_SUBSCRIBER_REMOVED);
            put_scope(out, *scope);
            put_bytes(out, name.as_bytes(), NAME_MAX, "subscriber name too long")?;
        }
        Entry::EventsSkipped {
            from,
            to,
            first,
            count,
            anchor,
            reason,
            note,
            actor,
            at_ms,
        } => {
            if !reason.is_canonical() {
                return Err(invalid("a skip reason written as other with a known code"));
            }
            out.push(TAG_EVENTS_SKIPPED);
            put_ledger_pos(out, from);
            put_ledger_pos(out, to);
            put_varint(out, *first);
            put_varint(out, *count);
            out.extend_from_slice(anchor);
            out.push(reason.code());
            put_bytes(out, note.as_bytes(), REASON_MAX, "skip note too long")?;
            put_bytes(out, actor.as_bytes(), NAME_MAX, "actor name too long")?;
            put_varint(out, *at_ms);
        }
        Entry::EventsErased {
            header,
            digests,
            upto,
            actor,
            at_ms,
        } => {
            out.push(TAG_EVENTS_ERASED);
            put_bytes(
                out,
                header.as_bytes(),
                NAME_MAX,
                "erased header name too long",
            )?;
            if digests.len() > DIGESTS_MAX {
                return Err(over("too many digests"));
            }
            put_varint(out, digests.len() as u64);
            for d in *digests {
                out.extend_from_slice(d);
            }
            put_ledger_pos(out, upto);
            put_bytes(out, actor.as_bytes(), NAME_MAX, "actor name too long")?;
            put_varint(out, *at_ms);
        }
        Entry::DedupeKept {
            key,
            event,
            at_ms,
            runs,
            sealed,
        } => {
            let at = event.to_bytes();
            out.push(tag(TAG_DEDUPE_KEPT, *sealed));
            put_field(
                out,
                key,
                KEY_MAX,
                "dedupe key over its limit",
                *sealed,
                sealing,
                place(TAG_DEDUPE_KEPT, &at, 0, 1),
            )?;
            out.extend_from_slice(&event.to_bytes());
            put_varint(out, *at_ms);
            if runs.len() > RUNS_MAX {
                return Err(EncodeError {
                    reason: "too many runs for one dedupe key",
                    sealing: false,
                    invalid: false,
                });
            }
            put_varint(out, runs.len() as u64);
            for run in runs {
                put_run(out, *run);
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- decoding

pub(crate) struct Reader<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, at: 0 }
    }

    pub(crate) fn err<T>(&self, reason: &'static str) -> Result<T, DecodeError> {
        Err(DecodeError::Malformed {
            at: self.at,
            reason,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.at >= self.buf.len()
    }

    pub(crate) fn u8(&mut self) -> Result<u8, DecodeError> {
        match self.buf.get(self.at) {
            Some(b) => {
                self.at += 1;
                Ok(*b)
            }
            None => self.err("record ends inside an entry"),
        }
    }

    pub(crate) fn varint(&mut self) -> Result<u64, DecodeError> {
        let mut value: u64 = 0;
        for i in 0..10u32 {
            let b = self.u8()?;
            let low = u64::from(b & 0x7f);
            if i == 9 && b > 1 {
                return self.err("integer longer than 64 bits");
            }
            value |= low << (7 * i);
            if b & 0x80 == 0 {
                if b == 0 && i > 0 {
                    return self.err("integer not in its shortest form");
                }
                return Ok(value);
            }
        }
        self.err("integer longer than 64 bits")
    }

    pub(crate) fn u32(&mut self) -> Result<u32, DecodeError> {
        let v = self.varint()?;
        u32::try_from(v).or_else(|_| self.err("value above 32 bits"))
    }

    pub(crate) fn u16(&mut self) -> Result<u16, DecodeError> {
        let v = self.varint()?;
        u16::try_from(v).or_else(|_| self.err("value above 16 bits"))
    }

    pub(crate) fn fixed16(&mut self) -> Result<[u8; 16], DecodeError> {
        let end = self.at.checked_add(16).filter(|e| *e <= self.buf.len());
        match end {
            Some(end) => {
                let mut out = [0u8; 16];
                out.copy_from_slice(&self.buf[self.at..end]);
                self.at = end;
                Ok(out)
            }
            None => self.err("record ends inside an id"),
        }
    }

    pub(crate) fn bytes(
        &mut self,
        limit: usize,
        what: &'static str,
    ) -> Result<&'a [u8], DecodeError> {
        let len = self.varint()?;
        // Both checks before any slicing, so a hostile length costs nothing.
        let len = usize::try_from(len).ok().filter(|l| *l <= limit);
        let Some(len) = len else {
            return self.err(what);
        };
        let end = self.at.checked_add(len).filter(|e| *e <= self.buf.len());
        match end {
            Some(end) => {
                let out = &self.buf[self.at..end];
                self.at = end;
                Ok(out)
            }
            None => self.err("record ends inside a byte string"),
        }
    }

    pub(crate) fn str(&mut self, limit: usize, what: &'static str) -> Result<&'a str, DecodeError> {
        let at = self.at;
        let bytes = self.bytes(limit, what)?;
        std::str::from_utf8(bytes).map_err(|_| DecodeError::Malformed {
            at,
            reason: "text is not UTF-8",
        })
    }

    pub(crate) fn opt_bytes(
        &mut self,
        limit: usize,
        what: &'static str,
    ) -> Result<Option<&'a [u8]>, DecodeError> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.bytes(limit, what).map(Some),
            _ => self.err("bad presence flag"),
        }
    }

    fn run(&mut self) -> Result<RunId, DecodeError> {
        self.fixed16().map(RunId::from_bytes)
    }

    fn token(&mut self) -> Result<Token, DecodeError> {
        self.varint().map(Token::from_u64)
    }

    fn fixed32(&mut self) -> Result<[u8; 32], DecodeError> {
        let end = self.at.checked_add(32).filter(|e| *e <= self.buf.len());
        match end {
            Some(end) => {
                let mut out = [0u8; 32];
                out.copy_from_slice(&self.buf[self.at..end]);
                self.at = end;
                Ok(out)
            }
            None => self.err("record ends inside a secret"),
        }
    }

    fn ledger_pos(&mut self) -> Result<LedgerPos, DecodeError> {
        Ok(LedgerPos {
            term: self.varint()?,
            position: self.varint()?,
        })
    }

    fn event_pos(&mut self) -> Result<EventPos, DecodeError> {
        let term = self.varint()?;
        let number = self.varint()?;
        let at = self.at;
        let anchor = self.fixed16()?;
        if number == 0 && anchor != [0; 16] {
            return Err(DecodeError::Malformed {
                at,
                reason: ANCHOR_AT_ZERO,
            });
        }
        if number != 0 && anchor == [0; 16] {
            return Err(DecodeError::Malformed {
                at,
                reason: ZERO_ANCHOR,
            });
        }
        Ok(EventPos {
            term,
            number,
            anchor,
        })
    }

    fn scope(&mut self) -> Result<Scope, DecodeError> {
        match self.u8()? {
            0 => Ok(Scope::Local),
            1 => self.u32().map(Scope::Key),
            _ => self.err("bad presence flag"),
        }
    }

    fn opt_str(
        &mut self,
        limit: usize,
        what: &'static str,
    ) -> Result<Option<&'a str>, DecodeError> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.str(limit, what).map(Some),
            _ => self.err("bad presence flag"),
        }
    }

    fn kept(&mut self) -> Result<Kept<'a>, DecodeError> {
        // Each pattern takes at least its length's byte.
        let n = self.count(PATTERNS_MAX, 1, "too many kept patterns")?;
        let mut patterns = Vec::with_capacity(n);
        for _ in 0..n {
            patterns.push(self.str(NAME_MAX, "kept pattern too long")?);
        }
        Ok(Kept {
            patterns,
            max_age_ms: self.varint()?,
            max_bytes: self.varint()?,
            erase_by: self.opt_str(NAME_MAX, "erase_by header name too long")?,
        })
    }

    /// A count of 32-byte digests and the digests, borrowed from the record.
    fn digests(&mut self) -> Result<&'a [[u8; 32]], DecodeError> {
        let n = self.count(DIGESTS_MAX, 32, "too many digests")?;
        // `count` checked that the record holds them all.
        let end = self.at + n * 32;
        let Some(bytes) = self.buf.get(self.at..end) else {
            return self.err("record ends inside a digest");
        };
        self.at = end;
        Ok(bytes.as_chunks::<32>().0)
    }

    /// `EventAccepted`'s fields, as tag 3 and tag 31 both hold them.
    fn event(&mut self, sealed: bool, restated: bool) -> Result<Entry<'a>, DecodeError> {
        // A sealed field is its envelope: the limit grows by its overhead.
        let grow = if sealed { OVERHEAD } else { 0 };
        let id = EventId::from_bytes(self.fixed16()?);
        let at_ms = self.varint()?;
        let topic = self.str(NAME_MAX, "topic too long")?;
        let key = self.opt_bytes(KEY_MAX + grow, "dedupe key too long")?;
        let n = self.count(HEADERS_MAX, 2, "too many headers")?;
        let mut headers = Vec::with_capacity(n);
        for _ in 0..n {
            headers.push(Header {
                name: self.str(NAME_MAX, "header name too long")?,
                value: self.bytes(KEY_MAX + grow, "header value too long")?,
            });
        }
        let payload = self.bytes(BYTES_MAX + grow, "payload too large")?;
        Ok(Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
            sealed,
            restated,
        })
    }

    /// Reads the count of a list and checks it against its limit and against
    /// the bytes left (each item takes at least `min_item` bytes), so a hostile
    /// count cannot reserve memory the record does not back.
    pub(crate) fn count(
        &mut self,
        limit: usize,
        min_item: usize,
        what: &'static str,
    ) -> Result<usize, DecodeError> {
        let n = self.varint()?;
        let n = usize::try_from(n).ok().filter(|n| *n <= limit);
        let Some(n) = n else {
            return self.err(what);
        };
        let left = self.buf.len().saturating_sub(self.at);
        if n.saturating_mul(min_item) > left {
            return self.err("list longer than the record");
        }
        Ok(n)
    }
}

/// Decodes the entries of one record, in order.
pub(crate) struct Decoder<'a> {
    r: Reader<'a>,
    failed: bool,
    /// The record's format byte.
    version: u8,
}

impl<'a> Decoder<'a> {
    /// Starts decoding `record`, checking its format byte.
    pub(crate) fn new(record: &'a [u8]) -> Result<Self, DecodeError> {
        let mut r = Reader { buf: record, at: 0 };
        let version = r.u8()?;
        if !matches!(version, FORMAT_1 | FORMAT | FORMAT_3) {
            return Err(DecodeError::Unsupported { version });
        }
        Ok(Self {
            r,
            failed: false,
            version,
        })
    }

    fn entry(&mut self) -> Result<Entry<'a>, DecodeError> {
        let r = &mut self.r;
        let raw = r.u8()?;
        let sealed = raw & SEALED != 0;
        let tag = raw & !SEALED;
        // A sealed field is its envelope: the limit grows by its overhead.
        let grow = if sealed { OVERHEAD } else { 0 };
        if sealed
            && !matches!(
                tag,
                TAG_EVENT_ACCEPTED
                    | TAG_EVENT_RESTATED
                    | TAG_CHECKPOINT
                    | TAG_SUBTASK_DONE
                    | TAG_STEP_COMPLETED
                    | TAG_DEDUPE_KEPT
            )
        {
            return r.err("a sealed tag on an entry that seals nothing");
        }
        if self.version != FORMAT_3 && (TAG_EVENTS_KEPT..=TAG_SNAPSHOT_END_EVENTS).contains(&tag) {
            return r.err("a format 3 entry in a record of an older format");
        }
        let start = r.at - 1;
        let entry = match tag {
            TAG_EPOCH => Entry::Epoch { epoch: r.u32()? },
            TAG_PIPELINE_DEFINED => Entry::PipelineDefined {
                name: r.str(NAME_MAX, "pipeline name too long")?,
                version: r.u32()?,
                spec: r.bytes(BYTES_MAX, "pipeline spec too large")?,
            },
            TAG_PIPELINE_DEFINED_BY if self.version == FORMAT_1 => {
                return r.err("an entry format 1 does not have");
            }
            TAG_PIPELINE_DEFINED_BY => Entry::PipelineDefinedBy {
                name: r.str(NAME_MAX, "pipeline name too long")?,
                version: r.u32()?,
                key_id: r.u32()?,
                key_name: r.str(NAME_MAX, "key name too long")?,
            },
            TAG_EVENT_ACCEPTED => r.event(sealed, false)?,
            TAG_EVENT_RESTATED => r.event(sealed, true)?,
            TAG_RUN_STARTED => Entry::RunStarted {
                run: r.run()?,
                at_ms: r.varint()?,
                pipeline: r.str(NAME_MAX, "pipeline name too long")?,
                version: r.u32()?,
                event: EventId::from_bytes(r.fixed16()?),
            },
            TAG_CRON_TICK => Entry::CronTick {
                pipeline: r.str(NAME_MAX, "pipeline name too long")?,
                tick_ms: r.varint()?,
            },
            TAG_TASK_STARTED => Entry::TaskStarted {
                run: r.run()?,
                step: r.u16()?,
                attempt: r.u32()?,
                token: r.token()?,
                worker: r.u32()?,
                at_ms: r.varint()?,
            },
            TAG_EFFECT_STARTED => Entry::EffectStarted {
                run: r.run()?,
                step: r.u16()?,
                token: r.token()?,
            },
            TAG_CHECKPOINT => Entry::Checkpoint {
                run: r.run()?,
                step: r.u16()?,
                token: r.token()?,
                seq: r.varint()?,
                state: r.bytes(BYTES_MAX + grow, "checkpoint too large")?,
                sealed,
            },
            TAG_SUBTASK_DONE => Entry::SubtaskDone {
                run: r.run()?,
                step: r.u16()?,
                token: r.token()?,
                name: r.str(NAME_MAX, "sub-task name too long")?,
                output: r.bytes(BYTES_MAX + grow, "sub-task output too large")?,
                sealed,
            },
            TAG_STEP_COMPLETED => {
                let run = r.run()?;
                let step = r.u16()?;
                let token = r.token()?;
                let at_ms = r.varint()?;
                let output = r.bytes(BYTES_MAX + grow, "step output too large")?;
                let n = r.count(OUTBOX_MAX, 4, "too many outbox entries")?;
                let mut outbox = Vec::with_capacity(n);
                for _ in 0..n {
                    let code = r.u8()?;
                    let Some(kind) = OutboxKind::from_code(code) else {
                        return r.err("unknown outbox kind");
                    };
                    outbox.push(Outbox {
                        kind,
                        target: r.str(TARGET_MAX, "outbox target too long")?,
                        key: r.opt_bytes(KEY_MAX + grow, "outbox key too long")?,
                        body: r.bytes(BYTES_MAX + grow, "outbox body too large")?,
                    });
                }
                Entry::StepCompleted {
                    run,
                    step,
                    token,
                    at_ms,
                    output,
                    outbox,
                    sealed,
                }
            }
            TAG_STEP_FAILED => {
                let run = r.run()?;
                let step = r.u16()?;
                let token = r.token()?;
                let at_ms = r.varint()?;
                let reason = r.str(REASON_MAX, "failure reason too long")?;
                let retry_at_ms = match r.u8()? {
                    0 => None,
                    1 => Some(r.varint()?),
                    _ => return r.err("bad presence flag"),
                };
                Entry::StepFailed {
                    run,
                    step,
                    token,
                    at_ms,
                    reason,
                    retry_at_ms,
                }
            }
            TAG_STEP_SKIPPED => Entry::StepSkipped {
                run: r.run()?,
                step: r.u16()?,
            },
            TAG_TASK_FENCED => {
                let run = r.run()?;
                let step = r.u16()?;
                let token = r.token()?;
                let Some(verdict) = Verdict::from_code(r.u8()?) else {
                    return r.err("unknown verdict");
                };
                Entry::TaskFenced {
                    run,
                    step,
                    token,
                    verdict,
                }
            }
            TAG_OUTBOX_DONE => Entry::OutboxDone {
                run: r.run()?,
                step: r.u16()?,
                index: r.u16()?,
            },
            TAG_RUN_FINISHED => {
                let run = r.run()?;
                let at_ms = r.varint()?;
                let Some(end) = RunEnd::from_code(r.u8()?) else {
                    return r.err("unknown run end");
                };
                let reason = r.str(REASON_MAX, "finish reason too long")?;
                Entry::RunFinished {
                    run,
                    at_ms,
                    end,
                    reason,
                }
            }
            TAG_COMPENSATING => {
                let run = r.run()?;
                let at_ms = r.varint()?;
                let Some(end) = RunEnd::from_code(r.u8()?) else {
                    return r.err("unknown run end");
                };
                let reason = r.str(REASON_MAX, "finish reason too long")?;
                Entry::Compensating {
                    run,
                    at_ms,
                    end,
                    reason,
                }
            }
            TAG_COMPENSATION_DONE => Entry::CompensationDone {
                run: r.run()?,
                step: r.u16()?,
                token: r.token()?,
                at_ms: r.varint()?,
            },
            TAG_DEAD_LETTER_REPLAYED => Entry::DeadLetterReplayed {
                run: r.run()?,
                new_run: r.run()?,
            },
            TAG_DEAD_LETTER_DISCARDED => Entry::DeadLetterDiscarded {
                run: r.run()?,
                actor: r.str(NAME_MAX, "actor name too long")?,
            },
            TAG_SNAPSHOT_BEGIN => Entry::SnapshotBegin { epoch: r.u32()? },
            TAG_SNAPSHOT_END => Entry::SnapshotEnd {
                begin: r.varint()?,
                events: None,
            },
            TAG_SNAPSHOT_END_EVENTS => Entry::SnapshotEnd {
                begin: r.varint()?,
                events: Some(SnapshotEvents {
                    next: r.event_pos()?,
                    kept: r.kept()?,
                }),
            },
            TAG_EVENTS_KEPT => Entry::EventsKept(r.kept()?),
            TAG_EVENTS_STARTED => Entry::EventsStarted {
                id: r.fixed16()?,
                secret: LogSecret(r.fixed32()?),
            },
            TAG_EVENTS_BOUND => {
                let term = r.varint()?;
                let end = match r.u8()? {
                    0 => None,
                    1 => Some(BoundEnd {
                        next: r.event_pos()?,
                        ledger: r.ledger_pos()?,
                    }),
                    _ => return r.err("bad presence flag"),
                };
                Entry::EventsBound { term, end }
            }
            TAG_SUBSCRIBER_AT => Entry::SubscriberAt {
                scope: r.scope()?,
                name: r.str(NAME_MAX, "subscriber name too long")?,
                reader: r.u16()?,
                position: r.event_pos()?,
            },
            TAG_SUBSCRIBER_REMOVED => Entry::SubscriberRemoved {
                scope: r.scope()?,
                name: r.str(NAME_MAX, "subscriber name too long")?,
            },
            TAG_EVENTS_SKIPPED => Entry::EventsSkipped {
                from: r.ledger_pos()?,
                to: r.ledger_pos()?,
                first: r.varint()?,
                count: r.varint()?,
                anchor: r.fixed16()?,
                reason: SkipReason::from_code(r.u8()?),
                note: r.str(REASON_MAX, "skip note too long")?,
                actor: r.str(NAME_MAX, "actor name too long")?,
                at_ms: r.varint()?,
            },
            TAG_EVENTS_ERASED => Entry::EventsErased {
                header: r.str(NAME_MAX, "erased header name too long")?,
                digests: r.digests()?,
                upto: r.ledger_pos()?,
                actor: r.str(NAME_MAX, "actor name too long")?,
                at_ms: r.varint()?,
            },
            TAG_DEDUPE_KEPT => {
                let key = r.bytes(KEY_MAX + grow, "dedupe key over its limit")?;
                let event = EventId::from_bytes(r.fixed16()?);
                let at_ms = r.varint()?;
                let n = r.count(RUNS_MAX, 16, "too many runs for one dedupe key")?;
                let mut runs = Vec::with_capacity(n);
                for _ in 0..n {
                    runs.push(r.run()?);
                }
                Entry::DedupeKept {
                    key,
                    event,
                    at_ms,
                    runs,
                    sealed,
                }
            }
            _ => return r.err("unknown entry tag"),
        };
        // Refused at the entry's tag: no single field is wrong.
        if let Some(reason) = senseless(&entry) {
            return Err(DecodeError::Malformed { at: start, reason });
        }
        Ok(entry)
    }
}

impl<'a> Iterator for Decoder<'a> {
    type Item = Result<Entry<'a>, DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.r.is_empty() {
            return None;
        }
        let item = self.entry();
        if item.is_err() {
            self.failed = true;
        }
        Some(item)
    }
}

/// Decodes a whole record into a list, for tests and the fuzz target.
#[cfg(any(test, fuzzing))]
pub(crate) fn decode_all(record: &[u8]) -> Result<Vec<Entry<'_>>, DecodeError> {
    Decoder::new(record)?.collect()
}

/// Encodes `entries` as one record in the format the committer would give
/// it, for tests.
#[cfg(test)]
pub(crate) fn encode_record(entries: &[Entry<'_>]) -> Result<Vec<u8>, EncodeError> {
    encode_record_in(record_format(entries), entries)
}

/// Encodes `entries` as one record of `format`, whatever they need.
#[cfg(any(test, fuzzing))]
pub(crate) fn encode_record_in(format: u8, entries: &[Entry<'_>]) -> Result<Vec<u8>, EncodeError> {
    let mut out = vec![format];
    for e in entries {
        encode(e, &mut out, Sealing::Verbatim)?;
    }
    Ok(out)
}

pub(crate) fn is_sealed(e: &Entry<'_>) -> bool {
    matches!(
        e,
        Entry::EventAccepted { sealed: true, .. }
            | Entry::Checkpoint { sealed: true, .. }
            | Entry::SubtaskDone { sealed: true, .. }
            | Entry::StepCompleted { sealed: true, .. }
            | Entry::DedupeKept { sealed: true, .. }
    )
}

/// `record` with every sealed entry opened: itself when nothing in it is
/// sealed, otherwise the same entries in plaintext. A field that does not
/// open is an error, never passed on as it is: with no seal key, or one
/// the envelope does not name, `Sealed(UnknownKey)`. Replay opens entry by
/// entry ([`open_entry`]); this is for the tests and the fuzz target.
#[cfg(any(test, fuzzing))]
pub(crate) fn open_record<'r>(
    record: &'r [u8],
    sealer: Option<&Sealer>,
) -> Result<Cow<'r, [u8]>, DecodeError> {
    let entries: Vec<Entry<'_>> = Decoder::new(record)?.collect::<Result<_, _>>()?;
    if !entries.iter().any(is_sealed) {
        return Ok(Cow::Borrowed(record));
    }
    let mut out = vec![record_format(&entries)];
    for e in &entries {
        open_entry(e, sealer, &mut out)?;
    }
    Ok(Cow::Owned(out))
}

/// Appends `e` to `out` in plaintext, opening its sealed fields.
pub(crate) fn open_entry(
    e: &Entry<'_>,
    sealer: Option<&Sealer>,
    out: &mut Vec<u8>,
) -> Result<(), DecodeError> {
    let plain = |p: Place<'_>, bytes: &[u8]| -> Result<crate::seal::Plain, DecodeError> {
        match sealer {
            Some(s) => s.open(&p, bytes).map_err(DecodeError::Sealed),
            None => Err(DecodeError::Sealed(match crate::seal::key_id(bytes) {
                Some(id) => OpenFailure::UnknownKey(id),
                None => OpenFailure::NotAnEnvelope,
            })),
        }
    };
    let bad = |_| DecodeError::Malformed {
        at: 0,
        reason: "an opened entry does not encode",
    };
    match e {
        Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
            sealed: true,
            restated,
        } => {
            let at = id.to_bytes();
            let t = if *restated {
                TAG_EVENT_RESTATED
            } else {
                TAG_EVENT_ACCEPTED
            };
            let key = key.map(|k| plain(place(t, &at, 0, 1), k)).transpose()?;
            let values = headers
                .iter()
                .enumerate()
                .map(|(i, h)| {
                    let p = Place {
                        index: i as u16,
                        ..place(t, &at, 0, 2)
                    };
                    plain(p, h.value)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let payload = plain(place(t, &at, 0, 3), payload)?;
            let entry = Entry::EventAccepted {
                id: *id,
                at_ms: *at_ms,
                topic,
                key: key.as_ref().map(|k| &k[..]),
                headers: headers
                    .iter()
                    .zip(&values)
                    .map(|(h, v)| Header {
                        name: h.name,
                        value: v,
                    })
                    .collect(),
                payload: &payload,
                sealed: false,
                restated: *restated,
            };
            encode(&entry, out, Sealing::Off).map_err(bad)
        }
        Entry::Checkpoint {
            run,
            step,
            token,
            seq,
            state,
            sealed: true,
        } => {
            let at = run.to_bytes();
            let state = plain(place(TAG_CHECKPOINT, &at, *step, 1), state)?;
            let entry = Entry::Checkpoint {
                run: *run,
                step: *step,
                token: *token,
                seq: *seq,
                state: &state,
                sealed: false,
            };
            encode(&entry, out, Sealing::Off).map_err(bad)
        }
        Entry::SubtaskDone {
            run,
            step,
            token,
            name,
            output,
            sealed: true,
        } => {
            let at = run.to_bytes();
            let p = Place {
                name: name.as_bytes(),
                ..place(TAG_SUBTASK_DONE, &at, *step, 1)
            };
            let output = plain(p, output)?;
            let entry = Entry::SubtaskDone {
                run: *run,
                step: *step,
                token: *token,
                name,
                output: &output,
                sealed: false,
            };
            encode(&entry, out, Sealing::Off).map_err(bad)
        }
        Entry::StepCompleted {
            run,
            step,
            token,
            at_ms,
            output,
            outbox,
            sealed: true,
        } => {
            let at = run.to_bytes();
            let t = TAG_STEP_COMPLETED;
            let output = plain(place(t, &at, *step, 1), output)?;
            let mut opened = Vec::with_capacity(outbox.len());
            for (i, o) in outbox.iter().enumerate() {
                let at_i = |field| Place {
                    index: i as u16,
                    ..place(t, &at, *step, field)
                };
                let key = o.key.map(|k| plain(at_i(2), k)).transpose()?;
                opened.push((key, plain(at_i(3), o.body)?));
            }
            let entry = Entry::StepCompleted {
                run: *run,
                step: *step,
                token: *token,
                at_ms: *at_ms,
                output: &output,
                outbox: outbox
                    .iter()
                    .zip(&opened)
                    .map(|(o, (key, body))| Outbox {
                        kind: o.kind,
                        target: o.target,
                        key: key.as_ref().map(|k| &k[..]),
                        body,
                    })
                    .collect(),
                sealed: false,
            };
            encode(&entry, out, Sealing::Off).map_err(bad)
        }
        Entry::DedupeKept {
            key,
            event,
            at_ms,
            runs,
            sealed: true,
        } => {
            let at = event.to_bytes();
            let key = plain(place(TAG_DEDUPE_KEPT, &at, 0, 1), key)?;
            let entry = Entry::DedupeKept {
                key: &key,
                event: *event,
                at_ms: *at_ms,
                runs: runs.clone(),
                sealed: false,
            };
            encode(&entry, out, Sealing::Off).map_err(bad)
        }
        other => encode(other, out, Sealing::Off).map_err(bad),
    }
}

/// The fuzz target's body: decoding never panics, and whatever decodes
/// encodes back to the same bytes after the format byte (the format has one
/// form per value; an unknown skip reason is written back with its number).
/// No record decodes to entries that need a newer format than its own.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    let Ok(entries) = decode_all(data) else {
        return Ok(());
    };
    let Some((&format, rest)) = data.split_first() else {
        return Err("an empty record decoded".into());
    };
    if record_format(&entries) > format.max(FORMAT) {
        return Err("a record holds an entry its format does not have".into());
    }
    let again = encode_record_in(format, &entries)
        .map_err(|e| format!("decoded entries do not encode: {}", e.reason))?;
    if again.get(1..) != Some(rest) {
        return Err("decode then encode changed the bytes".into());
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use proptest::prelude::*;

    use super::*;

    fn leak_str(s: String) -> &'static str {
        Box::leak(s.into_boxed_str())
    }

    fn leak_bytes(b: Vec<u8>) -> &'static [u8] {
        Box::leak(b.into_boxed_slice())
    }

    fn name() -> impl Strategy<Value = &'static str> {
        "[a-z0-9_.-]{0,40}".prop_map(leak_str)
    }

    fn bytes(max: usize) -> impl Strategy<Value = &'static [u8]> {
        prop::collection::vec(any::<u8>(), 0..max).prop_map(leak_bytes)
    }

    fn run() -> impl Strategy<Value = RunId> {
        any::<[u8; 16]>().prop_map(RunId::from_bytes)
    }

    fn token() -> impl Strategy<Value = Token> {
        any::<u64>().prop_map(Token::from_u64)
    }

    fn outbox() -> impl Strategy<Value = Outbox<'static>> {
        (1u8..=5, name(), prop::option::of(bytes(8)), bytes(32)).prop_map(
            |(k, target, key, body)| Outbox {
                kind: OutboxKind::from_code(k).unwrap_or(OutboxKind::Emit),
                target,
                key,
                body,
            },
        )
    }

    fn ledger_pos() -> impl Strategy<Value = LedgerPos> {
        (any::<u64>(), any::<u64>()).prop_map(|(term, position)| LedgerPos { term, position })
    }

    /// Any position, number 0 often, with the all-zero anchor that number
    /// 0 must have and no other number may have.
    fn event_pos() -> impl Strategy<Value = EventPos> {
        (
            any::<u64>(),
            prop_oneof![Just(0u64), any::<u64>()],
            any::<[u8; 16]>(),
        )
            .prop_map(|(term, number, mut anchor)| {
                if number == 0 {
                    anchor = [0; 16];
                } else if anchor == [0; 16] {
                    anchor[15] = 1;
                }
                EventPos {
                    term,
                    number,
                    anchor,
                }
            })
    }

    fn scope() -> impl Strategy<Value = Scope> {
        prop_oneof![Just(Scope::Local), any::<u32>().prop_map(Scope::Key)]
    }

    fn kept() -> impl Strategy<Value = Kept<'static>> {
        (
            prop::collection::vec(name(), 0..4),
            any::<u64>(),
            any::<u64>(),
            prop::option::of(name()),
        )
            .prop_map(|(patterns, max_age_ms, max_bytes, erase_by)| Kept {
                patterns,
                max_age_ms,
                max_bytes,
                erase_by,
            })
    }

    /// At least one digest: an erasure with none is refused.
    fn digests(max: usize) -> impl Strategy<Value = &'static [[u8; 32]]> {
        prop::collection::vec(any::<[u8; 32]>(), 1..max)
            .prop_map(|v| &*Box::leak(v.into_boxed_slice()))
    }

    /// Any entry, with small fields.
    pub(crate) fn entry() -> impl Strategy<Value = Entry<'static>> {
        prop_oneof![
            any::<u32>().prop_map(|epoch| Entry::Epoch { epoch }),
            (name(), any::<u32>(), bytes(64)).prop_map(|(name, version, spec)| {
                Entry::PipelineDefined {
                    name,
                    version,
                    spec,
                }
            }),
            (
                any::<[u8; 16]>(),
                any::<u64>(),
                name(),
                prop::option::of(bytes(16)),
                prop::collection::vec((name(), bytes(8)), 0..4),
                bytes(64),
                any::<bool>()
            )
                .prop_map(|(id, at_ms, topic, key, h, payload, restated)| {
                    Entry::EventAccepted {
                        id: EventId::from_bytes(id),
                        at_ms,
                        topic,
                        key,
                        headers: h
                            .into_iter()
                            .map(|(name, value)| Header { name, value })
                            .collect(),
                        payload,
                        sealed: false,
                        restated,
                    }
                }),
            (run(), any::<u64>(), name(), any::<u32>(), any::<[u8; 16]>()).prop_map(
                |(run, at_ms, pipeline, version, e)| Entry::RunStarted {
                    run,
                    at_ms,
                    pipeline,
                    version,
                    event: EventId::from_bytes(e)
                }
            ),
            (name(), any::<u64>())
                .prop_map(|(pipeline, tick_ms)| Entry::CronTick { pipeline, tick_ms }),
            (name(), any::<u32>(), any::<u32>(), name()).prop_map(
                |(name, version, key_id, key_name)| Entry::PipelineDefinedBy {
                    name,
                    version,
                    key_id,
                    key_name,
                }
            ),
            (
                run(),
                any::<u16>(),
                any::<u32>(),
                token(),
                any::<u32>(),
                any::<u64>()
            )
                .prop_map(|(run, step, attempt, token, worker, at_ms)| {
                    Entry::TaskStarted {
                        run,
                        step,
                        attempt,
                        token,
                        worker,
                        at_ms,
                    }
                }),
            (run(), any::<u16>(), token()).prop_map(|(run, step, token)| Entry::EffectStarted {
                run,
                step,
                token
            }),
            (run(), any::<u16>(), token(), any::<u64>(), bytes(64)).prop_map(
                |(run, step, token, seq, state)| Entry::Checkpoint {
                    run,
                    step,
                    token,
                    seq,
                    state,
                    sealed: false,
                }
            ),
            (run(), any::<u16>(), token(), name(), bytes(64)).prop_map(
                |(run, step, token, name, output)| Entry::SubtaskDone {
                    run,
                    step,
                    token,
                    name,
                    output,
                    sealed: false,
                }
            ),
            (
                run(),
                any::<u16>(),
                token(),
                any::<u64>(),
                bytes(64),
                prop::collection::vec(outbox(), 0..4)
            )
                .prop_map(|(run, step, token, at_ms, output, outbox)| {
                    Entry::StepCompleted {
                        run,
                        step,
                        token,
                        at_ms,
                        output,
                        outbox,
                        sealed: false,
                    }
                }),
            (
                run(),
                any::<u16>(),
                token(),
                any::<u64>(),
                name(),
                prop::option::of(any::<u64>())
            )
                .prop_map(|(run, step, token, at_ms, reason, retry_at_ms)| {
                    Entry::StepFailed {
                        run,
                        step,
                        token,
                        at_ms,
                        reason,
                        retry_at_ms,
                    }
                }),
            (run(), any::<u16>()).prop_map(|(run, step)| Entry::StepSkipped { run, step }),
            (run(), any::<u16>(), token(), 1u8..=7).prop_map(|(run, step, token, v)| {
                Entry::TaskFenced {
                    run,
                    step,
                    token,
                    verdict: Verdict::from_code(v).unwrap_or(Verdict::Frozen),
                }
            }),
            (run(), any::<u16>(), any::<u16>()).prop_map(|(run, step, index)| Entry::OutboxDone {
                run,
                step,
                index
            }),
            (run(), any::<u64>(), 1u8..=7, name()).prop_map(|(run, at_ms, e, reason)| {
                Entry::RunFinished {
                    run,
                    at_ms,
                    end: RunEnd::from_code(e).unwrap_or(RunEnd::Completed),
                    reason,
                }
            }),
            (run(), any::<u64>(), 1u8..=7, name()).prop_map(|(run, at_ms, e, reason)| {
                Entry::Compensating {
                    run,
                    at_ms,
                    end: RunEnd::from_code(e).unwrap_or(RunEnd::Compensated),
                    reason,
                }
            }),
            (run(), any::<u16>(), token(), any::<u64>()).prop_map(|(run, step, token, at_ms)| {
                Entry::CompensationDone {
                    run,
                    step,
                    token,
                    at_ms,
                }
            }),
            (run(), run()).prop_map(|(run, new_run)| Entry::DeadLetterReplayed { run, new_run }),
            (run(), name()).prop_map(|(run, actor)| Entry::DeadLetterDiscarded { run, actor }),
            any::<u32>().prop_map(|epoch| Entry::SnapshotBegin { epoch }),
            (any::<u64>(), prop::option::of((event_pos(), kept()))).prop_map(|(begin, events)| {
                Entry::SnapshotEnd {
                    begin,
                    events: events.map(|(next, kept)| SnapshotEvents { next, kept }),
                }
            }),
            kept().prop_map(Entry::EventsKept),
            (any::<[u8; 16]>(), any::<[u8; 32]>()).prop_map(|(id, s)| Entry::EventsStarted {
                id,
                secret: LogSecret(s),
            }),
            // An end's next position in the bound's own term, its ledger
            // position in that term or an earlier one.
            (
                any::<u64>(),
                prop::option::of((event_pos(), any::<u64>(), any::<u64>()))
            )
                .prop_map(|(term, end)| Entry::EventsBound {
                    term,
                    end: end.map(|(next, ledger_term, position)| BoundEnd {
                        next: EventPos { term, ..next },
                        ledger: LedgerPos {
                            term: ledger_term.min(term),
                            position,
                        },
                    }),
                }),
            (scope(), name(), any::<u16>(), event_pos()).prop_map(
                |(scope, name, reader, position)| Entry::SubscriberAt {
                    scope,
                    name,
                    reader,
                    position,
                }
            ),
            (scope(), name()).prop_map(|(scope, name)| Entry::SubscriberRemoved { scope, name }),
            // A range that ends after it begins, and numbers within 64 bits.
            (
                ledger_pos(),
                ledger_pos(),
                any::<u64>(),
                any::<u64>(),
                any::<u8>(),
                name(),
                name(),
                any::<u64>()
            )
                .prop_filter(
                    "a range of no events at one position",
                    |(a, b, first, count, ..)| { a != b || (*count > 0 && *first < u64::MAX) }
                )
                .prop_map(|(a, b, first, count, code, note, actor, at_ms)| {
                    let (from, to) = if (a.term, a.position) < (b.term, b.position) {
                        (a, b)
                    } else {
                        (b, a)
                    };
                    let count = count.min(u64::MAX - first);
                    // Any anchor that is not zero, from the numbers.
                    let mut anchor = (first ^ count.rotate_left(17) | 1).to_be_bytes().repeat(2);
                    if first + count == 0 {
                        anchor.fill(0);
                    }
                    Entry::EventsSkipped {
                        from,
                        to,
                        first,
                        count,
                        anchor: anchor.try_into().unwrap_or([1; 16]),
                        reason: SkipReason::from_code(code),
                        note,
                        actor,
                        at_ms,
                    }
                }),
            (name(), digests(4), ledger_pos(), name(), any::<u64>()).prop_map(
                |(header, digests, upto, actor, at_ms)| Entry::EventsErased {
                    header,
                    digests,
                    upto,
                    actor,
                    at_ms,
                }
            ),
            (
                bytes(16),
                any::<[u8; 16]>(),
                any::<u64>(),
                prop::collection::vec(run(), 0..4)
            )
                .prop_map(|(key, e, at_ms, runs)| Entry::DedupeKept {
                    key,
                    event: EventId::from_bytes(e),
                    at_ms,
                    runs,
                    sealed: false,
                }),
        ]
    }

    proptest! {
        #[test]
        fn test_codec_round_trips_any_entries(entries in prop::collection::vec(entry(), 0..16)) {
            let record = encode_record(&entries).map_err(|e| TestCaseError::fail(e.reason))?;
            let back = decode_all(&record).map_err(|e| TestCaseError::fail(e.describe()))?;
            prop_assert_eq!(&back, &entries);
            prop_assert!(fuzz_check(&record).is_ok());
        }

        #[test]
        fn test_codec_truncated_record_never_decodes_whole(entries in prop::collection::vec(entry(), 1..6), cut in any::<prop::sample::Index>()) {
            let record = encode_record(&entries).map_err(|e| TestCaseError::fail(e.reason))?;
            let at = 1 + cut.index(record.len() - 1);
            // A strict prefix either fails or decodes to fewer or different entries.
            if let Ok(back) = decode_all(&record[..at]) {
                prop_assert_ne!(back, entries);
            }
        }

        #[test]
        fn test_codec_random_bytes_never_panic(data in prop::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_all(&data);
            prop_assert!(fuzz_check(&data).is_ok());
        }
    }

    #[test]
    fn test_codec_empty_record_is_refused_and_bare_version_is_empty() {
        assert!(matches!(
            Decoder::new(&[]),
            Err(DecodeError::Malformed { .. })
        ));
        assert_eq!(decode_all(&[FORMAT]), Ok(vec![]));
        assert_eq!(
            decode_all(&[9]).err(),
            Some(DecodeError::Unsupported { version: 9 })
        );
    }

    #[test]
    fn test_codec_unknown_tag_is_refused() {
        let err = decode_all(&[FORMAT, 0]).err();
        assert!(matches!(
            err,
            Some(DecodeError::Malformed {
                reason: "unknown entry tag",
                ..
            })
        ));
        let err = decode_all(&[FORMAT, 200]).err();
        assert!(matches!(err, Some(DecodeError::Malformed { .. })));
    }

    #[test]
    fn test_codec_non_minimal_varint_is_refused() {
        // Epoch 1 written as two bytes (0x81 0x00).
        let err = decode_all(&[FORMAT, TAG_EPOCH, 0x81, 0x00]).err();
        assert!(matches!(
            err,
            Some(DecodeError::Malformed {
                reason: "integer not in its shortest form",
                ..
            })
        ));
    }

    #[test]
    fn test_codec_overlong_varint_is_refused() {
        let mut rec = vec![FORMAT, TAG_SNAPSHOT_END];
        rec.extend_from_slice(&[0xff; 9]);
        rec.push(0x02);
        assert!(decode_all(&rec).is_err());
        let mut rec = vec![FORMAT, TAG_SNAPSHOT_END];
        rec.extend_from_slice(&[0xff; 9]);
        rec.push(0x01);
        assert_eq!(
            decode_all(&rec),
            Ok(vec![Entry::SnapshotEnd {
                begin: u64::MAX,
                events: None
            }])
        );
        let mut rec = vec![FORMAT, TAG_SNAPSHOT_END];
        rec.extend_from_slice(&[0x80; 11]);
        assert!(decode_all(&rec).is_err());
    }

    #[test]
    fn test_codec_epoch_above_32_bits_is_refused() {
        let mut rec = vec![FORMAT, TAG_EPOCH];
        put_varint(&mut rec, u64::from(u32::MAX) + 1);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "value above 32 bits",
                ..
            })
        ));
    }

    #[test]
    fn test_codec_hostile_length_is_refused_before_allocation() {
        // A payload length of 2^40 in a 30-byte record.
        let mut rec = vec![FORMAT, TAG_PIPELINE_DEFINED, 1, b'p', 1];
        put_varint(&mut rec, 1 << 40);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "pipeline spec too large",
                ..
            })
        ));
        // A length within the limit but past the end of the record.
        let mut rec = vec![FORMAT, TAG_PIPELINE_DEFINED, 1, b'p', 1];
        put_varint(&mut rec, 1000);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "record ends inside a byte string",
                ..
            })
        ));
    }

    #[test]
    fn test_codec_hostile_header_count_is_refused() {
        let mut rec = vec![FORMAT, TAG_EVENT_ACCEPTED];
        rec.extend_from_slice(&[0; 16]);
        rec.push(0); // at_ms
        rec.push(0); // empty topic
        rec.push(0); // no key
        put_varint(&mut rec, 64); // within the limit, but the record is too short
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "list longer than the record",
                ..
            })
        ));
        let mut rec2 = rec.clone();
        rec2.truncate(rec.len() - 1);
        put_varint(&mut rec2, 65);
        assert!(matches!(
            decode_all(&rec2).err(),
            Some(DecodeError::Malformed {
                reason: "too many headers",
                ..
            })
        ));
    }

    #[test]
    fn test_codec_bad_utf8_and_bad_codes_are_refused() {
        let rec = [FORMAT, TAG_CRON_TICK, 1, 0xff, 0];
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "text is not UTF-8",
                ..
            })
        ));
        let mut rec = vec![FORMAT, TAG_TASK_FENCED];
        rec.extend_from_slice(&[0; 16]);
        rec.extend_from_slice(&[0, 0, 99]);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "unknown verdict",
                ..
            })
        ));
        let mut rec = vec![FORMAT, TAG_RUN_FINISHED];
        rec.extend_from_slice(&[0; 16]);
        rec.extend_from_slice(&[0, 0, 0]);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "unknown run end",
                ..
            })
        ));
        let mut rec = vec![FORMAT, TAG_STEP_FAILED];
        rec.extend_from_slice(&[0; 16]);
        rec.extend_from_slice(&[0, 0, 0, 0, 2]);
        assert!(matches!(
            decode_all(&rec).err(),
            Some(DecodeError::Malformed {
                reason: "bad presence flag",
                ..
            })
        ));
    }

    #[test]
    fn test_codec_encode_refuses_over_limit_fields() {
        let long = "x".repeat(NAME_MAX + 1);
        let e = Entry::CronTick {
            pipeline: &long,
            tick_ms: 0,
        };
        assert_eq!(
            encode_record(&[e]).err(),
            Some(EncodeError {
                reason: "pipeline name too long",
                sealing: false,
                invalid: false,
            })
        );
        let headers = vec![
            Header {
                name: "h",
                value: b""
            };
            HEADERS_MAX + 1
        ];
        let e = Entry::EventAccepted {
            id: EventId::from_bytes([0; 16]),
            at_ms: 0,
            topic: "t",
            key: None,
            headers,
            payload: b"",
            sealed: false,
            restated: false,
        };
        assert_eq!(
            encode_record(&[e]).err(),
            Some(EncodeError {
                reason: "too many headers",
                sealing: false,
                invalid: false,
            })
        );
        let reason = "r".repeat(REASON_MAX + 1);
        let e = Entry::RunFinished {
            run: RunId::from_bytes([0; 16]),
            at_ms: 0,
            end: RunEnd::Failed,
            reason: &reason,
        };
        assert!(encode_record(&[e]).is_err());
    }

    #[test]
    fn test_codec_limits_at_the_boundary_are_accepted() {
        let name = "n".repeat(NAME_MAX);
        let e = Entry::CronTick {
            pipeline: &name,
            tick_ms: u64::MAX,
        };
        let rec = encode_record(std::slice::from_ref(&e)).map_err(|e| e.reason);
        assert_eq!(rec.as_ref().map(|r| decode_all(r).ok()), Ok(Some(vec![e])));
    }

    #[test]
    fn test_decoder_stops_after_the_first_error() {
        let mut d = match Decoder::new(&[FORMAT, 0, TAG_EPOCH, 1]) {
            Ok(d) => d,
            Err(e) => panic!("{e:?}"),
        };
        assert!(matches!(d.next(), Some(Err(_))));
        assert!(d.next().is_none());
    }

    #[test]
    fn test_decode_error_describe_names_the_problem() {
        assert!(
            DecodeError::Malformed { at: 3, reason: "x" }
                .describe()
                .contains("byte 3")
        );
        assert!(
            DecodeError::Unsupported { version: 4 }
                .describe()
                .contains('4')
        );
    }

    fn sealable(sealed: bool) -> Vec<Entry<'static>> {
        let run = RunId::from_bytes([4; 16]);
        vec![
            Entry::EventAccepted {
                id: EventId::from_bytes([5; 16]),
                at_ms: 1,
                topic: "t",
                key: Some(b"secret-key"),
                headers: vec![
                    Header {
                        name: "a",
                        value: b"secret-h0",
                    },
                    Header {
                        name: "b",
                        value: b"secret-h1",
                    },
                ],
                payload: b"secret-payload",
                sealed,
                restated: false,
            },
            Entry::SnapshotBegin { epoch: 3 },
            Entry::Checkpoint {
                run,
                step: 1,
                token: Token::from_u64(2),
                seq: 1,
                state: b"secret-state",
                sealed,
            },
            Entry::SubtaskDone {
                run,
                step: 1,
                token: Token::from_u64(2),
                name: "s",
                output: b"secret-sub",
                sealed,
            },
            Entry::StepCompleted {
                run,
                step: 1,
                token: Token::from_u64(2),
                at_ms: 3,
                output: b"secret-out",
                outbox: vec![Outbox {
                    kind: OutboxKind::Emit,
                    target: "x",
                    key: Some(b"secret-okey"),
                    body: b"secret-body",
                }],
                sealed,
            },
            Entry::DedupeKept {
                key: b"secret-dkey",
                event: EventId::from_bytes([5; 16]),
                at_ms: 4,
                runs: vec![run],
                sealed,
            },
            // Restated by a snapshot: sealed under its own tag.
            Entry::EventAccepted {
                id: EventId::from_bytes([6; 16]),
                at_ms: 5,
                topic: "t",
                key: Some(b"secret-rkey"),
                headers: vec![Header {
                    name: "a",
                    value: b"secret-rh0",
                }],
                payload: b"secret-rpayload",
                sealed,
                restated: true,
            },
        ]
    }

    #[test]
    fn test_format_1_records_read_and_refuse_a_define_key() {
        let defined = Entry::PipelineDefined {
            name: "p",
            version: 1,
            spec: b"s",
        };
        let by = Entry::PipelineDefinedBy {
            name: "p",
            version: 1,
            key_id: 7,
            key_name: "ops",
        };
        let mut old = vec![FORMAT_1];
        encode(&defined, &mut old, Sealing::Off).unwrap_or_else(|e| panic!("{}", e.reason));
        assert_eq!(decode_all(&old), Ok(vec![defined.clone()]));
        // The fuzz check takes it, written again in the current format.
        assert_eq!(fuzz_check(&old), Ok(()));
        let mut current = vec![FORMAT];
        for e in [&defined, &by] {
            encode(e, &mut current, Sealing::Off).unwrap_or_else(|e| panic!("{}", e.reason));
        }
        assert_eq!(decode_all(&current), Ok(vec![defined, by]));
        // The same entries under format 1 are refused, never read as
        // something else.
        current[0] = FORMAT_1;
        assert!(decode_all(&current).is_err());
        assert!(matches!(
            decode_all(&[FORMAT_3 + 1]),
            Err(DecodeError::Unsupported { version: 4 })
        ));
    }

    #[test]
    fn test_a_sealed_tag_on_an_entry_that_seals_nothing_is_refused() {
        let mut record = vec![FORMAT];
        encode(
            &Entry::SnapshotBegin { epoch: 1 },
            &mut record,
            Sealing::Off,
        )
        .unwrap_or_else(|e| panic!("{}", e.reason));
        record[1] |= SEALED;
        assert!(decode_all(&record).is_err());
    }

    #[test]
    fn test_a_sealed_entry_with_no_key_does_not_encode_or_open() {
        let mut out = vec![FORMAT];
        let e = &sealable(true)[0];
        assert_eq!(
            encode(e, &mut out, Sealing::Off).err().map(|e| e.reason),
            Some("a sealed entry with no seal key")
        );
        // Envelope-shaped bytes under a sealed tag: never passed on as they are.
        let mut fake = vec![crate::seal::ENVELOPE_V1, 0, 0, 0, 9];
        fake.resize(OVERHEAD + 4, 0);
        let record = encode_record(&[Entry::Checkpoint {
            run: RunId::from_bytes([1; 16]),
            step: 0,
            token: Token::from_u64(1),
            seq: 1,
            state: leak_bytes(fake),
            sealed: true,
        }])
        .unwrap_or_else(|e| panic!("{}", e.reason));
        assert_eq!(
            open_record(&record, None).err(),
            Some(DecodeError::Sealed(OpenFailure::UnknownKey(9)))
        );
    }

    #[test]
    fn test_a_plaintext_record_opens_as_itself() {
        let record = encode_record(&sealable(false)).unwrap_or_else(|e| panic!("{}", e.reason));
        assert!(matches!(open_record(&record, None), Ok(Cow::Borrowed(_))));
    }

    #[cfg(feature = "seal")]
    #[test]
    fn test_sealed_entries_hide_every_payload_field_and_open_to_the_plaintext() {
        use crypt_io::Zeroizing;
        let sealer =
            Sealer::new(&[(7, Zeroizing::new([9u8; 32]))]).unwrap_or_else(|| unreachable!());
        let mut record = vec![record_format(&sealable(true))];
        for e in &sealable(true) {
            encode(e, &mut record, Sealing::With(&sealer))
                .unwrap_or_else(|e| panic!("{}", e.reason));
        }
        assert!(
            !record.windows(7).any(|w| w == b"secret-"),
            "a payload field is in plaintext"
        );
        let opened = open_record(&record, Some(&sealer)).unwrap_or_else(|e| panic!("{e:?}"));
        let plain = encode_record(&sealable(false)).unwrap_or_else(|e| panic!("{}", e.reason));
        assert_eq!(&*opened, &plain[..]);
        // One altered byte in an envelope (the event's dedupe key: format,
        // tag, id, time, topic, the key's presence and length come first):
        // it does not open.
        let at = 1 + 1 + 16 + 1 + 2 + 1 + 1 + 20;
        record[at] ^= 1;
        assert!(matches!(
            open_record(&record, Some(&sealer)),
            Err(DecodeError::Sealed(OpenFailure::Tampered(7)))
        ));
    }

    #[cfg(feature = "seal")]
    #[test]
    fn test_a_sealed_field_does_not_open_in_another_place() {
        use crypt_io::Zeroizing;
        let sealer =
            Sealer::new(&[(7, Zeroizing::new([9u8; 32]))]).unwrap_or_else(|| unreachable!());
        let seal_one = |e: &Entry<'_>| {
            let mut r = vec![FORMAT];
            encode(e, &mut r, Sealing::With(&sealer)).unwrap_or_else(|e| panic!("{}", e.reason));
            r
        };
        let entries = sealable(true);
        // Two headers of one event: swap their sealed values.
        let r = seal_one(&entries[0]);
        let Ok(Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
            ..
        }) = Decoder::new(&r)
            .unwrap_or_else(|e| panic!("{e:?}"))
            .next()
            .unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        let swapped = vec![
            Header {
                name: headers[0].name,
                value: headers[1].value,
            },
            Header {
                name: headers[1].name,
                value: headers[0].value,
            },
        ];
        let moved = encode_record(&[Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers: swapped,
            payload,
            sealed: true,
            restated: false,
        }])
        .unwrap_or_else(|e| panic!("{}", e.reason));
        assert!(matches!(
            open_record(&moved, Some(&sealer)),
            Err(DecodeError::Sealed(OpenFailure::Tampered(7)))
        ));
    }

    // ------------------------------------------------------------ format 3

    fn seq<const N: usize>(from: u8) -> [u8; N] {
        std::array::from_fn(|i| from.wrapping_add(i as u8))
    }

    /// One of each format 3 entry, from fixed values: the record pinned in
    /// `tests/fixtures/ledger-format-3.bin` (EVENT-LOG.md section 10).
    fn format_3_entries() -> Vec<Entry<'static>> {
        static DIGESTS: [[u8; 32]; 3] = [[0x60; 32], [0x80; 32], [0xa0; 32]];
        vec![
            Entry::EventsStarted {
                id: seq(0x10),
                secret: LogSecret(seq(0x20)),
            },
            Entry::EventsKept(Kept {
                patterns: vec!["orders.*", "audit.#"],
                max_age_ms: 604_800_000,
                max_bytes: 1 << 34,
                erase_by: Some("subject"),
            }),
            Entry::EventsKept(Kept {
                patterns: vec![],
                max_age_ms: 0,
                max_bytes: 0,
                erase_by: None,
            }),
            Entry::EventsBound { term: 1, end: None },
            Entry::EventsBound {
                term: 2,
                end: Some(BoundEnd {
                    next: EventPos {
                        term: 2,
                        number: 300,
                        anchor: seq(0x40),
                    },
                    ledger: LedgerPos {
                        term: 2,
                        position: 1_048_576,
                    },
                }),
            },
            Entry::SubscriberAt {
                scope: Scope::Local,
                name: "audit",
                reader: 0,
                position: EventPos {
                    term: 3,
                    number: 0,
                    anchor: [0; 16],
                },
            },
            Entry::SubscriberAt {
                scope: Scope::Key(70_000),
                name: "search",
                reader: 0,
                position: EventPos {
                    term: 3,
                    number: 129,
                    anchor: seq(0x50),
                },
            },
            Entry::SubscriberRemoved {
                scope: Scope::Key(70_000),
                name: "old",
            },
            Entry::EventsSkipped {
                from: LedgerPos {
                    term: 2,
                    position: 4096,
                },
                to: LedgerPos {
                    term: 3,
                    position: 128,
                },
                first: 300,
                count: 5,
                anchor: seq(0x90),
                reason: SkipReason::SkipEvents,
                note: "disk lost",
                actor: "operator",
                at_ms: 1_700_000_100_000,
            },
            Entry::EventsSkipped {
                from: LedgerPos {
                    term: 3,
                    position: 128,
                },
                to: LedgerPos {
                    term: 3,
                    position: 256,
                },
                first: 305,
                count: 0,
                anchor: seq(0x90),
                reason: SkipReason::Other(200),
                note: "",
                actor: "",
                at_ms: 1_700_000_200_000,
            },
            Entry::EventsErased {
                header: "subject",
                digests: &DIGESTS,
                upto: LedgerPos {
                    term: 3,
                    position: 65_536,
                },
                actor: "ops",
                at_ms: 1_700_000_300_000,
            },
            Entry::EventAccepted {
                id: EventId::from_bytes(seq(0xc0)),
                at_ms: 1_700_000_000_000,
                topic: "orders.new",
                key: Some(b"k1"),
                headers: vec![Header {
                    name: "subject",
                    value: b"ann",
                }],
                payload: b"{}",
                sealed: false,
                restated: true,
            },
            Entry::EventAccepted {
                id: EventId::from_bytes(seq(0xd0)),
                at_ms: 1,
                topic: "orders.new",
                key: None,
                headers: vec![],
                payload: b"sealed-envelope",
                sealed: true,
                restated: true,
            },
            Entry::SnapshotEnd {
                begin: 8192,
                events: Some(SnapshotEvents {
                    next: EventPos {
                        term: 3,
                        number: 306,
                        anchor: seq(0x70),
                    },
                    kept: Kept {
                        patterns: vec!["orders.*"],
                        max_age_ms: 3_600_000,
                        max_bytes: 1 << 30,
                        erase_by: None,
                    },
                }),
            },
        ]
    }

    /// One of each entry formats 1 and 2 have: the record main's encoder
    /// wrote before format 3, kept in `tests/fixtures/ledger-format-2.bin`.
    fn format_2_entries() -> Vec<Entry<'static>> {
        let run = RunId::from_bytes([0x11; 16]);
        let ev = EventId::from_bytes([0x22; 16]);
        let t = Token::from_u64;
        vec![
            Entry::Epoch { epoch: 300 },
            Entry::PipelineDefined {
                name: "orders",
                version: 2,
                spec: b"\x04spec",
            },
            Entry::PipelineDefinedBy {
                name: "orders",
                version: 2,
                key_id: 70_000,
                key_name: "ops",
            },
            Entry::EventAccepted {
                id: ev,
                at_ms: 1_700_000_000_000,
                topic: "orders.new",
                key: Some(b"k1"),
                headers: vec![Header {
                    name: "tenant",
                    value: b"acme",
                }],
                payload: b"{\"n\":1}",
                sealed: false,
                restated: false,
            },
            Entry::EventAccepted {
                id: ev,
                at_ms: 5,
                topic: "orders.sealed",
                key: None,
                headers: vec![Header {
                    name: "h",
                    value: b"envelope-h",
                }],
                payload: b"envelope-payload",
                sealed: true,
                restated: false,
            },
            Entry::RunStarted {
                run,
                at_ms: 6,
                pipeline: "orders",
                version: 2,
                event: ev,
            },
            Entry::CronTick {
                pipeline: "nightly",
                tick_ms: 86_400_000,
            },
            Entry::TaskStarted {
                run,
                step: 1,
                attempt: 2,
                token: t(1 << 32 | 9),
                worker: 3,
                at_ms: 7,
            },
            Entry::EffectStarted {
                run,
                step: 1,
                token: t(10),
            },
            Entry::Checkpoint {
                run,
                step: 1,
                token: t(10),
                seq: 4,
                state: b"st",
                sealed: false,
            },
            Entry::SubtaskDone {
                run,
                step: 1,
                token: t(10),
                name: "sub",
                output: b"out",
                sealed: true,
            },
            Entry::StepCompleted {
                run,
                step: 1,
                token: t(10),
                at_ms: 8,
                output: b"o",
                outbox: vec![Outbox {
                    kind: OutboxKind::Http,
                    target: "https://x.test/h",
                    key: Some(b"ok"),
                    body: b"b",
                }],
                sealed: false,
            },
            Entry::StepFailed {
                run,
                step: 2,
                token: t(11),
                at_ms: 9,
                reason: "boom",
                retry_at_ms: Some(10),
            },
            Entry::StepSkipped { run, step: 3 },
            Entry::TaskFenced {
                run,
                step: 2,
                token: t(11),
                verdict: Verdict::Stalled,
            },
            Entry::OutboxDone {
                run,
                step: 1,
                index: 0,
            },
            Entry::RunFinished {
                run,
                at_ms: 12,
                end: RunEnd::Failed,
                reason: "gave up",
            },
            Entry::Compensating {
                run,
                at_ms: 13,
                end: RunEnd::Compensated,
                reason: "undo",
            },
            Entry::CompensationDone {
                run,
                step: 4,
                token: t(12),
                at_ms: 14,
            },
            Entry::DeadLetterReplayed {
                run,
                new_run: RunId::from_bytes([0x33; 16]),
            },
            Entry::DeadLetterDiscarded {
                run,
                actor: "alice",
            },
            Entry::SnapshotBegin { epoch: 2 },
            Entry::SnapshotEnd {
                begin: 4096,
                events: None,
            },
            Entry::DedupeKept {
                key: b"dk",
                event: ev,
                at_ms: 15,
                runs: vec![run],
                sealed: false,
            },
        ]
    }

    fn fixture(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    fn enc(entries: &[Entry<'_>]) -> Vec<u8> {
        encode_record(entries).unwrap_or_else(|e| panic!("{}", e.reason))
    }

    fn refused_with(record: &[u8], reason: &str) {
        match decode_all(record) {
            Err(DecodeError::Malformed { reason: r, .. }) => assert_eq!(r, reason),
            other => panic!("expected {reason:?}, got {other:?}"),
        }
    }

    fn encode_refused(e: &Entry<'_>, reason: &str) {
        assert_eq!(
            encode_record(std::slice::from_ref(e))
                .err()
                .map(|e| e.reason),
            Some(reason)
        );
    }

    fn round_trips(e: &Entry<'_>) {
        let record = enc(std::slice::from_ref(e));
        assert_eq!(record[0], FORMAT_3);
        assert_eq!(decode_all(&record).as_ref(), Ok(&vec![e.clone()]));
        assert_eq!(fuzz_check(&record), Ok(()));
    }

    /// The format 3 bytes, pinned: these fixed values encode to the file
    /// byte for byte, and the file decodes to them. Every later version
    /// keeps the file and this test as they are; a change to either means
    /// ledgers already written no longer read.
    #[test]
    fn test_the_format_3_record_is_pinned() {
        let entries = format_3_entries();
        let got = enc(&entries);
        let path = fixture("ledger-format-3.bin");
        if std::env::var_os("EVENTS_IO_WRITE_GOLDEN").is_some() {
            std::fs::write(&path, &got).unwrap_or_else(|e| panic!("{e}"));
        }
        let want = std::fs::read(&path).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(got, want, "the format 3 encoding changed");
        assert_eq!(want[0], FORMAT_3);
        assert_eq!(decode_all(&want), Ok(entries));
        assert_eq!(fuzz_check(&want), Ok(()));
        // Every new tag is in it.
        let mut tags: Vec<u8> = format_3_entries()
            .iter()
            .map(|e| enc(std::slice::from_ref(e))[1] & !SEALED)
            .collect();
        tags.sort_unstable();
        tags.dedup();
        assert_eq!(
            tags,
            (TAG_EVENTS_KEPT..=TAG_SNAPSHOT_END_EVENTS).collect::<Vec<_>>()
        );
    }

    /// A format 2 record decodes as it did before format 3: the record main's
    /// encoder wrote, with one of each older entry, decodes to the same
    /// entries, and they encode to the same bytes, still in format 2.
    #[test]
    fn test_a_format_2_record_decodes_as_before() {
        let want = std::fs::read(fixture("ledger-format-2.bin")).unwrap_or_else(|e| panic!("{e}"));
        let entries = format_2_entries();
        assert_eq!(want[0], FORMAT);
        assert_eq!(decode_all(&want), Ok(entries.clone()));
        assert_eq!(enc(&entries), want);
        assert_eq!(fuzz_check(&want), Ok(()));
        // A format 3 record may hold every older entry.
        let in_3 = encode_record_in(FORMAT_3, &entries).unwrap_or_else(|e| panic!("{}", e.reason));
        assert_eq!(&in_3[1..], &want[1..]);
        assert_eq!(decode_all(&in_3), Ok(entries));
        assert_eq!(fuzz_check(&in_3), Ok(()));
    }

    #[test]
    fn test_each_format_3_entry_round_trips_alone() {
        for e in &format_3_entries() {
            round_trips(e);
        }
        // `EventsErased` with one digest and with several.
        for n in [1, 2, 7] {
            let digests: &'static [[u8; 32]] = Box::leak(
                (0..n)
                    .map(|i| [i as u8; 32])
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            );
            round_trips(&Entry::EventsErased {
                header: "subject",
                digests,
                upto: LedgerPos {
                    term: u64::MAX,
                    position: u64::MAX,
                },
                actor: "operator",
                at_ms: u64::MAX,
            });
        }
    }

    #[test]
    fn test_a_record_is_format_3_only_when_it_holds_a_format_3_entry() {
        let old = format_2_entries();
        assert_eq!(record_format(&old), FORMAT);
        assert!(!old.iter().any(needs_format_3));
        for e in format_3_entries() {
            assert!(needs_format_3(&e), "{e:?}");
            let mut mixed = old.clone();
            mixed.insert(3, e);
            assert_eq!(record_format(&mixed), FORMAT_3);
        }
        // `SnapshotEnd` without the event log stays tag 21 in format 2.
        let end = Entry::SnapshotEnd {
            begin: 7,
            events: None,
        };
        assert_eq!(enc(&[end]), vec![FORMAT, TAG_SNAPSHOT_END, 7]);
    }

    #[test]
    fn test_a_format_3_entry_in_an_older_record_is_refused() {
        for e in &format_3_entries() {
            for format in [FORMAT, FORMAT_1] {
                let record = encode_record_in(format, std::slice::from_ref(e))
                    .unwrap_or_else(|e| panic!("{}", e.reason));
                refused_with(&record, "a format 3 entry in a record of an older format");
                assert_eq!(fuzz_check(&record), Ok(()));
            }
        }
        // The new tags only: the next one is unknown in every format.
        refused_with(
            &[FORMAT_3, TAG_SNAPSHOT_END_EVENTS + 1],
            "unknown entry tag",
        );
        refused_with(
            &[FORMAT_3, TAG_EVENTS_KEPT | SEALED],
            "a sealed tag on an entry that seals nothing",
        );
    }

    #[test]
    fn test_a_position_at_number_0_with_an_anchor_is_refused() {
        let mut anchor = [0u8; 16];
        anchor[15] = 1;
        let at = |number, anchor| Entry::SubscriberAt {
            scope: Scope::Local,
            name: "s",
            reader: 0,
            position: EventPos {
                term: 1,
                number,
                anchor,
            },
        };
        encode_refused(&at(0, anchor), ANCHOR_AT_ZERO);
        let bound = Entry::EventsBound {
            term: 1,
            end: Some(BoundEnd {
                next: EventPos {
                    term: 1,
                    number: 0,
                    anchor,
                },
                ledger: LedgerPos {
                    term: 1,
                    position: 0,
                },
            }),
        };
        encode_refused(&bound, ANCHOR_AT_ZERO);
        // Number 0 with the zero anchor, and any other number with any
        // other anchor.
        round_trips(&at(0, [0; 16]));
        round_trips(&at(1, anchor));
        round_trips(&at(u64::MAX, [0xff; 16]));
        // The same bytes by hand: refused at the anchor.
        let mut record = enc(&[at(0, [0; 16])]);
        let last = record.len() - 1;
        record[last] = 1;
        refused_with(&record, ANCHOR_AT_ZERO);
        let mut record = enc(&[Entry::EventsBound {
            term: 1,
            end: Some(BoundEnd {
                next: EventPos {
                    term: 1,
                    number: 0,
                    anchor: [0; 16],
                },
                ledger: LedgerPos {
                    term: 1,
                    position: 0,
                },
            }),
        }]);
        // Format, tag, term, presence, term, number, then the anchor.
        record[6] = 9;
        refused_with(&record, ANCHOR_AT_ZERO);
    }

    /// Only number 0 has the all-zero anchor: the engine never makes the
    /// all-zero id, so an anchor of zeros past number 0 names no event.
    #[test]
    fn test_a_zero_anchor_past_number_0_is_refused() {
        let pos = |number| EventPos {
            term: 1,
            number,
            anchor: [0; 16],
        };
        encode_refused(
            &Entry::SubscriberAt {
                scope: Scope::Local,
                name: "s",
                reader: 0,
                position: pos(1),
            },
            ZERO_ANCHOR,
        );
        encode_refused(
            &Entry::EventsBound {
                term: 1,
                end: Some(BoundEnd {
                    next: pos(u64::MAX),
                    ledger: LedgerPos {
                        term: 1,
                        position: 0,
                    },
                }),
            },
            ZERO_ANCHOR,
        );
        let snap = |next| Entry::SnapshotEnd {
            begin: 9,
            events: Some(SnapshotEvents {
                next,
                kept: kept_with(vec![], None),
            }),
        };
        encode_refused(&snap(pos(2)), ZERO_ANCHOR);
        round_trips(&snap(pos(0)));
        // The decoder's side: format, tag, begin, term, number, anchor.
        let mut record = enc(&[snap(EventPos {
            term: 1,
            number: 2,
            anchor: [1; 16],
        })]);
        assert_eq!(&record[..5], &[FORMAT_3, TAG_SNAPSHOT_END_EVENTS, 9, 1, 2]);
        record[5..21].fill(0);
        refused_with(&record, ZERO_ANCHOR);
        assert_eq!(fuzz_check(&record), Ok(()));
    }

    /// A refusal at the entry's tag, byte 1 of a record of one entry.
    fn refused_at_tag(record: &[u8], reason: &str) {
        match decode_all(record) {
            Err(DecodeError::Malformed { at, reason: r }) => assert_eq!((at, r), (1, reason)),
            other => panic!("expected {reason:?}, got {other:?}"),
        }
        assert_eq!(fuzz_check(record), Ok(()));
    }

    /// Entries whose fields are each within their limits but mean nothing:
    /// a skip range that ends before it begins, a skip of no events at one
    /// ledger position, skip numbers past 64 bits, a skip's anchor against
    /// the rule of positions, a bound whose next position is in another
    /// term or whose ledger position is in a later one, an erasure with no
    /// digests. Refused both ways, so later steps can use the numbers
    /// unchecked; what the event log needs to write is accepted.
    #[test]
    fn test_entries_that_mean_nothing_are_refused_both_ways() {
        let lp = |term, position| LedgerPos { term, position };
        let skipped_with = |from, to, first, count, anchor| Entry::EventsSkipped {
            from,
            to,
            first,
            count,
            anchor,
            reason: SkipReason::SkipEvents,
            note: "",
            actor: "",
            at_ms: 0,
        };
        let skipped = |from, to, first: u64, count: u64| {
            let anchor = if first.wrapping_add(count) == 0 {
                [0; 16]
            } else {
                [1; 16]
            };
            skipped_with(from, to, first, count, anchor)
        };
        // The range, within a term and across terms.
        for (from, to) in [(lp(1, 6), lp(1, 5)), (lp(2, 0), lp(1, 9))] {
            encode_refused(&skipped(from, to, 0, 0), SKIP_BACKWARDS);
            encode_refused(&skipped(from, to, 3, 2), SKIP_BACKWARDS);
        }
        round_trips(&skipped(lp(1, 5), lp(1, 6), 0, 0));
        round_trips(&skipped(lp(1, 9), lp(2, 0), 0, 0));
        // One ledger position: events of one record, but never none.
        encode_refused(&skipped(lp(1, 5), lp(1, 5), 0, 0), SKIP_EMPTY);
        encode_refused(&skipped(lp(1, 5), lp(1, 5), 9, 0), SKIP_EMPTY);
        round_trips(&skipped(lp(1, 5), lp(1, 5), 9, 3));
        // The numbers: the next after the range is `first + count`.
        encode_refused(&skipped(lp(1, 0), lp(1, 1), u64::MAX, 1), SKIP_PAST_64_BITS);
        encode_refused(&skipped(lp(1, 0), lp(1, 1), 1, u64::MAX), SKIP_PAST_64_BITS);
        round_trips(&skipped(lp(1, 0), lp(1, 1), u64::MAX - 1, 1));
        round_trips(&skipped(lp(1, 0), lp(1, 1), u64::MAX, 0));
        // The anchor after the range follows the rule of a position: zeros
        // at number 0, and only there.
        let anchored =
            |first, count, anchor| skipped_with(lp(1, 0), lp(1, 1), first, count, anchor);
        encode_refused(&anchored(0, 0, [1; 16]), ANCHOR_AT_ZERO);
        encode_refused(&anchored(0, 1, [0; 16]), ZERO_ANCHOR);
        encode_refused(&anchored(7, 0, [0; 16]), ZERO_ANCHOR);
        round_trips(&anchored(0, 0, [0; 16]));
        round_trips(&anchored(7, 0, [3; 16]));
        // A bound's end, in its event position and in its ledger position.
        let bound = |term, next_term, ledger_term| Entry::EventsBound {
            term,
            end: Some(BoundEnd {
                next: EventPos {
                    term: next_term,
                    number: 0,
                    anchor: [0; 16],
                },
                ledger: lp(ledger_term, 0),
            }),
        };
        encode_refused(&bound(2, 1, 1), BOUND_IN_ANOTHER_TERM);
        encode_refused(&bound(2, 3, 2), BOUND_IN_ANOTHER_TERM);
        encode_refused(&bound(2, 2, 3), BOUND_LEDGER_LATER);
        round_trips(&bound(2, 2, 2));
        // A term that died halfway through its catch-up: its next event
        // still comes from an earlier term's ledger.
        round_trips(&bound(2, 2, 1));
        round_trips(&bound(5, 5, 0));
        // An erasure needs a digest.
        encode_refused(
            &Entry::EventsErased {
                header: "subject",
                digests: &[],
                upto: lp(1, 1),
                actor: "",
                at_ms: 0,
            },
            ERASED_NOTHING,
        );
        // The decoder's side, from bytes by hand: refused at the tag.
        let skip_with = |fields: &[u8], anchor: [u8; 16]| {
            let mut r = vec![FORMAT_3, TAG_EVENTS_SKIPPED];
            r.extend(fields);
            r.extend(anchor);
            // The code, an empty note and actor, and the time.
            r.extend([1, 0, 0, 0]);
            r
        };
        let skip = |fields: &[u8]| skip_with(fields, [1; 16]);
        refused_at_tag(&skip_with(&[1, 0, 1, 1, 0, 0], [1; 16]), ANCHOR_AT_ZERO);
        refused_at_tag(&skip_with(&[1, 0, 1, 1, 0, 2], [0; 16]), ZERO_ANCHOR);
        refused_at_tag(&skip(&[1, 5, 1, 5, 0, 0]), SKIP_EMPTY);
        refused_at_tag(&skip(&[1, 6, 1, 5, 0, 0]), SKIP_BACKWARDS);
        refused_at_tag(&skip(&[2, 0, 1, 9, 0, 0]), SKIP_BACKWARDS);
        let mut past = vec![1, 0, 1, 1];
        put_varint(&mut past, u64::MAX);
        past.push(1);
        refused_at_tag(&skip(&past), SKIP_PAST_64_BITS);
        for (next_term, ledger_term, reason) in
            [(2, 1, BOUND_IN_ANOTHER_TERM), (1, 2, BOUND_LEDGER_LATER)]
        {
            let mut r = vec![FORMAT_3, TAG_EVENTS_BOUND, 1, 1, next_term, 0];
            r.extend([0; 16]);
            r.extend([ledger_term, 0]);
            refused_at_tag(&r, reason);
        }
        refused_at_tag(
            &[FORMAT_3, TAG_EVENTS_ERASED, 1, b'h', 0, 1, 1, 0, 0],
            ERASED_NOTHING,
        );
    }

    #[test]
    fn test_an_unknown_skip_reason_reads_as_other_and_writes_back_the_same_byte() {
        let skipped = |reason| Entry::EventsSkipped {
            from: LedgerPos {
                term: 1,
                position: 2,
            },
            to: LedgerPos {
                term: 1,
                position: 3,
            },
            first: 4,
            count: 5,
            anchor: [9; 16],
            reason,
            note: "n",
            actor: "operator",
            at_ms: 6,
        };
        // Format, tag, four positions' varints, first, count and the anchor:
        // the code.
        let at = 1 + 1 + 4 + 2 + 16;
        let base = enc(&[skipped(SkipReason::SkipEvents)]);
        assert_eq!(base[at], 1);
        for code in 0..=u8::MAX {
            let mut record = base.clone();
            record[at] = code;
            let decoded = decode_all(&record).unwrap_or_else(|e| panic!("{e:?}"));
            assert_eq!(decoded, vec![skipped(SkipReason::from_code(code))]);
            if !(1..=4).contains(&code) {
                assert_eq!(decoded, vec![skipped(SkipReason::Other(code))]);
            }
            assert_eq!(enc(&decoded), record, "code {code}");
            assert_eq!(fuzz_check(&record), Ok(()));
        }
        // Other with a known number has no form: the encoder refuses it.
        for code in 1..=4 {
            encode_refused(
                &skipped(SkipReason::Other(code)),
                "a skip reason written as other with a known code",
            );
        }
    }

    fn kept_with(patterns: Vec<&'static str>, erase_by: Option<&'static str>) -> Kept<'static> {
        Kept {
            patterns,
            max_age_ms: u64::MAX,
            max_bytes: u64::MAX,
            erase_by,
        }
    }

    fn leak_n(c: char, n: usize) -> &'static str {
        leak_str(c.to_string().repeat(n))
    }

    #[test]
    fn test_format_3_limits_are_accepted_at_and_refused_one_past() {
        let name = leak_n('n', NAME_MAX);
        let long = leak_n('n', NAME_MAX + 1);
        let patterns = vec![name; PATTERNS_MAX];
        let mut too_many = patterns.clone();
        too_many.push("p");
        let snap = |kept| Entry::SnapshotEnd {
            begin: u64::MAX,
            events: Some(SnapshotEvents {
                next: EventPos {
                    term: u64::MAX,
                    number: u64::MAX,
                    anchor: [0xff; 16],
                },
                kept,
            }),
        };
        // Patterns: their count and length, in both entries that hold a set.
        for wrap in [
            Entry::EventsKept as fn(Kept<'static>) -> Entry<'static>,
            snap,
        ] {
            round_trips(&wrap(kept_with(patterns.clone(), Some(name))));
            encode_refused(
                &wrap(kept_with(too_many.clone(), None)),
                "too many kept patterns",
            );
            encode_refused(&wrap(kept_with(vec![long], None)), "kept pattern too long");
            encode_refused(
                &wrap(kept_with(vec![], Some(long))),
                "erase_by header name too long",
            );
        }
        // Subscriber names.
        let at = |name| Entry::SubscriberAt {
            scope: Scope::Key(u32::MAX),
            name,
            reader: u16::MAX,
            position: EventPos {
                term: u64::MAX,
                number: u64::MAX,
                anchor: [0xff; 16],
            },
        };
        let removed = |name| Entry::SubscriberRemoved {
            scope: Scope::Key(u32::MAX),
            name,
        };
        round_trips(&at(name));
        round_trips(&removed(name));
        encode_refused(&at(long), "subscriber name too long");
        encode_refused(&removed(long), "subscriber name too long");
        // The skip note and actor.
        let skipped = |note, actor| Entry::EventsSkipped {
            from: LedgerPos {
                term: u64::MAX,
                position: u64::MAX - 1,
            },
            to: LedgerPos {
                term: u64::MAX,
                position: u64::MAX,
            },
            first: u64::MAX - 1,
            count: 1,
            anchor: [0xff; 16],
            reason: SkipReason::Other(u8::MAX),
            note,
            actor,
            at_ms: u64::MAX,
        };
        round_trips(&skipped(leak_n('r', REASON_MAX), name));
        encode_refused(
            &skipped(leak_n('r', REASON_MAX + 1), name),
            "skip note too long",
        );
        encode_refused(&skipped("", long), "actor name too long");
        // Erasure: the header, the digests and the actor.
        let erased = |header, n: usize, actor| Entry::EventsErased {
            header,
            digests: Box::leak(vec![[7u8; 32]; n].into_boxed_slice()),
            upto: LedgerPos {
                term: u64::MAX,
                position: u64::MAX,
            },
            actor,
            at_ms: u64::MAX,
        };
        round_trips(&erased(name, DIGESTS_MAX, name));
        encode_refused(&erased(name, DIGESTS_MAX + 1, name), "too many digests");
        encode_refused(&erased(long, 1, name), "erased header name too long");
        encode_refused(&erased(name, 1, long), "actor name too long");
    }

    /// The decoder's side of every limit, from bytes the encoder would not
    /// write: one past each limit is refused before anything is read or
    /// allocated for it, and a count within its limit that the record cannot
    /// back is refused too.
    #[test]
    fn test_format_3_limits_are_refused_one_past_by_the_decoder() {
        /// Writes one field of a hand-made record.
        type Field<'f> = &'f dyn Fn(&mut Vec<u8>);
        let rec = |tag: u8, fields: &[Field<'_>]| {
            let mut r = vec![FORMAT_3, tag];
            for f in fields {
                f(&mut r);
            }
            r
        };
        let v = |n: u64| move |r: &mut Vec<u8>| put_varint(r, n);
        let text = |n: usize| {
            move |r: &mut Vec<u8>| {
                put_varint(r, n as u64);
                r.extend(std::iter::repeat_n(b'x', n));
            }
        };
        let byte = |b: u8| move |r: &mut Vec<u8>| r.push(b);
        for tag in [TAG_EVENTS_KEPT, TAG_SNAPSHOT_END_EVENTS] {
            // `SnapshotEnd`'s begin, then its next position: number 0.
            let pre: Vec<u8> = if tag == TAG_EVENTS_KEPT {
                vec![FORMAT_3, tag]
            } else {
                let mut pre = vec![FORMAT_3, tag, 1, 2, 0];
                pre.extend([0; 16]);
                pre
            };
            let with = |f: &dyn Fn(&mut Vec<u8>)| {
                let mut r = pre.clone();
                f(&mut r);
                r
            };
            // A count past the limit, with nothing after it, and a hostile
            // one: the limit is checked first.
            refused_with(&with(&v(PATTERNS_MAX as u64 + 1)), "too many kept patterns");
            refused_with(&with(&v(1 << 40)), "too many kept patterns");
            // At the limit, but more than the record holds.
            refused_with(
                &with(&v(PATTERNS_MAX as u64)),
                "list longer than the record",
            );
            // A pattern one byte past its limit.
            refused_with(
                &with(&|r: &mut Vec<u8>| {
                    put_varint(r, 1);
                    text(NAME_MAX + 1)(r);
                }),
                "kept pattern too long",
            );
            // The `erase_by` header name one byte past its limit.
            refused_with(
                &with(&|r: &mut Vec<u8>| {
                    r.extend([0, 0, 0, 1]);
                    text(NAME_MAX + 1)(r);
                }),
                "erase_by header name too long",
            );
            refused_with(
                &with(&|r: &mut Vec<u8>| r.extend([0, 0, 0, 2])),
                "bad presence flag",
            );
        }
        // Subscriber names, the scope's key id and the reader index.
        refused_with(
            &rec(TAG_SUBSCRIBER_REMOVED, &[&byte(0), &text(NAME_MAX + 1)]),
            "subscriber name too long",
        );
        refused_with(
            &rec(TAG_SUBSCRIBER_AT, &[&byte(0), &text(NAME_MAX + 1)]),
            "subscriber name too long",
        );
        refused_with(
            &rec(TAG_SUBSCRIBER_REMOVED, &[&byte(1), &v(1 << 32)]),
            "value above 32 bits",
        );
        refused_with(
            &rec(TAG_SUBSCRIBER_REMOVED, &[&byte(2)]),
            "bad presence flag",
        );
        refused_with(
            &rec(TAG_SUBSCRIBER_AT, &[&byte(0), &text(1), &v(1 << 16)]),
            "value above 16 bits",
        );
        // The skip note.
        refused_with(
            &rec(
                TAG_EVENTS_SKIPPED,
                &[
                    &v(0),
                    &v(0),
                    &v(0),
                    &v(0),
                    &v(0),
                    &v(0),
                    &|r: &mut Vec<u8>| r.extend([0u8; 16]),
                    &byte(1),
                    &text(REASON_MAX + 1),
                ],
            ),
            "skip note too long",
        );
        // The actors, after a note and after an erasure's position.
        refused_with(
            &rec(
                TAG_EVENTS_SKIPPED,
                &[
                    &v(0),
                    &v(0),
                    &v(0),
                    &v(1),
                    &v(0),
                    &v(0),
                    &|r: &mut Vec<u8>| r.extend([0u8; 16]),
                    &byte(1),
                    &text(0),
                    &text(NAME_MAX + 1),
                ],
            ),
            "actor name too long",
        );
        refused_with(
            &rec(
                TAG_EVENTS_ERASED,
                &[
                    &text(1),
                    &v(1),
                    &|r: &mut Vec<u8>| r.extend([5u8; 32]),
                    &v(0),
                    &v(0),
                    &text(NAME_MAX + 1),
                ],
            ),
            "actor name too long",
        );
        // Erasure: the header, then the count of digests.
        refused_with(
            &rec(TAG_EVENTS_ERASED, &[&text(NAME_MAX + 1)]),
            "erased header name too long",
        );
        refused_with(
            &rec(TAG_EVENTS_ERASED, &[&text(1), &v(DIGESTS_MAX as u64 + 1)]),
            "too many digests",
        );
        refused_with(
            &rec(TAG_EVENTS_ERASED, &[&text(1), &v(1 << 40)]),
            "too many digests",
        );
        refused_with(
            &rec(TAG_EVENTS_ERASED, &[&text(1), &v(DIGESTS_MAX as u64)]),
            "list longer than the record",
        );
        // 257 whole digests and an `upto`: refused by count, not by length.
        let mut full = rec(TAG_EVENTS_ERASED, &[&text(1), &v(DIGESTS_MAX as u64 + 1)]);
        full.extend(std::iter::repeat_n(0u8, 32 * (DIGESTS_MAX + 1) + 2));
        refused_with(&full, "too many digests");
        // Fixed fields that the record ends inside.
        refused_with(
            &rec(
                TAG_EVENTS_STARTED,
                &[&|r: &mut Vec<u8>| r.extend([0u8; 16 + 31])],
            ),
            "record ends inside a secret",
        );
        refused_with(
            &rec(TAG_EVENTS_BOUND, &[&v(1), &byte(2)]),
            "bad presence flag",
        );
        refused_with(
            &rec(
                TAG_EVENTS_BOUND,
                &[&v(1), &byte(1), &v(1), &v(1), &|r: &mut Vec<u8>| {
                    r.extend([1u8; 15])
                }],
            ),
            "record ends inside an id",
        );
    }

    /// Writes the fuzz target's seeds, `tests/seeds/ledger_decode/`, when
    /// `EVENTS_IO_WRITE_SEEDS` is set: one format 3 record per new entry,
    /// the pinned format 3 record and the format 2 one. Otherwise checks that
    /// every committed seed passes the fuzz check, and that together they
    /// reach every format 3 tag's decoder.
    #[test]
    fn test_ledger_decode_seeds_decode() -> Result<(), Box<dyn std::error::Error>> {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/seeds/ledger_decode");
        if std::env::var_os("EVENTS_IO_WRITE_SEEDS").is_some() {
            std::fs::create_dir_all(&dir)?;
            let names = [
                "events-started",
                "events-kept",
                "events-kept-none",
                "events-bound-none",
                "events-bound",
                "subscriber-at-local",
                "subscriber-at-key",
                "subscriber-removed",
                "events-skipped",
                "events-skipped-other",
                "events-erased",
                "event-restated",
                "event-restated-sealed",
                "snapshot-end-events",
            ];
            let entries = format_3_entries();
            assert_eq!(names.len(), entries.len());
            for (name, e) in names.iter().zip(&entries) {
                std::fs::write(dir.join(name), enc(std::slice::from_ref(e)))?;
            }
            std::fs::copy(fixture("ledger-format-3.bin"), dir.join("ledger-format-3"))?;
            std::fs::copy(fixture("ledger-format-2.bin"), dir.join("ledger-format-2"))?;
        }
        let mut tags = Vec::new();
        let mut seen = 0;
        for entry in std::fs::read_dir(&dir)? {
            let bytes = std::fs::read(entry?.path())?;
            let entries = decode_all(&bytes).map_err(|e| e.describe())?;
            assert_eq!(fuzz_check(&bytes), Ok(()));
            for e in &entries {
                tags.push(enc(std::slice::from_ref(e))[1] & !SEALED);
            }
            seen += 1;
        }
        assert!(seen > 0, "no seeds in {}", dir.display());
        for tag in TAG_EVENTS_KEPT..=TAG_SNAPSHOT_END_EVENTS {
            assert!(tags.contains(&tag), "no seed reaches tag {tag}");
        }
        Ok(())
    }
}
