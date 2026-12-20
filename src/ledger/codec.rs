//! The ledger's record format: a version byte, then entries until the end of
//! the record. Each entry is a tag byte and its fields; integers and lengths
//! are LEB128 (minimal form only), byte strings are a length then the bytes.
//!
//! The decoder treats every byte as hostile, although wal-db has already
//! checked the record's checksum: every length is checked against its limit
//! and against what is left of the record before anything is read or
//! allocated, unknown tags and codes are refused, and no input can make it
//! panic (fuzz target `ledger_decode`). The encoder refuses what the decoder
//! would refuse, so nothing written can fail to read back.

#[cfg(any(test, fuzzing))]
use std::borrow::Cow;

use super::entry::{Entry, Header, Outbox, OutboxKind, RunEnd, Verdict};
use crate::id::{EventId, RunId, Token};
use crate::seal::{OVERHEAD, OpenFailure, Place, Sealer};

/// The record format this version writes (D-069). It reads this and
/// [`FORMAT_1`].
pub(crate) const FORMAT: u8 = 2;

/// The format 0.5 and earlier wrote: every entry but `PipelineDefinedBy`.
pub(crate) const FORMAT_1: u8 = 1;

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
/// `sealing`) a field to seal could not be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EncodeError {
    pub(crate) reason: &'static str,
    pub(crate) sealing: bool,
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
        }),
        #[cfg(any(test, fuzzing))]
        Sealing::Verbatim => put_bytes(out, bytes, limit + OVERHEAD, what),
        Sealing::With(s) => {
            if bytes.len() > limit {
                return Err(EncodeError {
                    reason: what,
                    sealing: false,
                });
            }
            let env = s.seal(&place, bytes).map_err(|reason| EncodeError {
                reason,
                sealing: true,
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

/// Appends `entry`'s encoding to `out`. On error `out` may hold a partial
/// entry; callers truncate it back.
pub(crate) fn encode(
    entry: &Entry<'_>,
    out: &mut Vec<u8>,
    sealing: Sealing<'_>,
) -> Result<(), EncodeError> {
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
        } => {
            let at = id.to_bytes();
            let t = TAG_EVENT_ACCEPTED;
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
        Entry::SnapshotEnd { begin } => {
            out.push(TAG_SNAPSHOT_END);
            put_varint(out, *begin);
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
        if version != FORMAT && version != FORMAT_1 {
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
                    | TAG_CHECKPOINT
                    | TAG_SUBTASK_DONE
                    | TAG_STEP_COMPLETED
                    | TAG_DEDUPE_KEPT
            )
        {
            return r.err("a sealed tag on an entry that seals nothing");
        }
        Ok(match tag {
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
            TAG_EVENT_ACCEPTED => {
                let id = EventId::from_bytes(r.fixed16()?);
                let at_ms = r.varint()?;
                let topic = r.str(NAME_MAX, "topic too long")?;
                let key = r.opt_bytes(KEY_MAX + grow, "dedupe key too long")?;
                let n = r.count(HEADERS_MAX, 2, "too many headers")?;
                let mut headers = Vec::with_capacity(n);
                for _ in 0..n {
                    headers.push(Header {
                        name: r.str(NAME_MAX, "header name too long")?,
                        value: r.bytes(KEY_MAX + grow, "header value too long")?,
                    });
                }
                let payload = r.bytes(BYTES_MAX + grow, "payload too large")?;
                Entry::EventAccepted {
                    id,
                    at_ms,
                    topic,
                    key,
                    headers,
                    payload,
                    sealed,
                }
            }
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
            TAG_SNAPSHOT_END => Entry::SnapshotEnd { begin: r.varint()? },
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
        })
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

/// Encodes `entries` as one record, for tests and the fuzz target.
#[cfg(any(test, fuzzing))]
pub(crate) fn encode_record(entries: &[Entry<'_>]) -> Result<Vec<u8>, EncodeError> {
    let mut out = vec![FORMAT];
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
    let mut out = vec![FORMAT];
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
        } => {
            let at = id.to_bytes();
            let t = TAG_EVENT_ACCEPTED;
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
/// encodes back to the same bytes (the format has one form per value). A
/// format 1 record is written again in the current format: the same
/// entries, byte for byte, after the format byte.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    let Ok(entries) = decode_all(data) else {
        return Ok(());
    };
    let again = encode_record(&entries)
        .map_err(|e| format!("decoded entries do not encode: {}", e.reason))?;
    let same = match data.split_first() {
        Some((&FORMAT_1, rest)) => again.get(1..) == Some(rest),
        _ => again == data,
    };
    if !same {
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
                bytes(64)
            )
                .prop_map(|(id, at_ms, topic, key, h, payload)| Entry::EventAccepted {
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
            any::<u64>().prop_map(|begin| Entry::SnapshotEnd { begin }),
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
            Ok(vec![Entry::SnapshotEnd { begin: u64::MAX }])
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
        };
        assert_eq!(
            encode_record(&[e]).err(),
            Some(EncodeError {
                reason: "too many headers",
                sealing: false,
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
            decode_all(&[3]),
            Err(DecodeError::Unsupported { version: 3 })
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
        let mut record = vec![FORMAT];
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
        }])
        .unwrap_or_else(|e| panic!("{}", e.reason));
        assert!(matches!(
            open_record(&moved, Some(&sealer)),
            Err(DecodeError::Sealed(OpenFailure::Tampered(7)))
        ));
    }
}
