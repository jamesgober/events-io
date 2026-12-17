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

use super::entry::{Entry, Header, Outbox, OutboxKind, RunEnd, Verdict};
use crate::id::{EventId, RunId, Token};

/// The record format this version writes and reads.
pub(crate) const FORMAT: u8 = 1;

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

/// Why a record could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// The bytes break the format at byte `at` of the record.
    Malformed { at: usize, reason: &'static str },
    /// The record was written in a newer format.
    Unsupported { version: u8 },
}

impl DecodeError {
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Malformed { at, reason } => format!("{reason} at byte {at} of the record"),
            Self::Unsupported { version } => {
                format!("record format {version} is newer than this version reads")
            }
        }
    }
}

/// Why an entry could not be encoded: a field is over its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EncodeError {
    pub(crate) reason: &'static str,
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
        return Err(EncodeError { reason: what });
    }
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_opt_bytes(
    out: &mut Vec<u8>,
    bytes: Option<&[u8]>,
    limit: usize,
    what: &'static str,
) -> Result<(), EncodeError> {
    match bytes {
        None => {
            out.push(0);
            Ok(())
        }
        Some(b) => {
            out.push(1);
            put_bytes(out, b, limit, what)
        }
    }
}

fn put_run(out: &mut Vec<u8>, run: RunId) {
    out.extend_from_slice(&run.to_bytes());
}

fn put_step(out: &mut Vec<u8>, run: RunId, step: u16) {
    put_run(out, run);
    put_varint(out, u64::from(step));
}

/// Appends `entry`'s encoding to `out`. On error `out` may hold a partial
/// entry; callers truncate it back.
pub(crate) fn encode(entry: &Entry<'_>, out: &mut Vec<u8>) -> Result<(), EncodeError> {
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
        Entry::EventAccepted {
            id,
            at_ms,
            topic,
            key,
            headers,
            payload,
        } => {
            out.push(TAG_EVENT_ACCEPTED);
            out.extend_from_slice(&id.to_bytes());
            put_varint(out, *at_ms);
            put_bytes(out, topic.as_bytes(), NAME_MAX, "topic too long")?;
            put_opt_bytes(out, *key, KEY_MAX, "dedupe key too long")?;
            if headers.len() > HEADERS_MAX {
                return Err(EncodeError {
                    reason: "too many headers",
                });
            }
            put_varint(out, headers.len() as u64);
            for h in headers {
                put_bytes(out, h.name.as_bytes(), NAME_MAX, "header name too long")?;
                put_bytes(out, h.value, KEY_MAX, "header value too long")?;
            }
            put_bytes(out, payload, BYTES_MAX, "payload too large")?;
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
        } => {
            out.push(TAG_CHECKPOINT);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *seq);
            put_bytes(out, state, BYTES_MAX, "checkpoint too large")?;
        }
        Entry::SubtaskDone {
            run,
            step,
            token,
            name,
            output,
        } => {
            out.push(TAG_SUBTASK_DONE);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_bytes(out, name.as_bytes(), NAME_MAX, "sub-task name too long")?;
            put_bytes(out, output, BYTES_MAX, "sub-task output too large")?;
        }
        Entry::StepCompleted {
            run,
            step,
            token,
            at_ms,
            output,
            outbox,
        } => {
            out.push(TAG_STEP_COMPLETED);
            put_step(out, *run, *step);
            put_varint(out, token.get());
            put_varint(out, *at_ms);
            put_bytes(out, output, BYTES_MAX, "step output too large")?;
            if outbox.len() > OUTBOX_MAX {
                return Err(EncodeError {
                    reason: "too many outbox entries",
                });
            }
            put_varint(out, outbox.len() as u64);
            for o in outbox {
                out.push(o.kind.code());
                put_bytes(
                    out,
                    o.target.as_bytes(),
                    TARGET_MAX,
                    "outbox target too long",
                )?;
                put_opt_bytes(out, o.key, KEY_MAX, "outbox key too long")?;
                put_bytes(out, o.body, BYTES_MAX, "outbox body too large")?;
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
        } => {
            out.push(TAG_DEDUPE_KEPT);
            put_bytes(out, key, KEY_MAX, "dedupe key over its limit")?;
            out.extend_from_slice(&event.to_bytes());
            put_varint(out, *at_ms);
            if runs.len() > RUNS_MAX {
                return Err(EncodeError {
                    reason: "too many runs for one dedupe key",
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
}

impl<'a> Decoder<'a> {
    /// Starts decoding `record`, checking its format byte.
    pub(crate) fn new(record: &'a [u8]) -> Result<Self, DecodeError> {
        let mut r = Reader { buf: record, at: 0 };
        let version = r.u8()?;
        if version != FORMAT {
            return Err(DecodeError::Unsupported { version });
        }
        Ok(Self { r, failed: false })
    }

    fn entry(&mut self) -> Result<Entry<'a>, DecodeError> {
        let r = &mut self.r;
        let tag = r.u8()?;
        Ok(match tag {
            TAG_EPOCH => Entry::Epoch { epoch: r.u32()? },
            TAG_PIPELINE_DEFINED => Entry::PipelineDefined {
                name: r.str(NAME_MAX, "pipeline name too long")?,
                version: r.u32()?,
                spec: r.bytes(BYTES_MAX, "pipeline spec too large")?,
            },
            TAG_EVENT_ACCEPTED => {
                let id = EventId::from_bytes(r.fixed16()?);
                let at_ms = r.varint()?;
                let topic = r.str(NAME_MAX, "topic too long")?;
                let key = r.opt_bytes(KEY_MAX, "dedupe key too long")?;
                let n = r.count(HEADERS_MAX, 2, "too many headers")?;
                let mut headers = Vec::with_capacity(n);
                for _ in 0..n {
                    headers.push(Header {
                        name: r.str(NAME_MAX, "header name too long")?,
                        value: r.bytes(KEY_MAX, "header value too long")?,
                    });
                }
                let payload = r.bytes(BYTES_MAX, "payload too large")?;
                Entry::EventAccepted {
                    id,
                    at_ms,
                    topic,
                    key,
                    headers,
                    payload,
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
                state: r.bytes(BYTES_MAX, "checkpoint too large")?,
            },
            TAG_SUBTASK_DONE => Entry::SubtaskDone {
                run: r.run()?,
                step: r.u16()?,
                token: r.token()?,
                name: r.str(NAME_MAX, "sub-task name too long")?,
                output: r.bytes(BYTES_MAX, "sub-task output too large")?,
            },
            TAG_STEP_COMPLETED => {
                let run = r.run()?;
                let step = r.u16()?;
                let token = r.token()?;
                let at_ms = r.varint()?;
                let output = r.bytes(BYTES_MAX, "step output too large")?;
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
                        key: r.opt_bytes(KEY_MAX, "outbox key too long")?,
                        body: r.bytes(BYTES_MAX, "outbox body too large")?,
                    });
                }
                Entry::StepCompleted {
                    run,
                    step,
                    token,
                    at_ms,
                    output,
                    outbox,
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
                let key = r.bytes(KEY_MAX, "dedupe key over its limit")?;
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
        encode(e, &mut out)?;
    }
    Ok(out)
}

/// The fuzz target's body: decoding never panics, and whatever decodes
/// encodes back to the same bytes (the format has one form per value).
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    let Ok(entries) = decode_all(data) else {
        return Ok(());
    };
    let again = encode_record(&entries)
        .map_err(|e| format!("decoded entries do not encode: {}", e.reason))?;
    if again != data {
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
                    payload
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
                    state
                }
            ),
            (run(), any::<u16>(), token(), name(), bytes(64)).prop_map(
                |(run, step, token, name, output)| Entry::SubtaskDone {
                    run,
                    step,
                    token,
                    name,
                    output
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
                reason: "pipeline name too long"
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
        };
        assert_eq!(
            encode_record(&[e]).err(),
            Some(EncodeError {
                reason: "too many headers"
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
}
