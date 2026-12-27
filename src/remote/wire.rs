//! The `EIO/1` wire format (PLAN-0.6 sections 3 and 4, D-067).
//!
//! A connection carries frames: a 4-byte big-endian length, then that many
//! bytes. The length is checked against [`MAX_FRAME`] before anything is
//! read. The first two frames are the handshake, in the clear: [`Hello`]
//! from the side that dials, [`HelloReply`] from the side that listens.
//! Every frame after them is sealed (item 3); what it holds once opened is
//! one [`Msg`], encoded here.
//!
//! Hostile input is the default: every length and count is checked against
//! its limit and against the bytes left before anything is allocated, and
//! whatever decodes encodes back to the same bytes (the `wire_decode` and
//! `hello` fuzz targets).

use crate::{
    engine::{
        MAX_CHECKPOINT, MAX_EMIT_BYTES, MAX_EMITS, MAX_HEADER_VALUE, MAX_HEADERS, MAX_OUTPUT,
        MAX_PAYLOAD, MAX_SUBTASK_BYTES, MAX_SUBTASKS,
    },
    id::{EventId, RunId, Token},
    ledger::codec::{
        DecodeError, EncodeError, KEY_MAX, NAME_MAX, REASON_MAX, RUNS_MAX, Reader, TARGET_MAX,
        put_bytes, put_varint,
    },
    pipeline::{MAX_STEPS, Policy},
    topic::TOPIC_MAX,
};

/// The protocol version this build speaks.
pub(crate) const VERSION: u8 = 1;

/// The bytes a `Hello` starts with.
pub(crate) const MAGIC: [u8; 4] = *b"EIO1";

/// The largest frame, in bytes after its length. The largest message is a
/// task with every field at its limit (a payload, headers, the outputs of
/// every earlier step, a checkpoint and sub-tasks): about 23.4 MiB.
pub(crate) const MAX_FRAME: usize = 24 * 1024 * 1024;

/// The most handlers one connection may serve.
pub(crate) const MAX_SERVE: usize = 4096;
/// The longest instance name a `Serve` may carry, in bytes.
pub(crate) const MAX_INSTANCE: usize = 64;

/// The most tokens a probe reply may list.
pub(crate) const MAX_PROBE: usize = 65_536;

/// The largest pipeline definition a `Define` may carry.
pub(crate) const MAX_SPEC: usize = 1024 * 1024;

/// An X25519 public key.
pub(crate) const PUBLIC_LEN: usize = 32;

/// The largest answer to a query: a snapshot, a run, a task list or the
/// dead letters, encoded (D-070).
pub(crate) const MAX_ANSWER: usize = 16 * 1024 * 1024;

/// The longest subject an `Error` names (a topic, a tenant, a step or a
/// pipeline).
pub(crate) const SUBJECT_MAX: usize = 256;

/// The largest monitor event sent to a watcher, encoded.
pub(crate) const MAX_EVENT: usize = 256 * 1024;

/// What a query asks the engine for (needs `MONITOR`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Query<'a> {
    /// `Monitor::snapshot`.
    Snapshot,
    /// `Monitor::run`.
    Run(RunId),
    /// `Monitor::tasks`, with the filter's pipeline and age.
    Tasks {
        pipeline: Option<&'a str>,
        older_than_ms: u64,
    },
    /// `DeadLetters::list`.
    DeadLetters,
}

/// What an operation does to a run (needs `OPERATE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    /// `Engine::cancel`.
    Cancel = 1,
    /// `DeadLetters::replay`.
    Replay = 2,
    /// `DeadLetters::discard`.
    Discard = 3,
}

/// What the dialling side is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    /// An application or worker connected to an engine.
    Client = 1,
}

/// The first frame from the side that dials, in the clear.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hello {
    pub(crate) version: u8,
    pub(crate) role: Role,
    pub(crate) key_id: u32,
    pub(crate) public: [u8; PUBLIC_LEN],
}

/// The listener's answer to a `Hello`, in the clear. The first sealed frame
/// after it (a `Welcome`) confirms both sides hold the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HelloReply {
    pub(crate) version: u8,
    pub(crate) public: [u8; PUBLIC_LEN],
}

/// A task as both sides name it: the token fences stale attempts and the
/// secret proves the sender was given it (T-4, T-5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskRef {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) token: Token,
    pub(crate) secret: u64,
}

/// How a reply settles a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    /// Done now.
    Recorded = 1,
    /// Done before: a resend after a lost reply.
    Already = 2,
    /// Not done: the task no longer holds its step, or the request is not
    /// allowed.
    Refused = 3,
}

/// How a step failed, as its handler reported it (the engine's
/// `ErrorKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailKind {
    Retry,
    /// Retry no sooner than this many milliseconds from now.
    RetryAfter(u64),
    Permanent,
    /// The handler cannot tell whether its effect happened.
    Unknown,
}

/// One message, as a sealed frame holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Msg<'a> {
    /// The listener's first sealed frame: the handshake worked.
    /// It carries the engine's default step policy, so a connected
    /// process resolves a pipeline as the engine would (D-069).
    Welcome {
        epoch: u32,
        heartbeat_ms: u32,
        policy: Policy,
    },
    /// An event to record.
    Emit {
        req: u64,
        topic: &'a str,
        key: Option<&'a [u8]>,
        headers: Vec<(&'a str, &'a [u8])>,
        payload: &'a [u8],
        strict: bool,
    },
    /// An emit's result.
    Emitted {
        req: u64,
        event: EventId,
        runs: Vec<RunId>,
        duplicate: bool,
    },
    /// A request that failed: a stable code, what the connected side
    /// needs to rebuild the typed error (a number, such as a limit, and a
    /// subject, such as a topic or a step), and the reason as text.
    Error {
        req: u64,
        code: u16,
        value: u64,
        subject: &'a str,
        reason: &'a str,
    },
    /// A question about the engine's state.
    Query {
        req: u64,
        query: Query<'a>,
    },
    /// A query's answer, encoded as `remote::view` says.
    Answer {
        req: u64,
        body: &'a [u8],
    },
    /// An operation on a run (D-070). `key` is unique to the request, so
    /// every copy of it is done once; `first_epoch` is the ledger epoch of
    /// the connection it was first sent on (0 when this is that send), so
    /// the engine can tell a copy resent across its restart.
    Operate {
        req: u64,
        op: Operation,
        run: RunId,
        key: [u8; 16],
        first_epoch: u32,
    },
    /// An operation that was done.
    Done {
        req: u64,
    },
    /// Start sending monitor events, each as an `Event` naming this
    /// request.
    Watch {
        req: u64,
    },
    /// Stop the watch `req` started.
    Unwatch {
        req: u64,
    },
    /// A monitor event for the watch `req` started, encoded as
    /// `remote::view` says.
    Event {
        req: u64,
        body: &'a [u8],
    },
    /// A pipeline definition to define: its name and its resolved, encoded
    /// form.
    Define {
        req: u64,
        name: &'a str,
        spec: &'a [u8],
    },
    /// A pipeline definition to check as a define would, recording
    /// nothing; answered `Done` or with the define's error (D-071).
    Check {
        req: u64,
        name: &'a str,
        spec: &'a [u8],
    },
    /// A define's result: the pipeline's version, and whether the define
    /// made it (`false` when the definition was already the latest).
    Defined {
        req: u64,
        version: u32,
        new: bool,
    },
    /// The handlers this connection runs, and how many tasks at once; and
    /// the instance a supervisor started the process as, if one did.
    Serve {
        capacity: u32,
        handlers: Vec<&'a str>,
        instance: Option<&'a str>,
    },
    /// A task to run.
    Task {
        task: TaskRef,
        attempt: u32,
        /// The step whose idempotency key the task carries (a compensation
        /// carries the key of the step it undoes).
        key_step: u16,
        pipeline: &'a str,
        version: u32,
        /// The pipeline's definition, the first time this connection is
        /// sent a task of this version.
        spec: Option<&'a [u8]>,
        event: EventId,
        topic: &'a str,
        headers: Vec<(&'a str, &'a [u8])>,
        /// The event's payload. The step's input is this or an earlier
        /// step's output, as the definition says, so it is not sent twice.
        payload: &'a [u8],
        outputs: Vec<(u16, &'a [u8])>,
        resume: Option<(u64, &'a [u8])>,
        subtasks: Vec<(&'a str, &'a [u8])>,
        lease_ms: u32,
    },
    /// The task is still running, with its progress if it reports any.
    Heartbeat {
        task: TaskRef,
        progress: Option<u64>,
    },
    /// Does the task still hold its step?
    Hold {
        req: u64,
        task: TaskRef,
    },
    /// A hold's answer.
    Held {
        req: u64,
        holds: bool,
        live: bool,
    },
    /// An at-most-once step's effect is starting.
    EffectStarted {
        req: u64,
        task: TaskRef,
    },
    Checkpoint {
        req: u64,
        task: TaskRef,
        state: &'a [u8],
    },
    SubtaskRecorded {
        req: u64,
        task: TaskRef,
        name: &'a str,
    },
    SubtaskDone {
        req: u64,
        task: TaskRef,
        name: &'a str,
        output: &'a [u8],
    },
    Complete {
        req: u64,
        task: TaskRef,
        output: Option<&'a [u8]>,
        emits: Vec<(&'a str, &'a [u8])>,
        micros: u64,
    },
    Compensated {
        req: u64,
        task: TaskRef,
        micros: u64,
    },
    Fail {
        req: u64,
        task: TaskRef,
        kind: FailKind,
        reason: &'a str,
    },
    Skip {
        req: u64,
        task: TaskRef,
    },
    /// The answer to a task request: how it settled, and a checkpoint's
    /// sequence or a sub-task's output where the request has one.
    Ack {
        req: u64,
        status: Status,
        seq: Option<u64>,
        value: Option<&'a [u8]>,
    },
    /// Which tasks are you running?
    Probe {
        nonce: u64,
    },
    ProbeReply {
        nonce: u64,
        tokens: Vec<Token>,
    },
    /// Stop running this task: it was fenced or its run was cancelled.
    Cancel {
        task: TaskRef,
    },
    /// This engine does not own the ledger; try another address.
    NotOwner {
        hint: Option<&'a str>,
    },
    /// The connection is closing.
    Bye {
        reason: &'a str,
    },
    /// Are you there? Sent by a connected process at least once a heartbeat
    /// interval when it has nothing else to send (D-069).
    Ping {
        nonce: u64,
    },
    /// The answer to a `Ping`.
    Pong {
        nonce: u64,
    },
}

// Message tags, one byte, first in a message.
const T_WELCOME: u8 = 1;
const T_EMIT: u8 = 2;
const T_EMITTED: u8 = 3;
const T_ERROR: u8 = 4;
const T_DEFINE: u8 = 5;
const T_DEFINED: u8 = 6;
const T_SERVE: u8 = 7;
const T_TASK: u8 = 8;
const T_HEARTBEAT: u8 = 9;
const T_HOLD: u8 = 10;
const T_HELD: u8 = 11;
const T_EFFECT: u8 = 12;
const T_CHECKPOINT: u8 = 13;
const T_SUB_RECORDED: u8 = 14;
const T_SUB_DONE: u8 = 15;
const T_COMPLETE: u8 = 16;
const T_COMPENSATED: u8 = 17;
const T_FAIL: u8 = 18;
const T_SKIP: u8 = 19;
const T_ACK: u8 = 20;
const T_PROBE: u8 = 21;
const T_PROBE_REPLY: u8 = 22;
const T_CANCEL: u8 = 23;
const T_NOT_OWNER: u8 = 24;
const T_BYE: u8 = 25;
const T_PING: u8 = 26;
const T_PONG: u8 = 27;
const T_QUERY: u8 = 28;
const T_ANSWER: u8 = 29;
const T_OPERATE: u8 = 30;
const T_DONE: u8 = 31;
const T_WATCH: u8 = 32;
const T_UNWATCH: u8 = 33;
const T_EVENT: u8 = 34;
const T_CHECK: u8 = 35;

// ---------------------------------------------------------------- framing

/// The length a frame header announces, if it is one this side reads:
/// not zero and at most `max` (itself capped at [`MAX_FRAME`]).
pub(crate) fn frame_len(header: [u8; 4], max: usize) -> Result<usize, DecodeError> {
    let len = usize::try_from(u32::from_be_bytes(header)).unwrap_or(usize::MAX);
    if len == 0 || len > max.min(MAX_FRAME) {
        return Err(DecodeError::Malformed {
            at: 0,
            reason: "frame length is zero or over the limit",
        });
    }
    Ok(len)
}

/// Puts `body` in a frame.
pub(crate) fn frame(body: &[u8], out: &mut Vec<u8>) -> Result<(), EncodeError> {
    let len = u32::try_from(body.len())
        .ok()
        .filter(|l| *l != 0 && usize::try_from(*l).is_ok_and(|l| l <= MAX_FRAME));
    let Some(len) = len else {
        return Err(EncodeError {
            reason: "frame is empty or over the limit",
            sealing: false,
            invalid: false,
        });
    };
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    Ok(())
}

/// A whole frame's body, and the bytes after it.
pub(crate) type Split<'a> = (&'a [u8], &'a [u8]);

/// Splits the first whole frame off `buf`: its body and what follows.
/// `Ok(None)` while the frame is not all there yet.
pub(crate) fn split(buf: &[u8], max: usize) -> Result<Option<Split<'_>>, DecodeError> {
    let Some(header) = buf.get(..4) else {
        return Ok(None);
    };
    let mut h = [0u8; 4];
    h.copy_from_slice(header);
    let len = frame_len(h, max)?;
    Ok(buf
        .get(4..4 + len)
        .map(|body| (body, buf.get(4 + len..).unwrap_or(&[]))))
}

// -------------------------------------------------------------- handshake

impl Hello {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&MAGIC);
        out.push(self.version);
        out.push(self.role as u8);
        out.extend_from_slice(&self.key_id.to_be_bytes());
        out.extend_from_slice(&self.public);
    }

    /// Decodes the one frame read before authentication. Exactly its size:
    /// nothing else is read from a peer that has not proved its key.
    pub(crate) fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        let bad = |reason| Err(DecodeError::Malformed { at: 0, reason });
        if buf.len() != 4 + 1 + 1 + 4 + PUBLIC_LEN {
            return bad("a hello is not its size");
        }
        if buf[..4] != MAGIC {
            return bad("not an EIO/1 hello");
        }
        let version = buf[4];
        if version != VERSION {
            return Err(DecodeError::Unsupported { version });
        }
        let role = match buf[5] {
            1 => Role::Client,
            _ => return bad("unknown role"),
        };
        let mut id = [0u8; 4];
        id.copy_from_slice(&buf[6..10]);
        let mut public = [0u8; PUBLIC_LEN];
        public.copy_from_slice(&buf[10..]);
        Ok(Self {
            version,
            role,
            key_id: u32::from_be_bytes(id),
            public,
        })
    }
}

impl HelloReply {
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&MAGIC);
        out.push(self.version);
        out.extend_from_slice(&self.public);
    }

    pub(crate) fn decode(buf: &[u8]) -> Result<Self, DecodeError> {
        let bad = |reason| Err(DecodeError::Malformed { at: 0, reason });
        if buf.len() != 4 + 1 + PUBLIC_LEN {
            return bad("a hello reply is not its size");
        }
        if buf[..4] != MAGIC {
            return bad("not an EIO/1 hello reply");
        }
        let version = buf[4];
        if version != VERSION {
            return Err(DecodeError::Unsupported { version });
        }
        let mut public = [0u8; PUBLIC_LEN];
        public.copy_from_slice(&buf[5..]);
        Ok(Self { version, public })
    }
}

// ---------------------------------------------------------------- writing

fn put_u64(out: &mut Vec<u8>, v: u64) {
    put_varint(out, v);
}

fn put_bool(out: &mut Vec<u8>, v: bool) {
    out.push(u8::from(v));
}

fn put_opt_u64(out: &mut Vec<u8>, v: Option<u64>) {
    match v {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            put_varint(out, v);
        }
    }
}

fn put_opt_bytes(
    out: &mut Vec<u8>,
    v: Option<&[u8]>,
    limit: usize,
    what: &'static str,
) -> Result<(), EncodeError> {
    match v {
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

fn put_count(
    out: &mut Vec<u8>,
    n: usize,
    limit: usize,
    what: &'static str,
) -> Result<(), EncodeError> {
    if n > limit {
        return Err(EncodeError {
            reason: what,
            sealing: false,
            invalid: false,
        });
    }
    put_varint(out, n as u64);
    Ok(())
}

fn put_task(out: &mut Vec<u8>, t: &TaskRef) {
    out.extend_from_slice(&t.run.to_bytes());
    put_varint(out, u64::from(t.step));
    put_varint(out, t.token.get());
    out.extend_from_slice(&t.secret.to_be_bytes());
}

fn put_pairs(
    out: &mut Vec<u8>,
    pairs: &[(&str, &[u8])],
    (count, name, value): (usize, usize, usize),
    what: &'static str,
) -> Result<(), EncodeError> {
    put_count(out, pairs.len(), count, what)?;
    for (n, v) in pairs {
        put_bytes(out, n.as_bytes(), name, what)?;
        put_bytes(out, v, value, what)?;
    }
    Ok(())
}

impl Msg<'_> {
    /// Encodes the message, checking every limit the decoder checks.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError> {
        match self {
            Self::Welcome {
                epoch,
                heartbeat_ms,
                policy,
            } => {
                out.push(T_WELCOME);
                put_varint(out, u64::from(*epoch));
                put_varint(out, u64::from(*heartbeat_ms));
                policy.encode(out);
            }
            Self::Emit {
                req,
                topic,
                key,
                headers,
                payload,
                strict,
            } => {
                out.push(T_EMIT);
                put_u64(out, *req);
                put_bytes(out, topic.as_bytes(), TOPIC_MAX, "topic over its limit")?;
                put_opt_bytes(out, *key, KEY_MAX, "key over its limit")?;
                put_pairs(
                    out,
                    headers,
                    (MAX_HEADERS, NAME_MAX, MAX_HEADER_VALUE),
                    "header over its limit",
                )?;
                put_bytes(out, payload, MAX_PAYLOAD, "payload over its limit")?;
                put_bool(out, *strict);
            }
            Self::Emitted {
                req,
                event,
                runs,
                duplicate,
            } => {
                out.push(T_EMITTED);
                put_u64(out, *req);
                out.extend_from_slice(&event.to_bytes());
                put_count(out, runs.len(), RUNS_MAX, "too many runs")?;
                for r in runs {
                    out.extend_from_slice(&r.to_bytes());
                }
                put_bool(out, *duplicate);
            }
            Self::Error {
                req,
                code,
                value,
                subject,
                reason,
            } => {
                out.push(T_ERROR);
                put_u64(out, *req);
                put_varint(out, u64::from(*code));
                put_varint(out, *value);
                put_bytes(
                    out,
                    subject.as_bytes(),
                    SUBJECT_MAX,
                    "subject over its limit",
                )?;
                put_bytes(out, reason.as_bytes(), REASON_MAX, "reason over its limit")?;
            }
            Self::Query { req, query } => {
                out.push(T_QUERY);
                put_u64(out, *req);
                match query {
                    Query::Snapshot => out.push(1),
                    Query::Run(run) => {
                        out.push(2);
                        out.extend_from_slice(&run.to_bytes());
                    }
                    Query::Tasks {
                        pipeline,
                        older_than_ms,
                    } => {
                        out.push(3);
                        put_opt_bytes(
                            out,
                            pipeline.map(str::as_bytes),
                            NAME_MAX,
                            "pipeline name over its limit",
                        )?;
                        put_varint(out, *older_than_ms);
                    }
                    Query::DeadLetters => out.push(4),
                }
            }
            Self::Answer { req, body } => {
                out.push(T_ANSWER);
                put_u64(out, *req);
                put_bytes(out, body, MAX_ANSWER, "answer over its limit")?;
            }
            Self::Operate {
                req,
                op,
                run,
                key,
                first_epoch,
            } => {
                out.push(T_OPERATE);
                put_u64(out, *req);
                out.push(*op as u8);
                out.extend_from_slice(&run.to_bytes());
                out.extend_from_slice(key);
                put_varint(out, u64::from(*first_epoch));
            }
            Self::Done { req } => {
                out.push(T_DONE);
                put_u64(out, *req);
            }
            Self::Watch { req } => {
                out.push(T_WATCH);
                put_u64(out, *req);
            }
            Self::Unwatch { req } => {
                out.push(T_UNWATCH);
                put_u64(out, *req);
            }
            Self::Event { req, body } => {
                out.push(T_EVENT);
                put_u64(out, *req);
                put_bytes(out, body, MAX_EVENT, "event over its limit")?;
            }
            Self::Define { req, name, spec } | Self::Check { req, name, spec } => {
                out.push(if matches!(self, Self::Define { .. }) {
                    T_DEFINE
                } else {
                    T_CHECK
                });
                put_u64(out, *req);
                put_bytes(
                    out,
                    name.as_bytes(),
                    NAME_MAX,
                    "pipeline name over its limit",
                )?;
                put_bytes(out, spec, MAX_SPEC, "definition over its limit")?;
            }
            Self::Defined { req, version, new } => {
                out.push(T_DEFINED);
                put_u64(out, *req);
                put_varint(out, u64::from(*version));
                put_bool(out, *new);
            }
            Self::Serve {
                capacity,
                handlers,
                instance,
            } => {
                out.push(T_SERVE);
                put_varint(out, u64::from(*capacity));
                put_count(out, handlers.len(), MAX_SERVE, "too many handlers")?;
                for h in handlers {
                    put_bytes(out, h.as_bytes(), NAME_MAX, "handler name over its limit")?;
                }
                put_opt_bytes(
                    out,
                    instance.map(str::as_bytes),
                    MAX_INSTANCE,
                    "instance name over its limit",
                )?;
            }
            Self::Task {
                task,
                attempt,
                key_step,
                pipeline,
                version,
                spec,
                event,
                topic,
                headers,
                payload,
                outputs,
                resume,
                subtasks,
                lease_ms,
            } => {
                out.push(T_TASK);
                put_task(out, task);
                put_varint(out, u64::from(*attempt));
                put_varint(out, u64::from(*key_step));
                put_bytes(
                    out,
                    pipeline.as_bytes(),
                    NAME_MAX,
                    "pipeline name over its limit",
                )?;
                put_varint(out, u64::from(*version));
                put_opt_bytes(out, *spec, MAX_SPEC, "definition over its limit")?;
                out.extend_from_slice(&event.to_bytes());
                put_bytes(out, topic.as_bytes(), TOPIC_MAX, "topic over its limit")?;
                put_pairs(
                    out,
                    headers,
                    (MAX_HEADERS, NAME_MAX, MAX_HEADER_VALUE),
                    "header over its limit",
                )?;
                put_bytes(out, payload, MAX_PAYLOAD, "payload over its limit")?;
                put_count(out, outputs.len(), MAX_STEPS, "too many outputs")?;
                for (i, o) in outputs {
                    put_varint(out, u64::from(*i));
                    put_bytes(out, o, MAX_OUTPUT, "output over its limit")?;
                }
                match resume {
                    None => out.push(0),
                    Some((seq, state)) => {
                        out.push(1);
                        put_varint(out, *seq);
                        put_bytes(out, state, MAX_CHECKPOINT, "checkpoint over its limit")?;
                    }
                }
                if subtasks.iter().map(|(_, o)| o.len()).sum::<usize>() > MAX_SUBTASK_BYTES {
                    return Err(EncodeError {
                        reason: "sub-task outputs over their limit",
                        sealing: false,
                        invalid: false,
                    });
                }
                put_pairs(
                    out,
                    subtasks,
                    (MAX_SUBTASKS, NAME_MAX, MAX_OUTPUT),
                    "sub-task over its limit",
                )?;
                put_varint(out, u64::from(*lease_ms));
            }
            Self::Heartbeat { task, progress } => {
                out.push(T_HEARTBEAT);
                put_task(out, task);
                put_opt_u64(out, *progress);
            }
            Self::Hold { req, task } => {
                out.push(T_HOLD);
                put_u64(out, *req);
                put_task(out, task);
            }
            Self::Held { req, holds, live } => {
                out.push(T_HELD);
                put_u64(out, *req);
                put_bool(out, *holds);
                put_bool(out, *live);
            }
            Self::EffectStarted { req, task } => {
                out.push(T_EFFECT);
                put_u64(out, *req);
                put_task(out, task);
            }
            Self::Checkpoint { req, task, state } => {
                out.push(T_CHECKPOINT);
                put_u64(out, *req);
                put_task(out, task);
                put_bytes(out, state, MAX_CHECKPOINT, "checkpoint over its limit")?;
            }
            Self::SubtaskRecorded { req, task, name } => {
                out.push(T_SUB_RECORDED);
                put_u64(out, *req);
                put_task(out, task);
                put_bytes(
                    out,
                    name.as_bytes(),
                    NAME_MAX,
                    "sub-task name over its limit",
                )?;
            }
            Self::SubtaskDone {
                req,
                task,
                name,
                output,
            } => {
                out.push(T_SUB_DONE);
                put_u64(out, *req);
                put_task(out, task);
                put_bytes(
                    out,
                    name.as_bytes(),
                    NAME_MAX,
                    "sub-task name over its limit",
                )?;
                put_bytes(out, output, MAX_OUTPUT, "sub-task output over its limit")?;
            }
            Self::Complete {
                req,
                task,
                output,
                emits,
                micros,
            } => {
                out.push(T_COMPLETE);
                put_u64(out, *req);
                put_task(out, task);
                put_opt_bytes(out, *output, MAX_OUTPUT, "output over its limit")?;
                if emits.iter().map(|(_, p)| p.len()).sum::<usize>() > MAX_EMIT_BYTES {
                    return Err(EncodeError {
                        reason: "follow-ups over their limit",
                        sealing: false,
                        invalid: false,
                    });
                }
                put_pairs(
                    out,
                    emits,
                    (MAX_EMITS, TOPIC_MAX, MAX_PAYLOAD),
                    "follow-up over its limit",
                )?;
                put_varint(out, *micros);
            }
            Self::Compensated { req, task, micros } => {
                out.push(T_COMPENSATED);
                put_u64(out, *req);
                put_task(out, task);
                put_varint(out, *micros);
            }
            Self::Fail {
                req,
                task,
                kind,
                reason,
            } => {
                out.push(T_FAIL);
                put_u64(out, *req);
                put_task(out, task);
                match kind {
                    FailKind::Retry => out.push(1),
                    FailKind::RetryAfter(ms) => {
                        out.push(2);
                        put_varint(out, *ms);
                    }
                    FailKind::Permanent => out.push(3),
                    FailKind::Unknown => out.push(4),
                }
                put_bytes(out, reason.as_bytes(), REASON_MAX, "reason over its limit")?;
            }
            Self::Skip { req, task } => {
                out.push(T_SKIP);
                put_u64(out, *req);
                put_task(out, task);
            }
            Self::Ack {
                req,
                status,
                seq,
                value,
            } => {
                out.push(T_ACK);
                put_u64(out, *req);
                out.push(*status as u8);
                put_opt_u64(out, *seq);
                put_opt_bytes(out, *value, MAX_OUTPUT, "value over its limit")?;
            }
            Self::Probe { nonce } => {
                out.push(T_PROBE);
                put_u64(out, *nonce);
            }
            Self::ProbeReply { nonce, tokens } => {
                out.push(T_PROBE_REPLY);
                put_u64(out, *nonce);
                put_count(out, tokens.len(), MAX_PROBE, "too many tokens")?;
                for t in tokens {
                    put_varint(out, t.get());
                }
            }
            Self::Cancel { task } => {
                out.push(T_CANCEL);
                put_task(out, task);
            }
            Self::NotOwner { hint } => {
                out.push(T_NOT_OWNER);
                put_opt_bytes(
                    out,
                    hint.map(str::as_bytes),
                    TARGET_MAX,
                    "address over its limit",
                )?;
            }
            Self::Bye { reason } => {
                out.push(T_BYE);
                put_bytes(out, reason.as_bytes(), REASON_MAX, "reason over its limit")?;
            }
            Self::Ping { nonce } => {
                out.push(T_PING);
                put_u64(out, *nonce);
            }
            Self::Pong { nonce } => {
                out.push(T_PONG);
                put_u64(out, *nonce);
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- reading

fn u64_of(r: &mut Reader<'_>) -> Result<u64, DecodeError> {
    r.varint()
}

fn bool_of(r: &mut Reader<'_>) -> Result<bool, DecodeError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => r.err("bad flag"),
    }
}

fn opt_u64(r: &mut Reader<'_>) -> Result<Option<u64>, DecodeError> {
    match r.u8()? {
        0 => Ok(None),
        1 => r.varint().map(Some),
        _ => r.err("bad presence flag"),
    }
}

fn fixed8(r: &mut Reader<'_>) -> Result<u64, DecodeError> {
    let mut b = [0u8; 8];
    for x in &mut b {
        *x = r.u8()?;
    }
    Ok(u64::from_be_bytes(b))
}

fn task_of(r: &mut Reader<'_>) -> Result<TaskRef, DecodeError> {
    Ok(TaskRef {
        run: RunId::from_bytes(r.fixed16()?),
        step: r.u16()?,
        token: Token::from_u64(r.varint()?),
        secret: fixed8(r)?,
    })
}

fn pairs_of<'a>(
    r: &mut Reader<'a>,
    (count, name, value): (usize, usize, usize),
    what: &'static str,
) -> Result<Vec<(&'a str, &'a [u8])>, DecodeError> {
    let n = r.count(count, 2, what)?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let k = r.str(name, what)?;
        let v = r.bytes(value, what)?;
        out.push((k, v));
    }
    Ok(out)
}

impl<'a> Msg<'a> {
    /// Decodes one message: all of `buf`, nothing left over.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn decode(buf: &'a [u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(buf);
        let r = &mut r;
        let msg = match r.u8()? {
            T_WELCOME => Self::Welcome {
                epoch: r.u32()?,
                heartbeat_ms: r.u32()?,
                policy: Policy::decode(r)?,
            },
            T_EMIT => Self::Emit {
                req: u64_of(r)?,
                topic: r.str(TOPIC_MAX, "topic over its limit")?,
                key: r.opt_bytes(KEY_MAX, "key over its limit")?,
                headers: pairs_of(
                    r,
                    (MAX_HEADERS, NAME_MAX, MAX_HEADER_VALUE),
                    "header over its limit",
                )?,
                payload: r.bytes(MAX_PAYLOAD, "payload over its limit")?,
                strict: bool_of(r)?,
            },
            T_EMITTED => {
                let req = u64_of(r)?;
                let event = EventId::from_bytes(r.fixed16()?);
                let n = r.count(RUNS_MAX, 16, "too many runs")?;
                let mut runs = Vec::with_capacity(n);
                for _ in 0..n {
                    runs.push(RunId::from_bytes(r.fixed16()?));
                }
                Self::Emitted {
                    req,
                    event,
                    runs,
                    duplicate: bool_of(r)?,
                }
            }
            T_ERROR => Self::Error {
                req: u64_of(r)?,
                code: r.u16()?,
                value: r.varint()?,
                subject: r.str(SUBJECT_MAX, "subject over its limit")?,
                reason: r.str(REASON_MAX, "reason over its limit")?,
            },
            T_QUERY => {
                let req = u64_of(r)?;
                let query = match r.u8()? {
                    1 => Query::Snapshot,
                    2 => Query::Run(RunId::from_bytes(r.fixed16()?)),
                    3 => {
                        let pipeline = match r.u8()? {
                            0 => None,
                            1 => Some(r.str(NAME_MAX, "pipeline name over its limit")?),
                            _ => return r.err("bad presence flag"),
                        };
                        Query::Tasks {
                            pipeline,
                            older_than_ms: r.varint()?,
                        }
                    }
                    4 => Query::DeadLetters,
                    _ => return r.err("unknown query"),
                };
                Self::Query { req, query }
            }
            T_ANSWER => Self::Answer {
                req: u64_of(r)?,
                body: r.bytes(MAX_ANSWER, "answer over its limit")?,
            },
            T_OPERATE => {
                let req = u64_of(r)?;
                let op = match r.u8()? {
                    1 => Operation::Cancel,
                    2 => Operation::Replay,
                    3 => Operation::Discard,
                    _ => return r.err("unknown operation"),
                };
                Self::Operate {
                    req,
                    op,
                    run: RunId::from_bytes(r.fixed16()?),
                    key: r.fixed16()?,
                    first_epoch: r.u32()?,
                }
            }
            T_DONE => Self::Done { req: u64_of(r)? },
            T_WATCH => Self::Watch { req: u64_of(r)? },
            T_UNWATCH => Self::Unwatch { req: u64_of(r)? },
            T_EVENT => Self::Event {
                req: u64_of(r)?,
                body: r.bytes(MAX_EVENT, "event over its limit")?,
            },
            T_DEFINE => Self::Define {
                req: u64_of(r)?,
                name: r.str(NAME_MAX, "pipeline name over its limit")?,
                spec: r.bytes(MAX_SPEC, "definition over its limit")?,
            },
            T_CHECK => Self::Check {
                req: u64_of(r)?,
                name: r.str(NAME_MAX, "pipeline name over its limit")?,
                spec: r.bytes(MAX_SPEC, "definition over its limit")?,
            },
            T_DEFINED => Self::Defined {
                req: u64_of(r)?,
                version: r.u32()?,
                new: bool_of(r)?,
            },
            T_SERVE => {
                let capacity = r.u32()?;
                let n = r.count(MAX_SERVE, 1, "too many handlers")?;
                let mut handlers = Vec::with_capacity(n);
                for _ in 0..n {
                    handlers.push(r.str(NAME_MAX, "handler name over its limit")?);
                }
                let instance = match r.opt_bytes(MAX_INSTANCE, "instance name over its limit")? {
                    None => None,
                    Some(b) => match std::str::from_utf8(b) {
                        Ok(s) => Some(s),
                        Err(_) => return r.err("instance name is not UTF-8"),
                    },
                };
                Self::Serve {
                    capacity,
                    handlers,
                    instance,
                }
            }
            T_TASK => {
                let task = task_of(r)?;
                let attempt = r.u32()?;
                let key_step = r.u16()?;
                let pipeline = r.str(NAME_MAX, "pipeline name over its limit")?;
                let version = r.u32()?;
                let spec = r.opt_bytes(MAX_SPEC, "definition over its limit")?;
                let event = EventId::from_bytes(r.fixed16()?);
                let topic = r.str(TOPIC_MAX, "topic over its limit")?;
                let headers = pairs_of(
                    r,
                    (MAX_HEADERS, NAME_MAX, MAX_HEADER_VALUE),
                    "header over its limit",
                )?;
                let payload = r.bytes(MAX_PAYLOAD, "payload over its limit")?;
                let n = r.count(MAX_STEPS, 2, "too many outputs")?;
                let mut outputs = Vec::with_capacity(n);
                for _ in 0..n {
                    let i = r.u16()?;
                    outputs.push((i, r.bytes(MAX_OUTPUT, "output over its limit")?));
                }
                let resume = match r.u8()? {
                    0 => None,
                    1 => {
                        let seq = r.varint()?;
                        Some((seq, r.bytes(MAX_CHECKPOINT, "checkpoint over its limit")?))
                    }
                    _ => return r.err("bad presence flag"),
                };
                let subtasks = pairs_of(
                    r,
                    (MAX_SUBTASKS, NAME_MAX, MAX_OUTPUT),
                    "sub-task over its limit",
                )?;
                if subtasks.iter().map(|(_, o)| o.len()).sum::<usize>() > MAX_SUBTASK_BYTES {
                    return r.err("sub-task outputs over their limit");
                }
                Self::Task {
                    task,
                    attempt,
                    key_step,
                    pipeline,
                    version,
                    spec,
                    event,
                    topic,
                    headers,
                    payload,
                    outputs,
                    resume,
                    subtasks,
                    lease_ms: r.u32()?,
                }
            }
            T_HEARTBEAT => Self::Heartbeat {
                task: task_of(r)?,
                progress: opt_u64(r)?,
            },
            T_HOLD => Self::Hold {
                req: u64_of(r)?,
                task: task_of(r)?,
            },
            T_HELD => Self::Held {
                req: u64_of(r)?,
                holds: bool_of(r)?,
                live: bool_of(r)?,
            },
            T_EFFECT => Self::EffectStarted {
                req: u64_of(r)?,
                task: task_of(r)?,
            },
            T_CHECKPOINT => Self::Checkpoint {
                req: u64_of(r)?,
                task: task_of(r)?,
                state: r.bytes(MAX_CHECKPOINT, "checkpoint over its limit")?,
            },
            T_SUB_RECORDED => Self::SubtaskRecorded {
                req: u64_of(r)?,
                task: task_of(r)?,
                name: r.str(NAME_MAX, "sub-task name over its limit")?,
            },
            T_SUB_DONE => Self::SubtaskDone {
                req: u64_of(r)?,
                task: task_of(r)?,
                name: r.str(NAME_MAX, "sub-task name over its limit")?,
                output: r.bytes(MAX_OUTPUT, "sub-task output over its limit")?,
            },
            T_COMPLETE => {
                let req = u64_of(r)?;
                let task = task_of(r)?;
                let output = r.opt_bytes(MAX_OUTPUT, "output over its limit")?;
                let emits = pairs_of(
                    r,
                    (MAX_EMITS, TOPIC_MAX, MAX_PAYLOAD),
                    "follow-up over its limit",
                )?;
                if emits.iter().map(|(_, p)| p.len()).sum::<usize>() > MAX_EMIT_BYTES {
                    return r.err("follow-ups over their limit");
                }
                Self::Complete {
                    req,
                    task,
                    output,
                    emits,
                    micros: r.varint()?,
                }
            }
            T_COMPENSATED => Self::Compensated {
                req: u64_of(r)?,
                task: task_of(r)?,
                micros: r.varint()?,
            },
            T_FAIL => Self::Fail {
                req: u64_of(r)?,
                task: task_of(r)?,
                kind: match r.u8()? {
                    1 => FailKind::Retry,
                    2 => FailKind::RetryAfter(r.varint()?),
                    3 => FailKind::Permanent,
                    4 => FailKind::Unknown,
                    _ => return r.err("unknown failure kind"),
                },
                reason: r.str(REASON_MAX, "reason over its limit")?,
            },
            T_SKIP => Self::Skip {
                req: u64_of(r)?,
                task: task_of(r)?,
            },
            T_ACK => {
                let req = u64_of(r)?;
                let status = match r.u8()? {
                    1 => Status::Recorded,
                    2 => Status::Already,
                    3 => Status::Refused,
                    _ => return r.err("unknown status"),
                };
                Self::Ack {
                    req,
                    status,
                    seq: opt_u64(r)?,
                    value: r.opt_bytes(MAX_OUTPUT, "value over its limit")?,
                }
            }
            T_PROBE => Self::Probe { nonce: u64_of(r)? },
            T_PROBE_REPLY => {
                let nonce = u64_of(r)?;
                let n = r.count(MAX_PROBE, 1, "too many tokens")?;
                let mut tokens = Vec::with_capacity(n);
                for _ in 0..n {
                    tokens.push(Token::from_u64(r.varint()?));
                }
                Self::ProbeReply { nonce, tokens }
            }
            T_CANCEL => Self::Cancel { task: task_of(r)? },
            T_NOT_OWNER => {
                let at = r.u8()?;
                let hint = match at {
                    0 => None,
                    1 => Some(r.str(TARGET_MAX, "address over its limit")?),
                    _ => return r.err("bad presence flag"),
                };
                Self::NotOwner { hint }
            }
            T_BYE => Self::Bye {
                reason: r.str(REASON_MAX, "reason over its limit")?,
            },
            T_PING => Self::Ping { nonce: u64_of(r)? },
            T_PONG => Self::Pong { nonce: u64_of(r)? },
            _ => return r.err("unknown message"),
        };
        if !r.is_empty() {
            return r.err("bytes after the message");
        }
        Ok(msg)
    }
}

/// The `wire_decode` fuzz check: frames split without panicking, every
/// message that decodes encodes back to the same bytes, and the frame cap
/// holds.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    // The bytes as one message.
    check_msg(data)?;
    // The bytes as a stream of frames.
    let mut rest = data;
    while let Ok(Some((body, next))) = split(rest, MAX_FRAME) {
        if body.len() > MAX_FRAME {
            return Err(format!("a frame of {} bytes passed the cap", body.len()));
        }
        check_msg(body)?;
        rest = next;
    }
    Ok(())
}

#[cfg(any(test, fuzzing))]
fn check_msg(data: &[u8]) -> Result<(), String> {
    let Ok(msg) = Msg::decode(data) else {
        return Ok(());
    };
    let mut again = Vec::new();
    msg.encode(&mut again)
        .map_err(|e| format!("a decoded message would not encode: {}", e.reason))?;
    if again != data {
        return Err("a decoded message encodes to different bytes".to_owned());
    }
    // What a query's answer or a watch's event holds is decoded by the
    // connected side as hostile bytes too (D-070).
    if let Msg::Answer { body, .. } | Msg::Event { body, .. } = &msg {
        super::view::fuzz_check(body)?;
    }
    // A definition from a link is decoded and validated as hostile bytes
    // (D-069): whatever passes encodes to a form that decodes to itself.
    if let Msg::Define { name, spec, .. } | Msg::Check { name, spec, .. } = &msg
        && let Ok(s) = crate::pipeline::Spec::decode(name, spec)
    {
        let once = s.encode();
        let back = crate::pipeline::Spec::decode(name, &once).map_err(|e| {
            format!(
                "a valid definition re-encodes to one that fails: {}",
                e.describe()
            )
        })?;
        if back.encode() != once {
            return Err("a definition is not stable through its encoding".to_owned());
        }
    }
    Ok(())
}

/// The `hello` fuzz check: the frames read before authentication decode
/// without panicking and encode back to the same bytes, and a hello runs
/// the listener's half of the handshake without panicking.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_hello(data: &[u8]) -> Result<(), String> {
    super::channel::fuzz_accept(data)?;
    if let Ok(h) = Hello::decode(data) {
        let mut again = Vec::new();
        h.encode(&mut again);
        if again != data {
            return Err("a decoded hello encodes to different bytes".to_owned());
        }
    }
    if let Ok(h) = HelloReply::decode(data) {
        let mut again = Vec::new();
        h.encode(&mut again);
        if again != data {
            return Err("a decoded hello reply encodes to different bytes".to_owned());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::Retry;
    use std::time::Duration;

    type R = Result<(), Box<dyn std::error::Error>>;

    fn task() -> TaskRef {
        TaskRef {
            run: RunId::from_bytes([7; 16]),
            step: 3,
            token: Token::from_u64((5 << 32) | 9),
            secret: 0xdead_beef_0bad_f00d,
        }
    }

    /// One of every message, with every optional field both ways.
    fn every() -> Vec<Msg<'static>> {
        let t = task();
        vec![
            Msg::Welcome {
                epoch: 5,
                heartbeat_ms: 1000,
                policy: Policy::new(),
            },
            Msg::Welcome {
                epoch: u32::MAX,
                heartbeat_ms: 1,
                policy: Policy::new()
                    .retries(
                        Retry::attempts(7)
                            .backoff(Duration::from_millis(5), Duration::from_secs(60)),
                    )
                    .timeout(Duration::from_secs(30))
                    .heartbeat_timeout(Duration::from_secs(9))
                    .stall_timeout(Duration::from_secs(600))
                    .max_replacements(3),
            },
            Msg::Emit {
                req: 1,
                topic: "order.placed",
                key: Some(b"k-1"),
                headers: vec![("tenant", b"acme"), ("tier", b"")],
                payload: b"{}",
                strict: true,
            },
            Msg::Emit {
                req: u64::MAX,
                topic: "t",
                key: None,
                headers: Vec::new(),
                payload: b"",
                strict: false,
            },
            Msg::Emitted {
                req: 1,
                event: EventId::from_bytes([1; 16]),
                runs: vec![RunId::from_bytes([2; 16]), RunId::from_bytes([3; 16])],
                duplicate: false,
            },
            Msg::Error {
                req: 2,
                code: 7,
                value: 5,
                subject: "acme",
                reason: "tenant busy",
            },
            Msg::Define {
                req: 3,
                name: "orders",
                spec: b"\x01spec",
            },
            Msg::Check {
                req: 4,
                name: "orders",
                spec: b"\x01spec",
            },
            Msg::Defined {
                req: 3,
                version: 2,
                new: true,
            },
            Msg::Defined {
                req: 4,
                version: 2,
                new: false,
            },
            Msg::Serve {
                capacity: 8,
                handlers: vec!["charge", "ship"],
                instance: None,
            },
            Msg::Serve {
                capacity: 2,
                handlers: vec!["thumbs"],
                instance: Some("5d1f-0-1"),
            },
            Msg::Task {
                task: t,
                attempt: 2,
                key_step: 1,
                pipeline: "orders",
                version: 4,
                spec: Some(b"\x01spec"),
                event: EventId::from_bytes([4; 16]),
                topic: "order.placed",
                headers: vec![("tenant", b"acme")],
                payload: b"payload",
                outputs: vec![(0, b"a"), (1, b"")],
                resume: Some((3, b"half")),
                subtasks: vec![("part", b"p")],
                lease_ms: 30_000,
            },
            Msg::Task {
                task: t,
                attempt: 1,
                key_step: 3,
                pipeline: "orders",
                version: 4,
                spec: None,
                event: EventId::from_bytes([4; 16]),
                topic: "order.placed",
                headers: Vec::new(),
                payload: b"",
                outputs: Vec::new(),
                resume: None,
                subtasks: Vec::new(),
                lease_ms: 0,
            },
            Msg::Heartbeat {
                task: t,
                progress: Some(40),
            },
            Msg::Heartbeat {
                task: t,
                progress: None,
            },
            Msg::Hold { req: 4, task: t },
            Msg::Held {
                req: 4,
                holds: true,
                live: false,
            },
            Msg::EffectStarted { req: 5, task: t },
            Msg::Checkpoint {
                req: 6,
                task: t,
                state: b"state",
            },
            Msg::SubtaskRecorded {
                req: 7,
                task: t,
                name: "part",
            },
            Msg::SubtaskDone {
                req: 8,
                task: t,
                name: "part",
                output: b"p",
            },
            Msg::Complete {
                req: 9,
                task: t,
                output: Some(b"out"),
                emits: vec![("order.charged", b"x")],
                micros: 1234,
            },
            Msg::Complete {
                req: 9,
                task: t,
                output: None,
                emits: Vec::new(),
                micros: 0,
            },
            Msg::Compensated {
                req: 10,
                task: t,
                micros: 5,
            },
            Msg::Fail {
                req: 11,
                task: t,
                kind: FailKind::RetryAfter(500),
                reason: "card declined",
            },
            Msg::Fail {
                req: 11,
                task: t,
                kind: FailKind::Retry,
                reason: "",
            },
            Msg::Fail {
                req: 11,
                task: t,
                kind: FailKind::Permanent,
                reason: "no such card",
            },
            Msg::Fail {
                req: 11,
                task: t,
                kind: FailKind::Unknown,
                reason: "timed out mid-charge",
            },
            Msg::Skip { req: 12, task: t },
            Msg::Ack {
                req: 13,
                status: Status::Recorded,
                seq: Some(4),
                value: Some(b"p"),
            },
            Msg::Ack {
                req: 13,
                status: Status::Already,
                seq: None,
                value: None,
            },
            Msg::Ack {
                req: 13,
                status: Status::Refused,
                seq: None,
                value: None,
            },
            Msg::Probe { nonce: 99 },
            Msg::ProbeReply {
                nonce: 99,
                tokens: vec![Token::from_u64(1), Token::from_u64(u64::MAX)],
            },
            Msg::Cancel { task: t },
            Msg::NotOwner {
                hint: Some("10.0.0.2:7400"),
            },
            Msg::NotOwner { hint: None },
            Msg::Bye {
                reason: "shutting down",
            },
            Msg::Ping { nonce: 9 },
            Msg::Pong { nonce: u64::MAX },
            Msg::Query {
                req: 40,
                query: Query::Snapshot,
            },
            Msg::Query {
                req: 41,
                query: Query::Run(RunId::from_bytes([4; 16])),
            },
            Msg::Query {
                req: 42,
                query: Query::Tasks {
                    pipeline: Some("orders"),
                    older_than_ms: 30_000,
                },
            },
            Msg::Query {
                req: 43,
                query: Query::Tasks {
                    pipeline: None,
                    older_than_ms: 0,
                },
            },
            Msg::Query {
                req: 44,
                query: Query::DeadLetters,
            },
            Msg::Answer {
                req: 40,
                body: b"\x01answer",
            },
            Msg::Operate {
                req: 45,
                op: Operation::Cancel,
                run: RunId::from_bytes([5; 16]),
                key: [1; 16],
                first_epoch: 0,
            },
            Msg::Operate {
                req: 46,
                op: Operation::Replay,
                run: RunId::from_bytes([6; 16]),
                key: [2; 16],
                first_epoch: 7,
            },
            Msg::Operate {
                req: 47,
                op: Operation::Discard,
                run: RunId::from_bytes([7; 16]),
                key: [3; 16],
                first_epoch: u32::MAX,
            },
            Msg::Done { req: 45 },
            Msg::Watch { req: 48 },
            Msg::Unwatch { req: 48 },
            Msg::Event {
                req: 48,
                body: b"\x02event",
            },
        ]
    }

    fn enc(m: &Msg<'_>) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut out = Vec::new();
        m.encode(&mut out).map_err(|e| e.reason)?;
        Ok(out)
    }

    #[test]
    fn test_every_message_round_trips_to_the_same_bytes() -> R {
        let all = every();
        // Every tag is covered.
        let mut tags: Vec<u8> = Vec::new();
        for m in &all {
            let bytes = enc(m)?;
            tags.push(bytes[0]);
            let back = Msg::decode(&bytes).map_err(|e| e.describe())?;
            assert_eq!(&back, m);
            assert_eq!(enc(&back)?, bytes);
        }
        tags.sort_unstable();
        tags.dedup();
        assert_eq!(tags, (T_WELCOME..=T_CHECK).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn test_every_cut_short_message_is_refused() -> R {
        for m in &every() {
            let bytes = enc(m)?;
            for cut in 0..bytes.len() {
                assert!(
                    Msg::decode(&bytes[..cut]).is_err(),
                    "{m:?} decoded from its first {cut} bytes"
                );
            }
            let mut long = bytes.clone();
            long.push(0);
            assert!(
                Msg::decode(&long).is_err(),
                "{m:?} decoded with a byte after it"
            );
        }
        Ok(())
    }

    #[test]
    fn test_unknown_tags_and_flags_are_refused() -> R {
        assert!(Msg::decode(&[0]).is_err());
        assert!(Msg::decode(&[T_BYE + 1]).is_err());
        assert!(Msg::decode(&[0xff]).is_err());
        assert!(Msg::decode(&[]).is_err());
        // A bad presence flag, a bad bool, a bad status.
        assert!(Msg::decode(&[T_HEARTBEAT, 0]).is_err());
        let mut held = enc(&Msg::Held {
            req: 1,
            holds: true,
            live: true,
        })?;
        *held.last_mut().ok_or("empty")? = 2;
        assert!(Msg::decode(&held).is_err());
        let mut ack = enc(&Msg::Ack {
            req: 1,
            status: Status::Recorded,
            seq: None,
            value: None,
        })?;
        ack[2] = 4;
        assert!(Msg::decode(&ack).is_err());
        // A varint not in its shortest form.
        assert!(Msg::decode(&[T_PROBE, 0x81, 0x00]).is_err());
        Ok(())
    }

    #[test]
    fn test_a_hostile_count_costs_nothing() -> R {
        // A probe reply that claims 65,536 tokens in a few bytes: refused by
        // the bytes left, before anything is reserved.
        let mut bytes = vec![T_PROBE_REPLY, 1];
        put_varint(&mut bytes, MAX_PROBE as u64);
        bytes.extend_from_slice(&[1, 2, 3]);
        assert!(Msg::decode(&bytes).is_err());
        // Over the limit outright.
        let mut bytes = vec![T_PROBE_REPLY, 1];
        put_varint(&mut bytes, MAX_PROBE as u64 + 1);
        assert!(Msg::decode(&bytes).is_err());
        // A byte string longer than the message.
        let mut bytes = vec![T_BYE];
        put_varint(&mut bytes, 1000);
        assert!(Msg::decode(&bytes).is_err());
        Ok(())
    }

    #[test]
    fn test_limits_hold_both_ways() -> R {
        let big = vec![0u8; MAX_PAYLOAD + 1];
        let emit = Msg::Emit {
            req: 1,
            topic: "t",
            key: None,
            headers: Vec::new(),
            payload: &big,
            strict: false,
        };
        assert!(emit.encode(&mut Vec::new()).is_err());
        // The same message written past the encoder is refused by the
        // decoder.
        let mut bytes = vec![T_EMIT, 1];
        put_varint(&mut bytes, 1);
        bytes.push(b't');
        bytes.extend_from_slice(&[0, 0]);
        put_varint(&mut bytes, big.len() as u64);
        bytes.extend_from_slice(&big);
        bytes.push(0);
        assert!(Msg::decode(&bytes).is_err());
        // Sub-task outputs within each limit but over their sum.
        let out = vec![0u8; MAX_OUTPUT];
        let many: Vec<(&str, &[u8])> = (0..=MAX_SUBTASK_BYTES / MAX_OUTPUT)
            .map(|_| ("s", &out[..]))
            .collect();
        let mut t = every()
            .into_iter()
            .find(|m| matches!(m, Msg::Task { .. }))
            .ok_or("no task")?;
        if let Msg::Task { subtasks, .. } = &mut t {
            *subtasks = many;
        }
        assert!(t.encode(&mut Vec::new()).is_err());
        Ok(())
    }

    #[test]
    fn test_the_largest_task_fits_a_frame() -> R {
        // Every field of a task at its limit.
        let name = "n".repeat(NAME_MAX);
        let value = vec![1u8; MAX_HEADER_VALUE];
        let out = vec![2u8; MAX_OUTPUT];
        let big = vec![3u8; MAX_PAYLOAD];
        let spec = vec![4u8; MAX_SPEC];
        let state = vec![5u8; MAX_CHECKPOINT];
        let names: Vec<String> = (0..MAX_SUBTASKS).map(|i| format!("{i:0>128}")).collect();
        let per = MAX_SUBTASK_BYTES / MAX_SUBTASKS;
        let sub = vec![6u8; per];
        let topic = "t".repeat(TOPIC_MAX);
        let msg = Msg::Task {
            task: TaskRef {
                run: RunId::from_bytes([0xff; 16]),
                step: u16::MAX,
                token: Token::from_u64(u64::MAX),
                secret: u64::MAX,
            },
            attempt: u32::MAX,
            key_step: u16::MAX,
            pipeline: &name,
            version: u32::MAX,
            spec: Some(&spec),
            event: EventId::from_bytes([0xff; 16]),
            topic: &topic,
            headers: (0..MAX_HEADERS)
                .map(|_| (name.as_str(), &value[..]))
                .collect(),
            payload: &big,
            outputs: (0..MAX_STEPS)
                .map(|i| (u16::try_from(i).unwrap_or(u16::MAX), &out[..]))
                .collect(),
            resume: Some((u64::MAX, &state)),
            subtasks: names.iter().map(|n| (n.as_str(), &sub[..])).collect(),
            lease_ms: u32::MAX,
        };
        let bytes = enc(&msg)?;
        // Within the cap, and the cap no looser than it needs to be.
        assert!(bytes.len() <= MAX_FRAME, "{} bytes", bytes.len());
        assert!(
            bytes.len() > MAX_FRAME - MAX_FRAME / 16,
            "{} bytes",
            bytes.len()
        );
        let mut framed = Vec::new();
        frame(&bytes, &mut framed).map_err(|e| e.reason)?;
        let (body, rest) = split(&framed, MAX_FRAME)
            .map_err(|e| e.describe())?
            .ok_or("not whole")?;
        assert!(rest.is_empty());
        assert_eq!(Msg::decode(body).map_err(|e| e.describe())?, msg);
        Ok(())
    }

    #[test]
    fn test_frames_split_only_when_whole_and_within_the_cap() -> R {
        let mut stream = Vec::new();
        frame(b"ab", &mut stream).map_err(|e| e.reason)?;
        frame(b"c", &mut stream).map_err(|e| e.reason)?;
        for cut in 0..6 {
            assert_eq!(
                split(&stream[..cut], MAX_FRAME).map_err(|e| e.describe())?,
                None
            );
        }
        let (a, rest) = split(&stream, MAX_FRAME)
            .map_err(|e| e.describe())?
            .ok_or("first")?;
        assert_eq!(a, b"ab");
        let (c, rest) = split(rest, MAX_FRAME)
            .map_err(|e| e.describe())?
            .ok_or("second")?;
        assert_eq!((c, rest), (&b"c"[..], &b""[..]));
        // A zero length and one over the cap are refused from the header
        // alone, before any body arrives.
        assert!(split(&[0, 0, 0, 0], MAX_FRAME).is_err());
        assert!(split(&[0, 0, 0, 3], 2).is_err());
        let over = u32::try_from(MAX_FRAME + 1)?.to_be_bytes();
        assert!(split(&over, usize::MAX).is_err());
        assert!(frame(b"", &mut Vec::new()).is_err());
        Ok(())
    }

    #[test]
    fn test_hello_is_exact() -> R {
        let h = Hello {
            version: VERSION,
            role: Role::Client,
            key_id: 0x0102_0304,
            public: [9; PUBLIC_LEN],
        };
        let mut bytes = Vec::new();
        h.encode(&mut bytes);
        assert_eq!(bytes.len(), 42);
        assert_eq!(Hello::decode(&bytes).map_err(|e| e.describe())?, h);
        for cut in 0..bytes.len() {
            assert!(Hello::decode(&bytes[..cut]).is_err());
        }
        let mut long = bytes.clone();
        long.push(0);
        assert!(Hello::decode(&long).is_err());
        let mut magic = bytes.clone();
        magic[0] = b'X';
        assert!(Hello::decode(&magic).is_err());
        let mut role = bytes.clone();
        role[5] = 2;
        assert!(Hello::decode(&role).is_err());
        let mut newer = bytes.clone();
        newer[4] = 2;
        assert!(matches!(
            Hello::decode(&newer),
            Err(DecodeError::Unsupported { version: 2 })
        ));

        let r = HelloReply {
            version: VERSION,
            public: [8; PUBLIC_LEN],
        };
        let mut bytes = Vec::new();
        r.encode(&mut bytes);
        assert_eq!(HelloReply::decode(&bytes).map_err(|e| e.describe())?, r);
        // A hello is not a reply, nor the other way round.
        let mut hello = Vec::new();
        h.encode(&mut hello);
        assert!(HelloReply::decode(&hello).is_err());
        assert!(Hello::decode(&bytes).is_err());
        Ok(())
    }

    #[test]
    fn test_the_fuzz_checks_pass_on_real_frames() -> R {
        let mut stream = Vec::new();
        for m in &every() {
            frame(&enc(m)?, &mut stream).map_err(|e| e.reason)?;
        }
        fuzz_check(&stream)?;
        for m in &every() {
            fuzz_check(&enc(m)?)?;
        }
        fuzz_hello(&[0; 42])?;
        Ok(())
    }

    /// Writes the fuzz targets' seed corpora, `fuzz/seeds/wire_decode/` and
    /// `fuzz/seeds/hello/`, when `EVENTS_IO_WRITE_SEEDS` is set; otherwise
    /// checks that every committed seed still decodes.
    #[test]
    fn test_wire_seeds_decode() -> R {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds");
        let (wire, hello) = (root.join("wire_decode"), root.join("hello"));
        if std::env::var_os("EVENTS_IO_WRITE_SEEDS").is_some() {
            std::fs::create_dir_all(&wire)?;
            std::fs::create_dir_all(&hello)?;
            let mut stream = Vec::new();
            for (i, m) in every().iter().enumerate() {
                let bytes = enc(m)?;
                std::fs::write(wire.join(format!("msg-{i:02}")), &bytes)?;
                frame(&bytes, &mut stream).map_err(|e| e.reason)?;
            }
            std::fs::write(wire.join("stream"), &stream)?;
            // A define with a real definition, so the fuzzer reaches the
            // definition's decoder.
            let p = crate::Pipeline::new("orders")
                .on("order.*")
                .step(crate::Step::new("pack"))
                .step(crate::Step::new("ship").after(["pack"]));
            let spec = p
                .resolve(&crate::Policy::new(), &|_| true, &|_| true)
                .map_err(|e| e.to_string())?
                .encode();
            let define = Msg::Define {
                req: 1,
                name: "orders",
                spec: &spec,
            };
            std::fs::write(wire.join("define-spec"), enc(&define)?)?;
            let check = Msg::Check {
                req: 2,
                name: "orders",
                spec: &spec,
            };
            std::fs::write(wire.join("check-spec"), enc(&check)?)?;
            // Answers and events with real views in them.
            let views = crate::remote::view::tests::snapshot();
            let body = crate::remote::view::encode_snapshot(&views).map_err(|e| e.reason)?;
            let answer = Msg::Answer {
                req: 1,
                body: &body,
            };
            std::fs::write(wire.join("answer-snapshot"), enc(&answer)?)?;
            let run = crate::remote::view::tests::detail();
            let body = crate::remote::view::encode_run(Some(&run)).map_err(|e| e.reason)?;
            let answer = Msg::Answer {
                req: 2,
                body: &body,
            };
            std::fs::write(wire.join("answer-run"), enc(&answer)?)?;
            let body =
                crate::remote::view::encode_dead_letters(&[crate::remote::view::tests::dead()])
                    .map_err(|e| e.reason)?;
            let answer = Msg::Answer {
                req: 3,
                body: &body,
            };
            std::fs::write(wire.join("answer-dead"), enc(&answer)?)?;
            for (i, e) in crate::remote::view::tests::every_event().iter().enumerate() {
                let body = crate::remote::view::encode_event(e).map_err(|e| e.reason)?;
                let event = Msg::Event {
                    req: 4,
                    body: &body,
                };
                std::fs::write(wire.join(format!("event-{i:02}")), enc(&event)?)?;
            }
            let mut h = Vec::new();
            Hello {
                version: VERSION,
                role: Role::Client,
                key_id: 1,
                public: [9; PUBLIC_LEN],
            }
            .encode(&mut h);
            std::fs::write(hello.join("hello"), &h)?;
            let mut r = Vec::new();
            HelloReply {
                version: VERSION,
                public: [8; PUBLIC_LEN],
            }
            .encode(&mut r);
            std::fs::write(hello.join("reply"), &r)?;
        }
        let mut decoded = 0;
        for entry in std::fs::read_dir(&wire)? {
            let path = entry?.path();
            let bytes = std::fs::read(&path)?;
            fuzz_check(&bytes)?;
            if path.file_name().is_some_and(|n| n == "stream") {
                assert!(
                    split(&bytes, MAX_FRAME)
                        .map_err(|e| e.describe())?
                        .is_some()
                );
            } else {
                Msg::decode(&bytes).map_err(|e| e.describe())?;
            }
            decoded += 1;
        }
        assert!(
            decoded > every().len(),
            "seeds missing in {}",
            wire.display()
        );
        for entry in std::fs::read_dir(&hello)? {
            let bytes = std::fs::read(entry?.path())?;
            fuzz_hello(&bytes)?;
            assert!(Hello::decode(&bytes).is_ok() || HelloReply::decode(&bytes).is_ok());
        }
        Ok(())
    }
}
