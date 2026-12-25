//! What a listening engine does for its links (D-069): the requests a link
//! hands over, as owned jobs that run off the network thread (an emit or a
//! define waits for its record to be durable), and the stable error codes
//! the replies carry.

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

pub(crate) use super::errors::code;
use super::{
    door::LinkRefusal,
    errors::WireError,
    keys::PeerKey,
    wire::{FailKind, Msg, Operation, Query, TaskRef},
};
use crate::{
    RunId,
    engine::{lease::Arrivals, serving::TaskSink},
    pipeline::Policy,
};

/// The requests a connection may have in flight at once. A client keeps
/// below it; one past it is answered `TOO_MANY_REQUESTS` at once, so the
/// replies waiting for a connection stay bounded.
pub(crate) const MAX_REQUESTS: usize = 1024;

/// A request with its own copy of what it carries, run off the network
/// thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Job {
    Emit {
        req: u64,
        topic: String,
        key: Option<Vec<u8>>,
        headers: Vec<(String, Vec<u8>)>,
        payload: Vec<u8>,
        strict: bool,
    },
    /// A define, or with `check` a check that records nothing.
    Define {
        req: u64,
        name: String,
        spec: Vec<u8>,
        check: bool,
    },
    Query {
        req: u64,
        query: OwnedQuery,
    },
    Operate {
        req: u64,
        op: Operation,
        run: RunId,
        key: [u8; 16],
        first_epoch: u32,
    },
    /// A worker's request about a task it was given (D-072). `from` is the
    /// serving connection it arrived on, 0 before the connection serves.
    Task {
        req: u64,
        from: u64,
        task: TaskRef,
        ask: OwnedAsk,
    },
}

/// A worker's request about a task, with its own copy of what it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OwnedAsk {
    Hold,
    EffectStarted,
    Checkpoint(Vec<u8>),
    SubtaskRecorded(String),
    SubtaskDone(String, Vec<u8>),
    Complete {
        output: Option<Vec<u8>>,
        emits: Vec<(String, Vec<u8>)>,
        micros: u64,
    },
    Compensated {
        micros: u64,
    },
    Fail {
        kind: FailKind,
        reason: String,
    },
    Skip,
}

/// A query with its own copy of what it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OwnedQuery {
    Snapshot,
    Run(RunId),
    Tasks {
        pipeline: Option<String>,
        older_than_ms: u64,
    },
    DeadLetters,
}

impl Job {
    /// The job for a request message; `None` for any other message.
    pub(crate) fn of(msg: &Msg<'_>) -> Option<Self> {
        Some(match msg {
            Msg::Emit {
                req,
                topic,
                key,
                headers,
                payload,
                strict,
            } => Self::Emit {
                req: *req,
                topic: (*topic).to_owned(),
                key: key.map(<[u8]>::to_vec),
                headers: headers
                    .iter()
                    .map(|(n, v)| ((*n).to_owned(), v.to_vec()))
                    .collect(),
                payload: payload.to_vec(),
                strict: *strict,
            },
            Msg::Define { req, name, spec } => Self::Define {
                req: *req,
                name: (*name).to_owned(),
                spec: spec.to_vec(),
                check: false,
            },
            Msg::Check { req, name, spec } => Self::Define {
                req: *req,
                name: (*name).to_owned(),
                spec: spec.to_vec(),
                check: true,
            },
            Msg::Query { req, query } => Self::Query {
                req: *req,
                query: match query {
                    Query::Snapshot => OwnedQuery::Snapshot,
                    Query::Run(run) => OwnedQuery::Run(*run),
                    Query::Tasks {
                        pipeline,
                        older_than_ms,
                    } => OwnedQuery::Tasks {
                        pipeline: pipeline.map(str::to_owned),
                        older_than_ms: *older_than_ms,
                    },
                    Query::DeadLetters => OwnedQuery::DeadLetters,
                },
            },
            Msg::Operate {
                req,
                op,
                run,
                key,
                first_epoch,
            } => Self::Operate {
                req: *req,
                op: *op,
                run: *run,
                key: *key,
                first_epoch: *first_epoch,
            },
            Msg::Hold { req, task } => Self::task(*req, *task, OwnedAsk::Hold),
            Msg::EffectStarted { req, task } => Self::task(*req, *task, OwnedAsk::EffectStarted),
            Msg::Checkpoint { req, task, state } => {
                Self::task(*req, *task, OwnedAsk::Checkpoint(state.to_vec()))
            }
            Msg::SubtaskRecorded { req, task, name } => {
                Self::task(*req, *task, OwnedAsk::SubtaskRecorded((*name).to_owned()))
            }
            Msg::SubtaskDone {
                req,
                task,
                name,
                output,
            } => Self::task(
                *req,
                *task,
                OwnedAsk::SubtaskDone((*name).to_owned(), output.to_vec()),
            ),
            Msg::Complete {
                req,
                task,
                output,
                emits,
                micros,
            } => Self::task(
                *req,
                *task,
                OwnedAsk::Complete {
                    output: output.map(<[u8]>::to_vec),
                    emits: emits
                        .iter()
                        .map(|(t, p)| ((*t).to_owned(), p.to_vec()))
                        .collect(),
                    micros: *micros,
                },
            ),
            Msg::Compensated { req, task, micros } => {
                Self::task(*req, *task, OwnedAsk::Compensated { micros: *micros })
            }
            Msg::Fail {
                req,
                task,
                kind,
                reason,
            } => Self::task(
                *req,
                *task,
                OwnedAsk::Fail {
                    kind: *kind,
                    reason: (*reason).to_owned(),
                },
            ),
            Msg::Skip { req, task } => Self::task(*req, *task, OwnedAsk::Skip),
            _ => return None,
        })
    }

    fn task(req: u64, task: TaskRef, ask: OwnedAsk) -> Self {
        Self::Task {
            req,
            from: 0,
            task,
            ask,
        }
    }

    pub(crate) fn req(&self) -> u64 {
        match self {
            Self::Emit { req, .. }
            | Self::Define { req, .. }
            | Self::Query { req, .. }
            | Self::Operate { req, .. }
            | Self::Task { req, .. } => *req,
        }
    }
}

/// The engine's side of a link.
pub(crate) trait Host: Send + Sync + 'static {
    /// The ledger epoch, the heartbeat interval in milliseconds, and the
    /// engine's default step policy, for the welcome.
    fn welcome(&self) -> (u32, u32, Policy);

    /// The link keys, by id.
    fn keys(&self) -> &HashMap<u32, Arc<PeerKey>>;

    /// Whether a link may define pipelines.
    fn remote_define(&self) -> bool;

    /// Reports a refusal to the security sink and the monitor.
    fn report(&self, refusal: &LinkRefusal);

    /// Runs a job for `key` (on the link from `peer`) and encodes its
    /// reply. Blocks until the reply is due (an emit's record is durable).
    fn run(&self, job: Job, key: &PeerKey, peer: Option<SocketAddr>, out: &mut Vec<u8>);

    /// Starts a watch of the engine's monitor events; the watch stops when
    /// the returned guard is dropped.
    fn watch(&self, sink: Box<dyn FnMut(&crate::MonitorEvent) + Send>) -> Box<dyn Send>;

    /// The connection serves `handlers`, up to `capacity` tasks at once;
    /// the engine queues their tasks on `sink`. Returns the connection's
    /// serving id and a guard that ends the serving when dropped; `None`
    /// when the engine is shutting down.
    fn serve(
        &self,
        key: &PeerKey,
        capacity: u32,
        handlers: &[&str],
        instance: Option<&str>,
        sink: Arc<dyn TaskSink>,
    ) -> Option<(u64, Box<dyn Send>)>;

    /// A heartbeat for `task` from the serving connection `from`, with the
    /// progress it reports.
    fn heartbeat(
        &self,
        from: u64,
        task: &TaskRef,
        progress: Option<u64>,
        key: &PeerKey,
        peer: Option<SocketAddr>,
    );

    /// The answer to the probe `nonce` from the serving connection `from`:
    /// the tasks its worker runs.
    fn probed(&self, from: u64, nonce: u64, tokens: &[crate::Token]);

    /// The task requests the serving connection `from` received and has
    /// not answered, which its line keeps from each request's arrival
    /// (D-087). Given `keep`, the connection counts on that list instead: a
    /// line that serves again keeps its list, so requests still queued
    /// from before go on counting. `None`: not counted.
    fn arrivals(&self, from: u64, keep: Option<Arc<Arrivals>>) -> Option<Arc<Arrivals>> {
        let _ = (from, keep);
        None
    }
}

/// Encodes an error reply. A subject or reason past the wire's limits is
/// cut at a character boundary.
pub(crate) fn error_reply(req: u64, e: &WireError, out: &mut Vec<u8>) {
    fn cut(s: &str, max: usize) -> &str {
        let mut at = s.len().min(max);
        while !s.is_char_boundary(at) {
            at -= 1;
        }
        &s[..at]
    }
    let msg = Msg::Error {
        req,
        code: e.code,
        value: e.value,
        subject: cut(&e.subject, super::wire::SUBJECT_MAX),
        reason: cut(&e.reason, crate::ledger::codec::REASON_MAX),
    };
    // Within every limit by construction.
    let _ = msg.encode(out);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_long_reason_is_cut_to_the_limit_on_a_char_boundary() -> Result<(), String> {
        let reason = "é".repeat(crate::ledger::codec::REASON_MAX);
        let mut e = WireError::new(code::LEDGER, reason);
        e.subject = "ü".repeat(super::super::wire::SUBJECT_MAX);
        let mut out = Vec::new();
        error_reply(7, &e, &mut out);
        match Msg::decode(&out).map_err(|e| e.describe())? {
            Msg::Error {
                req,
                code,
                subject,
                reason,
                ..
            } => {
                assert_eq!((req, code), (7, code::LEDGER));
                assert!(reason.len() <= crate::ledger::codec::REASON_MAX);
                assert!(reason.chars().all(|c| c == 'é'));
                assert!(subject.len() <= super::super::wire::SUBJECT_MAX);
                assert!(subject.chars().all(|c| c == 'ü'));
            }
            other => return Err(format!("{other:?}")),
        }
        Ok(())
    }

    #[test]
    fn test_only_requests_become_jobs() {
        let emit = Msg::Emit {
            req: 4,
            topic: "t",
            key: Some(b"k"),
            headers: vec![("h", b"v")],
            payload: b"p",
            strict: true,
        };
        assert_eq!(
            Job::of(&emit),
            Some(Job::Emit {
                req: 4,
                topic: "t".into(),
                key: Some(b"k".to_vec()),
                headers: vec![("h".into(), b"v".to_vec())],
                payload: b"p".to_vec(),
                strict: true,
            })
        );
        assert_eq!(Job::of(&Msg::Ping { nonce: 1 }), None);
        assert_eq!(Job::of(&Msg::Bye { reason: "" }), None);
    }
}
