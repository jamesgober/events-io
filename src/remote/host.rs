//! What a listening engine does for its links (D-069): the requests a link
//! hands over, as owned jobs that run off the network thread (an emit or a
//! define waits for its record to be durable), and the stable error codes
//! the replies carry.

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use super::{door::LinkRefusal, keys::PeerKey, wire::Msg};
use crate::{
    error::{DefineError, EmitError},
    pipeline::Policy,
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
    /// The engine is at its in-flight limit.
    pub(crate) const BUSY: u16 = 6;
    /// The tenant is at its in-flight limit.
    pub(crate) const TENANT_BUSY: u16 = 7;
    /// The engine is shutting down.
    pub(crate) const SHUTTING_DOWN: u16 = 8;
    /// The ledger failed.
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
}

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
    Define {
        req: u64,
        name: String,
        spec: Vec<u8>,
    },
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
            },
            _ => return None,
        })
    }

    pub(crate) fn req(&self) -> u64 {
        match self {
            Self::Emit { req, .. } | Self::Define { req, .. } => *req,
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
}

/// The code and reason an emit's error goes on the wire with.
pub(crate) fn emit_error(e: &EmitError) -> (u16, String) {
    let code = match e {
        EmitError::InvalidTopic { .. } => code::INVALID_TOPIC,
        EmitError::TooLarge { .. } => code::TOO_LARGE,
        EmitError::InvalidHeader { .. } => code::INVALID_HEADER,
        EmitError::NoPipeline { .. } => code::NO_PIPELINE,
        EmitError::TooManyRuns { .. } => code::TOO_MANY_RUNS,
        EmitError::Busy { .. } => code::BUSY,
        EmitError::TenantBusy { .. } => code::TENANT_BUSY,
        EmitError::ShuttingDown => code::SHUTTING_DOWN,
        _ => code::LEDGER,
    };
    (code, e.to_string())
}

/// The code and reason a define's error goes on the wire with.
pub(crate) fn define_error(e: &DefineError) -> (u16, String) {
    let code = match e {
        DefineError::ShuttingDown => code::SHUTTING_DOWN,
        DefineError::Ledger(_) => code::LEDGER,
        _ => code::DEFINE_REFUSED,
    };
    (code, e.to_string())
}

/// Encodes an error reply. A reason past the wire's limit is cut at a
/// character boundary.
pub(crate) fn error_reply(req: u64, code: u16, reason: &str, out: &mut Vec<u8>) {
    let max = crate::ledger::codec::REASON_MAX;
    let mut cut = reason.len().min(max);
    while !reason.is_char_boundary(cut) {
        cut -= 1;
    }
    let msg = Msg::Error {
        req,
        code,
        reason: &reason[..cut],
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
        let mut out = Vec::new();
        error_reply(7, code::LEDGER, &reason, &mut out);
        match Msg::decode(&out).map_err(|e| e.describe())? {
            Msg::Error { req, code, reason } => {
                assert_eq!((req, code), (7, code::LEDGER));
                assert!(reason.len() <= crate::ledger::codec::REASON_MAX);
                assert!(reason.chars().all(|c| c == 'é'));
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
