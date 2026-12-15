//! # events_io
//!
//! The event and task pipeline engine. Something happens, the application
//! emits an event, and events-io runs the pipelines that event triggers:
//! ordered or branching series of steps, each one a local handler, a remote
//! service, or a built-in action. Every event, run, task, checkpoint and
//! result is in a durable ledger before anything depends on it, so a crash, a
//! dead worker or a frozen service never makes a task disappear; completions
//! are fenced and effects carry stable idempotency keys, so nothing happens
//! twice for effect. Work is pushed the moment it is ready, and an idle engine
//! makes no wake-ups. The same pipelines run in one process or on remote
//! workers, by configuration.
//!
//! There is no async runtime. Workers are threads; remote links run on
//! net-io.
//!
//! ## Status
//!
//! `0.1.0` is the foundation: the identifiers ([`RunId`], [`EventId`],
//! [`Token`], [`IdempotencyKey`]), the error types, and the ledger the engine
//! is built on (internal: its record format, epochs, single-writer lock,
//! recovery and compaction, crash-tested with the outage kit). The engine,
//! pipelines and task monitor follow from `0.2.0`; the design is in
//! `dev/PLAN.md` and the API draft in `docs/API.md` (both in the
//! [repository](https://github.com/jamesgober/events-io)).

#![doc(html_root_url = "https://docs.rs/events-io")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod core;
mod engine;
mod error;
mod id;
mod ledger;
mod pipeline;
mod topic;

pub use engine::{
    Builder, Ctx, DeadLetter, DeadLetters, EmitBuilder, Emitted, Engine, MAX_EMIT_BYTES, MAX_EMITS,
    MAX_HEADER_VALUE, MAX_HEADERS, MAX_KEY, MAX_OUTPUT, MAX_PAYLOAD, MAX_REASON, PipelineVersion,
    ShutdownReport, StepError,
};
pub use error::{
    CtxError, DeadLetterError, DefineError, EmitError, LedgerError, OpenError, RunError,
    ShutdownError,
};
pub use id::{EventId, IdempotencyKey, ParseIdError, RunId, Token};
pub use pipeline::{
    MAX_ATTEMPTS, MAX_STEPS, MAX_TRIGGERS, NAME_MAX, Pipeline, Policy, Retry, Step,
};

/// Entry points for the fuzz targets in `fuzz/`, built only under
/// `--cfg fuzzing` (which `cargo fuzz` sets). Not part of the API.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing {
    /// Decodes `data` as a ledger record: never panics, and whatever decodes
    /// encodes back to the same bytes. `Err` describes a broken invariant.
    pub fn ledger_decode(data: &[u8]) -> Result<(), String> {
        crate::ledger::codec::fuzz_check(data)
    }

    /// Decodes `data` as a pipeline definition: never panics, and whatever
    /// decodes encodes back to the same bytes.
    pub fn spec_decode(data: &[u8]) -> Result<(), String> {
        crate::pipeline::Spec::fuzz_check(data)
    }
}

/// Crate version string, populated by Cargo at build time.
///
/// # Examples
///
/// ```
/// assert!(!events_io::VERSION.is_empty());
/// ```
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    #[test]
    fn test_version_matches_the_manifest() {
        assert_eq!(super::VERSION, env!("CARGO_PKG_VERSION"));
    }
}
