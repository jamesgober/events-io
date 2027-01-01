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
//! `0.4.0` adds pipeline files ([`Engine::load`], [`Engine::load_str`]),
//! conditions ([`Step::when`], [`Condition`]), sagas ([`Step::compensate`])
//! and [`Engine::cancel`], durable timers ([`Step::delay`],
//! [`Step::wait_cron`]) and cron triggers ([`Pipeline::cron`]). The task
//! monitor (leases, heartbeats, checkpoints, sub-tasks, verdicts, fencing,
//! replacement, the monitoring API in [`Monitor`]) came in `0.3.0`, and the
//! engine ([`Engine`]: emit, pipelines in code, retries, the outbox, dedupe
//! keys, dead letters) in `0.2.0`, on the ledger from `0.1.0`. The design is in `dev/PLAN.md`, the API in
//! `docs/API.md` and how it is built in `docs/ARCHITECTURE.md` (all in the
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
mod locks;
mod pipeline;
#[cfg(feature = "remote")]
mod remote;
mod seal;
mod steps;
mod topic;

pub use engine::{
    AttemptFailure, Builder, Check, ComponentHealth, Ctx, DeadLetter, DeadLetterKind, DeadLetters,
    EmitBuilder, Emitted, Engine, Health, LedgerInfo, MAX_CHECKPOINT, MAX_EMIT_BYTES, MAX_EMITS,
    MAX_HEADER_VALUE, MAX_HEADERS, MAX_KEY, MAX_OUTPUT, MAX_PAYLOAD, MAX_REASON, MAX_SUBTASK_BYTES,
    MAX_SUBTASKS, Monitor, MonitorEvent, MonitorSink, NO_TENANT, PipelineRuns, PipelineVersion,
    RemoteWorker, RetiredWorker, RunDetail, RunStatus, ShutdownReport, Snapshot, StepDetail,
    StepError, StepLatency, StepStatus, Stuck, TaskFilter, TaskInfo, Verdict, WatchHandle,
    WorkerInfo, WorkerState,
};
pub use error::{
    CancelError, CtxError, DeadLetterError, DefineError, EmitError, FileError, LedgerError,
    MonitorError, OpenError, RunError, ShutdownError,
};
pub use id::{EventId, IdempotencyKey, ParseIdError, RunId, Token};
pub use pipeline::{
    CatchUp, Condition, ConditionSubject, Effect, MAX_ATTEMPTS, MAX_CONDITION_VALUE, MAX_DELAY,
    MAX_REPLACEMENTS, MAX_STEPS, MAX_TRIGGERS, NAME_MAX, Pipeline, Policy, Retry, Step,
};
#[cfg(feature = "remote")]
pub use remote::keys::{PeerKey, RemoteKey, Rights};
#[cfg(feature = "remote")]
pub use remote::supervisor::{INSTANCE_ENV, Supervising, Supervisor, WorkerProcess};
#[cfg(feature = "seal")]
pub use seal::SEAL_KEY_LEN;
#[cfg(any(feature = "http", feature = "remote"))]
pub use steps::security::{SECURITY_LOG_CAP, SecurityLog, SecuritySignal, SecuritySink};
#[cfg(any(feature = "email", feature = "http"))]
pub use steps::wire::WIRE_KEY_LEN;
pub use steps::{
    ValueError,
    db::{Applied, Database, DbError, MAX_ROW_BYTES, MAX_ROW_KEY, MemoryDatabase, Write, WriteOp},
    email::{Email, MAX_ADDRESS, MAX_HTML, MAX_RECIPIENTS, MAX_SUBJECT, MAX_TEXT},
    http::{Http, MAX_HTTP_HEADER_VALUE, MAX_HTTP_HEADERS, MAX_URL},
    notify::{MAX_BODY, MAX_DATA, MAX_RECIPIENT, MAX_TITLE, Notification, Notifier, NotifyError},
};
#[cfg(feature = "http")]
pub use steps::{
    egress::{EgressPolicy, Refusal, StandardEgress},
    http_send::{DEFAULT_HTTP_TIMEOUT, HttpConfig, MAX_HTTP_TIMEOUT},
    security::SIGNAL_EGRESS_REFUSED,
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

    /// Reads `data` as a pipeline file: never panics, and every error points
    /// inside the text.
    pub fn pipeline_file(data: &[u8]) -> Result<(), String> {
        crate::pipeline::file::fuzz_check(data)
    }

    /// Decodes `data` as a database write: never panics, and whatever
    /// decodes encodes back to the same bytes.
    pub fn db_write_value(data: &[u8]) -> Result<(), String> {
        crate::steps::db::fuzz_check(data)
    }

    /// Decodes `data` as a notification: never panics, and whatever
    /// decodes encodes back to the same bytes.
    pub fn notification_value(data: &[u8]) -> Result<(), String> {
        crate::steps::notify::fuzz_check(data)
    }

    /// Decodes `data` as an email: never panics, and whatever decodes
    /// encodes back to the same bytes.
    pub fn email_value(data: &[u8]) -> Result<(), String> {
        crate::steps::email::fuzz_check(data)
    }

    /// Parses `data` as an HTTP step's URL: never panics, and whatever
    /// parses renders to a URL that parses to the same place.
    pub fn http_url(data: &[u8]) -> Result<(), String> {
        crate::steps::http::fuzz_url(data)
    }

    /// Reads `data` as an HTTP server's reply: never panics, and a kept
    /// body is within the cap.
    #[cfg(feature = "http")]
    pub fn http_response(data: &[u8]) -> Result<(), String> {
        crate::steps::http_send::fuzz_response(data)
    }

    /// Decodes `data` as `EIO/1` messages, alone and as a stream of frames:
    /// never panics, frames keep to the cap, and whatever decodes encodes
    /// back to the same bytes.
    #[cfg(feature = "remote")]
    pub fn wire_decode(data: &[u8]) -> Result<(), String> {
        crate::remote::wire::fuzz_check(data)
    }

    /// Decodes `data` as the frames read before authentication (a hello and
    /// its reply): never panics, whatever decodes encodes back to the same
    /// bytes, and a hello with any public key in it runs the listener's
    /// half of the handshake without panicking.
    #[cfg(feature = "remote")]
    pub fn hello(data: &[u8]) -> Result<(), String> {
        crate::remote::wire::fuzz_hello(data)
    }

    /// Opens `data` as sealed bytes and as a ledger record with seal keys:
    /// never panics, an opened record holds nothing sealed, and sealed bytes
    /// open only in their own place.
    #[cfg(feature = "seal")]
    pub fn sealed_envelope(data: &[u8]) -> Result<(), String> {
        crate::seal::fuzz_check(data)
    }

    /// Parses `data` as a cron expression: never panics, and each tick a
    /// parsed expression finds is later than the last, on a minute.
    pub fn cron(data: &[u8]) -> Result<(), String> {
        crate::pipeline::cron::fuzz_check(data)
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

/// Sockets for tests.
#[cfg(test)]
pub(crate) mod test_net {
    use std::{io, net::TcpListener, time::Duration};

    /// A listener on a free loopback port. A shared machine can run short of
    /// socket buffers or ports for a moment (Windows: error 10055, "the
    /// system lacked sufficient buffer space"), and a test's own server then
    /// fails to start although nothing under test is wrong; so the bind is
    /// tried again for up to 2 s before its error is returned. Only the
    /// tests of features `http` and `remote` open sockets.
    #[cfg_attr(not(any(feature = "http", feature = "remote")), allow(dead_code))]
    pub(crate) fn bind_loopback() -> io::Result<TcpListener> {
        let mut tries = 0;
        loop {
            match TcpListener::bind("127.0.0.1:0") {
                Ok(l) => return Ok(l),
                Err(e) if tries >= 100 => return Err(e),
                Err(_) => {
                    tries += 1;
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }

    /// An engine from `build`, built again while its listen fails, for up
    /// to 2 s, for the reason `bind_loopback` gives: a test's engine that
    /// listens on a free loopback port. A build whose listen failed has
    /// closed what it opened, its directory included, so the next try can
    /// open the same one.
    #[cfg(feature = "remote")]
    pub(crate) fn listening(
        build: impl Fn() -> Result<crate::Engine, crate::OpenError>,
    ) -> Result<crate::Engine, crate::OpenError> {
        let mut tries = 0;
        loop {
            match build() {
                Err(crate::OpenError::InvalidConfig { what: "listen", .. }) if tries < 100 => {
                    tries += 1;
                    std::thread::sleep(Duration::from_millis(20));
                }
                built => return built,
            }
        }
    }
}

/// The files the unit tests read, under `tests/`: the sealed envelope's
/// golden file, the fuzz seed corpora and the HTTP tests' certificates and
/// key. The package ships them all but the HTTPS server's key and
/// certificate, and CI runs the packaged crate's tests, so a test that reads
/// a file the package leaves out fails there; the error names the file.
#[cfg(test)]
pub(crate) mod test_files {
    use std::path::{Path, PathBuf};

    /// `rel` under the crate's root.
    pub(crate) fn path(rel: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
    }

    /// The bytes of the file `rel`.
    #[cfg_attr(not(any(feature = "seal", feature = "http")), allow(dead_code))]
    pub(crate) fn read(rel: &str) -> Result<Vec<u8>, String> {
        std::fs::read(path(rel)).map_err(|e| missing(rel, &e))
    }

    /// True in a packaged crate, where `rel` is a file the package leaves
    /// out on purpose; the test that needs it then says so and skips. Only
    /// the HTTPS test's server key and certificate are left out like this,
    /// so that no private key ships.
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    pub(crate) fn left_out(rel: &str) -> bool {
        if packaged() && !path(rel).exists() {
            eprintln!("skipped: {rel} is not in the package");
            return true;
        }
        false
    }

    /// The files in the directory `rel`.
    pub(crate) fn list(rel: &str) -> Result<Vec<PathBuf>, String> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(path(rel)).map_err(|e| missing(rel, &e))? {
            files.push(entry.map_err(|e| missing(rel, &e))?.path());
        }
        Ok(files)
    }

    /// Cargo writes `Cargo.toml.orig` into every package it makes.
    fn packaged() -> bool {
        path("Cargo.toml.orig").exists()
    }

    fn missing(rel: &str, e: &std::io::Error) -> String {
        if packaged() {
            format!("{rel}: {e}; the package leaves it out (Cargo.toml's exclude)")
        } else {
            format!("{rel}: {e}")
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_version_matches_the_manifest() {
        assert_eq!(super::VERSION, env!("CARGO_PKG_VERSION"));
    }
}
