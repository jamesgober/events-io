//! The model test: random sequences of emits, single steps, runs to idle,
//! compactions, restarts, replays, discards and monitor fences against an
//! inline engine.
//!
//! After every operation the ledger is copied as it stands and a second
//! engine recovers from the copy: its state must equal the live engine's
//! (replay at every prefix). Throughout, no step completes twice, no
//! sub-task runs twice, every attempt resumes from the last checkpoint that
//! was acknowledged, and the counts the engine keeps match its runs.
//!
//! A reference model says what must happen: each step's outcome follows
//! from the payload, so the reference knows which runs end in the
//! dead-letter queue and which finish, and what each dedupe key answers. At
//! the end the engine, run to idle, must agree with it.
//!
//! The "fork" pipeline has two branches, so a step of one becomes ready
//! while the other's task is still out, where a monitor fence can take it.
//!
//! The "saga" pipeline compensates: every step has a compensation, which
//! may fail once or for good (by the payload). Runs may be cancelled. At the
//! end every compensated or cancelled saga run has undone exactly the steps
//! it completed, the last one first, each once; a dead-lettered one has
//! undone a prefix of them.
//!
//! The "once" pipeline's step runs at most once. An operation records its
//! effect as started without running it, then replaces its worker or
//! restarts the engine: the run must end in the dead-letter queue as an
//! unknown effect, as must one whose handler panics, until a replay settles
//! it.
//!
//! The "store" pipeline writes a row through a key-honouring database that
//! outlives restarts: every run the reference expects to finish has its
//! row at the end, and the database applied each key once.
//!
//! The "tell" pipeline sends a notification to a topic: every run the
//! reference expects to finish has it delivered exactly once.
//!
//! With feature `email`, the "mail" pipeline sends an email to a small
//! SMTP server the whole test shares: every run the reference expects to
//! finish delivered at least one copy, and every copy of a run carries the
//! one `Message-ID` derived from its key.
//!
//! With feature `http`, the "post" pipeline sends a request to a small HTTP
//! server the whole test shares: every run the reference expects to
//! finish delivered at least one request, and every request of a run
//! carries the one `Idempotency-Key` derived from its key.
//!
//! Every emit names one of three tenants (or none) by its payload, under a
//! tenant quota too large to refuse anything: the tenant counts must equal
//! a replay's, and the live runs' tenants.
//!
//! With feature `seal`, the "dag" and "saga" pipelines are sealed (their
//! checkpoints, sub-task outputs, step outputs and follow-ups), so every
//! recovery at every prefix also opens what was sealed, and must match.
//!
//! With feature `remote`, some emits go over a link on the simulated
//! network, each with a fault: the connection cut before the request
//! reaches the engine, after it does (the reply lost), after the reply, the
//! engine falling silent until the client gives up on it, or the first dial
//! refused. The reference treats them as local emits: an application key
//! answers its first runs, and an emit without one (a generated key over
//! the link) starts its runs once, however often the client resends it.
//!
//! With feature `remote` too, the "far" pipeline's step is served on a link
//! (D-072): the test is its worker, over the simulated network. Each `Far`
//! operation collects the tasks out on links over a clean connection, then
//! answers one over a connection with a fault (a cut before or after the
//! request, or the reply held), as its plan says: it completes, checkpoints
//! and records a sub-task first, fails for good, or fails once then
//! completes. Or the monitor judges the task lost, and its result must be
//! refused; or a result from before a restart is sent, and must be refused
//! (or found already recorded). A step's result is recorded once, however
//! often a cut makes the worker resend it.
//!
//! 256 cases by default; `EVENTS_IO_MODEL_CASES=10000` for the full run.
//! The same cases run again on a ledger directory in standby mode (D-076),
//! a sixty-fourth as many: there every check opens a copy of the directory,
//! which is a takeover from the live engine, and every reopen takes the
//! next term and replays the fenced logs.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use proptest::prelude::*;
use wal_db::WalStore;

use super::{Engine, Policy, RunStatus, StepError, Verdict, now_ms};
#[cfg(feature = "remote")]
use crate::remote::sim::{Fault, Sim};
use crate::{
    core::StepState,
    id::RunId,
    pipeline::{Condition, Effect, Pipeline, Retry, Step},
};

/// An in-memory store that outlives the engine using it, and can be copied.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Shared {
    fn copy(&self) -> Self {
        let bytes = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Self(Arc::new(Mutex::new(bytes)))
    }
}

impl WalStore for Shared {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        let mut d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = usize::try_from(offset).unwrap_or(usize::MAX);
        if d.len() < at + bytes.len() {
            d.resize(at + bytes.len(), 0);
        }
        d[at..at + bytes.len()].copy_from_slice(bytes);
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = usize::try_from(offset).unwrap_or(usize::MAX).min(d.len());
        let n = buf.len().min(d.len() - at);
        buf[..n].copy_from_slice(&d[at..at + n]);
        Ok(n)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        let mut d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        d.truncate(usize::try_from(len).unwrap_or(usize::MAX));
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        Ok(())
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(self.0.lock().unwrap_or_else(PoisonError::into_inner).len() as u64)
    }
}

/// Where a case's ledger lives: in memory, or in a directory in standby
/// mode (D-076), where opening a copy is a takeover from a live owner and
/// every reopen takes the next term.
#[derive(Clone)]
enum Store {
    Mem(Shared),
    Standby(Arc<crate::ledger::tests::TempDir>),
}

impl Store {
    fn copy(&self) -> Result<Self, String> {
        match self {
            Self::Mem(s) => Ok(Self::Mem(s.copy())),
            Self::Standby(dir) => {
                let to = crate::ledger::tests::TempDir::new("model-standby-copy");
                copy_dir(dir.path(), to.path()).map_err(|e| format!("copy the ledger: {e}"))?;
                Ok(Self::Standby(Arc::new(to)))
            }
        }
    }
}

/// Copies a ledger directory as it stands, but for the lock files the live
/// engine holds. Read and written whole: std opens a file to read with
/// every share mode, so a segment the live engine holds open is readable.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        let name = e.file_name();
        if name == "LOCK" {
            continue;
        }
        if e.file_type()?.is_dir() {
            copy_dir(&e.path(), &to.join(&name))?;
        } else {
            std::fs::write(to.join(&name), std::fs::read(e.path())?)?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
enum Op {
    Emit {
        topic: u8,
        payload: Vec<u8>,
        key: Option<u8>,
        /// Below [`LOCAL`] a local emit; otherwise, with feature `remote`,
        /// an emit over a link with fault `via - LOCAL`.
        via: u8,
    },
    Step,
    Idle,
    Compact,
    Reopen,
    Replay(u8),
    Discard(u8),
    /// Cancels one of the live runs.
    Cancel(u8),
    /// The monitor takes the next queued task away; the stale task then
    /// runs anyway, and must change nothing.
    Fence(u8),
    /// The clock moves on this many 30-day months, and the cron trigger
    /// looks for a tick due.
    Cron(u8),
    /// The next queued task, if it is an at-most-once step, records that
    /// its effect started and goes no further; then its worker is replaced
    /// (even) or the engine restarts (odd). Any other task runs.
    Mark(u8),
    /// With feature `remote`, the worker of the "far" pipeline acts on one
    /// task out on a link.
    Far(u8),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0u8..12, proptest::collection::vec(any::<u8>(), 1..4), proptest::option::of(0u8..3), 0u8..LOCAL + 6)
            .prop_map(|(topic, payload, key, via)| Op::Emit { topic, payload, key, via }),
        4 => Just(Op::Step),
        1 => Just(Op::Idle),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
        1 => any::<u8>().prop_map(Op::Replay),
        1 => any::<u8>().prop_map(Op::Discard),
        2 => any::<u8>().prop_map(Op::Fence),
        1 => any::<u8>().prop_map(Op::Cancel),
        1 => (0u8..15).prop_map(Op::Cron),
        1 => any::<u8>().prop_map(Op::Mark),
        2 => any::<u8>().prop_map(Op::Far),
    ]
}

/// The share of emits that stay local: [`LOCAL`] in `LOCAL + 6`.
const LOCAL: u8 = 10;

const TOPICS: [&str; 12] = [
    "t.dag", "t.one", "f.x", "none", "t.saga", "t.wait", "t.once", "t.db", "t.tell", "t.mail",
    "t.http", "t.far",
];

/// The cron trigger of pipeline "yearly". A tick a year keeps the real
/// clock out of it: the test moves a clock of its own.
const YEARLY: &str = "0 0 1 1 *";

/// What the handlers saw, across restarts.
#[derive(Default)]
struct Seen {
    /// Completed executions per (run, step).
    done: HashMap<(RunId, String), u32>,
    /// Sub-task executions per (run, step).
    subtasks: HashMap<(RunId, String), u32>,
    /// The last checkpoint acknowledged per (run, step).
    checkpoints: HashMap<(RunId, String), Vec<u8>>,
    /// Attempts that resumed from anything else.
    wrong_resume: Vec<String>,
    /// Every handler start: (run, step, whether it undoes the step).
    started: Vec<(RunId, String, bool)>,
    /// The steps of each run in the order they completed.
    completed: HashMap<RunId, Vec<String>>,
    /// The steps of each run in the order they were undone.
    undone: HashMap<RunId, Vec<String>>,
    /// The database the "store" pipeline writes to, across restarts.
    db: Arc<crate::MemoryDatabase>,
    /// Notifications delivered, by the run that sent them.
    told: HashMap<Vec<u8>, u32>,
    /// The mail server of the "mail" pipeline, across restarts.
    #[cfg(feature = "email")]
    smtp: Option<&'static MailSink>,
    /// The HTTP server of the "post" pipeline, across restarts.
    #[cfg(feature = "http")]
    http: Option<&'static HttpSink>,
}

/// The one HTTP server of the whole test, for the reason [`MailSink`]
/// gives: it keeps the `Idempotency-Key` of each request until a case
/// drains them, and answers 200.
#[cfg(feature = "http")]
struct HttpSink {
    port: u16,
    keys: Arc<Mutex<Vec<String>>>,
}

#[cfg(feature = "http")]
impl HttpSink {
    fn get() -> Result<&'static Self, String> {
        static SINK: std::sync::OnceLock<Result<HttpSink, String>> = std::sync::OnceLock::new();
        SINK.get_or_init(|| {
            let listener = crate::test_net::bind_loopback().map_err(|e| e.to_string())?;
            let port = listener.local_addr().map_err(|e| e.to_string())?.port();
            let keys = Arc::new(Mutex::new(Vec::new()));
            let kept = Arc::clone(&keys);
            std::thread::spawn(move || {
                for conn in listener.incoming().flatten() {
                    let kept = Arc::clone(&kept);
                    std::thread::spawn(move || {
                        let _ = serve_http(conn, &kept);
                    });
                }
            });
            Ok(HttpSink { port, keys })
        })
        .as_ref()
        .map_err(Clone::clone)
    }

    fn config(&self) -> crate::HttpConfig {
        let egress = crate::StandardEgress::new()
            .allow(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 32)
            .with_ports(&[self.port]);
        crate::HttpConfig::new().egress(egress)
    }

    /// The Idempotency-Keys received since the last drain.
    fn drain(&self) -> Vec<String> {
        std::mem::take(&mut *self.keys.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// One HTTP connection: the request's key is kept, and it is answered 200.
#[cfg(feature = "http")]
fn serve_http(mut conn: std::net::TcpStream, keys: &Mutex<Vec<String>>) -> std::io::Result<()> {
    use std::io::{Read, Write};
    conn.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut http = http_net::ServerConn::new();
    let mut key = String::new();
    loop {
        match http.poll().map_err(std::io::Error::other)? {
            http_net::ServerEvent::Request(req) => {
                key = req
                    .header_str("idempotency-key")
                    .unwrap_or_default()
                    .to_owned();
            }
            http_net::ServerEvent::RequestEnd => break,
            http_net::ServerEvent::NeedInput => {
                let buf = http.read_buf();
                let n = conn.read(buf)?;
                if n == 0 {
                    return Ok(());
                }
                http.commit(n);
            }
            _ => {}
        }
    }
    keys.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(key);
    let mut out = Vec::new();
    http.respond(&http_net::Response::text(200, "ok"), &mut out)
        .map_err(std::io::Error::other)?;
    conn.write_all(&out)
}

/// The one mail server of the whole test: a listener that is never
/// dropped, keeping the `Message-ID` of each message until a case drains
/// them. A server per case (smtp-net's `TestServer`) ran Windows out of
/// ephemeral ports within 10,000 cases, and a server whose drop then could
/// not wake its own accept loop hung the test.
#[cfg(feature = "email")]
struct MailSink {
    port: u16,
    ids: Arc<Mutex<Vec<String>>>,
}

#[cfg(feature = "email")]
impl MailSink {
    fn get() -> Result<&'static Self, String> {
        static SINK: std::sync::OnceLock<Result<MailSink, String>> = std::sync::OnceLock::new();
        SINK.get_or_init(|| {
            let listener = crate::test_net::bind_loopback().map_err(|e| e.to_string())?;
            let port = listener.local_addr().map_err(|e| e.to_string())?.port();
            let ids = Arc::new(Mutex::new(Vec::new()));
            let kept = Arc::clone(&ids);
            std::thread::spawn(move || {
                for conn in listener.incoming().flatten() {
                    let kept = Arc::clone(&kept);
                    std::thread::spawn(move || {
                        let _ = serve_mail(conn, &kept);
                    });
                }
            });
            Ok(MailSink { port, ids })
        })
        .as_ref()
        .map_err(Clone::clone)
    }

    fn server(&self) -> Result<smtp_net::Server, String> {
        smtp_net::Server::builder("127.0.0.1", smtp_net::Security::PlaintextLoopback)
            .port(self.port)
            .timeouts(smtp_net::Timeouts::local())
            .build()
            .map_err(|e| e.to_string())
    }

    /// The Message-IDs received since the last drain.
    fn drain(&self) -> Vec<String> {
        std::mem::take(&mut *self.ids.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// One SMTP connection: every message is accepted, and its `Message-ID`
/// kept.
#[cfg(feature = "email")]
fn serve_mail(conn: std::net::TcpStream, ids: &Mutex<Vec<String>>) -> std::io::Result<()> {
    use std::io::{BufRead, BufReader, Write};
    conn.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut out = conn.try_clone()?;
    let mut lines = BufReader::new(conn);
    out.write_all(b"220 model ESMTP\r\n")?;
    let mut line = String::new();
    loop {
        line.clear();
        if lines.read_line(&mut line)? == 0 {
            return Ok(());
        }
        match line.get(..4).unwrap_or("").to_ascii_uppercase().as_str() {
            "EHLO" => out.write_all(b"250-model\r\n250 8BITMIME\r\n")?,
            "MAIL" | "RCPT" | "RSET" | "NOOP" => out.write_all(b"250 2.0.0 ok\r\n")?,
            "QUIT" => return out.write_all(b"221 2.0.0 bye\r\n"),
            "DATA" => {
                out.write_all(b"354 go\r\n")?;
                let mut id = None;
                loop {
                    line.clear();
                    if lines.read_line(&mut line)? == 0 {
                        return Ok(());
                    }
                    if line == ".\r\n" {
                        break;
                    }
                    if id.is_none() {
                        id = line
                            .strip_prefix("Message-ID: ")
                            .map(|v| v.trim().trim_matches(['<', '>']).to_owned());
                    }
                }
                ids.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(id.unwrap_or_default());
                out.write_all(b"250 2.0.0 queued\r\n")?;
            }
            _ => out.write_all(b"502 5.5.1 no\r\n")?,
        }
    }
}

/// The wire key of the "mail" and "post" pipelines.
#[cfg(any(feature = "email", feature = "http"))]
const WIRE: [u8; crate::WIRE_KEY_LEN] = [3; crate::WIRE_KEY_LEN];

type Done = Arc<Mutex<Seen>>;

const VERDICTS: [Verdict; 6] = [
    Verdict::Frozen,
    Verdict::Stalled,
    Verdict::Crashed,
    Verdict::Lost,
    Verdict::Misbehaving,
    Verdict::TimedOut,
];

#[cfg(feature = "seal")]
const SEAL: [u8; crate::SEAL_KEY_LEN] = [5; crate::SEAL_KEY_LEN];

/// The first connection's fault for a link operation chosen by `fault`.
/// Client frames: hello, proving ping, request; engine frames: hello reply,
/// welcome, pong, reply.
#[cfg(feature = "remote")]
fn faults_of(fault: u8) -> Vec<Fault> {
    match fault % 6 {
        0 => vec![Fault::None],
        1 => vec![Fault::CutUp(2)],
        2 => vec![Fault::CutUp(3)],
        3 => vec![Fault::CutDown(4)],
        4 => vec![Fault::HoldDown(3)],
        _ => vec![Fault::Refuse],
    }
}

/// A connected engine over the simulated network to `engine`, whose
/// connections have `faults` in order (D-071), and the network, which counts the
/// connections that carried more than the handshake: a request that went
/// out on more than one may have reached the engine twice, so its resend is
/// answered as a copy. That is not only the faults' doing: the link
/// heartbeat here is 10 ms, and a client that hears nothing for three of
/// them (a slow durable write, a loaded machine) reconnects and sends its
/// pending requests again.
#[cfg(feature = "remote")]
fn linked(engine: &Engine, faults: Vec<Fault>) -> Result<(Engine, Arc<Sim>), TestCaseError> {
    use crate::remote::{
        door::DoorConfig,
        keys::{PeerKey, RemoteKey, Rights},
        listen::{Config, Hosted},
        sim::Script,
    };
    const SECRET: [u8; 32] = [3; 32];
    let config = Config {
        addr: String::new(),
        keys: vec![Arc::new(
            PeerKey::new("model", 1, &SECRET).rights(Rights::ALL),
        )],
        define: true,
        heartbeat: Duration::from_millis(10),
        door: DoorConfig::default(),
        jobs: 1,
        hello_timeout: Duration::from_secs(1),
        resend: Duration::from_secs(60),
    };
    let host: Arc<dyn crate::remote::host::Host> = Arc::new(Hosted::new(
        Arc::downgrade(engine.inner()),
        &config,
        Arc::new(crate::SecurityLog::new()),
    ));
    let sim = Arc::new(Sim::new(host, Script::new(faults)));
    let connected = Engine::connected_over(
        Arc::clone(&sim) as Arc<dyn crate::remote::client::Dialer>,
        &RemoteKey::new(1, &SECRET),
        Duration::from_secs(10),
    )
    .map_err(|e| TestCaseError::fail(e.to_string()))?;
    Ok((connected, sim))
}

/// An emit over a link on the simulated network, with fault `fault`; the
/// answer, and how many connections carried more than the handshake (more
/// than one: the engine may have seen the request before the connection
/// that answered it).
#[cfg(feature = "remote")]
fn remote_emit(
    engine: &Engine,
    topic: &str,
    payload: &[u8],
    key: Option<&[u8]>,
    tenant: Option<&[u8]>,
    fault: u8,
) -> Result<(super::Emitted, usize), TestCaseError> {
    let (em, carried, _) = link_emit(engine, topic, payload, key, tenant, faults_of(fault))?;
    Ok((em, carried))
}

/// [`remote_emit`] over connections with `faults`, and the network, every
/// connection of which has stopped. A client that heard nothing for three
/// heartbeats answers from its resend on the next connection while the one
/// it gave up on may still be running the request: an emit answered there
/// as a copy, as soon as the first one's record is durable, leaves that
/// first one still to start its runs' steps, and a timer step records its
/// deadline then. The model reads the live state and copies the ledger
/// after this returns, so that has to be over first.
#[cfg(feature = "remote")]
fn link_emit(
    engine: &Engine,
    topic: &str,
    payload: &[u8],
    key: Option<&[u8]>,
    tenant: Option<&[u8]>,
    faults: Vec<Fault>,
) -> Result<(super::Emitted, usize, Arc<Sim>), TestCaseError> {
    let (connected, sim) = linked(engine, faults)?;
    let mut b = connected.emit_with(topic, payload);
    if let Some(k) = key {
        b = b.key(k);
    }
    if let Some(t) = tenant {
        b = b.header("tenant", t);
    }
    let sent = b
        .send()
        .map_err(|e| TestCaseError::fail(format!("remote emit: {e}")));
    let carried = sim.carried();
    let _ = connected.shutdown(Duration::from_secs(1));
    sim.finish();
    Ok((sent?, carried, sim))
}

/// A link emit is over on every connection when [`link_emit`] returns,
/// also on one the client gave up on while it still had the request to
/// run, here for 1.5 s while the client resends on the next.
#[cfg(feature = "remote")]
#[test]
fn test_model_a_link_emit_is_over_on_every_connection_when_it_returns() -> Result<(), String> {
    let engine = open(&Store::Mem(Shared::default()), None)?;
    engine
        .pipeline(
            Pipeline::new("timed")
                .on("t.wait")
                .step(Step::delay("d", Duration::ZERO)),
        )
        .map_err(|e| e.to_string())?;
    let (em, carried, sim) = link_emit(
        &engine,
        "t.wait",
        &[1],
        None,
        None,
        vec![Fault::Slow(Duration::from_millis(1500))],
    )
    .map_err(|e| e.to_string())?;
    // At least once more. The client gives up on a connection silent for
    // three heartbeats (30 ms here), so a busy machine that holds the
    // second connection's thread that long has it resent on a third, as
    // the answer is in `far`.
    assert!(
        carried >= 2,
        "the request was not resent on a second connection"
    );
    assert_eq!(em.runs.len(), 1, "{em:?}");
    assert_eq!(sim.running(), 0, "a connection still runs the request");
    engine
        .shutdown(Duration::from_secs(1))
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// What the model operates on a run with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operating {
    Cancel,
    Replay,
    Discard,
}

/// Operates on `run`: locally when `via` is below 128, otherwise (with
/// feature `remote`) through a connected engine over a link with fault
/// `via` (D-070, D-071).
fn operate(engine: &Engine, what: Operating, run: RunId, via: u8) -> Result<(), TestCaseError> {
    #[cfg(feature = "remote")]
    if via >= 128 {
        let (on, sim) = linked(engine, faults_of(via))?;
        let done = operate_on(&on, what, run);
        // Over on every connection before the state is read, as for
        // `link_emit`.
        let _ = on.shutdown(Duration::from_secs(1));
        sim.finish();
        return done;
    }
    let _ = via;
    operate_on(engine, what, run)
}

/// Operates on `run` through `on`.
fn operate_on(on: &Engine, what: Operating, run: RunId) -> Result<(), TestCaseError> {
    let fail = |e: String| TestCaseError::fail(format!("{what:?}: {e}"));
    match what {
        Operating::Cancel => on.cancel(run).map_err(|e| fail(e.to_string())),
        Operating::Replay => on
            .dead_letters()
            .replay(run)
            .map_err(|e| fail(e.to_string())),
        Operating::Discard => on
            .dead_letters()
            .discard(run)
            .map_err(|e| fail(e.to_string())),
    }
}

/// Without feature `remote` every emit is local.
#[cfg(not(feature = "remote"))]
fn remote_emit(
    engine: &Engine,
    topic: &str,
    payload: &[u8],
    key: Option<&[u8]>,
    tenant: Option<&[u8]>,
    _fault: u8,
) -> Result<(super::Emitted, usize), TestCaseError> {
    let mut b = engine.emit_with(topic, payload);
    if let Some(k) = key {
        b = b.key(k);
    }
    if let Some(t) = tenant {
        b = b.header("tenant", t);
    }
    Ok((b.send().map_err(|e| TestCaseError::fail(e.to_string()))?, 0))
}

fn open(store: &Store, done: Option<&Done>) -> Result<Engine, String> {
    let mut builder = Engine::builder();
    #[cfg(feature = "seal")]
    {
        builder = builder.seal_key(1, &SEAL);
    }
    if let Some(d) = done {
        let seen = d.lock().unwrap_or_else(PoisonError::into_inner);
        builder = builder.database(Arc::clone(&seen.db));
        #[cfg(feature = "email")]
        if let Some(server) = seen.smtp {
            builder = builder
                .smtp(server.server()?, "example.com")
                .wire_key(&WIRE);
        }
        #[cfg(feature = "http")]
        if let Some(server) = seen.http {
            builder = builder
                .http(server.config())
                .security_sink(Arc::new(crate::SecurityLog::new()))
                .wire_key(&WIRE);
        }
    }
    #[cfg(feature = "remote")]
    if done.is_some() {
        builder = builder.serve_any();
    }
    builder = match store {
        Store::Mem(s) => builder.ledger_store(s.clone()),
        Store::Standby(dir) => builder.dir(dir.path()).standby(true),
    };
    let engine = builder
        .notify_topic("n.out")
        .inline()
        .history(64)
        // Large enough never to refuse: the reference does not model it.
        .tenant_quota(1_000_000)
        .policy(
            Policy::new()
                .retries(Retry::attempts(2).backoff(Duration::ZERO, Duration::ZERO))
                // Fences never make a poison task here: the reference
                // does not model it (the fault tests do).
                .max_replacements(100),
        )
        .build()
        .map_err(|e| e.to_string())?;
    let Some(done) = done else {
        // A copy only recovers; it registers no handlers, so it runs nothing.
        return Ok(engine);
    };
    let d = Arc::clone(done);
    engine
        .handler("h", move |ctx| {
            let input = ctx.input().to_vec();
            let index = usize::from(ctx.step().as_bytes()[0] - b'a');
            let at = (ctx.run_id(), ctx.step().to_owned());
            {
                let mut seen = d.lock().map_err(|_| StepError::permanent("poisoned"))?;
                seen.started.push((at.0, at.1.clone(), false));
                let want = seen.checkpoints.get(&at).cloned();
                let got = ctx.resume().map(<[u8]>::to_vec);
                if got != want {
                    seen.wrong_resume
                        .push(format!("{at:?} resumed from {got:?}, not {want:?}"));
                }
            }
            let sub = Arc::clone(&d);
            let key = at.clone();
            ctx.subtask("s", move |_| {
                *sub.lock()
                    .map_err(|_| StepError::permanent("poisoned"))?
                    .subtasks
                    .entry(key)
                    .or_default() += 1;
                Ok(vec![1])
            })?;
            let state = [
                u8::try_from(ctx.attempt()).unwrap_or(u8::MAX),
                input.first().copied().unwrap_or(0),
            ];
            // A fenced task's checkpoint is refused: it is not acknowledged.
            ctx.checkpoint(&state)?;
            d.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .checkpoints
                .insert(at.clone(), state.to_vec());
            match plan(&input, index) {
                1 if ctx.attempt() == 1 => return Err(StepError::retry("once")),
                2 => return Err(StepError::permanent("never")),
                3 if ctx.attempt() == 1 => panic!("panics once"),
                4 if ctx.topic() != "f.x" => ctx.emit("f.x", &input[..input.len() / 2])?,
                _ => {}
            }
            ctx.set_output(&input)?;
            let mut seen = d.lock().map_err(|_| StepError::permanent("poisoned"))?;
            *seen.done.entry(at.clone()).or_default() += 1;
            seen.completed.entry(at.0).or_default().push(at.1);
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let d = Arc::clone(done);
    engine
        .handler("u", move |ctx| {
            let input = ctx.input().to_vec();
            d.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .started
                .push((ctx.run_id(), ctx.step().to_owned(), true));
            // A compensation's checkpoint is refused once it is fenced.
            ctx.checkpoint(&[1])?;
            match undo_plan(&input) {
                UNDO_NEVER => return Err(StepError::permanent("cannot undo")),
                UNDO_ONCE if ctx.attempt() == 1 => return Err(StepError::retry("once")),
                _ => {}
            }
            let mut seen = d.lock().map_err(|_| StepError::permanent("poisoned"))?;
            let at = (ctx.run_id(), format!("undo {}", ctx.step()));
            *seen.done.entry(at).or_default() += 1;
            seen.undone
                .entry(ctx.run_id())
                .or_default()
                .push(ctx.step().to_owned());
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let err = |e: crate::DefineError| e.to_string();
    engine
        .condition("even", |c| runs_c(c.payload()))
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("dag")
                .on("t.dag")
                .sealed(cfg!(feature = "seal"))
                .step(Step::new("a").run("h"))
                .step(Step::new("b").run("h").after(["a"]).input("a"))
                .step(
                    Step::new("c")
                        .run("h")
                        .after(["a"])
                        .when(Condition::named("even")),
                )
                .step(
                    Step::new("d")
                        .run("h")
                        .after(["b", "c"])
                        .when(Condition::output("b").exists()),
                ),
        )
        .map_err(err)?;
    // Two branches: a step of one becomes ready while the other's is still
    // out, so a fence of that one has another step of its run to leave
    // alone.
    engine
        .pipeline(
            Pipeline::new("fork")
                .on("t.dag")
                .step(Step::new("a").run("h"))
                .step(Step::new("b").run("h"))
                .step(Step::new("c").run("h").after(["a"])),
        )
        .map_err(err)?;
    engine
        .pipeline(Pipeline::new("one").on("t.#").step(Step::new("a").run("h")))
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("follow")
                .on("f.*")
                .step(Step::new("a").run("h")),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("saga")
                .on("t.saga")
                .sealed(cfg!(feature = "seal"))
                .compensate_on_cancel(true)
                .step(Step::new("a").run("h").compensate("u"))
                .step(Step::new("b").run("h").compensate("u"))
                .step(Step::new("c").run("h").compensate("u")),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("timed")
                .on("t.wait")
                .step(Step::delay("d", Duration::ZERO))
                .step(Step::new("a").run("h").after(["d"])),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("yearly")
                .cron(YEARLY)
                .step(Step::new("a").run("h")),
        )
        .map_err(err)?;
    engine
        .handler("w", |ctx| {
            let w = crate::Write::upsert("rows", &ctx.run_id().to_bytes(), ctx.input());
            ctx.set_output(&w.encode())?;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    engine
        .pipeline(
            Pipeline::new("store")
                .on("t.db")
                .step(Step::new("w"))
                .step(Step::db_write("s").input("w")),
        )
        .map_err(err)?;
    engine
        .handler("compose", |ctx| {
            let n = crate::Notification::new("push", "u", "t").with_data(&ctx.run_id().to_bytes());
            ctx.set_output(&n.encode())?;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    engine
        .pipeline(
            Pipeline::new("tell")
                .on("t.tell")
                .step(Step::new("compose"))
                .step(Step::notify("n").input("compose")),
        )
        .map_err(err)?;
    #[cfg(feature = "email")]
    {
        engine
            .handler("compose_mail", |ctx| {
                let e =
                    crate::Email::new("no-reply@example.com", "u@example.org", "s").with_text("t");
                ctx.set_output(&e.encode())?;
                Ok(())
            })
            .map_err(|e| e.to_string())?;
        engine
            .pipeline(
                Pipeline::new("mail")
                    .on("t.mail")
                    .step(Step::new("compose_mail"))
                    .step(Step::email("m").input("compose_mail")),
            )
            .map_err(err)?;
    }
    #[cfg(feature = "http")]
    if let Some(server) = done.lock().unwrap_or_else(PoisonError::into_inner).http {
        let url = format!("http://127.0.0.1:{}/v1/posts", server.port);
        engine
            .pipeline(
                Pipeline::new("post")
                    .on("t.http")
                    .step(Step::new("compose"))
                    .step(Step::http("h", crate::Http::post(&url)).input("compose")),
            )
            .map_err(err)?;
    }
    let d = Arc::clone(done);
    engine
        .on("n.out", move |ctx| {
            let n = crate::Notification::decode(ctx.input())
                .map_err(|e| StepError::permanent(e.to_string()))?;
            *d.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .told
                .entry(n.data().to_vec())
                .or_default() += 1;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    engine
        .pipeline(
            Pipeline::new("once")
                .on("t.once")
                .step(Step::new("a").run("h").effect(Effect::AtMostOnce)),
        )
        .map_err(err)?;
    // Served on a link: the test is its worker.
    #[cfg(feature = "remote")]
    engine
        .pipeline(
            Pipeline::new("far")
                .on("t.far")
                .step(Step::new("a").run("far")),
        )
        .map_err(err)?;
    Ok(engine)
}

const UNDO_ONCE: u8 = 1;
const UNDO_NEVER: u8 = 3;

/// The compensation's plan for a payload: fail once, fail for good, or
/// succeed.
fn undo_plan(input: &[u8]) -> u8 {
    input.last().copied().unwrap_or(0) % 7
}

/// What a recovered engine must agree on.
#[derive(Debug, PartialEq, Eq)]
struct Summary {
    runs: BTreeMap<RunId, String>,
    keys: BTreeMap<Vec<u8>, String>,
    crons: Vec<(String, u64)>,
    /// In-flight runs per tenant, as the engine counts them.
    tenants: Vec<(Vec<u8>, usize)>,
}

fn summary(engine: &Engine, now: u64) -> Summary {
    let inner = engine.inner();
    let mut runs = BTreeMap::new();
    for sh in inner.shards.iter() {
        let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
        for (dead, r) in sh
            .live
            .values()
            .map(|r| ("false", r))
            .chain(sh.dead.values().map(|r| ("true", r)))
            .chain(sh.history.iter().map(|r| ("kept", r)))
        {
            let steps: Vec<String> = r
                .steps
                .iter()
                .map(|s| {
                    let state = match s.state {
                        // A running step has no worker after a restart.
                        StepState::Running { .. } => StepState::Ready,
                        // A retry that is due may have woken: ready in
                        // memory, which nothing records (a step served on a
                        // link waits ready while no link serves it).
                        StepState::Retry { at_ms } if at_ms <= now => StepState::Ready,
                        other => other,
                    };
                    format!(
                        "{state:?}/{}/{}/{}/{:?}/{:?}/{:?}/{:?}/{:?}/{}",
                        s.effect_started(),
                        s.failures.len(),
                        s.attempt(),
                        s.output,
                        s.outbox.iter().map(|o| o.done).collect::<Vec<_>>(),
                        s.checkpoint,
                        s.subtasks,
                        s.fences,
                        s.replacements()
                    )
                })
                .collect();
            runs.insert(
                r.id,
                format!(
                    "{}@{} dead={dead} end={:?} ending={:?} order={:?} {:?}",
                    r.spec.name,
                    r.version,
                    r.end.as_ref().map(|e| (e.kind, e.reason.to_string())),
                    r.ending
                        .as_ref()
                        .map(|e| (e.at_ms, e.end, e.reason.to_string())),
                    r.done_order(),
                    steps
                ),
            );
        }
    }
    let dd = inner.dedupe.lock().unwrap_or_else(PoisonError::into_inner);
    let keys = dd
        .keys()
        .map(|(k, v)| (k.to_vec(), format!("{:?} {:?}", v.event, v.runs)))
        .collect();
    drop(dd);
    let crons = inner
        .crons
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(n, slot)| (n.to_string(), slot.cursor))
        .collect();
    let tenants = inner
        .quotas
        .as_ref()
        .map(|q| {
            q.counts()
                .into_iter()
                .map(|(k, v)| (k.to_vec(), v))
                .collect()
        })
        .unwrap_or_default();
    Summary {
        runs,
        keys,
        crons,
        tenants,
    }
}

/// In-flight runs per tenant, counted from the live runs themselves.
fn tenants_of_live_runs(engine: &Engine) -> Vec<(Vec<u8>, usize)> {
    let mut by: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for sh in engine.inner().shards.iter() {
        let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
        for r in sh.live.values() {
            *by.entry(r.event.tenant().to_vec()).or_default() += 1;
        }
    }
    by.into_iter().collect()
}

fn check(engine: &Engine, store: &Store, done: &Done) -> Result<(), TestCaseError> {
    // Everything recorded so far made durable first: the engine records
    // some things without waiting (a fence, a timer step's deadline, D-044
    // and D-051), and a copy taken before the committer wrote them starts
    // that timer again, rightly, with a later deadline.
    engine
        .inner()
        .settle()
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
    // One clock for both, so a retry falls due in both or in neither.
    let now = crate::engine::now_ms();
    let live = summary(engine, now);
    let copied = store.copy().map_err(TestCaseError::fail)?;
    let copy = open(&copied, None).map_err(TestCaseError::fail)?;
    let back = summary(&copy, now);
    drop(copy);
    prop_assert_eq!(&live, &back, "recovered state differs from the live state");
    prop_assert_eq!(
        &live.tenants,
        &tenants_of_live_runs(engine),
        "tenant counts drifted from the live runs"
    );
    let (l, d) = engine.inner().counts();
    let count = |what: &str| live.runs.values().filter(|s| s.contains(what)).count();
    prop_assert_eq!(
        (l, d),
        (count("dead=false"), count("dead=true")),
        "counts drifted"
    );
    let seen = done.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((key, n)) = seen.done.iter().find(|(_, n)| **n > 1) {
        return Err(TestCaseError::fail(format!("{key:?} completed {n} times")));
    }
    if let Some((key, n)) = seen.subtasks.iter().find(|(_, n)| **n > 1) {
        return Err(TestCaseError::fail(format!(
            "{key:?} ran its sub-task {n} times"
        )));
    }
    if let Some(w) = seen.wrong_resume.first() {
        return Err(TestCaseError::fail(w.clone()));
    }
    Ok(())
}

/// Checks that a compaction after any record of the log, the compactions
/// of the case included, replays to what the log replays to there, and
/// after each record that follows. Sealed entries are opened first, with
/// the engine's keys.
#[cfg(not(events_io_loom))]
fn same_compacted(engine: &Engine, store: &Store) -> Result<(), TestCaseError> {
    let fail = |e: String| TestCaseError::fail(e);
    engine.inner().settle().map_err(|e| fail(e.to_string()))?;
    let records = match store.copy().map_err(fail)? {
        Store::Mem(s) => crate::ledger::records_of(s),
        Store::Standby(dir) => crate::ledger::records_of_dir(dir.path()),
    }
    .map_err(|e| fail(e.to_string()))?;
    let sealer = engine.inner().sealer.as_deref();
    let records = records
        .iter()
        .map(|r| {
            crate::ledger::codec::open_record(r, sealer)
                .map(std::borrow::Cow::into_owned)
                .map_err(|e| fail(e.describe()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    super::compaction_check::same_compacted(&records, usize::MAX)
        .map(drop)
        .map_err(|why| TestCaseError::fail(format!("a compaction would change the state: {why}")))
}

/// The handler's plan for the step at `index` given its input.
fn plan(input: &[u8], index: usize) -> u8 {
    input.get(index % input.len().max(1)).copied().unwrap_or(0) % 5
}

/// The reference: whether a run of `pipeline` on `payload` ends dead-lettered
/// (a step whose plan is a permanent failure). Every other plan succeeds
/// within two attempts. In "dag" every step's input is the payload (b reads
/// a's output, which is a's input).
fn ends_dead(pipeline: &str, payload: &[u8]) -> bool {
    if pipeline == "saga" {
        // An ordered pipeline: the first step that fails for good stops it.
        // With a completed step before it, the run compensates, and ends
        // dead only if a compensation fails for good.
        return match (0..3).find(|i| plan(payload, *i) == 2) {
            None => false,
            Some(0) => true,
            Some(_) => undo_plan(payload) == UNDO_NEVER,
        };
    }
    if matches!(pipeline, "store" | "tell" | "mail" | "post") {
        return false;
    }
    if pipeline == "far" {
        return plan(payload, 0) == 2;
    }
    if pipeline == "once" {
        // A panic is an unknown outcome for an at-most-once step.
        return matches!(plan(payload, 0), 2 | 3);
    }
    let steps = match pipeline {
        "dag" => 4,
        "fork" => 3,
        _ => 1,
    };
    // Step c of "dag" (index 2) is skipped unless its condition holds, and
    // a skipped step cannot fail.
    (0..steps).any(|i| plan(payload, i) == 2 && (pipeline != "dag" || i != 2 || runs_c(payload)))
}

/// Step c of "dag" runs when the payload's first byte is even (or there is
/// none).
fn runs_c(payload: &[u8]) -> bool {
    payload.first().is_none_or(|b| b % 2 == 0)
}

/// The pipelines a topic starts, in the order the engine reports their runs.
fn pipelines(topic: &str) -> &'static [&'static str] {
    match topic {
        "t.dag" => &["dag", "fork", "one"],
        "t.one" => &["one"],
        "t.saga" => &["one", "saga"],
        "t.wait" => &["one", "timed"],
        "t.once" => &["one", "once"],
        "t.db" => &["one", "store"],
        "t.tell" => &["one", "tell"],
        "t.mail" if cfg!(feature = "email") => &["one", "mail"],
        "t.mail" => &["one"],
        "t.http" if cfg!(feature = "http") => &["one", "post"],
        "t.http" => &["one"],
        "t.far" if cfg!(feature = "remote") => &["one", "far"],
        "t.far" => &["one"],
        "f.x" => &["follow"],
        _ => &[],
    }
}

/// One case at a time: the mail and HTTP sinks are shared by the whole
/// process and drained by each case, so two property tests running at once
/// would take each other's messages.
static ONE_CASE: Mutex<()> = Mutex::new(());

/// What the handlers saw, empty, with the mail and HTTP sinks the built-in
/// steps send to when those features are on.
fn new_done() -> Result<Done, String> {
    let done: Done = Arc::default();
    #[cfg(feature = "email")]
    {
        let server = MailSink::get()?;
        // Whatever an earlier, failed case left.
        let _ = server.drain();
        done.lock().unwrap_or_else(PoisonError::into_inner).smtp = Some(server);
    }
    #[cfg(feature = "http")]
    {
        let server = HttpSink::get()?;
        let _ = server.drain();
        done.lock().unwrap_or_else(PoisonError::into_inner).http = Some(server);
    }
    Ok(done)
}

fn run(ops: &[Op], store: Store) -> Result<(), TestCaseError> {
    let _one = ONE_CASE.lock().unwrap_or_else(PoisonError::into_inner);
    let fail = |e: String| TestCaseError::fail(e);
    let done = new_done().map_err(fail)?;
    let mut engine = open(&store, Some(&done)).map_err(fail)?;
    #[cfg(feature = "remote")]
    let mut worker = far::Far::default();
    // Reference state: each run started directly, with whether it must end
    // dead; the first answer of each key; discarded runs.
    let mut expect: BTreeMap<RunId, bool> = BTreeMap::new();
    let mut keys: HashMap<u8, Vec<RunId>> = HashMap::new();
    let mut discarded: Vec<RunId> = Vec::new();
    let mut sagas: Vec<RunId> = Vec::new();
    // Runs of "once": their payload, and those an operation marked.
    let mut once: HashMap<RunId, Vec<u8>> = HashMap::new();
    let mut marked: Vec<RunId> = Vec::new();
    let mut stored: Vec<RunId> = Vec::new();
    let mut told: Vec<RunId> = Vec::new();
    #[cfg(feature = "email")]
    let mut mailed: Vec<RunId> = Vec::new();
    #[cfg(feature = "http")]
    let mut posted: Vec<RunId> = Vec::new();
    // The test's clock, and the reference cron cursor: the definition time
    // the engine recorded, then each tick started.
    let yearly = crate::pipeline::cron::Cron::parse(YEARLY).map_err(fail)?;
    let mut clock = now_ms();
    let mut cursor = engine
        .inner()
        .crons
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get("yearly")
        .map(|slot| slot.cursor)
        .ok_or_else(|| fail("no cron cursor".into()))?;
    for op in ops {
        match op {
            Op::Emit {
                topic,
                payload,
                key,
                via,
            } => {
                let topic = TOPICS[usize::from(*topic)];
                let k = key.map(|k| [k]);
                // A tenant, or none, chosen by the payload.
                let tenant = payload.first().map_or(3, |p| p % 4);
                let name = [b'a' + tenant];
                let tenant = (tenant < 3).then_some(&name[..]);
                // How many connections carried the request: with more than
                // one, the engine may have seen it before the reply that
                // came back, and a resend of a generated key then answers
                // as a duplicate.
                let (em, carried) = if *via < LOCAL {
                    let mut b = engine.emit_with(topic, payload);
                    if let Some(k) = &k {
                        b = b.key(k);
                    }
                    if let Some(t) = tenant {
                        b = b.header("tenant", t);
                    }
                    (b.send().map_err(|e| fail(e.to_string()))?, 0)
                } else {
                    remote_emit(
                        &engine,
                        topic,
                        payload,
                        k.as_ref().map(|k| &k[..]),
                        tenant,
                        *via - LOCAL,
                    )?
                };
                match key.and_then(|k| keys.get(&k)) {
                    Some(first) => {
                        prop_assert!(em.duplicate, "a repeated key started new runs");
                        prop_assert_eq!(&em.runs, first, "a repeated key answered other runs");
                    }
                    None => {
                        prop_assert!(
                            !em.duplicate || carried > 1,
                            "a first emit answered as a duplicate: {:?} (connections that \
                             carried it: {}), answered {:?}",
                            op,
                            carried,
                            em
                        );
                        prop_assert!(
                            em.runs.iter().all(|r| !expect.contains_key(r)),
                            "a first emit answered with runs already started"
                        );
                        let names = pipelines(topic);
                        prop_assert_eq!(
                            em.runs.len(),
                            names.len(),
                            "a first emit started the wrong number of runs (duplicate {})",
                            em.duplicate
                        );
                        for (run, name) in em.runs.iter().zip(names) {
                            expect.insert(*run, ends_dead(name, payload));
                            if *name == "saga" {
                                sagas.push(*run);
                            }
                            if *name == "once" {
                                once.insert(*run, payload.clone());
                            }
                            if *name == "store" {
                                stored.push(*run);
                            }
                            if *name == "tell" {
                                told.push(*run);
                            }
                            #[cfg(feature = "email")]
                            if *name == "mail" {
                                mailed.push(*run);
                            }
                            #[cfg(feature = "http")]
                            if *name == "post" {
                                posted.push(*run);
                            }
                        }
                        if let Some(k) = key {
                            keys.insert(*k, em.runs.clone());
                        }
                    }
                }
            }
            Op::Step => {
                if let Some(task) = engine.inner().queue.try_pop() {
                    engine.inner().run_inline(&task);
                }
            }
            Op::Idle => {
                engine.run_until_idle().map_err(|e| fail(e.to_string()))?;
            }
            Op::Compact => engine.inner().compact().map_err(|e| fail(e.to_string()))?,
            Op::Reopen => {
                engine
                    .shutdown(Duration::from_secs(1))
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                engine = open(&store, Some(&done)).map_err(fail)?;
                #[cfg(feature = "remote")]
                worker.reopened();
            }
            Op::Fence(v) => {
                let inner = engine.inner();
                if let Some(task) = inner.queue.try_pop() {
                    let lease = inner.lease_of(&task);
                    let verdict = VERDICTS[usize::from(*v) % VERDICTS.len()];
                    // The fence's dispatch does not wait for it (PLAN
                    // D-044); the check compares durable state, so wait.
                    if let Some(t) = inner.fence(&lease, verdict, None) {
                        let _ = inner.ledger.wait(t);
                    }
                    // The stale task runs anyway: nothing it does is
                    // recorded.
                    inner.run_inline(&task);
                }
            }
            Op::Cancel(i) => {
                let mut live: Vec<RunId> = engine
                    .inner()
                    .shards
                    .iter()
                    .flat_map(|sh| {
                        let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
                        // A delivery run is the application's: cancelling it
                        // would drop a notification the reference expects.
                        sh.live
                            .values()
                            .filter(|r| &*r.spec.name != "on:n.out")
                            .map(|r| r.id)
                            .collect::<Vec<_>>()
                    })
                    .collect();
                live.sort();
                if !live.is_empty() {
                    let run = live[usize::from(*i) % live.len()];
                    operate(&engine, Operating::Cancel, run, *i)?;
                    // Its end now depends on how far it got; the
                    // compensation check below still holds for it.
                    expect.remove(&run);
                }
            }
            Op::Cron(months) => {
                clock += u64::from(*months) * 30 * 86_400_000;
                let started = engine.inner().cron_due(clock);
                match yearly.last_in(cursor, clock) {
                    Some(tick) => {
                        prop_assert_eq!(started.len(), 1, "tick {} started {:?}", tick, started);
                        expect.insert(started[0], ends_dead("yearly", tick.to_string().as_bytes()));
                        cursor = tick;
                    }
                    None => prop_assert!(started.is_empty(), "no tick due, yet {:?}", started),
                }
            }
            Op::Mark(v) => {
                let inner = engine.inner();
                if let Some(task) = inner.queue.try_pop() {
                    let spec = &task.spec.steps[usize::from(task.step)];
                    if spec.effect != Effect::AtMostOnce {
                        inner.run_inline(&task);
                    } else if inner.mark_effect(&task) {
                        prop_assert!(once.contains_key(&task.run));
                        expect.insert(task.run, true);
                        marked.push(task.run);
                        if v % 2 == 0 {
                            let lease = inner.lease_of(&task);
                            if let Some(t) = inner.fence(&lease, Verdict::Frozen, None) {
                                let _ = inner.ledger.wait(t);
                            }
                        } else {
                            engine
                                .shutdown(Duration::from_secs(1))
                                .map_err(|e| TestCaseError::fail(e.to_string()))?;
                            engine = open(&store, Some(&done)).map_err(fail)?;
                            #[cfg(feature = "remote")]
                            worker.reopened();
                        }
                    }
                }
            }
            Op::Far(n) => {
                #[cfg(feature = "remote")]
                far::act(&engine, &mut worker, *n, &done)?;
                #[cfg(not(feature = "remote"))]
                let _ = n;
            }
            Op::Replay(i) | Op::Discard(i) => {
                let dead = engine.dead_letters().list()?;
                if !dead.is_empty() {
                    let run = dead[usize::from(*i) % dead.len()].run;
                    // A replay settles a marked run: it runs again.
                    if matches!(op, Op::Replay(_))
                        && let Some(at) = marked.iter().position(|r| *r == run)
                    {
                        marked.remove(at);
                        if let Some(p) = once.get(&run) {
                            expect.insert(run, ends_dead("once", p));
                        }
                    }
                    if matches!(op, Op::Replay(_)) {
                        operate(&engine, Operating::Replay, run, *i)?;
                    } else {
                        discarded.push(run);
                        operate(&engine, Operating::Discard, run, *i)?;
                    }
                }
            }
        }
        check(&engine, &store, &done)?;
    }
    // The worker answers every task still out on a link.
    #[cfg(feature = "remote")]
    far::finish(&engine, &mut worker, &done)?;
    engine.run_until_idle().map_err(|e| fail(e.to_string()))?;
    check(&engine, &store, &done)?;
    #[cfg(not(events_io_loom))]
    same_compacted(&engine, &store)?;
    prop_assert_eq!(
        engine.inner().counts().0,
        0,
        "runs left unfinished: {:?}",
        summary(&engine, now_ms())
            .runs
            .values()
            .filter(|r| r.contains("dead=false"))
            .collect::<Vec<_>>()
    );
    // Every run the reference knows is dead-lettered exactly when its plan
    // says so (unless discarded); every other one finished.
    let dead: Vec<RunId> = engine
        .dead_letters()
        .list()?
        .iter()
        .map(|d| d.run)
        .collect();
    for (run, must_die) in &expect {
        let is_dead = dead.contains(run);
        if discarded.contains(run) {
            prop_assert!(!is_dead, "discarded run {} is back", run);
        } else {
            prop_assert_eq!(is_dead, *must_die, "run {} ends dead = {}", run, is_dead);
        }
    }
    // Compensation: the completed steps, the last one first, each once.
    let seen = done.lock().unwrap_or_else(PoisonError::into_inner);
    // Every store run the reference still expects to finish wrote its row,
    // and the database applied no key twice (C-2): one key per run.
    let mut rows = 0;
    for run in &stored {
        if seen.db.get("rows", &run.to_bytes()).is_some() {
            rows += 1;
        } else {
            prop_assert!(!expect.contains_key(run), "store run {} wrote no row", run);
        }
    }
    prop_assert_eq!(seen.db.applied(), rows, "the database applied a key twice");
    // Each notification is delivered at most once, and exactly once for a
    // run the reference expects to finish.
    if let Some((src, n)) = seen.told.iter().find(|(_, n)| **n > 1) {
        return Err(TestCaseError::fail(format!(
            "notification {src:?} delivered {n} times"
        )));
    }
    for run in &told {
        let got = seen
            .told
            .get(run.to_bytes().as_slice())
            .copied()
            .unwrap_or(0);
        prop_assert!(
            got == 1 || !expect.contains_key(run),
            "run {} delivered {} times",
            run,
            got
        );
    }
    // Every mail run the reference expects to finish delivered a copy, and
    // every copy of a run carries the Message-ID derived from its key.
    #[cfg(feature = "email")]
    if let Some(server) = seen.smtp {
        let wire = crate::steps::wire::WireKey::new(&WIRE);
        let ids = server.drain();
        let mut owned = 0;
        for run in &mailed {
            let want = format!(
                "{}@example.com",
                wire.id(&crate::IdempotencyKey::new(*run, 1), "example.com")
            );
            let copies = ids.iter().filter(|id| **id == want).count();
            owned += copies;
            prop_assert!(
                copies > 0 || !expect.contains_key(run),
                "mail run {} delivered nothing",
                run
            );
        }
        prop_assert_eq!(owned, ids.len(), "a message carries an id no run owns");
    }
    // Every post run the reference expects to finish delivered a request,
    // and every request of a run carries the key derived from its own.
    #[cfg(feature = "http")]
    if let Some(server) = seen.http {
        let wire = crate::steps::wire::WireKey::new(&WIRE);
        let keys = server.drain();
        let mut owned = 0;
        for run in &posted {
            let want = wire.id(&crate::IdempotencyKey::new(*run, 1), "127.0.0.1");
            let copies = keys.iter().filter(|k| **k == want).count();
            owned += copies;
            prop_assert!(
                copies > 0 || !expect.contains_key(run),
                "post run {} delivered nothing",
                run
            );
        }
        prop_assert_eq!(owned, keys.len(), "a request carries a key no run owns");
    }
    for run in &sagas {
        let undone = seen.undone.get(run).cloned().unwrap_or_default();
        let mut want = seen.completed.get(run).cloned().unwrap_or_default();
        want.reverse();
        let Some(d) = engine.monitor().run(*run)? else {
            // Discarded, or past the history kept.
            continue;
        };
        match d.status {
            RunStatus::Completed => prop_assert!(undone.is_empty(), "{} undid {:?}", run, undone),
            RunStatus::Compensated | RunStatus::Cancelled => {
                prop_assert_eq!(&undone, &want, "run {} undid the wrong steps", run);
            }
            RunStatus::DeadLettered => prop_assert!(
                want.starts_with(&undone),
                "run {} undid {:?}, not a prefix of {:?}",
                run,
                undone,
                want
            ),
            other => prop_assert!(false, "run {} left {:?}", run, other),
        }
    }
    Ok(())
}

/// The case that once ended with a run left unfinished (macOS, Rust 1.89,
/// all features; seed `ea9b614f` in the regressions file), run
/// `EVENTS_IO_MODEL_REPEAT` times (default once). Every failing round is
/// printed, with the state of the runs left unfinished, before the test
/// fails.
/// The case that found a remote step replaced until it was dead-lettered:
/// a worker with one room whose one thread runs a task silently past its
/// lease (`Op::Far(4)`), with restarts and compactions around it.
#[cfg(feature = "remote")]
#[test]
fn test_model_a_silent_handler_holding_the_only_room_is_judged_once() -> Result<(), String> {
    let far = |payload: u8| Op::Emit {
        topic: 11,
        payload: vec![payload],
        key: None,
        via: 0,
    };
    let ops = vec![
        far(0),
        Op::Far(4),
        far(1),
        Op::Far(12),
        Op::Compact,
        far(0),
        Op::Reopen,
        Op::Far(4),
        Op::Far(0),
    ];
    run(&ops, Store::Mem(Shared::default())).map_err(|e| e.to_string())
}

/// Two far runs: when the silent handler returns, its room goes to the
/// other run's task, which was waiting first.
#[cfg(feature = "remote")]
#[test]
fn test_model_a_room_freed_by_a_silent_handler_goes_to_the_task_waiting_first() -> Result<(), String>
{
    let far = Op::Emit {
        topic: 11,
        payload: vec![0],
        key: None,
        via: 0,
    };
    let ops = vec![far.clone(), far, Op::Far(156), Op::Far(0), Op::Far(0)];
    run(&ops, Store::Mem(Shared::default())).map_err(|e| e.to_string())
}

#[test]
fn test_model_the_case_that_once_left_a_run_unfinished() {
    let ops = vec![
        Op::Reopen,
        Op::Mark(243),
        Op::Emit {
            topic: 6,
            payload: vec![132, 116],
            key: None,
            via: 0,
        },
        Op::Emit {
            topic: 5,
            payload: vec![3],
            key: None,
            via: 0,
        },
        Op::Compact,
        Op::Compact,
        Op::Reopen,
        Op::Step,
        Op::Discard(5),
        Op::Emit {
            topic: 11,
            payload: vec![136, 216, 33],
            key: Some(1),
            via: 2,
        },
        Op::Cron(5),
        Op::Discard(124),
        Op::Emit {
            topic: 5,
            payload: vec![79, 186, 100],
            key: None,
            via: 7,
        },
        Op::Far(181),
        Op::Replay(55),
    ];
    let rounds: u32 = std::env::var("EVENTS_IO_MODEL_REPEAT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let mut failed = 0u32;
    for round in 0..rounds {
        if let Err(e) = run(&ops, Store::Mem(Shared::default())) {
            failed += 1;
            eprintln!("round {round}: {e}");
        }
    }
    assert_eq!(failed, 0, "{failed} of {rounds} rounds failed");
}

fn cases() -> u32 {
    std::env::var("EVENTS_IO_MODEL_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    #[test]
    fn prop_model_recovery_matches_live_state_at_every_prefix(
        ops in proptest::collection::vec(op(), 1..40),
    ) {
        run(&ops, Store::Mem(Shared::default()))?;
    }

    /// A life that dies at a random record ([`killed`]).
    #[test]
    fn prop_model_a_process_that_dies_at_a_random_record_ran_nothing_on_a_lost_one(
        ops in proptest::collection::vec(op(), 1..40),
        at in 0u64..120,
    ) {
        killed(&ops, at)?;
    }
}

proptest! {
    // On real directories, where every check is a takeover with its
    // flushes: a sixty-fourth of the cases (156 of the full 10,000).
    #![proptest_config(ProptestConfig { cases: (cases() / 64).max(4), ..ProptestConfig::default() })]

    #[test]
    fn prop_model_standby_takeovers_recover_the_live_state_at_every_prefix(
        ops in proptest::collection::vec(op(), 1..40),
    ) {
        let dir = crate::ledger::tests::TempDir::new("model-standby");
        run(&ops, Store::Standby(Arc::new(dir)))?;
    }
}

/// A cut after the engine's fourth frame falls before the reply when the
/// write is slow enough for a heartbeat pong to go first: the request is
/// recorded, the client sends it again, and the engine answers the copy as
/// a duplicate. So [`linked`] must allow a duplicate for that fault (3).
#[cfg(feature = "remote")]
#[test]
fn test_a_reply_cut_behind_a_heartbeat_is_resent_and_answered_as_a_duplicate()
-> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::builder().memory().build()?;
    let hold = engine.inner().ledger.hold();
    let armed = hold.armed(crate::ledger::hold::Point::BeforeWrite);
    let sent = std::thread::scope(|s| {
        let emit = s.spawn(|| remote_emit(&engine, "none", b"x", Some(b"k"), None, 3));
        hold.wait_held();
        // Several heartbeats of the link (10 ms) while the write waits.
        std::thread::sleep(Duration::from_millis(150));
        drop(armed);
        emit.join()
    });
    let (em, carried) = sent
        .map_err(|_| "the emit panicked")?
        .map_err(|e| e.to_string())?;
    assert!(
        em.duplicate,
        "the copy was not answered as a duplicate: {em:?}"
    );
    assert!(
        carried > 1,
        "the model does not allow this duplicate: {carried} connection(s) carried it"
    );
    engine.shutdown(Duration::from_secs(1))?;
    Ok(())
}

/// The worker of the "far" pipeline: the test itself, over the simulated
/// network (D-072).
#[cfg(feature = "remote")]
mod far {
    use std::{
        sync::{Arc, Mutex, PoisonError},
        time::{Duration, Instant},
    };

    use proptest::prelude::*;

    use super::{Done, Engine, Verdict, plan};
    use crate::{
        core::StepState,
        id::RunId,
        remote::{
            client::{Client, ClientConfig, Reply, Served},
            door::DoorConfig,
            host::Host,
            keys::{PeerKey, Rights},
            listen::{Config, Hosted},
            sim::{Fault, Script, Sim},
            wire::{FailKind, Msg, Query, Status, TaskRef},
        },
    };

    const SECRET: [u8; 32] = [4; 32];

    /// A task as it was pushed.
    #[derive(Clone)]
    struct Pushed {
        task: TaskRef,
        attempt: u32,
        payload: Vec<u8>,
    }

    /// The tasks pushed, and the probes sent to the connection serving
    /// now.
    #[derive(Default)]
    struct Catch(Mutex<Vec<Pushed>>, Mutex<Vec<u64>>);

    impl Served for Catch {
        fn task(&self, msg: &Msg<'_>) {
            if let Msg::Task {
                task,
                attempt,
                payload,
                ..
            } = msg
            {
                self.0
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(Pushed {
                        task: *task,
                        attempt: *attempt,
                        payload: payload.to_vec(),
                    });
            }
        }
        fn pong(&self, _: u64) {}
        fn probe(&self, nonce: u64) {
            self.1
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(nonce);
        }
        fn cancel(&self, _: &TaskRef) {}
    }

    /// Answers the first probe the new serving connection `c` is sent,
    /// recorded in `probes`: the far worker runs nothing the engine must
    /// wait for. The engine gives the connection tasks only after it.
    fn greet(c: &Client, probes: &Mutex<Vec<u64>>) -> Result<(), TestCaseError> {
        until("the first probe", || {
            !probes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        })?;
        let nonce = probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(0);
        if !c.send_now(&Msg::ProbeReply {
            nonce,
            tokens: Vec::new(),
        }) {
            return Err(fail("the first probe's answer was not sent"));
        }
        barrier(c)
    }

    /// Asks to hold `task` on `c`, as a worker does before it runs the
    /// handler: a task asked for counts if it is replaced.
    fn hold(c: &Client, task: TaskRef) -> Result<(), TestCaseError> {
        match ask(c, |req, o| Msg::Hold { req, task }.encode(o))? {
            Reply::Held { holds: true, .. } => Ok(()),
            r => Err(fail(format!("a pushed task was not held: {r:?}"))),
        }
    }

    /// A worker's connection that records the probes it is sent and the
    /// tasks it is told to stop.
    #[derive(Default)]
    struct Probed {
        probes: Mutex<Vec<u64>>,
        cancels: Mutex<Vec<u64>>,
    }

    impl Served for Probed {
        fn task(&self, _: &Msg<'_>) {}
        fn pong(&self, _: u64) {}
        fn probe(&self, nonce: u64) {
            self.probes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(nonce);
        }
        fn cancel(&self, task: &TaskRef) {
            self.cancels
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(task.token.get());
        }
    }

    /// What the worker was pushed: this engine's tasks, and those from
    /// before the last restart.
    #[derive(Default)]
    pub(super) struct Far {
        catch: Arc<Catch>,
        stale: Vec<TaskRef>,
    }

    impl Far {
        /// The engine restarted: every task pushed so far is stale.
        pub(super) fn reopened(&mut self) {
            let old =
                std::mem::take(&mut *self.catch.0.lock().unwrap_or_else(PoisonError::into_inner));
            self.stale.extend(old.into_iter().map(|p| p.task));
        }

        fn pushed(&self, token: u64) -> Option<Pushed> {
            self.catch
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .rev()
                .find(|p| p.task.token.get() == token)
                .cloned()
        }
    }

    fn fail(e: impl std::fmt::Display) -> TestCaseError {
        TestCaseError::fail(format!("far: {e}"))
    }

    /// A client to `engine` over the simulated network, its first
    /// connection with `fault`.
    fn client(engine: &Engine, fault: Fault) -> Result<Link, TestCaseError> {
        client_on(engine, fault, QUICK)
    }

    /// A client and the network it dials over. Closing it waits until none
    /// of its connections is carried any more: a request it sent on a
    /// connection it gave up on is then over in the engine too (a failure's
    /// retry armed, a serving connection's close handled), so what the
    /// model does next sees all of it.
    struct Link {
        c: Client,
        sim: Arc<Sim>,
    }

    impl std::ops::Deref for Link {
        type Target = Client;
        fn deref(&self) -> &Client {
            &self.c
        }
    }

    impl Link {
        fn close(&self) {
            self.c.close();
            self.sim.finish();
        }
    }

    /// The link heartbeat of [`client`]: a client that hears nothing for
    /// three of them, 30 ms, gives up on its connection and sends again on
    /// the next, as the faults of `answer` and `lose` need.
    const QUICK: Duration = Duration::from_millis(10);

    /// The link heartbeat of [`steady`]: a busy machine's pauses do not end
    /// its connection.
    const STEADY: Duration = Duration::from_secs(1);

    /// A client whose connection stays up through a busy machine's pauses,
    /// and the network it dials over: for `collect` and `probe`, whose
    /// connection is the one the engine places tasks on, probes and tells
    /// to stop. With [`QUICK`] a pause of 30 ms ended it, and a probe's
    /// answer, a cancel or a placed task then went nowhere.
    fn steady(engine: &Engine) -> Result<Link, TestCaseError> {
        client_on(engine, Fault::None, STEADY)
    }

    /// A client with link heartbeat `heartbeat`, its first connection with
    /// `fault`, and the network it dials over.
    fn client_on(
        engine: &Engine,
        fault: Fault,
        heartbeat: Duration,
    ) -> Result<Link, TestCaseError> {
        let config = Config {
            addr: String::new(),
            keys: vec![Arc::new(
                PeerKey::new("far", 1, &SECRET).rights(Rights::ALL),
            )],
            define: true,
            heartbeat,
            door: DoorConfig::default(),
            jobs: 1,
            hello_timeout: Duration::from_secs(1),
            resend: Duration::from_secs(60),
        };
        let host: Arc<dyn Host> = Arc::new(Hosted::new(
            Arc::downgrade(engine.inner()),
            &config,
            Arc::new(crate::SecurityLog::new()),
        ));
        let sim = Arc::new(Sim::new(host, Script::new([fault])));
        let c = Client::start(
            ClientConfig {
                addrs: vec!["engine".to_owned()],
                key_id: 1,
                secret: crypt_io::Zeroizing::new(SECRET),
                timeout: Duration::from_secs(10),
                connect_timeout: Duration::from_secs(1),
            },
            Arc::clone(&sim) as Arc<dyn crate::remote::client::Dialer>,
        )
        .map_err(fail)?;
        Ok(Link { c, sim })
    }

    /// The live "far" runs whose step is still to be served: running, with
    /// its token, or ready, waiting for a connection that serves "far". A
    /// step fenced while no connection served it (its client between two
    /// connections) is ready and parked until the next one serves; one
    /// waiting for its retry is woken by `run_until_idle`, not here.
    fn pending(engine: &Engine) -> Vec<(RunId, Option<u64>)> {
        let mut out = Vec::new();
        for sh in engine.inner().shards.iter() {
            let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
            for r in sh.live.values().filter(|r| &*r.spec.name == "far") {
                match r.steps.first().map(|s| s.state) {
                    Some(StepState::Running { token }) => out.push((r.id, Some(token.get()))),
                    Some(StepState::Ready) => out.push((r.id, None)),
                    _ => {}
                }
            }
        }
        out.sort();
        out
    }

    /// Serves "far" on a clean connection until every running step's task
    /// has been pushed: a serve dispatches the steps waiting for it and
    /// hands out the tasks waiting for room, and a query after it on the
    /// same connection is answered only once that is done. A task given to
    /// a connection as it closed never reaches a worker and keeps its lease
    /// until it lapses; the model engine has no monitor, so it judges such a
    /// task lost itself, as the monitor would, and the copy sent again
    /// comes here.
    fn collect(engine: &Engine, far: &Far) -> Result<Vec<Pushed>, TestCaseError> {
        collect_with(engine, far, |_| Ok(()))
    }

    /// [`collect`], calling `before_lapse` with its network before it judges
    /// a task lost.
    fn collect_with(
        engine: &Engine,
        far: &Far,
        before_lapse: impl Fn(&Arc<Sim>) -> Result<(), TestCaseError>,
    ) -> Result<Vec<Pushed>, TestCaseError> {
        let c = steady(engine)?;
        far.catch
            .1
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        c.serve(64, vec!["far".to_owned()], far.catch.clone());
        greet(&c, &far.catch.1)?;
        match c.query(Query::Snapshot) {
            Ok(Reply::Answer(_)) => {}
            other => return Err(fail(format!("barrier: {other:?}"))),
        }
        let start = Instant::now();
        let mut judged = std::collections::HashSet::new();
        let out = loop {
            // A connection the client makes again is asked first too.
            let probes =
                std::mem::take(&mut *far.catch.1.lock().unwrap_or_else(PoisonError::into_inner));
            for nonce in probes {
                let _ = c.send_now(&Msg::ProbeReply {
                    nonce,
                    tokens: Vec::new(),
                });
            }
            let want = pending(engine);
            let got: Vec<Pushed> = want
                .iter()
                .filter_map(|(_, t)| t.and_then(|t| far.pushed(t)))
                .collect();
            if got.len() == want.len() {
                break got;
            }
            if start.elapsed() > Duration::from_millis(300) {
                for token in want.iter().filter_map(|(_, t)| *t) {
                    // A task with no lease waits for a connection with
                    // room, and the next serve hands it out: not lost.
                    if far.pushed(token).is_none()
                        && engine.inner().serving.task(token).is_some()
                        && judged.insert(token)
                    {
                        before_lapse(&c.sim)?;
                        lapse(engine, token)?;
                    }
                }
            }
            if start.elapsed() > Duration::from_secs(5) {
                return Err(fail(format!(
                    "{} of {} tasks pushed",
                    got.len(),
                    want.len()
                )));
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        c.close();
        Ok(out)
    }

    /// The cut of the connection a request goes on: clean, the request
    /// cut on its way, the reply lost after it was done, or the engine's
    /// frames held until the client gives up on it. Client frames: hello,
    /// proving ping, then the requests; engine frames: hello reply,
    /// welcome, pong, then the answers.
    fn fault(n: u8) -> Fault {
        match n % 5 {
            0 => Fault::None,
            1 => Fault::CutUp(2),
            2 => Fault::CutUp(3),
            3 => Fault::CutDown(4),
            _ => Fault::HoldDown(3),
        }
    }

    fn ask(
        c: &Client,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
    ) -> Result<Reply, TestCaseError> {
        c.task_request(encode).map_err(|e| fail(format!("{e:?}")))
    }

    fn status(r: &Reply) -> Option<Status> {
        match r {
            Reply::Ack { status, .. } => Some(*status),
            _ => None,
        }
    }

    fn complete(c: &Client, task: TaskRef, output: &[u8]) -> Result<Reply, TestCaseError> {
        ask(c, |req, o| {
            Msg::Complete {
                req,
                task,
                output: Some(output),
                emits: Vec::new(),
                micros: 1,
            }
            .encode(o)
        })
    }

    /// Answers `p` as its plan says, over a connection with `fault`.
    fn answer(engine: &Engine, p: &Pushed, fault: Fault, done: &Done) -> Result<(), TestCaseError> {
        answer_on(engine, p, fault, done).map(|_| ())
    }

    /// [`answer`], and the network it went over.
    fn answer_on(
        engine: &Engine,
        p: &Pushed,
        fault: Fault,
        done: &Done,
    ) -> Result<Arc<Sim>, TestCaseError> {
        let c = client(engine, fault)?;
        let t = p.task;
        let held = |r: &Reply| -> Result<(), TestCaseError> {
            match status(r) {
                Some(Status::Recorded | Status::Already) => Ok(()),
                _ => Err(fail(format!("a held task was answered {r:?}"))),
            }
        };
        let fail_with = |kind: FailKind, reason: &'static str| {
            ask(&c, |req, o| {
                Msg::Fail {
                    req,
                    task: t,
                    kind,
                    reason,
                }
                .encode(o)
            })
        };
        match plan(&p.payload, 0) {
            2 => held(&fail_with(FailKind::Permanent, "far: no")?)?,
            3 if p.attempt == 1 => held(&fail_with(FailKind::Retry, "far: again")?)?,
            n => {
                if n == 4 {
                    let state = [u8::try_from(p.attempt).unwrap_or(u8::MAX)];
                    held(&ask(&c, |req, o| {
                        Msg::Checkpoint {
                            req,
                            task: t,
                            state: &state,
                        }
                        .encode(o)
                    })?)?;
                    held(&ask(&c, |req, o| {
                        Msg::SubtaskDone {
                            req,
                            task: t,
                            name: "s",
                            output: &[1],
                        }
                        .encode(o)
                    })?)?;
                }
                held(&complete(&c, t, &p.payload)?)?;
                *done
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .done
                    .entry((t.run, "a".to_owned()))
                    .or_default() += 1;
            }
        }
        c.close();
        Ok(Arc::clone(&c.sim))
    }

    /// Judges the task out under `token` lost, as the monitor does when its
    /// lease lapses.
    fn lapse(engine: &Engine, token: u64) -> Result<(), TestCaseError> {
        let inner = engine.inner();
        let Some(task) = inner.serving.task(token) else {
            return Err(fail("a running task has no lease"));
        };
        let lease = inner.lease_of(&task);
        if let Some(t) = inner.fence(&lease, Verdict::Lost, None) {
            let _ = inner.ledger.wait(t);
        }
        inner.remote_fenced(token);
        Ok(())
    }

    /// The monitor judges `p` lost; its result is then refused.
    fn lose(engine: &Engine, p: &Pushed, fault: Fault) -> Result<(), TestCaseError> {
        lapse(engine, p.task.token.get())?;
        let c = client(engine, fault)?;
        let r = complete(&c, p.task, &p.payload)?;
        c.close();
        match status(&r) {
            Some(Status::Refused) => Ok(()),
            _ => Err(fail(format!("a lost task's result was answered {r:?}"))),
        }
    }

    /// Waits up to 5 s for `f`.
    fn until(what: &str, f: impl Fn() -> bool) -> Result<(), TestCaseError> {
        let start = Instant::now();
        while !f() {
            if start.elapsed() > Duration::from_secs(5) {
                return Err(fail(format!("timed out waiting for {what}")));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    /// A query on `c`, answered once everything sent before it was handled.
    fn barrier(c: &Client) -> Result<(), TestCaseError> {
        match c.query(Query::Snapshot) {
            Ok(Reply::Answer(_)) => Ok(()),
            other => Err(fail(format!("barrier: {other:?}"))),
        }
    }

    /// The monitor's sweep finds `p`'s lease lapsed and probes the
    /// connection holding it (D-073). The worker answers that it runs it
    /// (`Frozen`), that it does not (`Lost`), or nothing (`Dead`, and the
    /// connection is closed). A frozen or lost task is told to stop; any
    /// verdict sends the step again, and the old attempt's result is
    /// refused.
    fn probe(engine: &Engine, p: &Pushed, n: u8) -> Result<(), TestCaseError> {
        let inner = engine.inner();
        let token = p.task.token.get();
        let c = steady(engine)?;
        let seen = Arc::new(Probed::default());
        c.serve(1, vec!["far".to_owned()], seen.clone());
        greet(&c, &seen.probes)?;
        // Connected and serving; then a heartbeat from this connection
        // moves the lease to it.
        if !c.send_now(&Msg::Heartbeat {
            task: p.task,
            progress: None,
        }) {
            return Err(fail("the heartbeat was not sent"));
        }
        barrier(&c)?;
        // Mostly the worker asked to hold it first, as a worker does. One
        // it never asked for, lost or dead, is taken back: no fence, and
        // the step is sent again.
        let started = (n / 24).is_multiple_of(2);
        if started {
            hold(&c, p.task)?;
        }
        let fences = || {
            let run = p.task.run;
            let sh = engine.inner().shard(&run);
            sh.find(&run)
                .and_then(|r| r.steps.first())
                .map_or(0, |s| s.fences.len())
        };
        let before = fences();
        let Some(task) = inner.serving.task(token) else {
            return Err(fail("a running task has no lease"));
        };
        let silence = task.spec.steps[usize::from(task.step)].watch.heartbeat_ms;
        let lapsed = inner.mono().saturating_add(silence).saturating_add(1);
        let _ = inner.remote_sweep(lapsed);
        until("the probe", || {
            !seen
                .probes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        })?;
        let nonce = seen
            .probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last()
            .copied()
            .unwrap_or(0);
        let (verdict, at) = match (n / 8) % 3 {
            0 => (Verdict::Frozen, Some(vec![p.task.token])),
            1 => (Verdict::Lost, Some(Vec::new())),
            _ => (Verdict::Dead, None),
        };
        let at = match at {
            Some(tokens) => {
                if !c.send_now(&Msg::ProbeReply { nonce, tokens }) {
                    return Err(fail("the probe's answer was not sent"));
                }
                barrier(&c)?;
                lapsed
            }
            None => lapsed.saturating_add(inner.serving.probe_ms()),
        };
        let _ = inner.remote_sweep(at);
        inner.settle().map_err(fail)?;
        if inner.serving.task(token).is_some() {
            return Err(fail(format!("a task judged {verdict} kept its lease")));
        }
        let taken_back = !started && verdict != Verdict::Frozen;
        if taken_back {
            if fences() != before {
                return Err(fail(format!("a task never asked for was fenced {verdict}")));
            }
        } else {
            let run = p.task.run;
            let sh = inner.shard(&run);
            let last = sh
                .find(&run)
                .and_then(|r| r.steps.first())
                .and_then(|s| s.fences.last().copied());
            if last.is_some_and(|v| v != verdict) {
                return Err(fail(format!("judged {last:?}, not {verdict}")));
            }
        }
        if verdict == Verdict::Dead {
            if !seen
                .cancels
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
            {
                return Err(fail("a dead connection was sent a cancel"));
            }
        } else {
            until("the cancel", || {
                seen.cancels
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .contains(&token)
            })?;
        }
        c.close();
        let c = client(engine, Fault::None)?;
        let r = complete(&c, p.task, &p.payload)?;
        c.close();
        match status(&r) {
            Some(Status::Refused) => Ok(()),
            _ => Err(fail(format!("a task judged {verdict} was answered {r:?}"))),
        }
    }

    /// A worker with one room whose one thread runs `p` silently past its
    /// lease: it asked to hold it, then sends nothing, and every probe's
    /// answer lists it. It is judged frozen once. Its replacement waits,
    /// since the old handler holds the only room, and nothing more is
    /// judged while answers keep listing the old task. Once an answer no
    /// longer lists it, the next waiting task goes to that worker (the
    /// replacement, or an older far task waiting for a room) and is
    /// answered.
    fn silent(engine: &Engine, p: &Pushed, done: &Done) -> Result<(), TestCaseError> {
        let inner = engine.inner();
        let token = p.task.token.get();
        let c = steady(engine)?;
        let catch = Arc::new(Catch::default());
        c.serve(1, vec!["far".to_owned()], catch.clone());
        greet(&c, &catch.1)?;
        if !c.send_now(&Msg::Heartbeat {
            task: p.task,
            progress: None,
        }) {
            return Err(fail("the heartbeat was not sent"));
        }
        barrier(&c)?;
        hold(&c, p.task)?;
        let run = p.task.run;
        let fences = || {
            let sh = engine.inner().shard(&run);
            sh.find(&run)
                .and_then(|r| r.steps.first())
                .map_or(0, |s| s.fences.len())
        };
        let before = fences();
        let Some(task) = inner.serving.task(token) else {
            return Err(fail("a running task has no lease"));
        };
        let silence = task.spec.steps[usize::from(task.step)].watch.heartbeat_ms;
        // Asks and their answers: the worker lists `tokens`.
        let asked = |at: u64, tokens: Vec<crate::Token>| -> Result<(), TestCaseError> {
            let probes = |c: &Catch| c.1.lock().unwrap_or_else(PoisonError::into_inner).len();
            let had = probes(&catch);
            let _ = inner.remote_sweep(at);
            until("the probe", || probes(&catch) > had)?;
            let nonce = catch
                .1
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .last()
                .copied()
                .unwrap_or(0);
            if !c.send_now(&Msg::ProbeReply { nonce, tokens }) {
                return Err(fail("the probe's answer was not sent"));
            }
            barrier(&c)?;
            let _ = inner.remote_sweep(at);
            inner.settle().map_err(fail)
        };
        let mut at = inner.mono().saturating_add(silence).saturating_add(1);
        asked(at, vec![p.task.token])?;
        if fences() != before + 1 {
            return Err(fail("a silent handler was not judged once"));
        }
        // The old handler still runs: the replacement waits, and is never
        // sent behind it or judged.
        for _ in 0..3 {
            at = at.saturating_add(silence.max(1_000));
            asked(at, vec![p.task.token])?;
            if fences() != before + 1 {
                return Err(fail(
                    "a task was judged while the old handler held the room",
                ));
            }
            if !catch
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
            {
                return Err(fail("a task was sent behind a handler that still runs"));
            }
        }
        // The old handler returns: its room goes to the next task waiting.
        at = at.saturating_add(silence.max(1_000));
        asked(at, Vec::new())?;
        until("the next task", || {
            !catch
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        })?;
        let next = catch
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(0);
        if next.task.token == p.task.token {
            return Err(fail("the old task was sent again"));
        }
        hold(&c, next.task)?;
        c.close();
        answer(engine, &next, Fault::None, done)
    }

    /// One `Far` operation.
    pub(super) fn act(
        engine: &Engine,
        far: &mut Far,
        n: u8,
        done: &Done,
    ) -> Result<(), TestCaseError> {
        let pushed = collect(engine, far)?;
        if n % 8 == 7 && !far.stale.is_empty() {
            let t = far.stale[usize::from(n / 8) % far.stale.len()];
            let c = client(engine, fault(n))?;
            let r = complete(&c, t, b"stale")?;
            c.close();
            // Answered from the step's record: already recorded by that
            // very attempt, or refused.
            return match status(&r) {
                Some(Status::Refused | Status::Already) => Ok(()),
                _ => Err(fail(format!("a stale result was answered {r:?}"))),
            };
        }
        if pushed.is_empty() {
            return Ok(());
        }
        let p = &pushed[usize::from(n / 8) % pushed.len()];
        if n % 8 == 6 {
            lose(engine, p, fault(n))
        } else if n % 8 == 5 {
            probe(engine, p, n)
        } else if n % 8 == 4 {
            silent(engine, p, done)
        } else {
            answer(engine, p, fault(n), done)
        }
    }

    /// A far run whose replacement is parked because the collecting client
    /// was between connections when its task was judged lost is collected
    /// once the client serves again, not missed.
    #[test]
    fn test_far_collect_waits_for_a_run_parked_while_its_client_reconnects()
    -> Result<(), TestCaseError> {
        let _one = super::ONE_CASE
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let done = super::new_done().map_err(fail)?;
        let engine =
            super::open(&super::Store::Mem(super::Shared::default()), Some(&done)).map_err(fail)?;
        let _ = engine.emit("t.far", &[0]).map_err(fail)?;
        // A connection takes the task and closes: the step is running with
        // its lease on a closed connection, and nobody has it.
        let c = client(&engine, Fault::None)?;
        let seen = Arc::new(Probed::default());
        c.serve(1, vec!["far".to_owned()], seen.clone());
        greet(&c, &seen.probes)?;
        until("the far task to be placed", || {
            pending(&engine).iter().any(|(_, t)| t.is_some())
        })?;
        c.close();
        let far = Far::default();
        // Just before collect judges it lost, the collecting client's
        // connection is cut, and it cannot dial again for 300 ms.
        let got = collect_with(&engine, &far, |sim| {
            sim.split(true);
            sim.cut();
            until("no connection to serve far", || {
                !engine.inner().serving.serves("far")
            })?;
            let s = Arc::clone(sim);
            let _ = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(300));
                s.split(false);
            });
            Ok(())
        })?;
        prop_assert_eq!(got.len(), 1, "collect missed the parked far run");
        answer(&engine, &got[0], Fault::None, &done)?;
        prop_assert!(pending(&engine).is_empty(), "the far run did not finish");
        engine.shutdown(Duration::from_secs(1)).map_err(fail)?;
        Ok(())
    }

    /// A steady client keeps its connection while the engine is silent for
    /// 150 ms; a quick one, as `collect` and `probe` had, gave up on it and
    /// connected again.
    #[test]
    fn test_far_a_steady_client_keeps_its_connection_through_a_pause() -> Result<(), TestCaseError>
    {
        let _one = super::ONE_CASE
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let done = super::new_done().map_err(fail)?;
        let engine =
            super::open(&super::Store::Mem(super::Shared::default()), Some(&done)).map_err(fail)?;
        let c = client_on(&engine, Fault::Slow(Duration::from_millis(150)), STEADY)?;
        c.serve(1, vec!["far".to_owned()], Arc::new(Probed::default()));
        barrier(&c)?;
        prop_assert_eq!(c.sim.carried(), 1, "the client connected again");
        c.close();
        engine.shutdown(Duration::from_secs(1)).map_err(fail)?;
        Ok(())
    }

    /// An answer is over on every connection when [`answer`] returns, also
    /// on one the client gave up on while it still had the request to run,
    /// here for 1.5 s while the client sent it again on the next.
    #[test]
    fn test_far_an_answer_is_over_on_every_connection_when_it_returns() -> Result<(), TestCaseError>
    {
        let _one = super::ONE_CASE
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let done = super::new_done().map_err(fail)?;
        let engine =
            super::open(&super::Store::Mem(super::Shared::default()), Some(&done)).map_err(fail)?;
        let _ = engine.emit("t.far", &[0]).map_err(fail)?;
        let far = Far::default();
        let pushed = collect(&engine, &far)?;
        prop_assert_eq!(pushed.len(), 1);
        let sim = answer_on(
            &engine,
            &pushed[0],
            Fault::Slow(Duration::from_millis(1500)),
            &done,
        )?;
        // At least once more; a busy machine can end the second too.
        prop_assert!(sim.carried() >= 2, "the answer was not sent again");
        prop_assert_eq!(sim.running(), 0, "a connection still runs the answer");
        engine.shutdown(Duration::from_secs(1)).map_err(fail)?;
        Ok(())
    }

    /// Answers every task until no "far" step is left running.
    pub(super) fn finish(engine: &Engine, far: &mut Far, done: &Done) -> Result<(), TestCaseError> {
        for _ in 0..64 {
            engine.run_until_idle().map_err(fail)?;
            let pushed = collect(engine, far)?;
            if pushed.is_empty() {
                return Ok(());
            }
            for p in &pushed {
                answer(engine, p, Fault::None, done)?;
            }
        }
        Err(fail("far steps still running after 64 rounds"))
    }
}

/// Process deaths during handlers (D-088), against a reference that counts
/// them. Each case runs lives of an inline engine on a directory: steps run
/// and complete, a suspect runs alone and returns, the engine shuts down
/// cleanly, or the process dies, with nothing in a slot, in a step started
/// with the others, or in a suspect started alone, beside an abandoned
/// handler, or alone until its hold ran out. A death during the quiet wait
/// is any death before a suspect starts. At every open the engine's
/// suspicions, `crashed` verdicts, dead letters and quiet deaths must equal
/// the reference's: a death counts only from a slot marked `alone`, so no
/// run is dead-lettered for deaths it was not alone in, whatever the
/// interleaving. A schedule of deaths at the same age, before any suspect
/// starts, dead-letters nothing.
#[cfg(not(events_io_loom))]
mod deaths {
    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::{Engine, Pipeline, RunStatus, Step, Verdict, cases};
    use crate::{
        engine::monitor::WorkerSlot,
        id::RunId,
        ledger::tests::{TempDir, reopened},
    };

    /// Counted deaths it takes to dead-letter a step: one more than this.
    const MAX: u32 = 1;
    const RUNS: usize = 3;

    #[derive(Debug, Clone, Copy)]
    enum Op {
        Emit,
        /// Runs the first queued step to completion.
        Finish,
        /// A suspect is marked and returns.
        Return,
        /// A clean shutdown, then the next open.
        Stop,
        /// The process dies, then the next open.
        Die(At),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum At {
        /// Nothing in the slot.
        Idle,
        /// In a step taken from the queue.
        Queued,
        /// In a marked suspect.
        Alone,
        /// In a suspect started while an abandoned handler runs.
        Abandoned,
        /// In a suspect after its window ended.
        RanOut,
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            2 => Just(Op::Emit),
            2 => Just(Op::Finish),
            1 => Just(Op::Return),
            1 => Just(Op::Stop),
            1 => Just(Op::Die(At::Idle)),
            3 => Just(Op::Die(At::Queued)),
            3 => Just(Op::Die(At::Alone)),
            1 => Just(Op::Die(At::Abandoned)),
            1 => Just(Op::Die(At::RanOut)),
        ]
    }

    /// What the reference expects. The lives follow the rules as stated:
    /// a marking life that ended uncleanly is followed by one free life if
    /// a suspect got the mark in it, by two if none did; two marking lives
    /// in a row that each left a suspect waiting are followed by one; a
    /// life marks only if none is owed and a suspect is left, and never in
    /// the inline runner unless the test switch lets it.
    #[derive(Default)]
    struct Reference {
        /// The engine's lives may mark (the inline runner's test switch).
        marks: bool,
        suspicions: HashMap<RunId, u16>,
        crashed: HashMap<RunId, u32>,
        ended: HashMap<RunId, RunStatus>,
        quiet_deaths: u32,
        /// This life marks suspects.
        marking: bool,
        /// A suspect got the mark in it.
        marked: bool,
        /// The suspects held aside in it, not yet taken.
        aside: Vec<RunId>,
        /// Free lives owed when it began.
        owed: u8,
        /// Marking lives in a row before it that left a suspect waiting.
        waited: u8,
    }

    impl Reference {
        fn live(&self, run: RunId) -> bool {
            !self.ended.contains_key(&run)
        }

        /// A suspect was taken from those held aside.
        fn took(&mut self, run: RunId) {
            self.aside.retain(|r| *r != run);
        }

        /// The next open, after a death with `slot` in the slot, marked or
        /// not.
        fn died(&mut self, slot: Option<(RunId, bool)>) {
            let waited = self
                .suspicions
                .iter()
                .any(|(run, s)| *s >= 2 && self.live(*run));
            if let Some((run, alone)) = slot {
                let had = self.suspicions.get(&run).copied().unwrap_or(0);
                self.suspicions.insert(run, had + 1);
                if alone && had >= 2 {
                    let c = self.crashed.entry(run).or_default();
                    *c += 1;
                    if *c > MAX {
                        self.ended.insert(run, RunStatus::DeadLettered);
                    }
                }
            }
            if slot.is_some_and(|(_, alone)| alone) {
                self.quiet_deaths = 0;
            } else if waited {
                self.quiet_deaths += 1;
            }
            self.ended_life(false, false);
            self.opened();
        }

        /// A clean stop; `short` if the life did not outlive the last
        /// unclean ones, as the header measured them.
        fn stopped(&mut self, short: bool) {
            self.quiet_deaths = 0;
            self.ended_life(true, short);
            self.opened();
        }

        fn ended_life(&mut self, clean: bool, short: bool) {
            // As rules::next_life: a short life changes nothing if it did
            // not mark, or if it marked nobody and left nobody waiting; and
            // a clean stop after the mark counts as leaving a suspect
            // waiting.
            if short && (!self.marking || (!self.marked && self.aside.is_empty())) {
                return;
            }
            if !self.marking {
                self.owed = self.owed.saturating_sub(1);
                return;
            }
            let left_waiting = !self.aside.is_empty() || (clean && self.marked);
            let twice = left_waiting && self.waited >= 1;
            self.owed = match (clean, self.marked) {
                (false, true) => 1,
                (false, false) => 2,
                (true, _) if twice => 1,
                (true, _) => 0,
            };
            self.waited = if self.owed == 0 && left_waiting {
                self.waited + 1
            } else {
                0
            };
        }

        fn opened(&mut self) {
            let ended = self.ended.clone();
            self.suspicions.retain(|run, _| !ended.contains_key(run));
            let suspects: Vec<RunId> = self
                .suspicions
                .iter()
                .filter(|(_, s)| **s >= 2)
                .map(|(run, _)| *run)
                .collect();
            self.marking = self.marks && self.owed == 0 && !suspects.is_empty();
            self.marked = false;
            self.aside = if self.marking { suspects } else { Vec::new() };
        }
    }

    /// An inline engine on `dir`, whose lives mark suspects only if
    /// `marks` (the test switch).
    fn open(dir: &TempDir, marks: bool) -> Result<Engine, TestCaseError> {
        let fail = |e: String| TestCaseError::fail(e);
        let engine = reopened(|| {
            let b = Engine::builder().inline().dir(dir.path());
            if marks { b.inline_marks() } else { b }.build()
        })
        .map_err(|e| fail(e.to_string()))?;
        engine
            .handler("h", |_| Ok(()))
            .map_err(|e| fail(e.to_string()))?;
        engine
            .pipeline(
                Pipeline::new("p")
                    .on("go")
                    .step(Step::new("h").max_replacements(MAX)),
            )
            .map_err(|e| fail(e.to_string()))?;
        Ok(engine)
    }

    fn check(engine: &Engine, runs: &[RunId], r: &Reference) -> Result<(), TestCaseError> {
        let fail = |e: String| TestCaseError::fail(e);
        for run in runs {
            let d = engine
                .monitor()
                .run(*run)
                .map_err(|e| fail(e.to_string()))?
                .ok_or_else(|| fail(format!("run {run} is gone")))?;
            let crashed = d.steps[0]
                .verdicts
                .iter()
                .filter(|v| **v == Verdict::Crashed)
                .count();
            let want = r.crashed.get(run).copied().unwrap_or(0) as usize;
            prop_assert_eq!(crashed, want, "crashed verdicts of {}", run);
            prop_assert_eq!(d.steps[0].verdicts.len(), crashed, "only crashed verdicts");
            prop_assert_eq!(
                engine.inner().suspicions(*run, 0),
                r.suspicions.get(run).copied().unwrap_or(0),
                "suspicions of {}",
                run
            );
            let status = r.ended.get(run).copied().unwrap_or(RunStatus::Running);
            prop_assert_eq!(d.status, status, "status of {}", run);
        }
        let part = engine
            .monitor()
            .snapshot()
            .map_err(|e| fail(e.to_string()))?
            .health
            .into_iter()
            .find(|h| h.component == "local alone")
            .ok_or_else(|| fail("no local alone part".into()))?;
        let said = format!("ended {} times in a row", r.quiet_deaths);
        prop_assert_eq!(
            part.detail.contains(&said),
            r.quiet_deaths > 0,
            "{}",
            part.detail
        );
        Ok(())
    }

    fn run(ops: &[Op], marks: bool) -> Result<(), TestCaseError> {
        let fail = |e: String| TestCaseError::fail(e);
        let dir = TempDir::new("model-deaths");
        let mut r = Reference {
            marks,
            ..Reference::default()
        };
        let mut runs: Vec<RunId> = Vec::new();
        let mut engine = open(&dir, marks)?;
        let slot = WorkerSlot::placed(0, 0);
        for op in ops {
            match *op {
                Op::Emit => {
                    if runs.len() < RUNS {
                        let em = engine.emit("go", b"").map_err(|e| fail(e.to_string()))?;
                        runs.extend(em.runs);
                    }
                }
                Op::Finish => {
                    if let Some(task) = engine.inner().queue.try_pop() {
                        let had = r.suspicions.get(&task.run).copied().unwrap_or(0);
                        prop_assert!(
                            had < 2 || !r.marking,
                            "a suspect was queued in a marking life"
                        );
                        engine.inner().run_on(&task, &slot);
                        // It returned: not the cause.
                        r.suspicions.remove(&task.run);
                        r.ended.insert(task.run, RunStatus::Completed);
                    }
                }
                Op::Return => {
                    engine.inner().jump(700_000);
                    let task = engine.inner().alone_inline();
                    prop_assert_eq!(task.is_some(), !r.aside.is_empty());
                    if let Some(mut task) = task {
                        prop_assert!(r.aside.contains(&task.run));
                        prop_assert!(task.alone);
                        engine.inner().alone_start(&mut task, &slot);
                        prop_assert!(task.alone);
                        r.took(task.run);
                        r.marked = true;
                        engine.inner().run_on(&task, &slot);
                        engine.inner().alone_finish(&task);
                        // It returned marked: not the cause.
                        r.suspicions.remove(&task.run);
                        r.ended.insert(task.run, RunStatus::Completed);
                        prop_assert_eq!(engine.inner().suspicions(task.run, 0), 0);
                    }
                }
                Op::Stop => {
                    engine
                        .shutdown(std::time::Duration::from_secs(1))
                        .map_err(|e| fail(e.to_string()))?;
                    let h = match crate::engine::slots::read(dir.path()) {
                        crate::engine::slots::Read::Found(f) => f.header,
                        _ => return Err(fail("no slot file after a stop".into())),
                    };
                    let waives = crate::engine::rules::waives_wait(true, h.lived_ms, &h.lives);
                    r.stopped(!waives);
                    engine = open(&dir, marks)?;
                    check(&engine, &runs, &r)?;
                }
                Op::Die(at) => {
                    let inner = std::sync::Arc::clone(engine.inner());
                    let task = match at {
                        At::Idle => None,
                        At::Queued => inner.queue.try_pop(),
                        At::Alone | At::Abandoned | At::RanOut => {
                            inner.jump(700_000);
                            if at == At::Abandoned {
                                inner.pretend_abandoned();
                            }
                            let mut t = inner.alone_inline();
                            prop_assert_eq!(t.is_some(), !r.aside.is_empty());
                            if let Some(t) = &mut t {
                                prop_assert!(r.aside.contains(&t.run));
                                prop_assert_eq!(t.alone, at != At::Abandoned);
                                if t.alone {
                                    inner.alone_start(t, &slot);
                                }
                                prop_assert_eq!(t.alone, at != At::Abandoned);
                                r.took(t.run);
                                r.marked |= t.alone;
                            }
                            t
                        }
                    };
                    let mut slotted = None;
                    if let Some(t) = &task {
                        let had = r.suspicions.get(&t.run).copied().unwrap_or(0);
                        if at != At::Queued {
                            prop_assert!(had >= 2, "{:?} took {}", at, t.run);
                        } else if r.marking {
                            prop_assert!(had < 2, "{:?} took {}", at, t.run);
                        }
                        inner.slot_set(t, &slot);
                        if at == At::RanOut {
                            inner.alone_cut(t.token.get(), crate::engine::alone::Cut::RanOut);
                        }
                        slotted = Some((t.run, at == At::Alone));
                    }
                    inner.die();
                    drop(task);
                    drop(inner);
                    drop(engine);
                    r.died(slotted);
                    engine = open(&dir, marks)?;
                    check(&engine, &runs, &r)?;
                }
            }
        }
        engine
            .shutdown(std::time::Duration::from_secs(1))
            .map_err(|e| fail(e.to_string()))?;
        Ok(())
    }

    /// An application that ends its own process at the same age every
    /// time, before any suspect is marked, with steps in flight: nothing is
    /// dead-lettered, and the quiet deaths add up.
    #[test]
    fn test_model_deaths_at_the_same_age_dead_letter_nothing() -> Result<(), TestCaseError> {
        let mut ops = vec![Op::Emit, Op::Emit];
        for _ in 0..12 {
            ops.push(Op::Die(At::Queued));
        }
        run(&ops, true)?;
        run(&ops, false)
    }

    /// The two inputs CI shrank to when the reference still had the old
    /// rule of free lives: clean stops after a mark, and short clean lives
    /// in a marking row, with lives that mark.
    #[test]
    fn test_model_deaths_follow_the_free_lives_after_clean_stops() -> Result<(), TestCaseError> {
        use At::{Abandoned, Alone, Idle, Queued, RanOut};
        use Op::{Die, Emit, Finish, Return, Stop};
        let short = [
            Return,
            Emit,
            Die(Alone),
            Die(Queued),
            Die(Idle),
            Die(Queued),
            Return,
            Return,
            Stop,
            Die(Queued),
            Finish,
            Finish,
            Emit,
            Die(Queued),
            Die(Idle),
            Emit,
            Die(Alone),
            Emit,
            Die(Abandoned),
            Die(Alone),
            Die(RanOut),
            Die(Abandoned),
            Die(Queued),
            Stop,
            Die(Alone),
            Finish,
            Die(Alone),
        ];
        let long = [
            Die(Queued),
            Die(Queued),
            Die(Queued),
            Die(Alone),
            Die(Queued),
            Emit,
            Die(Alone),
            Die(Queued),
            Emit,
            Die(Queued),
            Emit,
            Finish,
            Emit,
            Die(Alone),
            Die(Queued),
            Return,
            Emit,
            Emit,
            Stop,
            Die(Alone),
            Die(Queued),
            Stop,
            Die(RanOut),
            Die(Abandoned),
            Return,
            Die(Alone),
            Die(Queued),
            Die(Queued),
            Die(Queued),
            Die(Abandoned),
            Stop,
            Die(RanOut),
            Die(Alone),
            Stop,
            Die(Alone),
        ];
        run(&short, true)?;
        run(&long, true)
    }

    proptest! {
        // On real directories, with a reopen and its flushes after every
        // death: a quarter of the cases.
        #![proptest_config(ProptestConfig { cases: (cases() / 4).max(4), ..ProptestConfig::default() })]

        #[test]
        fn prop_model_deaths_count_only_from_a_marked_slot(
            ops in proptest::collection::vec(op(), 1..40),
            marks in proptest::bool::weighted(0.75),
        ) {
            run(&ops, marks)?;
        }
    }
}

/// Four cases the model test found on 21 December 2026, before its
/// generator changed: the seeds no longer give them, so they are kept as
/// lists of operations, each run in memory and through standby takeovers.
/// They use the inline runner, which waits for every record before it acts
/// on it, so they cannot show a step started on a record still on its way
/// to the disk; the fault tests in `monitor_tests` do.
fn stored_cases() -> Vec<Vec<Op>> {
    vec![
        // seed 54a4bb1e
        vec![
            Op::Discard(116),
            Op::Step,
            Op::Emit {
                topic: 5,
                payload: vec![198],
                key: Some(0),
                via: 15,
            },
            Op::Cancel(250),
            Op::Cron(11),
            Op::Cancel(12),
            Op::Step,
        ],
        // seed 59225b8c
        vec![
            Op::Mark(197),
            Op::Cron(6),
            Op::Step,
            Op::Cancel(75),
            Op::Fence(97),
            Op::Far(52),
            Op::Step,
            Op::Replay(126),
            Op::Emit {
                topic: 5,
                payload: vec![153, 223],
                key: None,
                via: 14,
            },
            Op::Reopen,
            Op::Far(191),
            Op::Compact,
            Op::Fence(83),
            Op::Cancel(111),
            Op::Step,
            Op::Cancel(17),
            Op::Idle,
            Op::Step,
            Op::Cron(0),
            Op::Far(210),
            Op::Emit {
                topic: 6,
                payload: vec![156, 139],
                key: None,
                via: 8,
            },
            Op::Step,
            Op::Step,
            Op::Emit {
                topic: 8,
                payload: vec![197, 185, 250],
                key: None,
                via: 7,
            },
            Op::Compact,
            Op::Far(225),
        ],
        // seed 0c3d482b
        vec![
            Op::Step,
            Op::Idle,
            Op::Step,
            Op::Emit {
                topic: 0,
                payload: vec![143, 207],
                key: Some(1),
                via: 4,
            },
            Op::Fence(167),
            Op::Step,
            Op::Reopen,
            Op::Far(95),
            Op::Emit {
                topic: 1,
                payload: vec![14],
                key: Some(2),
                via: 8,
            },
            Op::Far(54),
            Op::Cancel(247),
            Op::Far(131),
            Op::Step,
            Op::Emit {
                topic: 9,
                payload: vec![242, 100],
                key: Some(0),
                via: 5,
            },
            Op::Far(17),
            Op::Step,
            Op::Emit {
                topic: 6,
                payload: vec![222],
                key: None,
                via: 1,
            },
            Op::Idle,
            Op::Idle,
            Op::Reopen,
            Op::Reopen,
            Op::Step,
            Op::Cron(7),
            Op::Step,
            Op::Emit {
                topic: 11,
                payload: vec![177],
                key: None,
                via: 9,
            },
            Op::Discard(109),
            Op::Step,
            Op::Replay(8),
        ],
        // seed f65a6997
        vec![
            Op::Step,
            Op::Step,
            Op::Far(251),
            Op::Emit {
                topic: 11,
                payload: vec![87],
                key: Some(1),
                via: 10,
            },
            Op::Far(162),
            Op::Idle,
            Op::Step,
            Op::Step,
            Op::Emit {
                topic: 2,
                payload: vec![39],
                key: Some(2),
                via: 8,
            },
            Op::Emit {
                topic: 1,
                payload: vec![207, 135],
                key: None,
                via: 15,
            },
            Op::Cron(14),
        ],
    ]
}

#[test]
fn test_model_stored_cases_recover_the_live_state() -> Result<(), TestCaseError> {
    for ops in stored_cases() {
        run(&ops, Store::Mem(Shared::default()))?;
    }
    Ok(())
}

#[test]
fn test_model_stored_cases_recover_through_standby_takeovers() -> Result<(), TestCaseError> {
    for ops in stored_cases() {
        let dir = crate::ledger::tests::TempDir::new("model-stored");
        run(&ops, Store::Standby(Arc::new(dir)))?;
    }
    Ok(())
}

/// A life whose process dies at record `at` of the operations' records
/// (the opens' own records are not counted): the committer writes the
/// records before it and dies there, every wait fails from then on, and
/// the rest of the engine goes on until the operations end, as a dying
/// process does for a moment (`Hold::die_at_record`). A reopen before the
/// death is a clean one, and the count goes on in the next life. After the
/// death the directory is opened again, and nothing may have run on a
/// record that never reached it: every step a handler started comes after
/// steps that are done or skipped in what was recovered, and every
/// compensation started belongs to a run that is ending there. The
/// recovered engine then runs to idle, and a recovery from a copy must
/// match it.
///
/// Returns whether the process died: false once `at` is past the last
/// record.
fn killed(ops: &[Op], at: u64) -> Result<bool, TestCaseError> {
    let _one = ONE_CASE.lock().unwrap_or_else(PoisonError::into_inner);
    let fail = |e: String| TestCaseError::fail(format!("record {at}: {e}"));
    let store = Store::Mem(Shared::default());
    let done = new_done().map_err(fail)?;
    let mut engine = open(&store, Some(&done)).map_err(fail)?;
    engine.inner().ledger.hold().die_at_record(at);
    let mut clock = now_ms();
    for op in ops {
        let died = engine.inner().ledger.hold().died();
        let inner = Arc::clone(engine.inner());
        match op {
            Op::Emit {
                topic,
                payload,
                key,
                ..
            } => {
                let mut b = engine.emit_with(TOPICS[usize::from(*topic)], payload);
                let k = key.map(|k| [k]);
                if let Some(k) = &k {
                    b = b.key(k);
                }
                let _ = b.send();
            }
            Op::Step => {
                if let Some(task) = inner.queue.try_pop() {
                    inner.run_inline(&task);
                }
            }
            Op::Idle => {
                let _ = engine.run_until_idle();
            }
            Op::Compact => {
                let _ = inner.compact();
            }
            Op::Reopen | Op::Mark(_) if died => {
                // The process is gone: no clean stop.
                break;
            }
            Op::Reopen => {
                let _ = engine.shutdown(Duration::from_secs(1));
                engine = match reopened(&inner, &store, &done).map_err(fail)? {
                    Some(e) => e,
                    None => return after_death(&store, &done, at).map(|()| true),
                };
            }
            Op::Fence(v) => {
                if let Some(task) = inner.queue.try_pop() {
                    let lease = inner.lease_of(&task);
                    let verdict = VERDICTS[usize::from(*v) % VERDICTS.len()];
                    if let Some(t) = inner.fence(&lease, verdict, None) {
                        let _ = inner.ledger.wait(t);
                    }
                    inner.run_inline(&task);
                }
            }
            Op::Cancel(i) => {
                let mut live: Vec<RunId> = inner
                    .shards
                    .iter()
                    .flat_map(|sh| {
                        let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
                        sh.live.keys().copied().collect::<Vec<_>>()
                    })
                    .collect();
                live.sort();
                if !live.is_empty() {
                    let _ = engine.cancel(live[usize::from(*i) % live.len()]);
                }
            }
            Op::Cron(months) => {
                clock += u64::from(*months) * 30 * 86_400_000;
                let _ = inner.cron_due(clock);
            }
            Op::Mark(v) => {
                if let Some(task) = inner.queue.try_pop() {
                    let spec = &task.spec.steps[usize::from(task.step)];
                    if spec.effect != Effect::AtMostOnce {
                        inner.run_inline(&task);
                    } else if inner.mark_effect(&task) {
                        if v % 2 == 0 {
                            let lease = inner.lease_of(&task);
                            if let Some(t) = inner.fence(&lease, Verdict::Frozen, None) {
                                let _ = inner.ledger.wait(t);
                            }
                        } else {
                            let _ = engine.shutdown(Duration::from_secs(1));
                            engine = match reopened(&inner, &store, &done).map_err(fail)? {
                                Some(e) => e,
                                None => return after_death(&store, &done, at).map(|()| true),
                            };
                        }
                    }
                }
            }
            Op::Far(_) => {}
            Op::Replay(i) | Op::Discard(i) => {
                if let Ok(dead) = engine.dead_letters().list()
                    && !dead.is_empty()
                {
                    let run = dead[usize::from(*i) % dead.len()].run;
                    let _ = if matches!(op, Op::Replay(_)) {
                        engine.dead_letters().replay(run)
                    } else {
                        engine.dead_letters().discard(run)
                    };
                }
            }
        }
    }
    if !engine.inner().ledger.hold().died() {
        let _ = engine.shutdown(Duration::from_secs(1));
        return Ok(false);
    }
    // A memory engine keeps no slot file; elsewhere nothing more reaches it.
    #[cfg(not(events_io_loom))]
    engine.inner().die();
    drop(engine);
    after_death(&store, &done, at)?;
    Ok(true)
}

/// After a clean stop in a life of [`killed`]: the next life, with the
/// death still to come armed in it, or `None` if the process died during
/// the stop.
fn reopened(old: &super::Inner, store: &Store, done: &Done) -> Result<Option<Engine>, String> {
    let hold = old.ledger.hold();
    if hold.died() {
        return Ok(None);
    }
    let engine = open(store, Some(done))?;
    if let Some(n) = hold.left() {
        engine.inner().ledger.hold().die_at_record(n);
    }
    Ok(Some(engine))
}

/// The open after the death in [`killed`], and its checks.
fn after_death(store: &Store, done: &Done, at: u64) -> Result<(), TestCaseError> {
    let fail = |e: String| TestCaseError::fail(format!("record {at}: {e}"));
    let started = std::mem::take(&mut done.lock().unwrap_or_else(PoisonError::into_inner).started);
    let engine = open(store, Some(done)).map_err(fail)?;
    for (run, step, undo) in &started {
        let sh = engine.inner().shard(run);
        let (r, dead) = match (sh.live.get(run), sh.dead.get(run)) {
            (Some(r), _) => (r, false),
            (None, Some(r)) => (r, true),
            // It finished, on the disk.
            (None, None) => continue,
        };
        if *undo {
            prop_assert!(
                dead || r.ending.is_some(),
                "record {}: {} undid {:?} for a failure or cancel never recorded",
                at,
                run,
                step
            );
        } else if let Some(i) = r.spec.steps.iter().position(|s| &*s.name == step) {
            // What it ran on: every step it comes after is done or
            // skipped. Its own state may be back at `Waiting` after a
            // replay of its dead run or a cancel of its retry.
            let lost = r.spec.steps[i]
                .deps
                .iter()
                .find(|&&d| !r.steps[usize::from(d)].state.settled());
            prop_assert!(
                lost.is_none(),
                "record {}: {} ran {:?} on a result never recorded (step {:?})",
                at,
                run,
                step,
                lost
            );
        }
    }
    let _ = engine.run_until_idle();
    engine.inner().settle().map_err(|e| fail(e.to_string()))?;
    let now = now_ms();
    let live = summary(&engine, now);
    let copy = open(&store.copy().map_err(fail)?, None).map_err(fail)?;
    prop_assert_eq!(
        &live,
        &summary(&copy, now),
        "record {}: recovered state differs from the live state",
        at
    );
    drop(copy);
    #[cfg(not(events_io_loom))]
    same_compacted(&engine, store).map_err(|e| fail(e.to_string()))?;
    let _ = engine.shutdown(Duration::from_secs(1));
    Ok(())
}

/// A fence of one branch of a "fork" run right after the other branch's
/// step completed, with the process dying at every record: the step after
/// the completed one never runs on a result that did not reach the disk.
#[test]
fn test_model_a_fence_beside_a_lost_result_starts_nothing_at_every_record()
-> Result<(), TestCaseError> {
    let ops = [
        Op::Emit {
            topic: 0,
            payload: vec![0],
            key: None,
            via: 0,
        },
        Op::Step,
        Op::Step,
        Op::Fence(0),
        Op::Idle,
    ];
    let mut at = 0;
    while killed(&ops, at)? {
        at += 1;
    }
    prop_assert!(at > 0, "no record was written");
    Ok(())
}

#[test]
fn test_model_stored_cases_die_at_every_record() -> Result<(), TestCaseError> {
    for ops in stored_cases() {
        let mut at = 0;
        while killed(&ops, at)? {
            at += 1;
        }
        prop_assert!(at > 0, "no record was written");
    }
    Ok(())
}
