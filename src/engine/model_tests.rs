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
//! 256 cases by default; `EVENTS_IO_MODEL_CASES=10000` for the full run.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use proptest::prelude::*;
use wal_db::WalStore;

use super::{Engine, Policy, RunStatus, StepError, Verdict, now_ms};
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
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0u8..11, proptest::collection::vec(any::<u8>(), 1..4), proptest::option::of(0u8..3), 0u8..LOCAL + 6)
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
    ]
}

/// The share of emits that stay local: [`LOCAL`] in `LOCAL + 6`.
const LOCAL: u8 = 10;

const TOPICS: [&str; 11] = [
    "t.dag", "t.one", "f.x", "none", "t.saga", "t.wait", "t.once", "t.db", "t.tell", "t.mail",
    "t.http",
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
            let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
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
            let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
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

/// An emit over a link on the simulated network, with fault `fault`; the
/// answer, and whether the engine may have seen the request before the
/// connection that answered it.
/// A client over the simulated network to `engine`, whose first
/// connection has fault `fault`; and whether that fault lets the request
/// reach the engine before the cut (so its resend is a copy).
#[cfg(feature = "remote")]
fn linked(
    engine: &Engine,
    fault: u8,
) -> Result<(crate::remote::client::Client, bool), TestCaseError> {
    use crate::remote::{
        client::{Client, ClientConfig},
        door::DoorConfig,
        keys::{PeerKey, Rights},
        listen::{Config, Hosted},
        sim::{Fault, Script, Sim},
    };
    const SECRET: [u8; 32] = [3; 32];
    // Client frames: hello, proving ping, request; engine frames: hello
    // reply, welcome, pong, reply.
    let (faults, resent) = match fault % 6 {
        0 => (vec![Fault::None], false),
        1 => (vec![Fault::CutUp(2)], false),
        2 => (vec![Fault::CutUp(3)], true),
        3 => (vec![Fault::CutDown(4)], false),
        4 => (vec![Fault::HoldDown(3)], true),
        _ => (vec![Fault::Refuse], false),
    };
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
    let client = Client::start(
        ClientConfig {
            addrs: vec!["engine".to_owned()],
            key_id: 1,
            secret: crypt_io::Zeroizing::new(SECRET),
            timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(1),
        },
        Arc::new(Sim::new(host, Script::new(faults))),
    )
    .map_err(|e| TestCaseError::fail(e.to_string()))?;
    Ok((client, resent))
}

#[cfg(feature = "remote")]
fn remote_emit(
    engine: &Engine,
    topic: &str,
    payload: &[u8],
    key: Option<&[u8]>,
    tenant: Option<&[u8]>,
    fault: u8,
) -> Result<(super::Emitted, bool), TestCaseError> {
    use crate::remote::client::Reply;
    let (client, resent) = linked(engine, fault)?;
    let generated;
    let key = match key {
        Some(k) => k,
        None => {
            generated = client.generate_key();
            &generated
        }
    };
    let headers: Vec<(&str, &[u8])> = tenant.map(|t| ("tenant", t)).into_iter().collect();
    let reply = client.emit(topic, payload, key, &headers, false);
    client.close();
    match reply {
        Ok(Reply::Emitted {
            event,
            runs,
            duplicate,
        }) => Ok((
            super::Emitted {
                event,
                runs,
                duplicate,
            },
            resent,
        )),
        other => Err(TestCaseError::fail(format!("remote emit: {other:?}"))),
    }
}

/// What the model operates on a run with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operating {
    Cancel,
    Replay,
    Discard,
}

/// Operates on `run`: locally when `via` is below 128, otherwise (with
/// feature `remote`) over a link with fault `via` (D-070).
fn operate(engine: &Engine, what: Operating, run: RunId, via: u8) -> Result<(), TestCaseError> {
    #[cfg(feature = "remote")]
    if via >= 128 {
        use crate::remote::{client::Reply, wire::Operation};
        let (client, _) = linked(engine, via)?;
        let op = match what {
            Operating::Cancel => Operation::Cancel,
            Operating::Replay => Operation::Replay,
            Operating::Discard => Operation::Discard,
        };
        let reply = client.operate(op, run);
        client.close();
        return match reply {
            Ok(Reply::Done) => Ok(()),
            other => Err(TestCaseError::fail(format!("remote {what:?}: {other:?}"))),
        };
    }
    let _ = via;
    let fail = |e: String| TestCaseError::fail(e);
    match what {
        Operating::Cancel => engine.cancel(run).map_err(|e| fail(e.to_string())),
        Operating::Replay => engine
            .dead_letters()
            .replay(run)
            .map_err(|e| fail(e.to_string())),
        Operating::Discard => engine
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
) -> Result<(super::Emitted, bool), TestCaseError> {
    let mut b = engine.emit_with(topic, payload);
    if let Some(k) = key {
        b = b.key(k);
    }
    if let Some(t) = tenant {
        b = b.header("tenant", t);
    }
    Ok((
        b.send().map_err(|e| TestCaseError::fail(e.to_string()))?,
        false,
    ))
}

fn open(store: &Shared, done: Option<&Done>) -> Result<Engine, String> {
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
    let engine = builder
        .notify_topic("n.out")
        .inline()
        .ledger_store(store.clone())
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

fn summary(engine: &Engine) -> Summary {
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
                        other => other,
                    };
                    format!(
                        "{state:?}/{}/{}/{}/{:?}/{:?}/{:?}/{:?}/{:?}/{}",
                        s.effect_started,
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

fn check(engine: &Engine, store: &Shared, done: &Done) -> Result<(), TestCaseError> {
    let live = summary(engine);
    let copy = open(&store.copy(), None).map_err(TestCaseError::fail)?;
    let back = summary(&copy);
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
    if pipeline == "once" {
        // A panic is an unknown outcome for an at-most-once step.
        return matches!(plan(payload, 0), 2 | 3);
    }
    let steps = if pipeline == "dag" { 4 } else { 1 };
    // Step c of "dag" (index 2) is skipped unless its condition holds, and
    // a skipped step cannot fail.
    (0..steps).any(|i| plan(payload, i) == 2 && (i != 2 || runs_c(payload)))
}

/// Step c of "dag" runs when the payload's first byte is even (or there is
/// none).
fn runs_c(payload: &[u8]) -> bool {
    payload.first().is_none_or(|b| b % 2 == 0)
}

/// The pipelines a topic starts, in the order the engine reports their runs.
fn pipelines(topic: &str) -> &'static [&'static str] {
    match topic {
        "t.dag" => &["dag", "one"],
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
        "f.x" => &["follow"],
        _ => &[],
    }
}

fn run(ops: &[Op]) -> Result<(), TestCaseError> {
    let store = Shared::default();
    let done: Done = Arc::default();
    let fail = |e: String| TestCaseError::fail(e);
    #[cfg(feature = "email")]
    {
        let server = MailSink::get().map_err(fail)?;
        // Whatever an earlier, failed case left.
        let _ = server.drain();
        done.lock().unwrap_or_else(PoisonError::into_inner).smtp = Some(server);
    }
    #[cfg(feature = "http")]
    {
        let server = HttpSink::get().map_err(fail)?;
        let _ = server.drain();
        done.lock().unwrap_or_else(PoisonError::into_inner).http = Some(server);
    }
    let mut engine = open(&store, Some(&done)).map_err(fail)?;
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
                // Whether the engine may have seen the request before the
                // reply that came back: a resend of a generated key then
                // answers as a duplicate.
                let (em, resent) = if *via < LOCAL {
                    let mut b = engine.emit_with(topic, payload);
                    if let Some(k) = &k {
                        b = b.key(k);
                    }
                    if let Some(t) = tenant {
                        b = b.header("tenant", t);
                    }
                    (b.send().map_err(|e| fail(e.to_string()))?, false)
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
                        prop_assert_eq!(&em.runs, first);
                    }
                    None => {
                        prop_assert!(
                            !em.duplicate || resent,
                            "a first emit answered as a duplicate"
                        );
                        prop_assert!(
                            em.runs.iter().all(|r| !expect.contains_key(r)),
                            "a first emit answered with runs already started"
                        );
                        let names = pipelines(topic);
                        prop_assert_eq!(em.runs.len(), names.len());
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
                        }
                    }
                }
            }
            Op::Replay(i) | Op::Discard(i) => {
                let dead = engine.dead_letters().list();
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
    engine.run_until_idle().map_err(|e| fail(e.to_string()))?;
    check(&engine, &store, &done)?;
    prop_assert_eq!(engine.inner().counts().0, 0, "runs left unfinished");
    // Every run the reference knows is dead-lettered exactly when its plan
    // says so (unless discarded); every other one finished.
    let dead: Vec<RunId> = engine.dead_letters().list().iter().map(|d| d.run).collect();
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
        let Some(d) = engine.monitor().run(*run) else {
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
        run(&ops)?;
    }
}
