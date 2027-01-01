//! Random kills under the threaded runner. Each case runs a pipeline with
//! two branches, an input from each, compensations, step timeouts, failures,
//! retries, cancels, dead-letter replays and compactions, on six workers,
//! and ends its process at a random moment:
//! - in memory, on a store that stalls each write by up to 30 ms, one in
//!   64 by 150 ms, and dies at a random write, every write after it
//!   failing too;
//! - the same, with one step served by a remote worker on a link
//!   (feature `remote`), which at a random moment dies with its handlers
//!   still running, and a new worker connects at once or three operations
//!   later;
//! - on a directory in standby mode, where another engine takes the
//!   directory over at a random moment, which fences this one at its next
//!   write.
//!
//! Every handler notes what it was given: its input, the checkpoint it
//! resumed from, a sub-task output it got without running it, and whether
//! it undoes a step. After the death the disk, as it was left, is opened
//! again and must hold everything a handler was given: an input is the
//! recorded output of a step that is done, a resumed checkpoint and a
//! sub-task output are recorded for a step that has not ended, a
//! compensation belongs to a run that is ending or ended by compensating,
//! and every acknowledged emit has its run. Then the engine runs again,
//! and every run must end.
//!
//! A case is stuck when runs are live, its ledger works, and for
//! [`STILL`] nothing moves: no record written, no handler started, no run
//! ended. A slow disk only makes the cases churn, each attempt timed out
//! and replaced until the step is dead-lettered, which writes records all
//! the while; a wake-up left out moves nothing. Suspects held aside for
//! the quiet wait (D-088) are waiting by design, so that time is not
//! still; while cases run side by side, several counting engines share the
//! process and suspects start at once, so none is held. No case may take
//! longer than [`ALL`] in all. A stuck case prints
//! what every part waits for (the ledger's counts, the quiet wait, the
//! monitor's snapshot, each live run's steps with what they rest on) and
//! keeps its directory, or its in-memory log, under `target/kill-kept`. So
//! does a case with any other fault, with its events in order: what each
//! handler was given, and the runs acknowledged.
//! The standby kind's step timeouts add four of its ledger's measured
//! durable writes, so its cases test the takeover and not the disk.
//!
//! The faults are named by what was wrong; the test fails if any case has
//! one. It fails too if a kind did not reach the faults: too few handler
//! starts, cases that died or acknowledged runs, and for the remote kind
//! too few starts on the remote worker or workers that died, each floor
//! scaled to the number of cases. `EVENTS_IO_KILL_CASES` sets the number
//! of cases of each kind (default 8); 0 fails. `EVENTS_IO_KILL_EXTRA` sets
//! what every kind's step timeouts add, in milliseconds, in place of the
//! standby kind's measured allowance.
//!
//! A last kind ends lives of a durable engine around an at-most-once
//! step's effect, on a directory with its slot file: while its effect
//! record is written (lost, or reaching the disk after the death), inside
//! its handler before and after the effect, and after its handler returned
//! with its result not yet written; with the step a suspect or not, and
//! holding the alone mark or not. Each open must count exactly the deaths inside the
//! handler, and the effect is never done twice. It runs 15 cases for each
//! 8 of `EVENTS_IO_KILL_CASES`, and at least 15.

use crate::locks::{Mutex, MutexGuard};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use wal_db::WalStore;

use super::*;
use crate::{
    core::StepState,
    ledger::{entry::Entry, tests::TempDir},
    pipeline::{Retry, Step},
};

fn lk<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A seeded mix: the same seed gives the same case.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// An in-memory store whose writes stall, and which dies at a write.
#[derive(Clone, Default)]
struct Slow {
    bytes: Arc<Mutex<Vec<u8>>>,
    writes: Arc<AtomicU64>,
    /// The write that fails, and every one after it; 0: none.
    kill: u64,
    /// Each write stalls up to this many milliseconds less one.
    stall: u64,
}

impl Slow {
    fn dead(&self, n: u64) -> wal_db::Result<()> {
        if self.kill != 0 && n >= self.kill {
            return Err(std::io::Error::other("killed").into());
        }
        Ok(())
    }

    /// The bytes as they were left, on a store that neither stalls nor dies.
    fn left(&self) -> Self {
        Self {
            bytes: Arc::new(Mutex::new(lk(&self.bytes).clone())),
            ..Self::default()
        }
    }
}

impl WalStore for Slow {
    fn write_at(&self, offset: u64, b: &[u8]) -> wal_db::Result<()> {
        let n = self.writes.fetch_add(1, SeqCst) + 1;
        if self.stall > 0 {
            // A disk that stalls now and then for longer.
            let long = if mix(n ^ 0x51) % 64 == 0 { 150 } else { 0 };
            std::thread::sleep(Duration::from_millis(mix(n) % self.stall + long));
        }
        self.dead(n)?;
        let mut d = lk(&self.bytes);
        let at = usize::try_from(offset).unwrap_or(usize::MAX);
        if d.len() < at + b.len() {
            d.resize(at + b.len(), 0);
        }
        d[at..at + b.len()].copy_from_slice(b);
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let d = lk(&self.bytes);
        let at = usize::try_from(offset).unwrap_or(usize::MAX).min(d.len());
        let n = buf.len().min(d.len() - at);
        buf[..n].copy_from_slice(&d[at..at + n]);
        Ok(n)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        self.dead(self.writes.load(SeqCst))?;
        lk(&self.bytes).truncate(usize::try_from(len).unwrap_or(usize::MAX));
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        self.dead(self.writes.load(SeqCst))
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(lk(&self.bytes).len() as u64)
    }
}

/// What a handler was given.
#[derive(Debug, Clone)]
struct Saw {
    run: RunId,
    step: String,
    undo: bool,
    input: Vec<u8>,
    resume: Option<Vec<u8>>,
    /// A sub-task's output it got without running it.
    sub: Option<Vec<u8>>,
}

type Saws = Arc<Mutex<Vec<Saw>>>;

/// What the cases of each kind did, so a run shows they reached the
/// faults: handler starts, starts on the remote worker, cases whose ledger
/// failed before the end, acknowledged runs, and remote workers that
/// died.
/// The standby kind also adds up its restarts: how long they took in
/// milliseconds, how many held suspects for the quiet wait, and those
/// waits in milliseconds.
static TALLY: [[AtomicU64; 8]; 3] = [const { [const { AtomicU64::new(0) }; 8] }; 3];

fn tally(kind: Kind, what: usize, n: u64) {
    TALLY[kind as usize][what].fetch_add(n, SeqCst);
}

/// A value never handed out before, so every output, checkpoint and
/// sub-task output is told apart, and later ones sort after earlier ones.
fn fresh() -> Vec<u8> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, SeqCst).to_be_bytes().to_vec()
}

fn h_of(run: RunId, step: &str) -> u64 {
    run.to_bytes()
        .iter()
        .chain(step.as_bytes())
        .fold(7u64, |x, c| mix(x ^ u64::from(*c)))
}

/// One handler's body: notes what it was given, then a sub-task, a
/// checkpoint, and by its run and step a failure for good, a failure once,
/// or a pause past its timeout (unless `calm`). `extra` is what the step's
/// timeout adds for the disk, in milliseconds: the pause adds it too.
fn body(
    ctx: &mut Ctx<'_>,
    saws: &Saws,
    undo: bool,
    calm: bool,
    extra: u64,
) -> Result<(), StepError> {
    let me = Saw {
        run: ctx.run_id(),
        step: ctx.step().to_owned(),
        undo,
        input: ctx.input().to_vec(),
        resume: ctx.resume().map(<[u8]>::to_vec),
        sub: None,
    };
    lk(saws).push(me.clone());
    let r = mix(h_of(me.run, &me.step) ^ u64::from(undo));
    let mut ran = false;
    let s = ctx.subtask("s", |_| {
        ran = true;
        Ok(fresh())
    })?;
    if !ran {
        lk(saws).push(Saw {
            sub: Some(s),
            ..me.clone()
        });
    }
    ctx.checkpoint(&fresh())?;
    if !calm {
        match r % 8 {
            0 if !undo => return Err(StepError::permanent("no")),
            1 if ctx.attempt() == 1 => return Err(StepError::retry("once")),
            2 | 3 => std::thread::sleep(Duration::from_millis(
                mix(r ^ u64::from(ctx.attempt())) % (40 + extra),
            )),
            _ => {}
        }
    }
    ctx.set_output(&fresh())?;
    Ok(())
}

fn handlers(
    e: &Engine,
    saws: &Saws,
    calm: bool,
    remote: bool,
    extra: u64,
) -> Result<(), DefineError> {
    for undo in [false, true] {
        let saws = Arc::clone(saws);
        e.handler(if undo { "u" } else { "h" }, move |ctx| {
            body(ctx, &saws, undo, calm, extra)
        })?;
    }
    if !remote {
        let saws = Arc::clone(saws);
        e.handler("r", move |ctx| body(ctx, &saws, false, calm, extra))?;
    }
    Ok(())
}

/// Two branches, `a` then `c` and `b` then `d`, joined by `e`; `c`, `d`
/// and `e` each read a step's output; `a`, `b` and `c` compensate. Step `d`
/// runs handler `r`, which a remote worker may serve. The timeouts are
/// 12 ms and `extra` more.
fn pipe(extra: u64) -> Pipeline {
    let t = Duration::from_millis(12 + extra);
    let s = |n: &str| Step::new(n).run("h").timeout(t);
    Pipeline::new("p")
        .on("go")
        .compensate_on_cancel(true)
        .step(s("a").compensate("u"))
        .step(s("b").after([]).compensate("u"))
        .step(s("c").after(["a"]).input("a").compensate("u"))
        .step(
            Step::new("d")
                .run("r")
                .heartbeat_timeout(Duration::from_millis(400))
                .after(["b"])
                .input("b"),
        )
        .step(s("e").after(["c", "d"]).input("c"))
}

fn policy() -> Policy {
    Policy::new()
        .retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO))
        .max_replacements(100)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Memory,
    #[cfg(feature = "remote")]
    Remote,
    Standby,
}

/// Where a case keeps its ledger.
enum Disk {
    Memory(Slow),
    Dir(TempDir),
}

impl Disk {
    /// An engine on the disk as it was left: `workers` threads, or the
    /// inline runner with none.
    fn open(&self, workers: usize) -> Result<Engine, OpenError> {
        let b = Engine::builder()
            .history(100_000)
            .health_every(Duration::from_millis(10))
            .zombie_cap(100_000)
            .policy(policy());
        let b = match self {
            Self::Memory(s) => b.ledger_store(s.left()),
            Self::Dir(d) => b.dir(d.path()).standby(true),
        };
        if workers == 0 {
            b.inline()
        } else {
            b.workers(workers)
        }
        .build()
    }
}

#[cfg(feature = "remote")]
const SECRET: [u8; 32] = [7; 32];

/// The engine that dies, and where it keeps its ledger.
fn first(kind: Kind, seed: u64) -> Result<(Engine, Disk), String> {
    let b = Engine::builder()
        .workers(6)
        .history(100_000)
        .health_every(Duration::from_millis(10))
        .zombie_cap(100_000)
        .policy(policy());
    let (engine, disk) = match kind {
        Kind::Standby => {
            let dir = TempDir::new(&format!("kill-standby-{seed}"));
            let e = b.dir(dir.path()).standby(true).build();
            (e.map_err(|e| format!("open: {e}"))?, Disk::Dir(dir))
        }
        _ => {
            let store = Slow {
                kill: if seed % 5 == 0 { 0 } else { 6 + mix(seed) % 90 },
                stall: 1 + mix(seed ^ 9) % 30,
                ..Slow::default()
            };
            #[cfg(feature = "remote")]
            if kind == Kind::Remote {
                let s = store.clone();
                let log = Arc::new(crate::SecurityLog::new());
                let e = crate::test_net::listening(|| {
                    Engine::builder()
                        .workers(6)
                        .history(100_000)
                        .health_every(Duration::from_millis(10))
                        .zombie_cap(100_000)
                        .policy(policy())
                        .ledger_store(s.clone())
                        .listen("127.0.0.1:0")
                        .peer_key(
                            crate::PeerKey::new("worker", 1, &SECRET).rights(crate::Rights::ALL),
                        )
                        .security_sink(log.clone())
                        .build()
                })
                .map_err(|e| format!("open: {e}"))?;
                return Ok((e, Disk::Memory(store)));
            }
            let e = b.ledger_store(store.clone()).build();
            (e.map_err(|e| format!("open: {e}"))?, Disk::Memory(store))
        }
    };
    Ok((engine, disk))
}

/// A remote worker serving `r` for `owner`.
#[cfg(feature = "remote")]
fn worker(owner: &Engine, saws: &Saws, calm: bool) -> Result<Engine, String> {
    let addr = owner
        .listening()
        .first()
        .map(ToString::to_string)
        .ok_or("not listening")?;
    let w = Engine::builder()
        .connect(&[&addr], crate::RemoteKey::new(1, &SECRET))
        .remote_timeout(Duration::from_secs(10))
        .workers(2)
        .build()
        .map_err(|e| format!("worker: {e}"))?;
    let saws = Arc::clone(saws);
    w.handler("r", move |ctx| {
        if !calm {
            tally(Kind::Remote, 1, 1);
        }
        body(ctx, &saws, false, calm, 0)
    })
    .map_err(|e| format!("worker handler: {e}"))?;
    Ok(w)
}

/// How long a case may move nothing while runs are live.
const STILL: Duration = Duration::from_secs(10);
/// How long a case may take to settle in all.
const ALL: Duration = Duration::from_secs(600);

/// The longest of five durable writes of `engine`'s ledger, in
/// milliseconds: each an `Epoch` entry with the epoch the ledger has,
/// which changes nothing.
fn write_ms(engine: &Engine) -> Result<u64, String> {
    let l = &engine.inner().ledger;
    let mut most = 0;
    for _ in 0..5 {
        let t = Instant::now();
        let ticket = l
            .submit(&[Entry::Epoch { epoch: l.epoch() }])
            .map_err(|e| format!("measure: {e}"))?;
        l.wait(ticket).map_err(|e| format!("measure: {e}"))?;
        most = most.max(u64::try_from(t.elapsed().as_millis()).unwrap_or(u64::MAX));
    }
    Ok(most)
}

/// What a case's step timeouts add, in milliseconds: `EVENTS_IO_KILL_EXTRA`,
/// or for the standby kind four of its ledger's measured durable writes.
fn extra_ms(engine: &Engine, kind: Kind) -> Result<u64, String> {
    Ok(
        match std::env::var("EVENTS_IO_KILL_EXTRA")
            .ok()
            .and_then(|v| v.parse().ok())
        {
            Some(ms) => ms,
            None if kind == Kind::Standby => 4 * write_ms(engine)?,
            None => 0,
        },
    )
}

/// Suspects held aside for the quiet wait, with how long it has left in
/// milliseconds, as the engine's health tells it.
fn quiet(engine: &Engine) -> Option<u64> {
    let h = engine.inner().alone_health();
    let (_, rest) = h.detail.split_once("for the quiet time: ")?;
    let secs: u64 = rest.split(' ').next()?.parse().ok()?;
    Some(secs * 1_000)
}

/// How a case settled.
struct Settled {
    /// What every part waited for, if it was stuck.
    stuck: Option<String>,
    /// How long it took.
    took: Duration,
    /// The most quiet wait it saw left while suspects were held, in
    /// milliseconds.
    quiet_ms: Option<u64>,
}

/// Waits until no run is live or the ledger failed. Stuck: runs live, the
/// ledger working, and for [`STILL`] no record written, no handler started
/// and no run ended, the quiet wait aside; or [`ALL`] passed.
fn settle(engine: &Engine, saws: &Saws, acked: &[RunId]) -> Settled {
    let start = Instant::now();
    let moved = || {
        (
            engine.inner().ledger.stats().records,
            lk(saws).len(),
            engine.inner().counts().0,
        )
    };
    let mut last = moved();
    let mut since = start;
    let mut quiet_ms = None;
    while engine.inner().counts().0 > 0 && engine.inner().ledger.failure().is_none() {
        let now = moved();
        let held = quiet(engine);
        if held.is_some() {
            quiet_ms = quiet_ms.max(held);
        }
        if now != last || held.is_some() {
            last = now;
            since = Instant::now();
        }
        if since.elapsed() > STILL || start.elapsed() > ALL {
            return Settled {
                stuck: Some(dump(engine, acked)),
                took: start.elapsed(),
                quiet_ms,
            };
        }
        std::thread::sleep(Duration::from_millis(3));
    }
    Settled {
        stuck: None,
        took: start.elapsed(),
        quiet_ms,
    }
}

/// What every part of a stuck engine waits for: the ledger, the quiet
/// wait, the monitor's snapshot (workers, tasks, health), and each live run
/// of `acked` with its steps and what they rest on.
fn dump(engine: &Engine, acked: &[RunId]) -> String {
    let inner = engine.inner();
    let l = &inner.ledger;
    let st = l.stats();
    let mut s = String::new();
    let _ = writeln!(
        s,
        "ledger: end {}, head {}, records {}, flushes {}, failure {:?}",
        st.end,
        st.head,
        st.records,
        st.flushes,
        l.failure()
    );
    let _ = writeln!(
        s,
        "live runs {}, suspects held aside {}, alone: {}",
        inner.counts().0,
        inner.queue.aside_len(),
        inner.alone_health().detail
    );
    match engine.monitor().snapshot() {
        Ok(snap) => {
            let mut j = Vec::new();
            let _ = snap.write_json(&mut j);
            let _ = writeln!(s, "snapshot: {}", String::from_utf8_lossy(&j));
        }
        Err(e) => {
            let _ = writeln!(s, "snapshot: {e}");
        }
    }
    for id in acked.iter().collect::<BTreeSet<_>>() {
        let sh = inner.shard(id);
        let Some(r) = sh.find(id) else { continue };
        if r.end.is_some() {
            continue;
        }
        let _ = writeln!(
            s,
            "run {id}: remaining {}, outbox {}, ending {}",
            r.remaining,
            r.outbox_pending,
            r.ending.is_some()
        );
        for (i, step) in r.steps.iter().enumerate() {
            let name = r.spec.steps.get(i).map_or("?", |x| &*x.name);
            let undo = u16::try_from(i).is_ok_and(|i| r.is_compensation(i));
            let rests = step.rests_on();
            let _ = writeln!(
                s,
                "  {}{name}: {:?}, rests on {rests} (durable {}), fences {}, effect {}",
                if undo { "undo " } else { "" },
                step.state,
                l.is_durable(rests),
                step.fences.len(),
                step.effect_started()
            );
        }
    }
    s
}

/// Keeps what a case left under `target/kill-kept/{name}`: the directory
/// `dir`, or the in-memory log `mem` as one file, and its events in order
/// as the file `events`.
fn keep_as(name: &str, dir: Option<&std::path::Path>, mem: Option<&Slow>, events: &[String]) {
    let to = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("kill-kept")
        .join(name);
    let _ = std::fs::create_dir_all(&to);
    if let Some(d) = dir {
        copy_dir(d, &to);
    }
    if let Some(m) = mem {
        let _ = std::fs::write(to.join("log"), &*lk(&m.bytes));
    }
    if !events.is_empty() {
        let _ = std::fs::write(to.join("events"), events.join("\n") + "\n");
    }
    println!("{name}: kept in {}", to.display());
}

/// Keeps what a failing case left on `disk`, with its events.
fn keep(disk: &Disk, kind: Kind, seed: u64, events: &[String]) {
    let name = format!("{kind:?}-{seed}");
    match disk {
        Disk::Dir(d) => keep_as(&name, Some(d.path()), None, events),
        Disk::Memory(m) => keep_as(&name, None, Some(m), events),
    }
}

/// A case's events in order: each thing a handler was given, then the runs
/// acknowledged.
fn events_of(saws: &Saws, acked: &[RunId]) -> Vec<String> {
    let mut out: Vec<String> = lk(saws)
        .iter()
        .map(|s| {
            format!(
                "{}{} of {:?}: input {:02x?}, resumed {:02x?}, sub-task output {:02x?}",
                if s.undo { "undo " } else { "" },
                s.step,
                s.run,
                s.input,
                s.resume,
                s.sub
            )
        })
        .collect();
    out.push(format!("acknowledged: {acked:?}"));
    out
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    let Ok(list) = std::fs::read_dir(from) else {
        return;
    };
    for e in list.flatten() {
        let (src, dst) = (e.path(), to.join(e.file_name()));
        if src.is_dir() {
            let _ = std::fs::create_dir_all(&dst);
            copy_dir(&src, &dst);
        } else {
            let _ = std::fs::copy(&src, &dst);
        }
    }
}

/// The faults of one case, by kind.
fn case(kind: Kind, seed: u64) -> Result<BTreeMap<&'static str, u32>, String> {
    let saws: Saws = Arc::default();
    let mut acked = Vec::new();
    let mut bad: BTreeMap<&'static str, u32> = BTreeMap::new();
    let (engine, disk) = first(kind, seed)?;
    // The standby kind's timeouts allow for its disk: a handler makes two
    // durable writes, and each gets twice what the slowest of five took.
    // `EVENTS_IO_KILL_EXTRA` sets the allowance instead (0: none, so a slow
    // disk makes every attempt time out).
    let extra = extra_ms(&engine, kind)?;
    #[cfg(feature = "remote")]
    let remote = kind == Kind::Remote;
    #[cfg(not(feature = "remote"))]
    let remote = false;
    #[cfg(feature = "remote")]
    let mut worker = if remote {
        Some(worker(&engine, &saws, false)?)
    } else {
        None
    };
    // The remote worker dies after this many operations, and a new one
    // connects at once or three operations later.
    #[cfg(feature = "remote")]
    let (dies_at, back_at) = if remote {
        let at = mix(seed ^ 5) % 11;
        (at, if seed % 2 == 0 { at } else { at + 3 })
    } else {
        (u64::MAX, u64::MAX)
    };
    let ready = handlers(&engine, &saws, false, remote, extra)
        .and_then(|()| engine.pipeline(pipe(extra)).map(drop));
    if let Err(e) = &ready
        && engine.inner().ledger.failure().is_none()
    {
        return Err(format!("define: {e}"));
    }
    // The standby case is taken over after this many operations.
    let fence_at = if kind == Kind::Standby {
        mix(seed ^ 3) % 16
    } else {
        u64::MAX
    };
    if ready.is_ok() {
        for i in 0..14u64 {
            #[cfg(feature = "remote")]
            {
                if i == dies_at
                    && let Some(w) = worker.take()
                {
                    // Its handlers still run: it waits for none of them.
                    let _ = w.shutdown(Duration::ZERO);
                    tally(kind, 4, 1);
                }
                if i == back_at {
                    worker = Some(self::worker(&engine, &saws, false)?);
                }
            }
            if i == fence_at
                && let Disk::Dir(d) = &disk
            {
                let _ = crate::ledger::owner::take_over(
                    d.path(),
                    crate::ledger::LedgerConfig::default().segment_size,
                );
            }
            let r = mix(seed.wrapping_mul(1000) + i);
            match engine.emit("go", b"x") {
                Ok(e) => acked.extend(e.runs),
                Err(_) => break,
            }
            let pick = acked[usize::try_from(r >> 8).unwrap_or(0) % acked.len()];
            match r % 6 {
                0 => drop(engine.cancel(pick)),
                1 | 2 => {
                    if let Some(d) = engine.inner().dead_list().first() {
                        let _ = engine.dead_letters().replay(d.run);
                    }
                }
                3 => drop(engine.inner().compact()),
                _ => {}
            }
        }
    }
    let first_life = settle(&engine, &saws, &acked);
    if let Some(why) = &first_life.stuck {
        *bad.entry("stuck").or_default() += 1;
        println!(
            "{kind:?} {seed}: stuck after {:?}, extra {extra} ms\n{why}",
            first_life.took
        );
        keep(&disk, kind, seed, &events_of(&saws, &acked));
    }
    if engine.inner().ledger.failure().is_some() {
        tally(kind, 2, 1);
    }
    // A sweep of the tasks out on links that named a time already passed
    // as the next due would have woken the monitor at once.
    if engine.inner().monitor_wakes().1 > 0 {
        *bad.entry("a sweep named a time already passed as the next due")
            .or_default() += 1;
    }
    // The tests' own check panics when the engine is dropped.
    let gone = std::panic::AssertUnwindSafe(|| engine.shutdown(Duration::from_millis(200)));
    if std::panic::catch_unwind(gone).is_err() {
        *bad.entry("dispatched before what it rests on was durable")
            .or_default() += 1;
    }
    #[cfg(feature = "remote")]
    if let Some(w) = worker {
        let _ = w.shutdown(Duration::from_millis(200));
    }
    let saw = lk(&saws).clone();
    tally(
        kind,
        0,
        saw.iter().filter(|s| s.sub.is_none()).count() as u64,
    );
    tally(kind, 3, acked.len() as u64);
    let back = disk.open(0).map_err(|e| format!("recover: {e}"))?;
    for s in &saw {
        check(&back, s, &mut bad);
    }
    for k in &acked {
        if back.inner().shard(k).find(k).is_none() {
            *bad.entry("lost run").or_default() += 1;
        }
    }
    drop(back);
    // A fault found on the disk: kept as the first life left it, with what
    // its handlers were given, before the next life changes it.
    let mut kept = first_life.stuck.is_some();
    if !kept && !bad.is_empty() {
        println!("{kind:?} {seed}: {bad:?}");
        keep(&disk, kind, seed, &events_of(&saws, &acked));
        kept = true;
    }
    // It goes on: every run ends.
    let on = disk.open(6).map_err(|e| format!("go on: {e}"))?;
    let calm: Saws = Arc::default();
    handlers(&on, &calm, true, false, extra).map_err(|e| e.to_string())?;
    let again = settle(&on, &calm, &acked);
    if let Some(why) = &again.stuck {
        *bad.entry("stuck after the restart").or_default() += 1;
        println!(
            "{kind:?} {seed}: stuck after the restart, after {:?}, extra {extra} ms\n{why}",
            again.took
        );
        keep(&disk, kind, seed, &events_of(&saws, &acked));
        kept = true;
    }
    if kind == Kind::Standby {
        tally(
            kind,
            5,
            u64::try_from(again.took.as_millis()).unwrap_or(u64::MAX),
        );
        if let Some(q) = again.quiet_ms {
            tally(kind, 6, 1);
            tally(kind, 7, q);
        }
    }
    let gone = std::panic::AssertUnwindSafe(|| on.shutdown(Duration::from_secs(2)));
    if std::panic::catch_unwind(gone).is_err() {
        *bad.entry("dispatched before what it rests on was durable, restarted")
            .or_default() += 1;
    }
    // No run has a late success here: its compensations start as they did
    // before 0.7.3, one at a time.
    for (_, why) in crate::core::walk_faults_of(&acked) {
        println!("{kind:?} {seed}: {why}");
        *bad.entry("a compensation chosen otherwise than before, or two in flight")
            .or_default() += 1;
    }
    // A compaction after any record of the case changes nothing.
    let records = match &disk {
        Disk::Dir(d) => crate::ledger::records_of_dir(d.path()),
        Disk::Memory(m) => crate::ledger::records_of(m.left()),
    };
    if let Err(why) = records
        .map_err(|e| e.to_string())
        .and_then(|r| super::compaction_check::same_compacted(&r, 24))
    {
        println!("{kind:?} {seed}: {why}");
        *bad.entry("a compaction there would change the state")
            .or_default() += 1;
    }
    if !kept && !bad.is_empty() {
        println!("{kind:?} {seed}: {bad:?}");
        keep(&disk, kind, seed, &events_of(&saws, &acked));
    }
    Ok(bad)
}

/// What the recovered ledger must hold for one thing a handler was given.
fn check(back: &Engine, s: &Saw, bad: &mut BTreeMap<&'static str, u32>) {
    let sh = back.inner().shard(&s.run);
    let Some(r) = sh.find(&s.run) else {
        *bad.entry("a handler ran for a run the disk does not know")
            .or_default() += 1;
        return;
    };
    let fwd = r.spec.forward;
    let i = r.spec.steps[..fwd]
        .iter()
        .position(|x| *x.name == *s.step)
        .unwrap_or(0);
    let mut me = i;
    if s.undo {
        let undoing = r.ending.is_some()
            || r.end.as_ref().is_some_and(|e| {
                matches!(
                    e.kind,
                    RunEnd::Compensated | RunEnd::Cancelled | RunEnd::CompensationFailed
                )
            });
        if !undoing {
            *bad.entry("a compensation ran for a failure or cancel not on the disk")
                .or_default() += 1;
        }
        me = (fwd..r.steps.len())
            .find(|k| r.spec.steps[*k].undoes == u16::try_from(i).ok())
            .unwrap_or(i);
    } else if let Some(src) = r.spec.steps[i].input {
        let from = &r.steps[usize::from(src)];
        let same = from.output.as_deref() == Some(&s.input[..]);
        if !matches!(from.state, StepState::Done { .. }) || (!same && r.end.is_none()) {
            *bad.entry("a step ran on an input not on the disk")
                .or_default() += 1;
        }
    }
    let st = &r.steps[me];
    let open = !st.state.settled() && r.end.is_none();
    if open
        && let Some(x) = &s.resume
        && st.checkpoint.as_ref().is_none_or(|(_, c)| **c < **x)
    {
        *bad.entry("an attempt resumed from a checkpoint not on the disk")
            .or_default() += 1;
    }
    if open
        && let Some(x) = &s.sub
        && st.subtask("s").is_none_or(|c| **c != **x)
    {
        *bad.entry("an attempt used a sub-task output not on the disk")
            .or_default() += 1;
    }
}

/// Runs `n` cases of `kind` from seed `from`, five at a time: the faults
/// by name, with the number of cases and the first seed of each.
fn cases(kind: Kind, from: u64, n: u64) -> BTreeMap<String, (u32, u64)> {
    let next = AtomicU64::new(from);
    let all: Mutex<BTreeMap<String, (u32, u64)>> = Mutex::default();
    std::thread::scope(|s| {
        for _ in 0..5 {
            s.spawn(|| {
                loop {
                    let k = next.fetch_add(1, SeqCst);
                    if k >= from + n {
                        return;
                    }
                    let got = case(kind, k);
                    let mut a = lk(&all);
                    match got {
                        Ok(b) => {
                            for what in b.keys() {
                                let e = a.entry((*what).to_owned()).or_insert((0, k));
                                e.0 += 1;
                                e.1 = e.1.min(k);
                            }
                        }
                        Err(e) => {
                            a.entry(format!("could not run: {e}")).or_insert((0, k)).0 += 1;
                        }
                    }
                }
            });
        }
    });
    all.into_inner().unwrap_or_else(PoisonError::into_inner)
}

fn n_cases() -> u64 {
    std::env::var("EVENTS_IO_KILL_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8)
}

fn assert_clean(kind: Kind, from: u64) {
    let n = n_cases();
    assert!(n > 0, "{kind:?}: EVENTS_IO_KILL_CASES=0 checks nothing");
    let found = cases(kind, from, n);
    let t = |i: usize| TALLY[kind as usize][i].load(SeqCst);
    println!(
        "{kind:?}: {n} cases, {} handler starts, {} on the remote worker, \
         {} cases died before the end, {} runs acknowledged, {} workers died",
        t(0),
        t(1),
        t(2),
        t(3),
        t(4)
    );
    if kind == Kind::Standby {
        println!(
            "{kind:?}: restarts took {} ms in all; {} held suspects for a quiet wait, {} ms of waits in all",
            t(5),
            t(6),
            t(7)
        );
    }
    for (what, (k, seed)) in &found {
        println!("{kind:?}: {what}: {k} of {n} cases, first seed {seed}");
    }
    assert!(found.is_empty(), "{kind:?}: {found:#?}");
    // A case whose ledger died before its pipeline was defined checks
    // nothing, so the kind must have reached the faults. With 8 cases each
    // kind gave over 1,000 handler starts, 6 or more cases that died and
    // over 50 acknowledged runs, and the remote kind over 40 starts on the
    // remote worker and 8 workers that died; a single case, as few as 13
    // starts and 3 runs. The floors leave room for a slow machine.
    let at_least = |what: &str, got: u64, want: u64| {
        assert!(
            got >= want,
            "{kind:?}: {got} {what} in {n} cases, fewer than {want}"
        );
    };
    at_least("handler starts", t(0), 5 * n);
    at_least("cases that died before the end", t(2), n / 4);
    at_least("runs acknowledged", t(3), n);
    #[cfg(feature = "remote")]
    if kind == Kind::Remote {
        at_least("starts on the remote worker", t(1), n / 2);
        at_least("remote workers that died", t(4), n / 2);
    }
}

#[test]
fn test_kill_in_memory_at_a_random_write_runs_nothing_on_a_lost_record() {
    assert_clean(Kind::Memory, 1);
}

#[cfg(feature = "remote")]
#[test]
fn test_kill_with_a_remote_worker_at_a_random_write_runs_nothing_on_a_lost_record() {
    assert_clean(Kind::Remote, 10_001);
}

#[test]
fn test_kill_by_a_standby_takeover_runs_nothing_on_a_lost_record() {
    assert_clean(Kind::Standby, 20_001);
}

// ---------------------------------------- kills around an at-most-once effect

/// Where a life of an at-most-once case ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum At {
    /// The step's effect record is being written, and never reaches the
    /// disk.
    Lost,
    /// The step's effect record is being written, and reaches the disk
    /// after the process died, so its handler never starts.
    Flushed,
    /// The handler started, before the effect.
    Entered,
    /// The handler did the effect, and has not returned.
    Done,
    /// The handler returned, and its result never reaches the disk.
    Returned,
}

const AT: [At; 5] = [At::Lost, At::Flushed, At::Entered, At::Done, At::Returned];

/// Whether a death at `at` counts against the step: only one while its
/// handler runs. In the wait for the effect record its slot is empty, and
/// a handler that returned has cleared its slot before its result is
/// written.
fn counts(at: At) -> bool {
    matches!(at, At::Entered | At::Done)
}

/// One life of an at-most-once case's step `h`, behind condition `c`.
struct Life {
    engine: Engine,
    /// False once the process is dead: its handler does nothing more.
    alive: Arc<std::sync::atomic::AtomicBool>,
    /// Where its handler waits at `Entered` and `Done`, and where a handler
    /// that starts in a dead process waits until the life is gone.
    gate: super::alone_tests::Hang,
    /// 1 once the handler started, 2 once it did the effect.
    stage: Arc<AtomicU64>,
    /// Whether the step held the alone mark while its handler ran.
    marked: Arc<std::sync::atomic::AtomicBool>,
}

fn amo_pipe() -> Pipeline {
    Pipeline::new("p").on("go").step(
        Step::new("h")
            .effect(crate::Effect::AtMostOnce)
            .when(crate::Condition::named("c")),
    )
}

/// A life opened, with nothing registered: no step starts before
/// [`amo_begin`].
fn amo_life(dir: &TempDir) -> super::alone_tests::Res<Life> {
    Ok(Life {
        engine: super::alone_tests::open(dir, |b| b)?,
        alive: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        gate: super::alone_tests::Hang::default(),
        stage: Arc::default(),
        marked: Arc::default(),
    })
}

/// Lets the life's steps start: its condition passes, and its handler
/// counts its effects in `effects`, stopping where `at` says. A run of an
/// earlier life can start its step as soon as both are registered, so what
/// must come before that step (the counts read, a stop armed, the quiet
/// wait passed) comes before this call.
fn amo_begin(life: &Life, effects: &Arc<AtomicU64>, at: Option<At>) -> super::alone_tests::Res<()> {
    life.engine.condition("c", |_| true)?;
    let (alive, gate, stage, marked) = (
        Arc::clone(&life.alive),
        life.gate.clone(),
        Arc::clone(&life.stage),
        Arc::clone(&life.marked),
    );
    let inner = Arc::downgrade(life.engine.inner());
    let effects = Arc::clone(effects);
    life.engine.handler("h", move |_| {
        let held = inner.upgrade().is_some_and(|i| i.alone.hold.held().0 != 0);
        marked.store(held, SeqCst);
        stage.store(1, SeqCst);
        if at == Some(At::Entered) || !alive.load(SeqCst) {
            gate.wait();
        }
        if !alive.load(SeqCst) {
            return Ok(());
        }
        effects.fetch_add(1, SeqCst);
        stage.store(2, SeqCst);
        if at == Some(At::Done) {
            gate.wait();
        }
        Ok(())
    })?;
    life.engine.pipeline(amo_pipe())?;
    Ok(())
}

/// What one at-most-once case saw: each kill point it ended a life at,
/// whether the step held the alone mark then, and what was wrong.
type AmoSeen = (Vec<(At, bool)>, Vec<String>);

/// One at-most-once case: the step is made a suspect by deaths inside its
/// condition (none, one or two, by the seed), then lives end at kill
/// points, the first by the seed and the rest at random, until its effect
/// record is on the disk; a last life runs it to the end. Each open must
/// count exactly the deaths in its handler, and the effect is never done
/// twice.
fn amo_case(seed: u64) -> Result<AmoSeen, Box<dyn std::error::Error>> {
    use super::alone_tests::{Hang, detail, gone, kill, open, past_quiet, verdicts, wait_for};
    let dir = TempDir::new(&format!("kill-amo-{seed}"));
    let effects = Arc::new(AtomicU64::new(0));
    let mut seen = Vec::new();
    let mut bad = Vec::new();
    let mut k = None;
    // The case's events in order, printed and kept if it goes wrong.
    let t0 = Instant::now();
    let mut events: Vec<String> = Vec::new();
    let mut note = |what: String| {
        events.push(format!("{:>6} ms  {what}", t0.elapsed().as_millis()));
    };
    for _ in 0..(seed / 5) % 3 {
        let (hang, inside) = (Hang::default(), Arc::new(AtomicU64::new(0)));
        let engine = open(&dir, |b| b)?;
        {
            let (hang, inside) = (hang.clone(), Arc::clone(&inside));
            engine.condition("c", move |_| {
                inside.store(1, SeqCst);
                hang.wait();
                true
            })?;
        }
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(amo_pipe())?;
        k = Some(match k {
            Some(k) => k,
            None => engine.emit("go", b"")?.runs[0],
        });
        wait_for("the condition", || Ok(inside.load(SeqCst) == 1))?;
        kill(engine, &[&hang])?;
        note(format!("a life dies inside the condition of {k:?}"));
    }
    let mut durable = false;
    let mut before: Option<(Vec<Verdict>, u16)> = None;
    for life in 0u64.. {
        let at = match life {
            0 => Some(AT[usize::try_from(seed % 5)?]),
            _ if durable || life > 3 => None,
            _ => match mix(seed ^ (life << 8)) % 6 {
                5 => None,
                i => Some(AT[usize::try_from(i)?]),
            },
        };
        let l = amo_life(&dir)?;
        let opened = |run| {
            detail(&l.engine, run).map_or_else(
                |e| format!("no detail: {e}"),
                |d| {
                    format!(
                        "{:?}, step {:?}, attempts {}, verdicts {:?}",
                        d.status, d.steps[0].state, d.steps[0].attempts, d.steps[0].verdicts
                    )
                },
            )
        };
        note(format!(
            "life {life} opens, to end at {at:?}: the run is {}; effects {}",
            k.map_or_else(|| "not started".to_owned(), opened),
            effects.load(SeqCst)
        ));
        // What the open counted for the death before.
        if let (Some(k), Some((v0, s0))) = (k, before.take()) {
            let v = verdicts(&l.engine, k)?;
            let s = l.engine.inner().suspicions(k, 0);
            if let Some(&(at, marked)) = seen.last() {
                let crashed = |v: &[Verdict]| v.iter().filter(|x| **x == Verdict::Crashed).count();
                let want_crash = counts(at) && marked;
                if crashed(&v) != crashed(&v0) + usize::from(want_crash) {
                    bad.push(format!(
                        "{at:?} marked {marked}: verdicts {v0:?} then {v:?}"
                    ));
                }
                let ok = match at {
                    At::Lost | At::Flushed => s == s0,
                    At::Returned => s <= s0,
                    At::Entered | At::Done => marked || s == s0 + 1,
                };
                if !ok {
                    bad.push(format!("{at:?} marked {marked}: suspicions {s0} then {s}"));
                }
            }
        }
        // Dropped before the life ends, which waits for the last.
        let inner = Arc::clone(l.engine.inner());
        let hold = inner.ledger.hold();
        let effect = |e: &crate::ledger::entry::Entry<'_>| {
            matches!(e, crate::ledger::entry::Entry::EffectStarted { .. })
        };
        let result = |e: &crate::ledger::entry::Entry<'_>| {
            matches!(e, crate::ledger::entry::Entry::StepCompleted { .. })
        };
        use crate::ledger::hold::Point::BeforeWrite;
        let killer = match at {
            Some(At::Lost) => Some(hold.armed_to_kill_when(BeforeWrite, effect)),
            Some(At::Returned) => Some(hold.armed_to_kill_when(BeforeWrite, result)),
            _ => None,
        };
        let freer = (at == Some(At::Flushed)).then(|| hold.armed_when(BeforeWrite, effect));
        // Before the step starts, so a death in it comes at its start.
        past_quiet(&l.engine);
        amo_begin(&l, &effects, at)?;
        let run = match k {
            Some(k) => k,
            None => l.engine.emit("go", b"")?.runs[0],
        };
        k = Some(run);
        let Some(at) = at else {
            // The last life: the step runs, or its run is dead-lettered.
            let end = if durable {
                RunStatus::DeadLettered
            } else {
                RunStatus::Completed
            };
            let ended = wait_for("the run to end", || {
                Ok(detail(&l.engine, run)?.status != RunStatus::Running)
            });
            let d = detail(&l.engine, run)?;
            let dead = l.engine.dead_letters().list()?;
            note(format!(
                "the last life ends: {:?}, letters {:?}, effects {}",
                d.status,
                dead.iter()
                    .map(|x| (x.kind, x.reason.clone()))
                    .collect::<Vec<_>>(),
                effects.load(SeqCst)
            ));
            l.engine.shutdown(Duration::from_secs(5))?;
            ended?;
            if d.status != end {
                bad.push(format!("the run ended {:?}, not {end:?}", d.status));
            }
            if durable && dead.first().map(|x| x.kind) != Some(DeadLetterKind::EffectUnknown) {
                bad.push(format!("dead letters {dead:?}"));
            }
            break;
        };
        match at {
            At::Lost | At::Flushed | At::Returned => {
                hold.wait_held();
                // The write the stop took must be the one it waits for.
                let wanted = if at == At::Returned {
                    "StepCompleted"
                } else {
                    "EffectStarted"
                };
                if !hold.taken().iter().any(|e| e.starts_with(wanted)) {
                    bad.push(format!(
                        "life {life} stopped at {at:?} on another write: {:?}",
                        hold.taken()
                    ));
                }
            }
            At::Entered => wait_for("the handler", || Ok(l.stage.load(SeqCst) == 1))?,
            At::Done => wait_for("the effect", || Ok(l.stage.load(SeqCst) == 2))?,
        }
        std::thread::sleep(Duration::from_millis(mix(seed ^ life ^ 0x77) % 8));
        // A marked suspect's hold ends when its handler returns: at
        // `Returned`, whether it held the mark while its handler ran.
        let marked = if at == At::Returned {
            l.marked.load(SeqCst)
        } else {
            l.engine.inner().alone.hold.held().0 != 0
        };
        seen.push((at, marked));
        note(format!(
            "life {life} is stopped at {at:?}: marked {marked}, stage {}, effects {}, the write held: {:?}",
            l.stage.load(SeqCst),
            effects.load(SeqCst),
            hold.taken()
        ));
        before = Some((
            verdicts(&l.engine, run)?,
            l.engine.inner().suspicions(run, 0),
        ));
        // The process dies: nothing more reaches the slot file.
        l.alive.store(false, SeqCst);
        let weak = Arc::downgrade(l.engine.inner());
        l.engine.inner().die();
        drop(killer);
        drop(freer);
        drop(inner);
        match at {
            At::Flushed => {
                // The record reaches the disk; the worker is told, and its
                // handler starts in the dead process and does nothing.
                wait_for("the record", || Ok(l.stage.load(SeqCst) == 1))?;
                durable = true;
                kill(l.engine, &[&l.gate])?;
            }
            At::Entered | At::Done => {
                durable = true;
                kill(l.engine, &[&l.gate])?;
            }
            At::Lost => gone(l.engine, &[&l.gate])?,
            At::Returned => {
                durable = true;
                gone(l.engine, &[&l.gate])?;
            }
        }
        wait_for("the dead life to let go of its directory", || {
            Ok(weak.upgrade().is_none())
        })?;
        note(format!(
            "life {life} died; the effect record counted as durable: {durable}; effects {}",
            effects.load(SeqCst)
        ));
        if effects.load(SeqCst) > 1 {
            break;
        }
    }
    let n = effects.load(SeqCst);
    let did = seen
        .iter()
        .any(|(at, _)| matches!(at, At::Done | At::Returned));
    // Done once if a handler did it before a death, or the last life ran
    // the step; never twice.
    if n > 1 || (n == 1) != (did || !durable) {
        bad.push(format!("the effect was done {n} times after {seen:?}"));
    }
    if !bad.is_empty() {
        println!("at most once {seed}: {bad:?}, the events in order:");
        for e in &events {
            println!("  {e}");
        }
        keep_as(&format!("amo-case-{seed}"), Some(dir.path()), None, &events);
    }
    Ok((seen, bad))
}

/// Kills around an at-most-once step's effect, at each point and with
/// none, one or two deaths before: a death while its handler runs counts
/// against it (a `crashed` verdict if it held the mark, a suspicion if
/// not), a death while its effect record is written or after its handler
/// returned counts nothing, and its effect is never done twice.
#[test]
fn test_kill_around_an_at_most_once_effect_never_repeats_it_and_counts_the_handler() {
    let n = 15 * n_cases().div_ceil(8).max(1);
    let next = AtomicU64::new(1);
    let all: Mutex<BTreeMap<String, (u32, u64)>> = Mutex::default();
    let hit: Mutex<BTreeMap<(At, bool), u32>> = Mutex::default();
    std::thread::scope(|s| {
        for _ in 0..5 {
            s.spawn(|| {
                loop {
                    let k = next.fetch_add(1, SeqCst);
                    if k > n {
                        return;
                    }
                    match amo_case(k) {
                        Ok((seen, bad)) => {
                            for x in seen {
                                *lk(&hit).entry(x).or_default() += 1;
                            }
                            for what in bad {
                                lk(&all).entry(what).or_insert((0, k)).0 += 1;
                            }
                        }
                        Err(e) => {
                            lk(&all)
                                .entry(format!("could not run: {e}"))
                                .or_insert((0, k))
                                .0 += 1;
                        }
                    }
                }
            });
        }
    });
    let hit = hit.into_inner().unwrap_or_else(PoisonError::into_inner);
    let found = all.into_inner().unwrap_or_else(PoisonError::into_inner);
    println!("at most once: {n} cases, lives ended (point, marked): {hit:?}");
    for (what, (k, seed)) in &found {
        println!("at most once: {what}: {k} cases, first seed {seed}");
    }
    assert!(found.is_empty(), "{found:#?}");
    for at in AT {
        assert!(
            hit.contains_key(&(at, false)),
            "no unmarked life ended at {at:?}"
        );
        assert!(
            hit.contains_key(&(at, true)),
            "no marked life ended at {at:?}"
        );
    }
}

#[path = "amo_kill_tests.rs"]
mod amo_kill_tests;

/// One at-most-once case run again and again: the seed
/// `EVENTS_IO_KILL_SEED` names (9 if none), `EVENTS_IO_KILL_CASES` times,
/// so a case that goes wrong only now and then can be seen to.
#[test]
#[ignore = "one case, many times over"]
fn test_kill_one_at_most_once_case_again_and_again() {
    let seed = std::env::var("EVENTS_IO_KILL_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(9);
    let n = n_cases();
    let mut wrong = 0;
    for _ in 0..n {
        match amo_case(seed) {
            Ok((_, bad)) if bad.is_empty() => {}
            Ok((_, bad)) => {
                wrong += 1;
                println!("{bad:?}");
            }
            Err(e) => {
                wrong += 1;
                println!("could not run: {e}");
            }
        }
    }
    println!("seed {seed}: {wrong} of {n} went wrong");
    assert_eq!(wrong, 0);
}
