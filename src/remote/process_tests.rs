//! Process suites (PLAN-0.6 item 8): real worker and engine processes over
//! real TCP, killed, frozen, cut off by a partition, and a standby taking
//! over from an owner that was killed.
//!
//! Each child is this test binary run again (`--ignored --exact
//! remote::process_tests::child`), with `EVENTS_IO_TEST_ROLE` choosing
//! what it does, as in the supervisor's tests.

use crate::locks::Mutex;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

use super::{
    keys::{PeerKey, Rights},
    supervisor::Supervisor,
};
use crate::{
    DeadLetterKind, Engine, Pipeline, RemoteKey, RunId, RunStatus, SecurityLog, Step, StepError,
    Verdict,
    ledger::tests::{ChildLogs, TempDir},
    pipeline::{Effect, Retry},
};

type R = Result<(), Box<dyn std::error::Error>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [9; 32];
const ROLE: &str = "EVENTS_IO_TEST_ROLE";
/// The engine a worker child connects to.
const ADDR: &str = "EVENTS_IO_TEST_ADDR";
/// Where a child writes what it did, one file per process.
const MARKS: &str = "EVENTS_IO_TEST_MARKS";
/// The ledger directory of an owner child.
const DIR: &str = "EVENTS_IO_TEST_DIR";
/// The port an owner child listens on.
const PORT: &str = "EVENTS_IO_TEST_PORT";
/// How long each of a child's marks takes before it is written, in
/// milliseconds, as a slow disk's flush would on a busy machine.
const MARK_DELAY: &str = "EVENTS_IO_TEST_MARK_DELAY_MS";
/// How long a worker child's payload-2 task waits before its first
/// heartbeat, in milliseconds, as a busy machine can hold a task that has
/// just started.
const START_PAUSE: &str = "EVENTS_IO_TEST_START_PAUSE_MS";

// ------------------------------------------------------------ children

/// What a child process does, chosen by the test that starts it.
#[test]
#[ignore = "run as a child process by the process suites"]
fn child() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let r = match role.as_str() {
        "worker" => worker_child(),
        "owner" => owner_child(),
        _ => Ok(()),
    };
    if let Err(e) = r {
        eprintln!("child {role}: {e}");
        std::process::exit(4);
    }
}

/// Appends one line to this process's marks file.
fn mark(line: &str) -> std::io::Result<()> {
    let Ok(dir) = std::env::var(MARKS) else {
        return Ok(());
    };
    if let Some(ms) = std::env::var(MARK_DELAY).ok().and_then(|v| v.parse().ok()) {
        std::thread::sleep(Duration::from_millis(ms));
    }
    let path = Path::new(&dir).join(format!("{}.txt", std::process::id()));
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    f.write_all(format!("{line}\n").as_bytes())?;
    f.sync_all()
}

/// `true` the first time any child asks with `tag`: a marker file is
/// created then, in the marks directory.
fn first_time(tag: &str) -> bool {
    std::env::var(MARKS).is_ok_and(|dir| {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(Path::new(&dir).join(format!("{tag}.flag")))
            .is_ok()
    })
}

/// A worker serving "h" and "once".
///
/// "h" marks its start, then: a payload starting with 1 ends the process
/// the first time it is run for that run (a crash mid-task; a replaced
/// worker is not a new attempt, so the attempt number cannot say); one
/// starting with 2 heartbeats from its start and for 1.5 s after its start
/// mark is written, so a test can freeze or cut it off; anything else takes
/// 20 ms. "once" marks that it ran.
fn worker_child() -> R {
    let addr = std::env::var(ADDR)?;
    let engine = Engine::builder()
        .connect(&[&addr], RemoteKey::new(1, &SECRET))
        .workers(2)
        .remote_timeout(Duration::from_secs(30))
        .build()?;
    engine.handler("h", |ctx| {
        let run = ctx.run_id();
        let start = format!("start {run} {}", ctx.attempt());
        if ctx.input().first() == Some(&2) {
            // The start mark is written beside the heartbeats, never ahead
            // of them. A mark's flush can outlast the step's heartbeat
            // timeout on a busy machine, and a worker silent that long is
            // probed while it still answers and judged frozen before a test
            // can freeze it or cut it off. It heartbeats for 3 s after the
            // mark is written, so the test that waits for the mark acts
            // while the task still runs, and a lease of 1 s lapses on this
            // side before the task ends.
            if let Some(ms) = std::env::var(START_PAUSE).ok().and_then(|v| v.parse().ok()) {
                std::thread::sleep(Duration::from_millis(ms));
            }
            let marked = std::thread::spawn(move || mark(&start));
            let mut since: Option<Instant> = None;
            while since.is_none_or(|t| t.elapsed() < Duration::from_secs(3)) {
                let _ = ctx.heartbeat();
                if since.is_none() && marked.is_finished() {
                    since = Some(Instant::now());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            let _ = marked.join();
        } else {
            let _ = mark(&start);
            if ctx.input().first() == Some(&1) && first_time(&format!("crash-{run}")) {
                std::process::exit(9);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if ctx.is_fenced() {
            let _ = mark(&format!("fenced {run}"));
            return Err(StepError::retry("fenced"));
        }
        let _ = mark(&format!("done {run}"));
        Ok(())
    })?;
    engine.handler("once", |ctx| {
        mark(&format!("once {}", ctx.run_id()))
            .map_err(|e| StepError::unknown(format!("mark: {e}")))?;
        Ok(())
    })?;
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

/// An engine owning `DIR` in standby mode, listening on `PORT`.
fn owner_child() -> R {
    let dir = std::env::var(DIR)?;
    let port = std::env::var(PORT)?;
    let _engine = standby_engine(Path::new(&dir), &port)?;
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn standby_engine(dir: &Path, port: &str) -> Res<Engine> {
    Ok(Engine::builder()
        .dir(dir)
        .standby(true)
        .listen(&format!("127.0.0.1:{port}"))
        .peer_key(key())
        .security_sink(Arc::new(SecurityLog::new()))
        .build()?)
}

fn key() -> PeerKey {
    PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL)
}

/// This test binary as a child with `role`, its stderr in `logs`.
fn child_command(role: &str, logs: &ChildLogs) -> Res<Command> {
    let mut c = Command::new(std::env::current_exe()?);
    c.args([
        "--ignored",
        "--exact",
        "remote::process_tests::child",
        "--test-threads=1",
        "-q",
    ])
    .env(ROLE, role)
    .stdout(Stdio::null());
    logs.attach(&mut c)?;
    Ok(c)
}

/// A child that is killed when dropped.
struct Proc(Child);

#[cfg(unix)]
impl Proc {
    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Ends process `pid` at once, as a crash would.
fn kill_pid(pid: u32) {
    let pid = pid.to_string();
    #[cfg(windows)]
    let _ = Command::new("taskkill")
        .args(["/F", "/PID", &pid])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    #[cfg(unix)]
    let _ = Command::new("kill")
        .args(["-9", &pid])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// Every line every child wrote to `dir`.
fn marks(dir: &Path) -> Res<Vec<String>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let path = e?.path();
        if path.extension().is_none_or(|x| x != "txt") {
            continue;
        }
        let mut s = String::new();
        let _ = std::fs::File::open(path)?.read_to_string(&mut s)?;
        out.extend(s.lines().map(str::to_owned));
    }
    Ok(out)
}

/// How many lines of `dir` read `what <run>`, by run.
fn counts(dir: &Path, what: &str) -> Res<BTreeMap<String, usize>> {
    let mut out = BTreeMap::new();
    for line in marks(dir)? {
        let mut parts = line.split(' ');
        if parts.next() == Some(what)
            && let Some(run) = parts.next()
        {
            *out.entry(run.to_owned()).or_default() += 1;
        }
    }
    Ok(out)
}

fn until(secs: u64, what: &str, mut f: impl FnMut() -> Res<bool>) -> R {
    let start = Instant::now();
    loop {
        if f()? {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(secs) {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// An engine listening on the loopback for worker processes.
fn owner(dir: Option<&Path>) -> Res<Engine> {
    Ok(crate::test_net::listening(|| {
        let b = Engine::builder();
        let b = match dir {
            Some(d) => b.dir(d),
            None => b.memory(),
        };
        b.workers(1)
            .health_every(Duration::from_millis(20))
            .probe_timeout(Duration::from_millis(300))
            .listen("127.0.0.1:0")
            .peer_key(key())
            .security_sink(Arc::new(SecurityLog::new()))
            .build()
    })?)
}

fn ended(engine: &Engine, run: RunId, secs: u64) -> Res<RunStatus> {
    let mut status = RunStatus::Running;
    until(secs, &format!("run {run} to end"), || {
        status = engine.monitor().run(run)?.ok_or("no such run")?.status;
        Ok(!matches!(
            status,
            RunStatus::Running | RunStatus::Compensating
        ))
    })?;
    Ok(status)
}

fn serving(engine: &Engine, n: usize) -> R {
    until(30, &format!("{n} serving connections"), || {
        Ok(engine.monitor().snapshot()?.remote_workers.len() >= n)
    })
}

// ------------------------------------------------------------ killed

/// Worker processes are killed while they hold tasks: some end themselves
/// in the middle of a step, others are killed from outside at random
/// moments, and the supervisor starts them again. Every run ends, an
/// at-most-once step never runs twice, and the engine's record holds
/// across a restart.
#[test]
fn test_process_workers_killed_mid_task_lose_no_run_and_run_no_effect_twice() -> R {
    let dir = TempDir::new("process-killed");
    let ledger = dir.path().join("ledger");
    let marks_dir = dir.path().join("marks");
    std::fs::create_dir_all(&marks_dir)?;
    let engine = owner(Some(&ledger))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(
                Step::new("h")
                    .heartbeat_timeout(Duration::from_millis(500))
                    .max_replacements(20)
                    .retries(
                        Retry::attempts(20)
                            .backoff(Duration::from_millis(5), Duration::from_millis(50)),
                    ),
            )
            .step(Step::new("once").effect(Effect::AtMostOnce)),
    )?;
    let addr = engine.listening()[0].to_string();
    let workers = Supervisor::new(std::env::current_exe()?)
        .args([
            "--ignored",
            "--exact",
            "remote::process_tests::child",
            "--test-threads=1",
            "-q",
        ])
        .env(ROLE, "worker")
        .env(ADDR, &addr)
        .env(MARKS, marks_dir.to_string_lossy().as_ref())
        .discard_output()
        .restart_backoff(Duration::from_millis(20), Duration::from_millis(200))
        .instances(2)
        .start(&engine)?;
    serving(&engine, 2)?;

    let mut runs = Vec::new();
    for i in 0..60u8 {
        let payload = [if i % 10 == 3 { 1 } else { 0 }, i];
        runs.extend(engine.emit("p.in", &payload)?.runs);
    }
    // Kills from outside, while the runs are under way.
    for _ in 0..4 {
        std::thread::sleep(Duration::from_millis(250));
        if let Some(pid) = workers.instances().iter().find_map(|w| w.pid) {
            kill_pid(pid);
        }
    }

    let mut status = BTreeMap::new();
    for run in &runs {
        let s = ended(&engine, *run, 120)?;
        let _ = status.insert(*run, s);
    }
    check_killed(&engine, &marks_dir, &status)?;
    assert!(
        workers.instances().iter().map(|w| w.exits).sum::<u64>() >= 4,
        "{:?}",
        workers.instances()
    );
    workers.stop();
    engine.shutdown(Duration::from_secs(5))?;

    // The same record after a restart.
    let again = crate::ledger::tests::reopened(|| Engine::builder().dir(&ledger).build())?;
    for (run, s) in &status {
        let d = again.monitor().run(*run)?.ok_or("run gone after restart")?;
        assert_eq!(d.status, *s, "{run}");
    }
    again.shutdown(Duration::from_secs(5))?;
    Ok(())
}

fn check_killed(engine: &Engine, marks_dir: &Path, status: &BTreeMap<RunId, RunStatus>) -> R {
    let once = counts(marks_dir, "once")?;
    let letters = engine.dead_letters().list()?;
    let unknown: Vec<RunId> = letters
        .iter()
        .filter(|d| d.kind == DeadLetterKind::EffectUnknown)
        .map(|d| d.run)
        .collect();
    for (run, s) in status {
        let ran = once.get(&run.to_string()).copied().unwrap_or(0);
        assert!(ran <= 1, "the at-most-once step of {run} ran {ran} times");
        match s {
            RunStatus::Completed => assert_eq!(ran, 1, "{run} completed without its effect"),
            // Its worker died between recording the start and the result.
            RunStatus::DeadLettered => {
                assert!(unknown.contains(run), "{run} dead-lettered: {letters:?}")
            }
            other => return Err(format!("{run} ended {other:?}").into()),
        }
    }
    // Most runs complete; a handful may meet a kill inside "once".
    let completed = status
        .values()
        .filter(|s| **s == RunStatus::Completed)
        .count();
    assert!(completed * 10 >= status.len() * 8, "{status:?}");
    Ok(())
}

// ------------------------------------------------------------ frozen

/// A worker process is stopped whole (SIGSTOP) while it holds a task: it
/// answers no probe, so the engine judges it dead and the step runs on
/// another worker. When it wakes, its result is refused and the step stays
/// recorded once. Windows cannot stop a process without unsafe code; the
/// in-process frozen-handler tests cover it there.
#[cfg(unix)]
#[test]
fn test_process_a_frozen_worker_is_judged_dead_and_its_late_result_refused() -> R {
    let dir = TempDir::new("process-frozen");
    let logs = ChildLogs::new(dir.path().join("stderr"));
    let marks_dir = dir.path().to_path_buf();
    std::fs::create_dir_all(&marks_dir)?;
    let engine = owner(None)?;
    engine.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_secs(1))),
    )?;
    let addr = engine.listening()[0].to_string();
    let child = Proc(
        child_command("worker", &logs)?
            .env(ADDR, &addr)
            .env(MARKS, marks_dir.as_os_str())
            // Marks slower than the step's heartbeat timeout, as a flush can
            // be on a busy machine: the task must not be judged while it
            // still runs before the test freezes it or cuts it off.
            .env(MARK_DELAY, "1500")
            // A pause before the first heartbeat, shorter than the step's
            // heartbeat timeout, as a busy machine can give: the lease must
            // hold through it.
            .env(START_PAUSE, "400")
            .spawn()?,
    );
    serving(&engine, 1)?;
    let run = engine.emit("p.in", &[2])?.runs[0];
    until(30, "the task to start on the child", || {
        Ok(counts(&marks_dir, "start")?.contains_key(&run.to_string()))
    })?;
    let stop = |sig: &str| {
        Command::new("kill")
            .args([sig, &child.pid().to_string()])
            .status()
    };
    let _ = stop("-STOP")?;
    // A second worker, in this process, takes the step over.
    let ran_here = Arc::new(AtomicU32::new(0));
    let w = local_worker(&addr, &ran_here)?;
    let status = ended(&engine, run, 30);
    let _ = stop("-CONT")?;
    assert_eq!(status?, RunStatus::Completed);
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.contains(&Verdict::Dead), "{d:?}");
    assert_eq!(ran_here.load(Ordering::SeqCst), 1);
    // The woken worker finishes its attempt and sends it: refused.
    until(30, "the woken worker to finish", || {
        let m = marks(&marks_dir)?;
        Ok(m.iter()
            .any(|l| *l == format!("done {run}") || *l == format!("fenced {run}")))
    })?;
    std::thread::sleep(Duration::from_millis(500));
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Completed);
    assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    drop(child);
    w.shutdown(Duration::from_secs(2))?;
    engine.shutdown(Duration::from_secs(2))?;
    Ok(())
}

/// A connected engine in this process serving "h", counting its runs.
fn local_worker(addr: &str, ran: &Arc<AtomicU32>) -> Res<Engine> {
    let w = Engine::builder()
        .connect(&[addr], RemoteKey::new(1, &SECRET))
        .workers(1)
        .remote_timeout(Duration::from_secs(10))
        .build()?;
    let r = Arc::clone(ran);
    w.handler("h", move |_| {
        let _ = r.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    Ok(w)
}

// ------------------------------------------------------------ partitioned

/// A TCP relay in this process between a worker process and the engine.
/// While cut, it forwards nothing either way and closes nothing; healing
/// ends the relayed connections, as a partition that ends in a reset does.
struct Relay {
    addr: SocketAddr,
    cut: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<TcpStream>>>,
}

impl Relay {
    fn start(to: SocketAddr) -> Res<Self> {
        let listener = crate::test_net::bind_loopback()?;
        let addr = listener.local_addr()?;
        let cut = Arc::new(AtomicBool::new(false));
        let conns: Arc<Mutex<Vec<TcpStream>>> = Arc::default();
        let (c, k) = (Arc::clone(&cut), Arc::clone(&conns));
        std::thread::spawn(move || {
            for inbound in listener.incoming().flatten() {
                let Ok(outbound) = TcpStream::connect(to) else {
                    continue;
                };
                for s in [&inbound, &outbound] {
                    if let Ok(s) = s.try_clone() {
                        k.lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push(s);
                    }
                }
                for (from, to) in [(&inbound, &outbound), (&outbound, &inbound)] {
                    let (Ok(mut from), Ok(mut to)) = (from.try_clone(), to.try_clone()) else {
                        continue;
                    };
                    let c = Arc::clone(&c);
                    std::thread::spawn(move || {
                        let mut buf = [0u8; 16 * 1024];
                        loop {
                            // A cut relay reads nothing: the bytes wait in
                            // the sockets, and both sides hear silence.
                            while c.load(Ordering::SeqCst) {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            match from.read(&mut buf) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    if to.write_all(&buf[..n]).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        let _ = to.shutdown(std::net::Shutdown::Both);
                    });
                }
            }
        });
        Ok(Self { addr, cut, conns })
    }

    fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
    }

    fn heal(&self) {
        for s in self
            .conns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
        {
            let _ = s.shutdown(std::net::Shutdown::Both);
        }
        self.cut.store(false, Ordering::SeqCst);
    }
}

/// A worker process cut off from the engine by a partition while it holds
/// a task: the engine judges the task and runs the step on another worker,
/// the cut-off worker fences its attempt, and after the partition heals
/// the step is still recorded once.
#[test]
fn test_process_a_partitioned_worker_is_fenced_and_the_step_recorded_once() -> R {
    let dir = TempDir::new("process-split");
    let logs = ChildLogs::new(dir.path().join("stderr"));
    let marks_dir = dir.path().to_path_buf();
    std::fs::create_dir_all(&marks_dir)?;
    let engine = owner(None)?;
    engine.pipeline(
        Pipeline::new("p")
            .on("p.in")
            .step(Step::new("h").heartbeat_timeout(Duration::from_secs(1))),
    )?;
    let to = engine.listening()[0];
    let relay = Relay::start(to)?;
    let _child = Proc(
        child_command("worker", &logs)?
            .env(ADDR, relay.addr.to_string())
            .env(MARKS, marks_dir.as_os_str())
            // Marks slower than the step's heartbeat timeout, as a flush can
            // be on a busy machine: the task must not be judged while it
            // still runs before the test freezes it or cuts it off.
            .env(MARK_DELAY, "1500")
            // A pause before the first heartbeat, shorter than the step's
            // heartbeat timeout, as a busy machine can give: the lease must
            // hold through it.
            .env(START_PAUSE, "400")
            .spawn()?,
    );
    serving(&engine, 1)?;
    let run = engine.emit("p.in", &[2])?.runs[0];
    until(30, "the task to start on the child", || {
        Ok(counts(&marks_dir, "start")?.contains_key(&run.to_string()))
    })?;
    relay.cut();
    let ran_here = Arc::new(AtomicU32::new(0));
    let w = local_worker(&to.to_string(), &ran_here)?;
    let status = ended(&engine, run, 30);
    // The child's lease lapses on its side too: it fences its attempt.
    let fenced = until(30, "the cut-off worker to finish", || {
        let m = marks(&marks_dir)?;
        Ok(m.iter()
            .any(|l| *l == format!("done {run}") || *l == format!("fenced {run}")))
    });
    relay.heal();
    assert_eq!(status?, RunStatus::Completed);
    fenced?;
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert!(
        d.steps[0]
            .verdicts
            .iter()
            .any(|v| matches!(v, Verdict::Dead | Verdict::Lost)),
        "{d:?}"
    );
    assert_eq!(ran_here.load(Ordering::SeqCst), 1);
    assert!(
        marks(&marks_dir)?.contains(&format!("fenced {run}")),
        "the cut-off worker did not fence: {:?}",
        marks(&marks_dir)?
    );
    // After healing, the child reconnects; nothing changes the record.
    serving(&engine, 2)?;
    std::thread::sleep(Duration::from_millis(500));
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.status, RunStatus::Completed);
    assert_eq!(d.steps[0].attempts, 1, "{d:?}");
    w.shutdown(Duration::from_secs(2))?;
    engine.shutdown(Duration::from_secs(2))?;
    Ok(())
}

// ------------------------------------------------------------ standby

/// A free loopback port (bound, then let go).
fn free_port() -> Res<u16> {
    Ok(crate::test_net::bind_loopback()?.local_addr()?.port())
}

/// A standby takes over from an owner process that was killed while a
/// client emitted: every emit the client saw acknowledged, by either
/// engine, is in the new owner's record, so emitting it again with its key
/// is a duplicate.
#[test]
fn test_process_a_standby_takes_over_from_a_killed_owner_and_keeps_every_acked_emit() -> R {
    let dir = TempDir::new("process-standby");
    let logs = ChildLogs::new(dir.path().join("stderr"));
    let ledger = dir.path().join("ledger");
    let (pa, pb) = (free_port()?, free_port()?);
    let mut owner_a = Some(Proc(
        child_command("owner", &logs)?
            .env(DIR, &ledger)
            .env(PORT, pa.to_string())
            .spawn()?,
    ));
    until(60, "the owner process to listen", || {
        Ok(TcpStream::connect(("127.0.0.1", pa)).is_ok())
    })?;
    // The standby waits in build for the owner's lock.
    let b_dir: PathBuf = ledger.clone();
    let b = std::thread::spawn(move || {
        standby_engine(&b_dir, &pb.to_string()).map_err(|e| e.to_string())
    });

    let client = Engine::builder()
        .connect(
            &[&format!("127.0.0.1:{pa}"), &format!("127.0.0.1:{pb}")],
            RemoteKey::new(1, &SECRET),
        )
        .remote_timeout(Duration::from_secs(60))
        .build()?;
    let mut acked = Vec::new();
    for i in 0..200u32 {
        let k = format!("k{i}");
        if i == 80 {
            drop(owner_a.take());
        }
        if client
            .emit_with("s.in", &i.to_le_bytes())
            .key(k.as_bytes())
            .send()
            .is_ok()
        {
            acked.push(k);
        }
    }
    let b = b.join().map_err(|_| "the standby panicked")??;
    assert!(acked.len() >= 190, "{} acknowledged", acked.len());
    for k in &acked {
        let again = client
            .emit_with("s.in", b"again")
            .key(k.as_bytes())
            .send()?;
        assert!(again.duplicate, "{k} acknowledged and lost in the takeover");
    }
    client.shutdown(Duration::from_secs(2))?;
    b.shutdown(Duration::from_secs(2))?;
    Ok(())
}
