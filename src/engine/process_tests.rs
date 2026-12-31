//! A step that kills the engine's own process (D-088), with real
//! processes: each child is this test binary run again (`--ignored --exact
//! engine::process_tests::child`), with `EVENTS_IO_TEST_ROLE` choosing what
//! it does, and it ends by `std::process::abort`.
//!
//! The first test uses only what the engine offered before the slot file,
//! so it runs on older code too, where it fails: nothing counted such a
//! death, and the step was run again after every restart.

use std::{
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use crate::{
    Engine, Pipeline, RunId, RunStatus, Step, Verdict,
    ledger::tests::{ChildLogs, TempDir, reopened},
};

type R = Result<(), Box<dyn std::error::Error>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const ROLE: &str = "EVENTS_IO_TEST_ROLE";
/// The ledger directory a child opens.
const DIR: &str = "EVENTS_IO_TEST_DIR";
/// Where a child writes what it did, one file per process.
const MARKS: &str = "EVENTS_IO_TEST_MARKS";

// ------------------------------------------------------------ children

/// What a child process does, chosen by the test that starts it.
#[test]
#[ignore = "run as a child process by the process tests"]
fn child() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    let r = match role.as_str() {
        "killer" => killer_child(),
        "stopper" => stopper_child(),
        "restarts" => restarts_child(),
        "fixed" => fixed_child(),
        "two" => two_child(),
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
    let path = Path::new(&dir).join(format!("{}.txt", std::process::id()));
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    f.write_all(format!("{line}\n").as_bytes())?;
    f.sync_all()
}

/// The runs of the test, written by the first child, read by the others.
fn runs_file() -> Res<PathBuf> {
    Ok(Path::new(&std::env::var(MARKS)?).join("runs"))
}

fn save_runs(runs: &[RunId]) -> R {
    let line: Vec<String> = runs.iter().map(ToString::to_string).collect();
    std::fs::write(runs_file()?, line.join(" "))?;
    Ok(())
}

fn load_runs(path: &Path) -> Res<Vec<RunId>> {
    let s = std::fs::read_to_string(path)?;
    s.split_whitespace()
        .map(|r| r.parse::<RunId>().map_err(|e| format!("{e:?}").into()))
        .collect()
}

fn child_engine() -> Res<Engine> {
    Ok(Engine::builder()
        .dir(std::env::var(DIR)?)
        .workers(2)
        .health_every(Duration::from_secs(1))
        .build()?)
}

/// A pipeline whose step, by its payload: 1 aborts the process 300 ms
/// after it starts, every time; 2 takes 2 s and completes; 3 completes at
/// once. With two workers, a 3 emitted after a 1 and a 2 waits in the
/// queue while they run. Runs until the 1 is dead-lettered and the others
/// completed.
fn killer_child() -> R {
    let engine = child_engine()?;
    engine.handler("h", |ctx| {
        match ctx.input().first() {
            Some(1) => {
                // Not before the first life saved its runs: an abort before
                // that would leave the next life to emit a second set.
                while !runs_file().is_ok_and(|f| f.exists()) {
                    std::thread::sleep(Duration::from_millis(10));
                }
                let _ = mark("kill");
                std::thread::sleep(Duration::from_millis(300));
                std::process::abort();
            }
            Some(2) => {
                let _ = mark("healthy");
                std::thread::sleep(Duration::from_secs(2));
            }
            _ => {
                let _ = mark("queued");
            }
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::new("h").max_replacements(1)),
    )?;
    let runs = if runs_file()?.exists() {
        load_runs(&runs_file()?)?
    } else {
        let mut runs = Vec::new();
        for tag in [1u8, 2, 3] {
            runs.extend(engine.emit("go", &[tag])?.runs);
        }
        save_runs(&runs)?;
        runs
    };
    let start = Instant::now();
    loop {
        let mut ended = 0;
        for run in &runs {
            let d = engine.monitor().run(*run)?.ok_or("no such run")?;
            if !matches!(d.status, RunStatus::Running | RunStatus::Compensating) {
                ended += 1;
            }
        }
        if ended == runs.len() {
            let _ = mark("ended");
            engine.shutdown(Duration::from_secs(5))?;
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(120) {
            return Err("the runs did not end".into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Starts a step that takes 30 s, shuts the engine down while it runs,
/// then aborts.
fn stopper_child() -> R {
    let engine = child_engine()?;
    let (tx, rx) = std::sync::mpsc::channel();
    let tx = crate::locks::Mutex::new(tx);
    engine.handler("h", move |_| {
        let _ = tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .send(());
        std::thread::sleep(Duration::from_secs(30));
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
    let runs = engine.emit("go", &[1])?.runs;
    save_runs(&runs)?;
    rx.recv_timeout(Duration::from_secs(30))?;
    engine.shutdown(Duration::ZERO)?;
    mark("stopped")?;
    std::process::abort();
}

/// Two steps that take 10 s each; the process aborts 2 s after every open,
/// after writing what the `local alone` health part says.
fn restarts_child() -> R {
    let engine = child_engine()?;
    engine.handler("h", |_| {
        std::thread::sleep(Duration::from_secs(10));
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
    if !runs_file()?.exists() {
        let mut runs = Vec::new();
        for _ in 0..2 {
            runs.extend(engine.emit("go", b"")?.runs);
        }
        save_runs(&runs)?;
    }
    std::thread::sleep(Duration::from_secs(2));
    let part = engine
        .monitor()
        .snapshot()?
        .health
        .into_iter()
        .find(|h| h.component == "local alone")
        .map(|h| h.detail)
        .unwrap_or_default();
    mark(&format!("health {part}"))?;
    std::process::abort();
}

/// A healthy step of 40 s, while the application itself aborts at the age
/// the test wrote in the marks directory.
fn fixed_child() -> R {
    let age: u64 = std::fs::read_to_string(Path::new(&std::env::var(MARKS)?).join("age"))?
        .trim()
        .parse()?;
    let start = Instant::now();
    let _ = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(age));
        std::process::abort();
    });
    let engine = child_engine()?;
    healthy_long(&engine)?;
    while start.elapsed() < Duration::from_secs(50) {
        std::thread::sleep(Duration::from_millis(50));
    }
    Err("not aborted".into())
}

/// A step that heartbeats for 40 s and completes, and its run, emitted by
/// the first life.
fn healthy_long(engine: &Engine) -> R {
    engine.handler("h", |ctx| {
        for _ in 0..400 {
            let _ = ctx.heartbeat();
            std::thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
    if !runs_file()?.exists() {
        save_runs(&engine.emit("go", b"")?.runs)?;
    }
    Ok(())
}

/// Two durable engines in one process: this one's step is healthy, the
/// other engine's step aborts the process 400 ms after it starts. Each life
/// emits a new run to the other engine, which is no suspect and runs at
/// once, and passes this engine's quiet wait, so that its suspect would run
/// alone at once if it could.
fn two_child() -> R {
    let engine = child_engine()?;
    healthy_long(&engine)?;
    let other = Engine::builder()
        .dir(Path::new(&std::env::var(MARKS)?).join("other"))
        .workers(1)
        .build()?;
    other.handler("k", |_| {
        std::thread::sleep(Duration::from_millis(400));
        std::process::abort();
    })?;
    other.pipeline(
        Pipeline::new("k")
            .on("kk")
            .step(Step::new("k").max_replacements(100)),
    )?;
    other.emit("kk", b"")?;
    engine.inner().jump(700_000);
    engine.inner().mon.wake.poke();
    std::thread::sleep(Duration::from_secs(50));
    Err("not aborted".into())
}

// ------------------------------------------------------------ the tests

/// This test binary as a child with `role`, on the test's ledger, writing
/// marks to its marks directory, and its stderr to its logs.
fn spawn(role: &str, d: &Dirs) -> Res<Child> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args([
            "--ignored",
            "--exact",
            "engine::process_tests::child",
            "--test-threads=1",
            "-q",
        ])
        .env(ROLE, role)
        .env(DIR, &d.ledger)
        .env(MARKS, &d.marks)
        .stdout(Stdio::null());
    d.logs.attach(&mut command)?;
    Ok(command.spawn()?)
}

/// Waits for a child to end; true if it ended by itself with success.
fn ended(mut child: Child, secs: u64) -> Res<bool> {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status.success());
        }
        if start.elapsed() > Duration::from_secs(secs) {
            let _ = child.kill();
            let _ = child.wait();
            return Err("a child did not end".into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Every line every child wrote.
fn marks(dir: &Path) -> Res<Vec<String>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let path = e?.path();
        if path.extension().is_some_and(|x| x == "txt") {
            out.extend(std::fs::read_to_string(path)?.lines().map(str::to_owned));
        }
    }
    Ok(out)
}

/// The test's directories. The logs come first, so they are shown before
/// the directory is removed.
struct Dirs {
    logs: ChildLogs,
    _tmp: TempDir,
    ledger: PathBuf,
    marks: PathBuf,
}

fn dirs(name: &str) -> Res<Dirs> {
    let tmp = TempDir::new(name);
    let ledger = tmp.path().join("ledger");
    let marks = tmp.path().join("marks");
    std::fs::create_dir_all(&ledger)?;
    std::fs::create_dir_all(&marks)?;
    Ok(Dirs {
        logs: ChildLogs::new(tmp.path().join("stderr")),
        _tmp: tmp,
        ledger,
        marks,
    })
}

/// A step that aborts its process every time it runs, with
/// `max_replacements(1)`, is dead-lettered after five deaths, with two
/// `crashed` verdicts: two make it a suspect, the third comes while it is
/// marked, the fourth in the free life after, the fifth marked again. A
/// healthy run that was running beside it at each of the first deaths,
/// and one queued behind both, complete with no verdict.
#[test]
fn test_process_a_step_that_aborts_its_process_is_dead_lettered() -> R {
    let d = dirs("process-abort")?;
    let mut deaths = 0;
    let mut done = false;
    while deaths < 8 {
        if ended(spawn("killer", &d)?, 180)? {
            done = true;
            break;
        }
        deaths += 1;
    }
    let kills = marks(&d.marks)?.iter().filter(|l| *l == "kill").count();
    assert!(
        done,
        "the step that aborts its process was never dead-lettered: {deaths} deaths, \
         {kills} starts"
    );
    assert_eq!(deaths, 5);
    assert_eq!(kills, 5);
    let runs = load_runs(&d.marks.join("runs"))?;
    let engine = Engine::builder().dir(&d.ledger).workers(1).build()?;
    let detail = |run: RunId| -> Res<_> { Ok(engine.monitor().run(run)?.ok_or("no such run")?) };
    let killer = detail(runs[0])?;
    assert_eq!(killer.status, RunStatus::DeadLettered);
    assert_eq!(killer.steps[0].verdicts, vec![Verdict::Crashed; 2]);
    for run in &runs[1..] {
        let healthy = detail(*run)?;
        assert_eq!(healthy.status, RunStatus::Completed, "{run}");
        assert!(healthy.steps[0].verdicts.is_empty(), "{run}");
    }
    let letters = engine.dead_letters().list()?;
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].run, runs[0]);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A process that ends after `shutdown` returned, while a handler still
/// runs past the deadline, leaves `stopped` in the file: the step gets no
/// suspicion.
#[test]
fn test_process_an_exit_after_shutdown_leaves_no_suspect() -> R {
    let d = dirs("process-stopped")?;
    assert!(!ended(spawn("stopper", &d)?, 120)?);
    assert_eq!(marks(&d.marks)?, vec!["stopped".to_owned()]);
    match super::slots::read(&d.ledger) {
        super::slots::Read::Found(f) => {
            assert!(!f.header.running);
            assert_eq!(f.slots.iter().flatten().count(), 1);
        }
        other => return Err(format!("no slot file: {other:?}").into()),
    }
    let runs = load_runs(&d.marks.join("runs"))?;
    let engine = Engine::builder().dir(&d.ledger).workers(1).build()?;
    assert_eq!(engine.inner().suspicions(runs[0], 0), 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// An application that aborts itself 2 s after every open, while two long
/// healthy steps run, restarted 30 times: no slot is ever marked `alone`,
/// nothing is dead-lettered or given a verdict, and health says the
/// process ended that many times in a row with nothing counted. Each
/// marking life ends in its quiet wait with nobody marked, so two free
/// lives follow, in which the steps run and die once more each: after the
/// two deaths that made them suspects, nine rounds of three lives add two
/// suspicions each.
#[test]
fn test_process_an_app_that_aborts_itself_counts_no_healthy_step() -> R {
    let d = dirs("process-restarts")?;
    for life in 0..30 {
        assert!(!ended(spawn("restarts", &d)?, 120)?);
        match super::slots::read(&d.ledger) {
            super::slots::Read::Found(f) => {
                assert!(
                    f.slots.iter().flatten().all(|(r, _)| !r.alone),
                    "life {life}: a slot marked alone"
                );
            }
            other => return Err(format!("life {life}: no slot file: {other:?}").into()),
        }
    }
    let runs = load_runs(&d.marks.join("runs"))?;
    let health: Vec<String> = marks(&d.marks)?
        .into_iter()
        .filter(|l| l.starts_with("health "))
        .collect();
    assert_eq!(health.len(), 30);
    assert!(
        health.iter().any(|l| l.contains("ended 27 times in a row")),
        "{health:?}"
    );
    let engine = reopened(|| Engine::builder().dir(&d.ledger).workers(2).build())?;
    for run in &runs {
        assert!(
            engine.monitor().run(*run)?.ok_or("no such run")?.steps[0]
                .verdicts
                .is_empty()
        );
        assert_eq!(engine.inner().suspicions(*run, 0), 20);
    }
    assert!(engine.dead_letters().list()?.is_empty());
    let part = engine
        .monitor()
        .snapshot()?
        .health
        .into_iter()
        .find(|h| h.component == "local alone")
        .ok_or("no local alone part")?;
    assert!(
        part.detail.contains("ended 28 times in a row"),
        "{}",
        part.detail
    );
    drop(engine);
    Ok(())
}

/// Copies a directory and what it holds.
fn copy_dir(from: &Path, to: &Path) -> R {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        let p = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            copy_dir(&e.path(), &p)?;
        } else {
            std::fs::copy(e.path(), p)?;
        }
    }
    Ok(())
}

/// Up to `lives` children of `role`, each dying at the next of `ages` (the
/// last again once they run out). After each death a copy of the directory
/// is opened, which counts what that open counts. Returns the deaths, and
/// the healthy step's verdicts and status at the end.
fn lives_at_ages(role: &str, ages: &[u64], lives: usize) -> Res<(usize, Vec<Verdict>, RunStatus)> {
    let d = dirs(&format!("process-ages-{role}-{}", ages.len()))?;
    for life in 0..lives {
        let age = ages.get(life).or(ages.last()).copied().unwrap_or(0);
        std::fs::write(d.marks.join("age"), age.to_string())?;
        assert!(!ended(spawn(role, &d)?, 90)?);
        let copy = TempDir::new(&format!("process-look-{role}-{}-{life}", ages.len()));
        copy_dir(&d.ledger, copy.path())?;
        let run = load_runs(&d.marks.join("runs"))?[0];
        let e = Engine::builder().inline().dir(copy.path()).build()?;
        let r = e.monitor().run(run)?.ok_or("no run")?;
        drop(e);
        let v = r.steps[0].verdicts.clone();
        if r.status == RunStatus::DeadLettered || life + 1 == lives {
            return Ok((life + 1, v, r.status));
        }
    }
    Err("no lives".into())
}

/// An application that aborts itself at a fixed age, while a healthy step
/// of 40 s runs: the wait before a suspect runs alone is longer than any
/// life it saw, so over seven deaths nothing is counted, at 11.6 s and at
/// 20.2 s. Each takes a few minutes, so CI runs them once, on Linux.
#[test]
#[ignore = "real ages: run on Linux by CI"]
fn test_process_at_real_ages_fixed_age_deaths_count_nothing() -> R {
    for age in [11_600, 20_200] {
        let (n, v, s) = lives_at_ages("fixed", &[age], 7)?;
        assert!(v.is_empty(), "age {age}: {n} deaths: {s:?} {v:?}");
    }
    Ok(())
}

/// Two short lives, then deaths at one age: the first longer death may
/// count once, as the wait learned only short lives; after it the wait
/// is longer than that age.
#[test]
#[ignore = "real ages: run on Linux by CI"]
fn test_process_at_real_ages_one_short_life_counts_at_most_once() -> R {
    let (n, v, s) = lives_at_ages("fixed", &[2_000, 2_000, 14_000], 7)?;
    assert!(v.len() <= 1, "{n} deaths: {s:?} {v:?}");
    Ok(())
}

/// Deaths at ages between 11.5 s and 19 s: the wait is the longest of the
/// last four lives and a margin, so it does not shrink to the newest one.
#[test]
#[ignore = "real ages: run on Linux by CI"]
fn test_process_at_real_ages_varied_ages_count_at_most_twice() -> R {
    let ages = [11_500, 17_000, 14_500, 19_000, 16_000, 18_000, 17_000];
    let (n, v, s) = lives_at_ages("fixed", &ages, 7)?;
    assert!(v.len() <= 2, "{n} deaths: {s:?} {v:?}");
    Ok(())
}

/// Two durable engines in one process, the other's step aborting it: with
/// two engines open nothing is marked, so the healthy step is never
/// counted.
#[test]
fn test_process_two_engines_count_nothing_against_the_healthy_step() -> R {
    let (n, v, s) = lives_at_ages("two", &[0], 7)?;
    assert!(v.is_empty(), "{n} deaths: {s:?} {v:?}");
    Ok(())
}
