//! Lives of a real process that a test scripts one at a time (D-088): what
//! each life emits, when it aborts or stops cleanly, and whether its
//! crasher ends the process. Each child is this test binary run again
//! (`--ignored --exact engine::lives_tests::child`), and it reads its plan
//! from the marks directory. After each life the test opens a copy of the
//! ledger directory, which counts what that open counts, and reads the
//! runs.
//!
//! Only the public API is used, so the same file runs against older
//! versions to compare. Each test takes minutes: CI runs them on Linux.

use std::{
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use crate::{Engine, Pipeline, RunId, RunStatus, Step, Verdict, ledger::tests::TempDir};

type R = Result<(), Box<dyn std::error::Error>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

const ROLE: &str = "EVENTS_IO_TEST_LIVES";
const DIR: &str = "EVENTS_IO_TEST_DIR";
const MARKS: &str = "EVENTS_IO_TEST_MARKS";

/// What one life does.
#[derive(Debug, Clone, Default)]
struct Plan {
    workers: usize,
    /// Aborts the process this many ms after it starts (0: never).
    abort_ms: u64,
    /// Shuts the engine down this many ms after it starts, then exits
    /// with success (0: never).
    stop_ms: u64,
    /// Whether the crasher ends the process 15 s into its run this life;
    /// otherwise it heartbeats for 300 s.
    kill: bool,
    /// Runs to emit, each once in the whole test: its tag and when, in ms
    /// after the process starts.
    emit: Vec<(u8, u64)>,
    /// Shuts down and exits with success once every run emitted ended.
    end_when_done: bool,
}

impl Plan {
    fn new(workers: usize) -> Self {
        Self {
            workers,
            ..Self::default()
        }
    }

    fn write(&self, marks: &Path) -> R {
        let emit: Vec<String> = self
            .emit
            .iter()
            .map(|(t, at)| format!("{t}@{at}"))
            .collect();
        let s = format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n",
            self.workers,
            self.abort_ms,
            self.stop_ms,
            u8::from(self.kill),
            emit.join(","),
            u8::from(self.end_when_done)
        );
        std::fs::write(marks.join("plan"), s)?;
        Ok(())
    }

    fn read(marks: &Path) -> Res<Self> {
        let s = std::fs::read_to_string(marks.join("plan"))?;
        let l: Vec<&str> = s.lines().collect();
        let field = |i: usize| -> Res<&str> { Ok(*l.get(i).ok_or("a short plan")?) };
        let mut emit = Vec::new();
        for e in field(4)?.split(',').filter(|e| !e.is_empty()) {
            let (t, at) = e.split_once('@').ok_or("a bad emit")?;
            emit.push((t.parse()?, at.parse()?));
        }
        Ok(Self {
            workers: field(0)?.parse()?,
            abort_ms: field(1)?.parse()?,
            stop_ms: field(2)?.parse()?,
            kill: field(3)? == "1",
            emit,
            end_when_done: field(5)? == "1",
        })
    }
}

// ------------------------------------------------------------ children

/// The tags of the steps, by their payload's first byte.
const CRASHER: u8 = b'C';
const HEALTHY: u8 = b'S';
/// And `M` and `N`, two more of the same.
const LONG: u8 = b'L';
const PROGRESS: u8 = b'P';
/// A step of 8 s.
const EIGHT: u8 = b'E';
/// A step of 24 sub-tasks of 1 s each.
const PARTS: u8 = b'U';
/// Handlers of 25 s that emit another of the same when they end: four
/// tags, as each tag is emitted once.
const BUSY: u8 = 0xb0;
/// Steps of 20 s: sixteen tags.
const TWENTY: u8 = 0xa0;
/// Small steps that return at once: twenty tags.
const SMALL: u8 = 0xd0;

#[test]
#[ignore = "run as a child process by the lives tests"]
fn child() {
    if std::env::var(ROLE).is_err() {
        return;
    }
    if let Err(e) = script_child() {
        eprintln!("lives child: {e}");
        std::process::exit(4);
    }
}

fn marks_dir() -> Res<PathBuf> {
    Ok(PathBuf::from(std::env::var(MARKS)?))
}

/// Heartbeats for `ms`.
fn beat(ctx: &crate::Ctx<'_>, ms: u64) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(ms) {
        let _ = ctx.heartbeat();
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// How many times the progress step started before, counted in a file.
fn next_start(marks: &Path) -> std::io::Result<u32> {
    let path = marks.join("p-starts");
    let n = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(0)
        + 1;
    let mut f = std::fs::File::create(&path)?;
    f.write_all(n.to_string().as_bytes())?;
    f.sync_all()?;
    Ok(n)
}

fn script_child() -> R {
    let marks = marks_dir()?;
    let plan = Plan::read(&marks)?;
    let start = Instant::now();
    // When each handler started, in ms after the process started.
    let starts = Arc::new(Mutex::new(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(marks.join("starts"))?,
    ));
    if plan.abort_ms > 0 {
        let at = plan.abort_ms;
        let _ = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(at));
            std::process::abort();
        });
    }
    let engine = Engine::builder()
        .dir(std::env::var(DIR)?)
        .workers(plan.workers)
        .build()?;
    let kill = plan.kill;
    let m2 = marks.clone();
    engine.handler("h", move |ctx| {
        let tag = ctx.input().first().copied();
        if let Some(t) = tag {
            let ms = start.elapsed().as_millis();
            let mut f = starts.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = writeln!(f, "{t} {ms}");
        }
        match tag {
            Some(CRASHER) => {
                if kill {
                    beat(ctx, 15_000);
                    std::process::abort();
                }
                beat(ctx, 300_000);
            }
            Some(HEALTHY) => beat(ctx, 20_000),
            Some(b'L'..=b'N') => beat(ctx, 100_000),
            Some(EIGHT) => beat(ctx, 8_000),
            Some(PARTS) => {
                for i in 0..24 {
                    ctx.subtask(&format!("part-{i}"), |_| {
                        std::thread::sleep(Duration::from_secs(1));
                        Ok(Vec::new())
                    })?;
                    let _ = ctx.heartbeat();
                }
            }
            Some(t) if (BUSY..BUSY + 4).contains(&t) => {
                beat(ctx, 25_000);
                ctx.emit("go", &[t])?;
            }
            Some(t) if (TWENTY..TWENTY + 16).contains(&t) => beat(ctx, 20_000),
            Some(PROGRESS) => {
                // Dies 1 s into every start but two: the sixth writes a
                // new checkpoint first, the eleventh completes.
                let n = next_start(&m2).unwrap_or(0);
                if n == 11 {
                    return Ok(());
                }
                if n == 6 {
                    ctx.checkpoint(b"six")?;
                }
                beat(ctx, 1_000);
                std::process::abort();
            }
            _ => {}
        }
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
    let mut emits = plan.emit.clone();
    emits.sort_by_key(|(_, at)| *at);
    for (tag, at) in emits {
        let file = marks.join(format!("run-{tag:02x}"));
        if file.exists() {
            continue;
        }
        let wait = Duration::from_millis(at).saturating_sub(start.elapsed());
        std::thread::sleep(wait);
        let run = engine
            .emit("go", &[tag])?
            .runs
            .first()
            .copied()
            .ok_or("no run")?;
        let mut f = std::fs::File::create(&file)?;
        f.write_all(run.to_string().as_bytes())?;
        f.sync_all()?;
    }
    loop {
        if plan.stop_ms > 0 && start.elapsed() >= Duration::from_millis(plan.stop_ms) {
            engine.shutdown(Duration::ZERO)?;
            return Ok(());
        }
        if plan.end_when_done {
            let mut ended = true;
            for run in saved_runs(&marks)? {
                let d = engine.monitor().run(run)?.ok_or("no such run")?;
                if matches!(d.status, RunStatus::Running | RunStatus::Compensating) {
                    ended = false;
                }
            }
            if ended {
                engine.shutdown(Duration::from_secs(5))?;
                return Ok(());
            }
        }
        if start.elapsed() > Duration::from_secs(600) {
            return Err("the life did not end".into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Every run a child emitted.
fn saved_runs(marks: &Path) -> Res<Vec<RunId>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(marks)? {
        let e = e?;
        if e.file_name().to_string_lossy().starts_with("run-") {
            out.push(std::fs::read_to_string(e.path())?.trim().parse()?);
        }
    }
    Ok(out)
}

/// The run of `tag`.
fn run_of(marks: &Path, tag: u8) -> Res<RunId> {
    let s = std::fs::read_to_string(marks.join(format!("run-{tag:02x}")))?;
    Ok(s.trim().parse()?)
}

// ------------------------------------------------------------ the tests

struct Lives {
    _tmp: TempDir,
    ledger: PathBuf,
    marks: PathBuf,
    name: String,
    life: usize,
}

/// How a run looks after a life.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    status: RunStatus,
    verdicts: Vec<Verdict>,
}

impl Lives {
    fn new(name: &str) -> Res<Self> {
        let tmp = TempDir::new(name);
        let ledger = tmp.path().join("ledger");
        let marks = tmp.path().join("marks");
        std::fs::create_dir_all(&ledger)?;
        std::fs::create_dir_all(&marks)?;
        Ok(Self {
            _tmp: tmp,
            ledger,
            marks,
            name: name.to_owned(),
            life: 0,
        })
    }

    /// Runs one life with `plan`; true if it ended with success (a clean
    /// stop), false if it aborted.
    fn live(&mut self, plan: &Plan) -> Res<bool> {
        self.life += 1;
        plan.write(&self.marks)?;
        let _ = std::fs::remove_file(self.marks.join("starts"));
        let child = Command::new(std::env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "engine::lives_tests::child",
                "--test-threads=1",
                "-q",
            ])
            .env(ROLE, "1")
            .env(DIR, &self.ledger)
            .env(MARKS, &self.marks)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        ended(child, 700)
    }

    /// When each handler of the last life started, by its tag, in ms after
    /// the process started.
    fn starts(&self) -> Res<Vec<(u8, u64)>> {
        let s = std::fs::read_to_string(self.marks.join("starts")).unwrap_or_default();
        let mut out = Vec::new();
        for l in s.lines() {
            let (t, ms) = l.split_once(' ').ok_or("a bad start")?;
            out.push((t.parse()?, ms.parse()?));
        }
        Ok(out)
    }

    /// The runs of `tags` as a copy of the directory opens them now.
    fn look(&self, tags: &[u8]) -> Res<Vec<Seen>> {
        let copy = TempDir::new(&format!("{}-look-{}", self.name, self.life));
        copy_dir(&self.ledger, copy.path())?;
        let e = Engine::builder().inline().dir(copy.path()).build()?;
        let mut out = Vec::new();
        for tag in tags {
            let d = e
                .monitor()
                .run(run_of(&self.marks, *tag)?)?
                .ok_or("no run")?;
            out.push(Seen {
                status: d.status,
                verdicts: d.steps[0].verdicts.clone(),
            });
        }
        drop(e);
        Ok(out)
    }
}

/// Waits for a child to end; true if it ended with success.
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

/// A crasher that ends the process 15 s into its run, started together
/// with a healthy step of 20 s, every life: the healthy step dies at the
/// same age as the crasher each time, so it is never marked alone, and in
/// twelve lives it is never counted or dead-lettered. It never finishes
/// either, as on 0.7.1, where the crasher kills it every time.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_crasher_started_with_a_healthy_step_never_gets_it_counted() -> R {
    let mut l = Lives::new("lives-together")?;
    for life in 1..=12 {
        let mut plan = Plan::new(2);
        plan.kill = true;
        plan.emit = vec![(CRASHER, 0), (HEALTHY, 0)];
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
        let s = &l.look(&[HEALTHY])?[0];
        assert!(s.verdicts.is_empty(), "life {life}: {s:?}");
        assert_ne!(s.status, RunStatus::DeadLettered, "life {life}");
    }
    Ok(())
}

/// The same crasher spares the process in lives 3 and 5, which then end
/// by an abort at 30 s. On 0.7.1 the healthy step finishes in life 3,
/// started with the crasher at once. Here life 3 is the first that marks:
/// both died 15 s into their runs, too late for the window, so both start
/// once the quiet wait is over, at 18.5 s, and the abort at 30 s cuts the
/// healthy step off. No one was marked, so lives 4 and 5 run everything
/// at once, and the healthy step finishes in life 5, the next life the
/// crasher spares, with no verdict.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_healthy_step_finishes_by_the_next_free_life_the_crasher_spares() -> R {
    let mut l = Lives::new("lives-spared")?;
    let mut done = None;
    for life in 1..=8 {
        let mut plan = Plan::new(2);
        plan.kill = !matches!(life, 3 | 5);
        if !plan.kill {
            plan.abort_ms = 30_000;
        }
        plan.emit = vec![(CRASHER, 0), (HEALTHY, 0)];
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
        let s = &l.look(&[HEALTHY])?[0];
        assert!(s.verdicts.is_empty(), "life {life}: {s:?}");
        if s.status == RunStatus::Completed {
            eprintln!("{}: finished in life {life}", l.name);
            done = Some(life);
            break;
        }
    }
    let done = done.ok_or("the healthy step never finished")?;
    assert!(done <= 5, "finished in life {done}");
    Ok(())
}

/// A step that dies 1 s into each start, so that every life it is marked
/// in counts, and that writes a new checkpoint at its sixth start and
/// completes at its eleventh. Its four counts come two before the
/// checkpoint and two after: the counts restart at progress, so it is
/// never dead-lettered and completes, as on 0.7.1, where nothing is
/// counted. Without the restart the fourth count dead-letters it.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_counts_restart_when_a_step_makes_progress() -> R {
    let mut l = Lives::new("lives-progress")?;
    let mut last = None;
    for life in 1..=14 {
        let mut plan = Plan::new(1);
        plan.emit = vec![(PROGRESS, 0)];
        plan.end_when_done = true;
        let clean = l.live(&plan)?;
        let s = l.look(&[PROGRESS])?.remove(0);
        assert_ne!(s.status, RunStatus::DeadLettered, "life {life}: {s:?}");
        last = Some(s.clone());
        if clean {
            break;
        }
    }
    let s = last.ok_or("no life")?;
    assert_eq!(s.status, RunStatus::Completed, "{s:?}");
    assert_eq!(s.verdicts, vec![Verdict::Crashed; 4]);
    Ok(())
}

/// Lives of 60 s and 5 s in turn, with a healthy step of 20 s emitted 45 s
/// into the first, so it dies there and in the short life after. The
/// quiet wait after a 60 s life is 68 s, longer than any life: the first
/// marking life (life 3) marks no one, so the two after it run everything
/// at once, and the step finishes in life 5. On 0.7.1 it finishes in life
/// 3; with a free life only after a life that marked someone it would wait
/// forever.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_step_finishes_when_long_and_short_lives_alternate() -> R {
    let mut l = Lives::new("lives-alternate")?;
    let mut done = None;
    for life in 1..=9 {
        let mut plan = Plan::new(2);
        plan.abort_ms = if life % 2 == 1 { 60_000 } else { 5_000 };
        plan.emit = vec![(HEALTHY, 45_000)];
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
        let s = &l.look(&[HEALTHY])?[0];
        assert!(s.verdicts.is_empty(), "life {life}: {s:?}");
        if s.status == RunStatus::Completed {
            eprintln!("{}: finished in life {life}", l.name);
            done = Some(life);
            break;
        }
    }
    let done = done.ok_or("the step never finished")?;
    assert!(done <= 5, "finished in life {done}");
    Ok(())
}

/// A tool that stops cleanly 25 s after it starts, with three long
/// suspects of 100 s ahead of one of 20 s, all four suspects from two
/// early aborts. Each window is 10 s, so one life marks at most three:
/// the least recently marked go first, and two lives in a row that leave
/// a suspect waiting are followed by a free one. The short step finishes
/// within six lives; on 0.7.1, in life 3, the first that runs 25 s.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_short_suspect_finishes_in_a_tool_that_stops_cleanly() -> R {
    let mut l = Lives::new("lives-clean")?;
    let mut done = None;
    for life in 1..=10 {
        let mut plan = Plan::new(4);
        // Emitted in this order, so the short one sorts last among equals.
        plan.emit = vec![(LONG, 0), (LONG + 1, 0), (LONG + 2, 0), (HEALTHY, 0)];
        if life <= 2 {
            plan.abort_ms = 3_000;
            assert!(!l.live(&plan)?, "life {life} ended cleanly");
        } else {
            plan.stop_ms = 25_000;
            assert!(l.live(&plan)?, "life {life} did not stop cleanly");
        }
        let s = &l.look(&[HEALTHY])?[0];
        assert!(s.verdicts.is_empty(), "life {life}: {s:?}");
        if s.status == RunStatus::Completed {
            eprintln!("{}: finished in life {life}", l.name);
            done = Some(life);
            break;
        }
    }
    let done = done.ok_or("the short step never finished")?;
    assert!(done <= 6, "finished in life {done}");
    Ok(())
}

/// An application that dies 2 s after its first two opens and 14 s after
/// each open since, with a step of 8 s that both early deaths caught. On
/// 0.7.1 it finishes in life 3. Here life 3 marks it after the quiet wait
/// of 10 s, and the death at 14 s comes inside its window and is counted:
/// one `crashed` verdict, worse than 0.7.1. Life 4 is free, and it
/// finishes there, at 8 s, far from dead-lettered.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_short_step_finishes_when_the_app_dies_at_a_steady_age() -> R {
    let mut l = Lives::new("lives-steady")?;
    let mut done = None;
    for life in 1..=8 {
        let mut plan = Plan::new(2);
        plan.abort_ms = if life <= 2 { 2_000 } else { 14_000 };
        plan.emit = vec![(EIGHT, 0)];
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
        let s = &l.look(&[EIGHT])?[0];
        assert_ne!(s.status, RunStatus::DeadLettered, "life {life}");
        assert!(s.verdicts.len() <= 1, "life {life}: {s:?}");
        if s.status == RunStatus::Completed {
            eprintln!("{}: finished in life {life}, {:?}", l.name, s.verdicts);
            done = Some(life);
            break;
        }
    }
    let done = done.ok_or("the step never finished")?;
    assert!(done <= 4, "finished in life {done}");
    Ok(())
}

/// A step of 8 s that two early deaths made a suspect, on an engine whose
/// four workers are busy with handlers of 25 s that keep coming: it is
/// marked after the quiet wait, goes to the front of the queue, and starts
/// on the first worker free, within the quiet wait and one handler, 35 s.
/// On 0.7.1 it starts at once.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_suspect_starts_on_a_busy_engine_within_one_handler() -> R {
    let mut l = Lives::new("lives-busy")?;
    for life in 1..=2 {
        let mut plan = Plan::new(4);
        plan.abort_ms = 2_000;
        plan.emit = vec![(EIGHT, 0)];
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
    }
    let mut plan = Plan::new(4);
    plan.abort_ms = 70_000;
    plan.emit = (0..4).map(|i| (BUSY + i, 0)).collect();
    assert!(!l.live(&plan)?, "life 3 ended cleanly");
    let started = l
        .starts()?
        .iter()
        .find(|(t, _)| *t == EIGHT)
        .map(|(_, ms)| *ms)
        .ok_or("the suspect never started")?;
    let s = &l.look(&[EIGHT])?[0];
    eprintln!("{}: started at {started} ms", l.name);
    assert_eq!(s.status, RunStatus::Completed, "{s:?}");
    assert!(s.verdicts.is_empty(), "{s:?}");
    // The quiet wait of 10 s and one handler of 25 s, and slack for a
    // slow start.
    assert!(started <= 38_000, "started at {started} ms");
    Ok(())
}

/// Sixteen steps of 20 s that two early deaths made suspects, with small
/// steps emitted every 10 s beside them: the suspects are marked one at a
/// time, each for its window of 10 s, and all finish within the quiet
/// wait, sixteen windows and one run, 190 s; the small steps are never
/// held. On 0.7.1 all finish within 20 s.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_sixteen_suspects_all_finish_and_small_steps_are_never_held() -> R {
    let mut l = Lives::new("lives-sixteen")?;
    let twenty: Vec<u8> = (0..16).map(|i| TWENTY + i).collect();
    for life in 1..=2 {
        let mut plan = Plan::new(18);
        plan.abort_ms = 2_000;
        plan.emit = twenty.iter().map(|t| (*t, 0)).collect();
        assert!(!l.live(&plan)?, "life {life} ended cleanly");
    }
    let mut plan = Plan::new(18);
    plan.stop_ms = 230_000;
    plan.emit = (0..20)
        .map(|i| (SMALL + i, 5_000 + u64::from(i) * 10_000))
        .collect();
    assert!(l.live(&plan)?, "life 3 did not stop cleanly");
    let starts = l.starts()?;
    for i in 0..20u8 {
        let at = 5_000 + u64::from(i) * 10_000;
        let s = starts
            .iter()
            .find(|(t, _)| *t == SMALL + i)
            .map(|(_, ms)| *ms)
            .ok_or("a small step never started")?;
        assert!(
            s < at + 1_500,
            "small step {i} emitted at {at} started at {s}"
        );
    }
    let seen = l.look(&twenty)?;
    let last = starts
        .iter()
        .filter(|(t, _)| twenty.contains(t))
        .map(|(_, ms)| *ms)
        .max()
        .ok_or("no suspect started")?;
    eprintln!("{}: the last suspect started at {last} ms", l.name);
    for s in &seen {
        assert_eq!(s.status, RunStatus::Completed, "{s:?}");
        assert!(s.verdicts.is_empty(), "{s:?}");
    }
    // The last starts within the quiet wait and fifteen windows, with
    // slack, and so finishes by 190 s.
    assert!(last <= 173_000, "the last suspect started at {last} ms");
    Ok(())
}

/// A step of 24 sub-tasks of 1 s each, in lives that stop cleanly at 4 s
/// and lives that die at 7 s, in turn: a sub-task recorded for the first
/// time is progress, so it is never a suspect, and it completes with no
/// verdict, as on 0.7.1.
#[test]
#[ignore = "lives of a real process: run on Linux by CI"]
fn test_lives_a_step_of_sub_tasks_with_clean_starts_completes() -> R {
    let mut l = Lives::new("lives-parts")?;
    let mut done = None;
    for life in 1..=14 {
        let mut plan = Plan::new(1);
        plan.emit = vec![(PARTS, 0)];
        if life % 2 == 1 {
            plan.stop_ms = 4_000;
        } else {
            plan.abort_ms = 7_000;
        }
        l.live(&plan)?;
        let s = &l.look(&[PARTS])?[0];
        assert!(s.verdicts.is_empty(), "life {life}: {s:?}");
        if s.status == RunStatus::Completed {
            eprintln!("{}: finished in life {life}", l.name);
            done = Some(life);
            break;
        }
    }
    done.ok_or("the step never completed")?;
    Ok(())
}
