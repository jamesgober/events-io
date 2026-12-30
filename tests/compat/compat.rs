//! One ledger directory opened by different versions of events-io in turn,
//! for the CI job `compat`: 0.7.0, 0.7.1 and 0.7.2 must open a directory
//! that a later engine left with its `slots` file (D-088), and the later
//! engine must open it again after them.
//!
//! - `abort DIR`: a step whose handler aborts the process, which leaves the
//!   file `running` with the step in a slot.
//! - `finish DIR MARK`: the step's handler writes `MARK`; waits for it, then
//!   shuts down.
//! - `look DIR RUN...`: opens `DIR` and prints, one line each, the status
//!   of each run named (in hex, as a run id is shown), then the number of
//!   dead letters, one line for each (`letter RUN KIND REASON`), and the
//!   number of live runs, and shuts down. For the checks of a directory
//!   that a later engine wrote with records an older one never wrote
//!   (`compat_` tests in the crate).
//! - `compact DIR`: opens `DIR` with the smallest compaction size, runs
//!   enough small runs to compact it, and shuts down.
//! - `serve DIR FILE`: an engine that takes connections, with two letters
//!   whose replay it refuses: a payment that went on after its run was
//!   cancelled, and a payment taken away at its timeout that still runs.
//!   Writes `ADDR RUN RUN` to `FILE` and runs until `FILE.done` exists.
//! - `ask ADDR RUN...`: a connected engine that lists the letters, replays
//!   each run named and prints what came back, then lists them again.
//! - `trip DIR [compact]`: a run that reserves a seat, then pays (at most
//!   once, with the output `charge 42`); it is cancelled while it pays, the
//!   payment succeeds while the seat is being released, and the process
//!   ends there, the release still running. With `compact`, a compaction
//!   comes first. Prints the run.
//! - `untrip DIR RUN`: opens `DIR` with the handlers of `trip`, the release
//!   now ending at once, waits for the run to end, and prints its status,
//!   how often the payment and the refund ran, what each refund was given,
//!   and the letters.
//! - `back DIR KIND POINT compact|plain`: a run of kind `KIND` (see
//!   [`back_pipelines`]) taken to `POINT` (see [`BACK_POINTS`]), where a
//!   compaction comes with `compact`, and the process ends with no stop.
//!   Writes the run to `DIR.run`.
//! - `finish-back DIR`: opens a directory `back` left, waits for the run to
//!   end, and prints its status, its letters, and each start and end of a
//!   step, in order.
//! - `hop DIR`: opens a directory `back` or `hop` left with the handlers of
//!   `back`, every one of them holding, lets what the open starts start,
//!   prints each start, and stops with the handlers still holding: a life
//!   between two others, that begins what it begins and ends nothing.

use std::{
    env,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use events_io::{
    Effect, Engine, PeerKey, Pipeline, RemoteKey, Retry, Rights, RunId, Step, StepError,
};

/// The key of `serve` and `ask`.
const SECRET: [u8; 32] = [7; 32];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (mode, dir) = match args.as_slice() {
        [mode, dir, ..] => (mode.as_str(), PathBuf::from(dir)),
        _ => {
            return Err("usage: compat abort DIR | finish DIR MARK | look DIR RUN... | compact DIR | serve DIR FILE | ask ADDR RUN... | trip DIR [compact] | untrip DIR RUN | back DIR KIND POINT compact|plain | finish-back DIR | hop DIR".into());
        }
    };
    if mode == "ask" {
        return ask(dir.to_str().ok_or("not an address")?, &args[2..]);
    }
    let engine = match mode {
        "compact" | "trip" => Engine::builder().dir(&dir).compact_after(4096).build()?,
        "back" | "finish-back" | "hop" => Engine::builder()
            .dir(&dir)
            .workers(8)
            // `back` keeps no finished run, so its snapshot is small, and
            // compacts at once; `finish-back` keeps the run once it ends, to
            // say how, and never compacts.
            .history(if mode == "back" { 0 } else { 1000 })
            .compact_after(
                if mode == "back" && args.get(4).is_some_and(|c| c == "compact") {
                    16 * 1024
                } else {
                    1 << 40
                },
            )
            .build()?,
        "serve" => Engine::builder()
            .dir(&dir)
            .workers(2)
            .peer_key(PeerKey::new("ops", 1, &SECRET).rights(Rights::ALL))
            .listen("127.0.0.1:0")
            .security_sink(Arc::new(events_io::SecurityLog::new()))
            .build()?,
        _ => Engine::open(&dir)?,
    };
    match mode {
        "look" => {
            for hex in args.iter().skip(2) {
                let status = engine
                    .monitor()
                    .run(run_id(hex)?)?
                    .map_or_else(|| "missing".to_owned(), |d| format!("{:?}", d.status));
                println!("{hex} {status}");
            }
            let letters = engine.dead_letters().list()?;
            println!("letters {}", letters.len());
            for l in &letters {
                println!("letter {} {:?} {}", l.run, l.kind, l.reason);
            }
            println!("live {}", engine.monitor().snapshot()?.live_runs);
            engine.shutdown(Duration::from_secs(10))?;
            Ok(())
        }
        "abort" => {
            engine.on("compat.go", |_| std::process::abort())?;
            engine.emit("compat.go", b"")?;
            std::thread::sleep(Duration::from_secs(60));
            Err("the handler never ran".into())
        }
        "finish" => {
            let mark = PathBuf::from(args.get(2).ok_or("finish needs MARK")?);
            let to = mark.clone();
            engine.on("compat.go", move |_| {
                std::fs::write(&to, b"done").map_err(StepError::retry)
            })?;
            let start = Instant::now();
            while !mark.exists() {
                if start.elapsed() > Duration::from_secs(60) {
                    return Err("the recovered step never ran".into());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            engine.shutdown(Duration::from_secs(10))?;
            Ok(())
        }
        "compact" => {
            engine.on("compat.fill", |_| Ok(()))?;
            let payload = [b'f'; 2048];
            for _ in 0..300 {
                engine.emit("compat.fill", &payload)?;
            }
            let until = Instant::now() + Duration::from_secs(60);
            while engine.monitor().snapshot()?.live_runs > 0 {
                if Instant::now() > until {
                    return Err("the filler runs never ended".into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            // The compaction runs on the engine's timer thread.
            std::thread::sleep(Duration::from_secs(1));
            engine.shutdown(Duration::from_secs(10))?;
            Ok(())
        }
        "serve" => serve(
            engine,
            &PathBuf::from(args.get(2).ok_or("serve needs FILE")?),
        ),
        "trip" => trip(&engine, args.get(2).is_some_and(|a| a == "compact")),
        "untrip" => untrip(engine, run_id(args.get(2).ok_or("untrip needs RUN")?)?),
        "back" => back(
            &engine,
            &dir,
            args.get(2).ok_or("back needs KIND")?,
            args.get(3).ok_or("back needs POINT")?,
            args.get(4).is_some_and(|c| c == "compact"),
        ),
        "finish-back" => finish_back(engine, &dir),
        "hop" => hop(engine),
        _ => Err(format!("unknown mode {mode:?}").into()),
    }
}

/// The pipeline of `trip` and `untrip`.
fn trip_pipeline() -> Pipeline {
    Pipeline::new("trip")
        .on("trip.go")
        .compensate_on_cancel(true)
        .step(Step::new("reserve").compensate("release"))
        .step(
            Step::new("pay")
                .effect(Effect::AtMostOnce)
                .compensate("refund"),
        )
}

fn trip(engine: &Engine, compact: bool) -> Result<(), Box<dyn std::error::Error>> {
    let entered = Arc::new(AtomicBool::new(false));
    let go = Arc::new(AtomicBool::new(false));
    let releasing = Arc::new(AtomicBool::new(false));
    engine.handler("reserve", |_| Ok(()))?;
    {
        let (entered, go) = (Arc::clone(&entered), Arc::clone(&go));
        engine.handler("pay", move |ctx| {
            entered.store(true, SeqCst);
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            ctx.set_output(b"charge 42").map_err(StepError::retry)
        })?;
    }
    {
        let releasing = Arc::clone(&releasing);
        engine.handler("release", move |_| {
            releasing.store(true, SeqCst);
            loop {
                std::thread::sleep(Duration::from_secs(1));
            }
        })?;
    }
    engine.handler("refund", |_| Ok(()))?;
    engine.handler("compat.fill", |_| Ok(()))?;
    engine.pipeline(trip_pipeline())?;
    let run = engine.emit("trip.go", b"")?.runs[0];
    wait("the payment", || Ok(entered.load(SeqCst)))?;
    engine.cancel(run)?;
    wait("the release", || Ok(releasing.load(SeqCst)))?;
    go.store(true, SeqCst);
    // The payment's result is recorded, beside the cancel.
    std::thread::sleep(Duration::from_millis(500));
    if compact {
        let payload = [b'f'; 2048];
        for _ in 0..300 {
            engine.emit("compat.fill", &payload)?;
        }
        wait("the filler runs", || {
            Ok(engine.monitor().snapshot()?.live_runs <= 1)
        })?;
        // The compaction runs on the engine's timer thread.
        std::thread::sleep(Duration::from_secs(1));
    }
    println!("{run}");
    // The process ends with the release still running.
    std::process::exit(0)
}

fn untrip(engine: Engine, run: RunId) -> Result<(), Box<dyn std::error::Error>> {
    let paid = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let refunds = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    engine.handler("reserve", |_| Ok(()))?;
    {
        let paid = Arc::clone(&paid);
        engine.handler("pay", move |_| {
            paid.fetch_add(1, SeqCst);
            Ok(())
        })?;
    }
    engine.handler("release", |_| Ok(()))?;
    {
        let refunds = Arc::clone(&refunds);
        engine.handler("refund", move |ctx| {
            refunds
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(String::from_utf8_lossy(ctx.input()).into_owned());
            Ok(())
        })?;
    }
    engine.handler("compat.fill", |_| Ok(()))?;
    engine.pipeline(trip_pipeline())?;
    let status = || -> Result<String, Box<dyn std::error::Error>> {
        Ok(engine
            .monitor()
            .run(run)?
            .map_or_else(|| "missing".to_owned(), |d| format!("{:?}", d.status)))
    };
    wait("the end of the run", || Ok(status()? != "Compensating"))?;
    std::thread::sleep(Duration::from_millis(300));
    println!("{run} {}", status()?);
    println!("paid {}", paid.load(SeqCst));
    let given = refunds
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    println!("refunds {}", given.len());
    for g in &given {
        println!("refund of {g:?}");
    }
    let letters = engine.dead_letters().list()?;
    println!("letters {}", letters.len());
    for l in &letters {
        println!("letter {} {:?} {}", l.run, l.kind, l.reason);
    }
    engine.shutdown(Duration::from_secs(10))?;
    Ok(())
}

/// The pipelines of `back` and `finish`, the same in every life and every
/// version: `fail`, whose step `c` fails for good while `b` still runs;
/// `cancel`, cancelled while `z` runs, after `x` and `y`; and `late`,
/// cancelled while its at-most-once payment runs, which succeeds while the
/// seat is being released.
fn back_pipelines(engine: &Engine) -> Result<(), Box<dyn std::error::Error>> {
    let r = Retry::attempts(5).backoff(Duration::from_secs(3), Duration::from_secs(3));
    let long = |s: Step| {
        s.timeout(Duration::from_secs(120))
            .heartbeat_timeout(Duration::from_secs(60))
            .stall_timeout(Duration::from_secs(60))
    };
    engine.pipeline(
        Pipeline::new("fail")
            .on("fail.go")
            .step(long(Step::new("a").compensate("ua").retries(r.clone())))
            .step(long(Step::new("b").compensate("ub").retries(r.clone())))
            .step(long(Step::new("c").after(["a"]))),
    )?;
    engine.pipeline(
        Pipeline::new("cancel")
            .on("cancel.go")
            .compensate_on_cancel(true)
            .step(long(Step::new("x").compensate("ux").retries(r.clone())))
            .step(long(
                Step::new("y")
                    .after(["x"])
                    .compensate("uy")
                    .retries(r.clone()),
            ))
            .step(long(Step::new("z").after(["y"]))),
    )?;
    engine.pipeline(
        Pipeline::new("late")
            .on("late.go")
            .compensate_on_cancel(true)
            .step(long(
                Step::new("reserve")
                    .compensate("release")
                    .retries(r.clone()),
            ))
            .step(long(
                Step::new("pay")
                    .effect(Effect::AtMostOnce)
                    .compensate("refund")
                    .retries(r),
            )),
    )?;
    engine.pipeline(
        Pipeline::new("back.fill")
            .on("back.fill")
            .step(Step::new("fill")),
    )?;
    Ok(())
}

/// The points `back` stops at, for each kind of run: each is a state the
/// run's records leave between two units, with a handler holding.
const BACK_POINTS: &[(&str, &[&str])] = &[
    (
        "fail",
        &["a-b", "c-b", "failed-b", "ub", "ub-retry", "ua", "ended"],
    ),
    ("cancel", &["x", "y", "z", "cancelled-uy", "ux", "ended"]),
    (
        "late",
        &[
            "reserve",
            "pay",
            "cancelled-release",
            "paid-release",
            "refund",
            "ended",
        ],
    ),
];

/// Emits filler runs, each 60 ms after the last, until the log is
/// compacted: spaced so, no version compacts with an emit under way.
fn back_compact(engine: &Engine, dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let head = dir.join("log").join("head");
    for _ in 0..300 {
        engine.emit("back.fill", &[b'f'; 2000])?;
        std::thread::sleep(Duration::from_millis(60));
        if head.exists() {
            std::thread::sleep(Duration::from_millis(300));
            return Ok(());
        }
    }
    Err("the log was never compacted".into())
}

/// A step that holds until let go: `entered` once it runs.
#[derive(Clone, Default)]
struct Gate {
    entered: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
}

impl Gate {
    fn hold(&self) {
        self.entered.store(true, SeqCst);
        while !self.go.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn entered(&self) -> bool {
        self.entered.load(SeqCst)
    }

    fn open(&self) {
        self.go.store(true, SeqCst);
    }
}

fn back(
    engine: &Engine,
    dir: &Path,
    kind: &str,
    point: &str,
    compact: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if !BACK_POINTS
        .iter()
        .any(|(k, points)| *k == kind && points.contains(&point))
    {
        return Err(format!("no point {point:?} in a run of kind {kind:?}").into());
    }
    let gates: std::collections::BTreeMap<&str, Gate> = [
        "a", "b", "c", "ua", "ub", "x", "y", "z", "ux", "uy", "reserve", "pay", "release", "refund",
    ]
    .into_iter()
    .map(|s| (s, Gate::default()))
    .collect();
    let ub_fails = Arc::new(AtomicBool::new(point == "ub-retry"));
    let ub_failed = Arc::new(AtomicBool::new(false));
    let ended = Arc::new(std::sync::Mutex::new(String::new()));
    for (name, gate) in &gates {
        let (name, gate) = (*name, gate.clone());
        let (fails, failed) = (Arc::clone(&ub_fails), Arc::clone(&ub_failed));
        let ended = Arc::clone(&ended);
        engine.handler(name, move |ctx| {
            if name == "ub" && fails.swap(false, SeqCst) {
                failed.store(true, SeqCst);
                return Err(StepError::retry("later"));
            }
            gate.hold();
            let out = match name {
                "c" => Err(StepError::permanent("no")),
                "pay" => ctx.set_output(b"charge 42").map_err(StepError::retry),
                _ => Ok(()),
            };
            ended
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push_str(&format!("{name} end\n"));
            out
        })?;
    }
    engine.handler("fill", |_| Ok(()))?;
    back_pipelines(engine)?;
    let id = engine.emit(&format!("{kind}.go"), b"x")?.runs[0];
    std::fs::write(format!("{}.run", dir.display()), id.to_string())?;
    let status = || -> Result<String, Box<dyn std::error::Error>> {
        Ok(format!("{:?}", engine.monitor().run(id)?.map(|d| d.status)))
    };
    let g = |s: &str| gates.get(s).ok_or("no such gate");
    let entered = |s: &str| -> Result<bool, Box<dyn std::error::Error>> { Ok(g(s)?.entered()) };
    let stop = |here: &str| -> Result<bool, Box<dyn std::error::Error>> {
        if here != point {
            return Ok(false);
        }
        if compact {
            back_compact(engine, dir)?;
        }
        std::thread::sleep(Duration::from_millis(250));
        // What the directory holds of the run: each step's state as the
        // engine applied it, which is after its record is written.
        let mut held = String::new();
        if let Some(d) = engine.monitor().run(id)? {
            held.push_str(&format!("status {:?}\n", d.status));
            for s in &d.steps {
                let undo = if s.compensation { "undo of " } else { "" };
                held.push_str(&format!("{undo}{} {:?}\n", s.name, s.state));
            }
        }
        std::fs::write(format!("{}.held", dir.display()), held)?;
        // The steps whose handlers returned here.
        let ended = ended
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        std::fs::write(format!("{}.ended", dir.display()), ended)?;
        // The process ends with no stop.
        std::process::abort();
    };
    match kind {
        "fail" => {
            wait("a and b", || Ok(entered("a")? && entered("b")?))?;
            stop("a-b")?;
            g("a")?.open();
            wait("c", || entered("c"))?;
            stop("c-b")?;
            g("c")?.open();
            wait(
                "the compensation",
                || Ok(status()?.contains("Compensating")),
            )?;
            stop("failed-b")?;
            g("b")?.open();
            if point == "ub-retry" {
                wait("the retry of ub", || Ok(ub_failed.load(SeqCst)))?;
                stop("ub-retry")?;
            }
            wait("ub", || entered("ub"))?;
            stop("ub")?;
            g("ub")?.open();
            wait("ua", || entered("ua"))?;
            stop("ua")?;
            g("ua")?.open();
        }
        "cancel" => {
            wait("x", || entered("x"))?;
            stop("x")?;
            g("x")?.open();
            wait("y", || entered("y"))?;
            stop("y")?;
            g("y")?.open();
            wait("z", || entered("z"))?;
            stop("z")?;
            engine.cancel(id)?;
            wait("uy", || entered("uy"))?;
            stop("cancelled-uy")?;
            g("uy")?.open();
            wait("ux", || entered("ux"))?;
            stop("ux")?;
            g("ux")?.open();
            g("z")?.open();
        }
        "late" => {
            wait("reserve", || entered("reserve"))?;
            stop("reserve")?;
            g("reserve")?.open();
            wait("pay", || entered("pay"))?;
            stop("pay")?;
            engine.cancel(id)?;
            wait("release", || entered("release"))?;
            stop("cancelled-release")?;
            g("pay")?.open();
            // The payment's result is recorded, beside the cancel.
            std::thread::sleep(Duration::from_millis(500));
            stop("paid-release")?;
            g("release")?.open();
            let over = || -> Result<bool, Box<dyn std::error::Error>> {
                let s = status()?;
                Ok(!s.contains("Running") && !s.contains("Compensating"))
            };
            wait(
                "the refund or the end",
                || Ok(entered("refund")? || over()?),
            )?;
            if entered("refund")? {
                stop("refund")?;
                g("refund")?.open();
            } else if point == "refund" {
                // 0.7.2 and older drop a result that comes after a cancel.
                println!("unreachable: the run ended with no refund");
                std::process::exit(3);
            }
        }
        _ => return Err(format!("unknown kind {kind:?}").into()),
    }
    wait("the end of the run", || {
        let s = status()?;
        Ok(!s.contains("Running") && !s.contains("Compensating"))
    })?;
    std::thread::sleep(Duration::from_millis(300));
    stop("ended")?;
    Err(format!("unknown point {point:?}").into())
}

/// Opens a directory `back` left with the handlers of `back`, none holding,
/// each undo step taking a moment, and waits for the run to end. Prints the
/// run's status, its letters, and each start and end of a step, in order.
fn finish_back(engine: Engine, dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let journal = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let note = |journal: &std::sync::Mutex<Vec<String>>, s: String| {
        journal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(s);
    };
    for name in [
        "a", "b", "c", "ua", "ub", "x", "y", "z", "ux", "uy", "reserve", "pay", "release", "refund",
    ] {
        let journal = Arc::clone(&journal);
        let undo = matches!(name, "ua" | "ub" | "ux" | "uy" | "release" | "refund");
        engine.handler(name, move |ctx| {
            note(&journal, format!("{name} start"));
            // `b` completes after `a`, as in `back`, and each undo takes a
            // moment, so two at once would show.
            if undo || name == "b" {
                std::thread::sleep(Duration::from_millis(300));
            }
            let out = match name {
                "c" => Err(StepError::permanent("no")),
                "pay" => ctx.set_output(b"charge 42").map_err(StepError::retry),
                _ => Ok(()),
            };
            note(&journal, format!("{name} end"));
            out
        })?;
    }
    engine.handler("fill", |_| Ok(()))?;
    back_pipelines(&engine)?;
    let id = run_id(std::fs::read_to_string(format!("{}.run", dir.display()))?.trim())?;
    let status = || -> Result<String, Box<dyn std::error::Error>> {
        Ok(format!("{:?}", engine.monitor().run(id)?.map(|d| d.status)))
    };
    wait("the end of the run", || {
        let s = status()?;
        Ok(!s.contains("Running") && !s.contains("Compensating"))
    })?;
    // A late retry of an undo would show here.
    std::thread::sleep(Duration::from_millis(500));
    println!("status {}", status()?);
    let letters = engine.dead_letters().list()?;
    println!("letters {}", letters.len());
    for l in &letters {
        println!("letter {:?} {}", l.kind, l.reason);
    }
    for j in journal
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
    {
        println!("{j}");
    }
    engine.shutdown(Duration::from_secs(10))?;
    Ok(())
}

/// Opens a directory `back` or `hop` left with the handlers of `back`, each
/// holding once it starts, and stops 600 ms after the first undo starts, or
/// after 2.5 s if none does: the starts an open makes are all recorded by
/// then. Prints each start. The stop is clean, so the life leaves no slot
/// that a later life could count against a step: the handlers still hold,
/// and the process exits under them.
fn hop(engine: Engine) -> Result<(), Box<dyn std::error::Error>> {
    let journal = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let undos = Arc::new(std::sync::atomic::AtomicU32::new(0));
    for name in [
        "a", "b", "c", "ua", "ub", "x", "y", "z", "ux", "uy", "reserve", "pay", "release", "refund",
    ] {
        let (journal, undos) = (Arc::clone(&journal), Arc::clone(&undos));
        let undo = matches!(name, "ua" | "ub" | "ux" | "uy" | "release" | "refund");
        engine.handler(name, move |_| {
            journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(format!("{name} start"));
            if undo {
                undos.fetch_add(1, SeqCst);
            }
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        })?;
    }
    engine.handler("fill", |_| Ok(()))?;
    back_pipelines(&engine)?;
    let start = Instant::now();
    let mut first = None;
    while start.elapsed() < Duration::from_millis(2500) {
        if first.is_none() && undos.load(SeqCst) > 0 {
            first = Some(Instant::now());
        }
        if first.is_some_and(|t| t.elapsed() > Duration::from_millis(600)) {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    for j in journal
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
    {
        println!("{j}");
    }
    engine.shutdown(Duration::from_millis(200))?;
    std::process::exit(0);
}

/// Waits up to 60 s for `cond`.
fn wait(
    what: &str,
    mut cond: impl FnMut() -> Result<bool, Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let until = Instant::now() + Duration::from_secs(60);
    while !cond()? {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

fn serve(engine: Engine, file: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let done = PathBuf::from(format!("{}.done", file.display()));
    let (inside, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    {
        let (inside, go) = (Arc::clone(&inside), Arc::clone(&go));
        engine.handler("pay", move |_| {
            inside.store(true, SeqCst);
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        })?;
    }
    {
        let done = done.clone();
        engine.handler("hang", move |_| {
            let until = Instant::now() + Duration::from_secs(120);
            while !done.exists() && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        })?;
    }
    engine.pipeline(
        Pipeline::new("c")
            .on("c.go")
            .step(Step::new("pay").effect(Effect::AtMostOnce)),
    )?;
    engine.pipeline(
        Pipeline::new("h").on("h.go").step(
            Step::new("hang")
                .effect(Effect::AtMostOnce)
                .timeout(Duration::from_millis(200)),
        ),
    )?;
    let lettered = |run: RunId| -> Result<bool, Box<dyn std::error::Error>> {
        Ok(engine.dead_letters().list()?.iter().any(|l| l.run == run))
    };
    let cancelled = engine.emit("c.go", b"")?.runs[0];
    wait("the payment", || Ok(inside.load(SeqCst)))?;
    engine.cancel(cancelled)?;
    go.store(true, SeqCst);
    wait("the letter of the cancelled run", || lettered(cancelled))?;
    let running = engine.emit("h.go", b"")?.runs[0];
    wait("the letter of the payment taken away", || lettered(running))?;
    let addr = engine.listening().first().copied().ok_or("not listening")?;
    let part = PathBuf::from(format!("{}.part", file.display()));
    std::fs::write(&part, format!("{addr} {cancelled} {running}"))?;
    std::fs::rename(&part, file)?;
    wait("the asking side", || Ok(done.exists()))?;
    engine.shutdown(Duration::from_secs(10))?;
    Ok(())
}

fn ask(addr: &str, runs: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::builder()
        .connect(&[addr], RemoteKey::new(1, &SECRET))
        .build()?;
    let letters = engine.dead_letters().list()?;
    println!("letters {}", letters.len());
    for l in &letters {
        println!("letter {} {:?}", l.run, l.kind);
    }
    for hex in runs {
        match engine.dead_letters().replay(run_id(hex)?) {
            Ok(()) => println!("replay {hex} taken"),
            Err(e) => println!("replay {hex} {e:?}"),
        }
    }
    println!("letters again {}", engine.dead_letters().list()?.len());
    engine.shutdown(Duration::from_secs(10))?;
    Ok(())
}

/// A run id from the 32 hex digits it is shown as.
fn run_id(hex: &str) -> Result<RunId, Box<dyn std::error::Error>> {
    let mut bytes = [0u8; 16];
    if hex.len() != 32 {
        return Err(format!("not a run id: {hex:?}").into());
    }
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = u8::from_str_radix(hex.get(i * 2..i * 2 + 2).ok_or("not hex")?, 16)?;
    }
    Ok(RunId::from_bytes(bytes))
}
