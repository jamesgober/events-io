//! One ledger directory opened by different versions of events-io in turn,
//! for the CI job `compat`: 0.7.0 and 0.7.1 must open a directory that a
//! later engine left with its `slots` file (D-088), and the later engine
//! must open it again after them.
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

use std::{
    env,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use events_io::{Effect, Engine, PeerKey, Pipeline, RemoteKey, Rights, RunId, Step, StepError};

/// The key of `serve` and `ask`.
const SECRET: [u8; 32] = [7; 32];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (mode, dir) = match args.as_slice() {
        [mode, dir, ..] => (mode.as_str(), PathBuf::from(dir)),
        _ => {
            return Err("usage: compat abort DIR | finish DIR MARK | look DIR RUN... | compact DIR | serve DIR FILE | ask ADDR RUN...".into());
        }
    };
    if mode == "ask" {
        return ask(dir.to_str().ok_or("not an address")?, &args[2..]);
    }
    let engine = match mode {
        "compact" => Engine::builder().dir(&dir).compact_after(4096).build()?,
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
        "serve" => serve(engine, &PathBuf::from(args.get(2).ok_or("serve needs FILE")?)),
        _ => Err(format!("unknown mode {mode:?}").into()),
    }
}

/// Waits up to 60 s for `cond`.
fn wait(what: &str, mut cond: impl FnMut() -> Result<bool, Box<dyn std::error::Error>>) -> Result<(), Box<dyn std::error::Error>> {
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
    let (inside, go) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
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
    engine.pipeline(Pipeline::new("c").on("c.go").step(Step::new("pay").effect(Effect::AtMostOnce)))?;
    engine.pipeline(
        Pipeline::new("h")
            .on("h.go")
            .step(Step::new("hang").effect(Effect::AtMostOnce).timeout(Duration::from_millis(200))),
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
    let engine = Engine::builder().connect(&[addr], RemoteKey::new(1, &SECRET)).build()?;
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
