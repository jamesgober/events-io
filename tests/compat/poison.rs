//! A step dead-lettered for ending its own process, read and replayed by
//! older versions of events-io, for the CI job `compat`.
//!
//! - `crash DIR`: opens `DIR` with a step whose handler aborts the process,
//!   with `max_replacements(0)`. Run it again after each abort: once the
//!   step is in the dead letters, it says so and exits with success. Only
//!   a version that counts such deaths (0.7.2 on) ever gets there.
//! - `list DIR`: the dead letters must be exactly that run, its step with
//!   `crashed` verdicts only.
//! - `replay DIR`: replays it, with a handler that returns, and waits for
//!   the run to complete.

use std::{
    env,
    path::PathBuf,
    time::{Duration, Instant},
};

use events_io::{Engine, Pipeline, RunStatus, Step, Verdict};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

fn main() -> Res<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (mode, dir) = match args.as_slice() {
        [mode, dir] => (mode.as_str(), PathBuf::from(dir)),
        _ => return Err("usage: poison crash|list|replay DIR".into()),
    };
    let engine = Engine::open(&dir)?;
    let pipeline = || {
        Pipeline::new("poison")
            .on("poison.go")
            .step(Step::new("k").max_replacements(0))
    };
    match mode {
        "crash" => {
            if !engine.dead_letters().list()?.is_empty() {
                list(&engine)?;
                engine.shutdown(Duration::from_secs(5))?;
                return Ok(());
            }
            engine.handler("k", |_| std::process::abort())?;
            engine.pipeline(pipeline())?;
            if engine.monitor().snapshot()?.live_runs == 0 {
                engine.emit("poison.go", b"")?;
            }
            // A suspect waits for the quiet time, 10 s at least.
            std::thread::sleep(Duration::from_secs(60));
            Err("the step never ran".into())
        }
        "list" => {
            engine.handler("k", |_| Ok(()))?;
            engine.pipeline(pipeline())?;
            list(&engine)?;
            engine.shutdown(Duration::from_secs(5))?;
            Ok(())
        }
        "replay" => {
            engine.handler("k", |_| Ok(()))?;
            engine.pipeline(pipeline())?;
            let run = list(&engine)?;
            engine.dead_letters().replay(run)?;
            let start = Instant::now();
            loop {
                let d = engine.monitor().run(run)?.ok_or("the run is gone")?;
                if d.status == RunStatus::Completed {
                    break;
                }
                if start.elapsed() > Duration::from_secs(30) {
                    return Err(format!("the replayed run is {:?}", d.status).into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if !engine.dead_letters().list()?.is_empty() {
                return Err("the dead letter is still listed after its replay".into());
            }
            println!("replayed {run}: completed");
            engine.shutdown(Duration::from_secs(5))?;
            Ok(())
        }
        _ => Err(format!("unknown mode {mode:?}").into()),
    }
}

/// Checks the dead letters: one run, its step with `crashed` verdicts
/// only. Returns the run.
fn list(engine: &Engine) -> Res<events_io::RunId> {
    let letters = engine.dead_letters().list()?;
    let [letter] = letters.as_slice() else {
        return Err(format!("{} dead letters, not 1", letters.len()).into());
    };
    let d = engine
        .monitor()
        .run(letter.run)?
        .ok_or("the dead letter's run is gone")?;
    let verdicts = &d.steps[0].verdicts;
    println!(
        "dead letter {}: {:?}, verdicts {verdicts:?}, reason {:?}",
        letter.run, d.status, d.reason
    );
    if d.status != RunStatus::DeadLettered {
        return Err(format!("the run is {:?}", d.status).into());
    }
    if verdicts.is_empty() || verdicts.iter().any(|v| *v != Verdict::Crashed) {
        return Err(format!("verdicts {verdicts:?}, not crashed only").into());
    }
    Ok(letter.run)
}
