//! One ledger directory opened by different versions of events-io in turn,
//! for the CI job `compat`: 0.7.0 and 0.7.1 must open a directory that a
//! later engine left with its `slots` file (D-088), and the later engine
//! must open it again after them.
//!
//! - `abort DIR`: a step whose handler aborts the process, which leaves the
//!   file `running` with the step in a slot.
//! - `finish DIR MARK`: the step's handler writes `MARK`; waits for it, then
//!   shuts down.

use std::{
    env,
    path::PathBuf,
    time::{Duration, Instant},
};

use events_io::{Engine, StepError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    let (mode, dir) = match args.as_slice() {
        [mode, dir, ..] => (mode.as_str(), PathBuf::from(dir)),
        _ => return Err("usage: compat abort DIR | compat finish DIR MARK".into()),
    };
    let engine = Engine::open(&dir)?;
    match mode {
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
        _ => Err(format!("unknown mode {mode:?}").into()),
    }
}
