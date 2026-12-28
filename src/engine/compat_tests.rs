//! Directories this version writes with records 0.7.0 and 0.7.1 never
//! wrote, opened by those versions: whether they ignore the records, or
//! refuse the directory. They are the checks before a letter for an
//! at-most-once effect left unsettled by a cancel or a compensation, which
//! would write such records.
//!
//! Each check builds a directory with ended runs, keeps a copy as it was,
//! and writes the new records into the other. Then `compat look` (see
//! tests/compat/compat.rs) of 0.7.0 and of 0.7.1 opens a copy of each:
//! every run must be found as it was, with no dead letter and nothing
//! live. This version, opening the copy after them, must find what it
//! finds in a copy no older version opened.
//!
//! Ignored unless asked for: the CI job `compat` runs them with
//! `EVENTS_IO_COMPAT_BIN` naming the directory of the `compat-v070`,
//! `compat-v071` and `compat-new` binaries.

use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use super::*;
use crate::{
    id::Token,
    ledger::{entry::Entry, tests::TempDir},
};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

/// Waits up to 10 s for `cond`.
fn wait(what: &str, mut cond: impl FnMut() -> Res<bool>) -> Res<()> {
    let until = Instant::now() + Duration::from_secs(10);
    while !cond()? {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn status(engine: &Engine, run: RunId) -> Res<Option<RunStatus>> {
    Ok(engine.monitor().run(run)?.map(|d| d.status))
}

/// Two runs cancelled while their at-most-once step ran, and one
/// compensated for its second step's failure, in `dir`.
fn ended_runs(dir: &Path) -> Res<Vec<(RunId, RunStatus)>> {
    let engine = Engine::open(dir)?;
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
    engine.handler("a", |_| Ok(()))?;
    engine.handler("undo", |_| Ok(()))?;
    engine.handler("b", |_| Err(StepError::permanent("refused")))?;
    engine.pipeline(
        Pipeline::new("c")
            .on("c.go")
            .step(Step::new("pay").effect(Effect::AtMostOnce)),
    )?;
    engine.pipeline(
        Pipeline::new("k")
            .on("k.go")
            .step(Step::new("a").compensate("undo"))
            .step(Step::new("b")),
    )?;
    let mut runs = Vec::new();
    for _ in 0..2 {
        inside.store(false, SeqCst);
        let run = engine.emit("c.go", b"")?.runs[0];
        wait("the payment", || Ok(inside.load(SeqCst)))?;
        engine.cancel(run)?;
        wait("the cancel", || {
            Ok(status(&engine, run)? == Some(RunStatus::Cancelled))
        })?;
        runs.push((run, RunStatus::Cancelled));
    }
    go.store(true, SeqCst);
    let run = engine.emit("k.go", b"")?.runs[0];
    wait("the compensation", || {
        Ok(status(&engine, run)? == Some(RunStatus::Compensated))
    })?;
    runs.push((run, RunStatus::Compensated));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(runs)
}

/// Writes `entries` into the ledger in `dir`, as one batch.
fn write(dir: &Path, entries: &[Entry<'_>]) -> Res<()> {
    let engine = Engine::open(dir)?;
    let ticket = engine.inner().ledger.submit(entries)?;
    engine.inner().ledger.wait(ticket)?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

fn copy_dir(from: &Path, to: &Path) -> Res<()> {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        let target = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            copy_dir(&e.path(), &target)?;
        } else {
            std::fs::copy(e.path(), target)?;
        }
    }
    Ok(())
}

/// What `compat look` says of `runs` in `dir`, as `version` built it.
fn look(bins: &Path, version: &str, dir: &Path, runs: &[(RunId, RunStatus)]) -> Res<String> {
    let exe = bins.join(format!("compat-{version}{}", std::env::consts::EXE_SUFFIX));
    let out = Command::new(&exe)
        .arg("look")
        .arg(dir)
        .args(runs.iter().map(|(r, _)| r.to_string()))
        .output()
        .map_err(|e| format!("{}: {e}", exe.display()))?;
    if !out.status.success() {
        return Err(format!(
            "{version} could not open the directory: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(String::from_utf8(out.stdout)?)
}

/// Whether some file under `dir` holds `needle`.
fn holds(dir: &Path, needle: &[u8]) -> Res<bool> {
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let found = if e.file_type()?.is_dir() {
            holds(&e.path(), needle)?
        } else {
            std::fs::read(e.path())?
                .windows(needle.len())
                .any(|w| w == needle)
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Builds the directory, writes `extra(runs)` into it, and checks that each
/// version finds every run as it was, as the copy without the records
/// shows it. `marks` are bytes of the records, unsealed: each must be on
/// the disk when the older versions open it, and in no file before.
fn check(
    tag: &str,
    marks: &[&[u8]],
    extra: impl Fn(&[(RunId, RunStatus)]) -> Vec<Entry<'static>>,
) -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let root = TempDir::new(&format!("compat-{tag}"));
    let (built, before) = (root.path().join("built"), root.path().join("before"));
    let runs = ended_runs(&built)?;
    copy_dir(&built, &before)?;
    write(&built, &extra(&runs))?;
    for m in marks {
        let m = *m;
        assert!(
            !holds(&before, m)?,
            "{:?} before",
            String::from_utf8_lossy(m)
        );
        assert!(
            holds(&built, m)?,
            "{:?} not written",
            String::from_utf8_lossy(m)
        );
    }
    // The older versions know no letter of a run that ended by intent.
    let mut want: String = runs.iter().map(|(r, s)| format!("{r} {s:?}\n")).collect();
    want.push_str("letters 0\nlive 0\n");
    for (name, from) in [("before", &before), ("with", &built)] {
        let dir = root.path().join(format!("new-{name}"));
        copy_dir(from, &dir)?;
        let ours = look(&bins, "new", &dir, &runs)?;
        println!("this version, {name} the records:\n{ours}");
        for version in ["v070", "v071"] {
            let dir = root.path().join(format!("{version}-{name}"));
            copy_dir(from, &dir)?;
            let said = look(&bins, version, &dir, &runs)?;
            println!("{version}, {name} the records:\n{said}");
            assert_eq!(said, want, "{version}, {name} the records");
            // And it leaves this version's records as they were.
            let again = look(&bins, "new", &dir, &runs)?;
            assert_eq!(
                again, ours,
                "this version after {version}, {name} the records"
            );
        }
    }
    Ok(())
}

/// A `DeadLetterDiscarded` for a cancelled run and for a compensated one,
/// neither of them dead-lettered.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_older_versions_ignore_a_discard_of_an_ended_run() -> Res<()> {
    check("discard", &[b"compat-discard"], |runs| {
        runs.iter()
            .filter(|(_, s)| *s == RunStatus::Compensated)
            .chain(
                runs.iter()
                    .filter(|(_, s)| *s == RunStatus::Cancelled)
                    .take(1),
            )
            .map(|(run, _)| Entry::DeadLetterDiscarded {
                run: *run,
                actor: "compat-discard",
            })
            .collect()
    })
}

/// A `StepCompleted` and a `StepFailed` of the step that ran at the cancel,
/// each written after its run's `RunFinished` (`Cancelled`).
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_older_versions_ignore_a_step_result_after_its_runs_end() -> Res<()> {
    check(
        "late-result",
        &[b"compat-paid", b"compat-declined"],
        |runs| {
            let cancelled: Vec<RunId> = runs
                .iter()
                .filter(|(_, s)| *s == RunStatus::Cancelled)
                .map(|(r, _)| *r)
                .collect();
            let token = Token::from_u64((7 << 32) | 1);
            let at_ms = super::now_ms();
            let mut out = Vec::new();
            if let [paid, declined] = cancelled.as_slice() {
                out.push(Entry::StepCompleted {
                    run: *paid,
                    step: 0,
                    token,
                    at_ms,
                    output: b"compat-paid",
                    outbox: Vec::new(),
                    sealed: false,
                });
                out.push(Entry::StepFailed {
                    run: *declined,
                    step: 0,
                    token,
                    at_ms,
                    reason: "compat-declined",
                    retry_at_ms: None,
                });
            }
            out
        },
    )
}
