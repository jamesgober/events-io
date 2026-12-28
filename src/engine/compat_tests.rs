//! This version beside 0.7.0 and 0.7.1, for the letter of an at-most-once
//! effect left unsettled by a cancel or a compensation:
//!
//! - Directories this version writes with records 0.7.0 and 0.7.1 never
//!   wrote, opened by those versions: whether they ignore the records, or
//!   refuse the directory. Each check builds a directory with ended runs,
//!   keeps a copy as it was, and writes the new records into the other.
//!   Then `compat look` (see tests/compat/compat.rs) of 0.7.0 and of 0.7.1
//!   opens a copy of each: every run must be found as it was, with no dead
//!   letter and nothing live. This version, opening the copy after them,
//!   must find what it finds in a copy no older version opened.
//! - Going back: a directory with such letters compacted by an older
//!   version, then opened by this one; and a run cancelled while it pays,
//!   whose payment succeeded while it compensated, finished by each
//!   version: all three refund it once, with its charge.
//! - Over a link: an older connected process lists such letters and is
//!   refused their replay.
//!
//! Ignored unless asked for: the CI job `compat` runs them with
//! `EVENTS_IO_COMPAT_BIN` naming the directory of the `compat-v070`,
//! `compat-v071` and `compat-new` binaries.

use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering::SeqCst},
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
/// neither of them dead-lettered, each after the `TaskFenced` a discard
/// writes for an attempt it settles.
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
            .flat_map(|(run, _)| {
                [
                    Entry::TaskFenced {
                        run: *run,
                        step: 0,
                        token: Token::from_u64((7 << 32) | 2),
                        verdict: crate::Verdict::Lost,
                    },
                    Entry::DeadLetterDiscarded {
                        run: *run,
                        actor: "compat-discard",
                    },
                ]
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

/// Three runs cancelled while their payment ran, in `dir`: one whose
/// payment then went on and was made (its letter says it ran), one the
/// same whose letter was discarded, and one whose payment then failed
/// cleanly (no letter).
fn unsettled_runs(dir: &Path) -> Res<[RunId; 3]> {
    let engine = Engine::open(dir)?;
    let (entered, released) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let fails = Arc::new(AtomicBool::new(false));
    {
        let (entered, released, fails) = (
            Arc::clone(&entered),
            Arc::clone(&released),
            Arc::clone(&fails),
        );
        engine.handler("pay", move |_| {
            let n = entered.fetch_add(1, SeqCst);
            while released.load(SeqCst) <= n {
                std::thread::sleep(Duration::from_millis(2));
            }
            if fails.load(SeqCst) {
                Err(StepError::permanent("compat-declined"))
            } else {
                Ok(())
            }
        })?;
    }
    engine.pipeline(
        Pipeline::new("c")
            .on("c.go")
            .step(Step::new("pay").effect(Effect::AtMostOnce)),
    )?;
    let letter = |run: RunId| -> Res<bool> {
        Ok(engine.dead_letters().list()?.iter().any(|l| l.run == run))
    };
    let mut runs = [RunId::from_bytes([0; 16]); 3];
    for (i, slot) in runs.iter_mut().enumerate() {
        if i == 2 {
            fails.store(true, SeqCst);
        }
        let run = engine.emit("c.go", b"")?.runs[0];
        let n = u32::try_from(i + 1)?;
        wait("the payment", || Ok(entered.load(SeqCst) == n))?;
        engine.cancel(run)?;
        released.store(n, SeqCst);
        if i == 2 {
            wait("the failure", || {
                Ok(engine
                    .monitor()
                    .run(run)?
                    .is_some_and(|d| d.unsettled.is_empty()))
            })?;
        } else {
            wait("the letter", || letter(run))?;
        }
        if i == 1 {
            engine.dead_letters().discard(run)?;
        }
        *slot = run;
    }
    engine.shutdown(Duration::from_secs(5))?;
    Ok(runs)
}

/// Letters of runs that ended by intent, after a compaction by 0.7.0 or
/// 0.7.1. Those versions keep such a run only in their history, and drop
/// what this version recorded after its end: the late success, the clean
/// failure and the discard. Back on this version, each run's letter says
/// its step may have run.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_a_compaction_by_an_older_version_leaves_each_letter_saying_may_have_run() -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let root = TempDir::new("compat-back");
    let built = root.path().join("built");
    let runs = unsettled_runs(&built)?;
    let named: Vec<(RunId, RunStatus)> = runs.iter().map(|r| (*r, RunStatus::Cancelled)).collect();
    let statuses: String = runs.iter().map(|r| format!("{r} Cancelled\n")).collect();
    // As this version left it: one letter, which says the step ran.
    let ours = look(&bins, "new", &built, &named)?;
    assert!(
        ours.starts_with(&format!(
            "{statuses}letters 1\nletter {} EffectUnsettled step \"pay\" ran, and was not undone",
            runs[0]
        )),
        "{ours}"
    );
    for version in ["v070", "v071"] {
        let dir = root.path().join(version);
        copy_dir(&built, &dir)?;
        let exe = bins.join(format!("compat-{version}{}", std::env::consts::EXE_SUFFIX));
        let out = Command::new(&exe).arg("compact").arg(&dir).output()?;
        assert!(
            out.status.success(),
            "{version} compact: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let said = look(&bins, "new", &dir, &named)?;
        println!("this version after a compaction by {version}:\n{said}");
        // A file cut away can stay on the disk for a while: the letters
        // show the compaction (without one, it would still be one letter).
        assert!(
            said.starts_with(&format!("{statuses}letters 3\n")),
            "{said}"
        );
        for run in runs {
            assert!(
                said.contains(&format!(
                    "letter {run} EffectUnsettled step \"pay\" runs at most once and may have run \
                     before its run was cancelled"
                )),
                "{run}: {said}"
            );
        }
    }
    Ok(())
}

/// A run cancelled while it pays, whose payment succeeds while the seat is
/// being released, and whose process ends there: `compat trip`, with a
/// compaction of this version before the end or none. All three agree:
/// this version, 0.7.0 and 0.7.1, opening it next, take the payment made
/// after the cancel as the step done, from the log or from the snapshot
/// alike, release the seat again and then refund the payment, once, with
/// the charge it recorded, and say nothing. Nothing runs the payment again.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_all_three_versions_refund_a_payment_made_while_a_cancelled_run_compensates() -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let exe = |v: &str| bins.join(format!("compat-{v}{}", std::env::consts::EXE_SUFFIX));
    let root = TempDir::new("compat-trip");
    for compact in [false, true] {
        let built = root
            .path()
            .join(if compact { "compacted" } else { "plain" });
        let mut trip = Command::new(exe("new"));
        trip.arg("trip").arg(&built);
        if compact {
            trip.arg("compact");
        }
        let out = trip.output()?;
        assert!(
            out.status.success(),
            "trip: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let run = String::from_utf8(out.stdout)?.trim().to_owned();
        // A compaction cuts the log's head, and says where it starts now.
        assert_eq!(
            built.join("log").join("head").exists(),
            compact,
            "the compaction, or none"
        );
        for version in ["v070", "v071", "new"] {
            let dir = root
                .path()
                .join(format!("{}-{version}", if compact { "c" } else { "p" }));
            copy_dir(&built, &dir)?;
            let out = Command::new(exe(version))
                .arg("untrip")
                .arg(&dir)
                .arg(&run)
                .output()?;
            let said = String::from_utf8(out.stdout)?;
            println!("{version}, compacted {compact}:\n{said}");
            assert!(
                out.status.success(),
                "{version}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            let want =
                format!("{run} Cancelled\npaid 0\nrefunds 1\nrefund of \"charge 42\"\nletters 0\n");
            assert!(
                said.starts_with(&want),
                "{version}, compacted {compact}: {said}"
            );
        }
    }
    Ok(())
}

/// A connected 0.7.0 or 0.7.1 process lists the letters of an engine of
/// this version, and replays them: an `EffectUnsettled` letter comes as
/// `EffectUnknown`, and the refusals, codes it does not know, come back as
/// `Remote` with their text. The connection goes on serving.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_an_older_connected_process_reads_a_refused_replay_and_goes_on() -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let root = TempDir::new("compat-link");
    let file = root.path().join("addr");
    let exe = |v: &str| bins.join(format!("compat-{v}{}", std::env::consts::EXE_SUFFIX));
    let mut server = Command::new(exe("new"))
        .arg("serve")
        .arg(root.path().join("dir"))
        .arg(&file)
        .spawn()?;
    let asked = (|| -> Res<()> {
        wait("the serving engine", || Ok(file.exists()))?;
        let text = std::fs::read_to_string(&file)?;
        let [addr, cancelled, running] = text.split(' ').collect::<Vec<_>>()[..] else {
            return Err(format!("{text:?}").into());
        };
        for v in ["v070", "v071", "new"] {
            let out = Command::new(exe(v))
                .args(["ask", addr, cancelled, running])
                .output()?;
            let said = String::from_utf8(out.stdout)?;
            println!("{v}:\n{said}{}", String::from_utf8_lossy(&out.stderr));
            assert!(out.status.success(), "{v}");
            assert!(said.starts_with("letters 2\n"), "{v}: {said}");
            assert!(said.ends_with("letters again 2\n"), "{v}: {said}");
            assert!(
                said.contains(&format!("letter {cancelled} EffectUnknown")),
                "{v}: {said}"
            );
            let (ended, still) = if v == "new" {
                (
                    format!("replay {cancelled} EndedByIntent {{"),
                    "step: \"hang\", worker: \"worker ".to_owned(),
                )
            } else {
                (
                    format!(
                        "replay {cancelled} Remote {{ code: 19, reason: \"run {cancelled} ended by intent"
                    ),
                    format!(
                        "replay {running} Remote {{ code: 18, reason: \"step \\\"hang\\\" of run {running} \
                         may still be running on worker "
                    ),
                )
            };
            assert!(said.contains(&ended), "{v}: {said}");
            assert!(said.contains(&still), "{v}: {said}");
            // This version reads the worker back from the sentence, and
            // keeps nothing of the rest.
            if v == "new" {
                assert!(!said.contains("may still be running"), "{said}");
            }
        }
        Ok(())
    })();
    std::fs::write(root.path().join("addr.done"), b"")?;
    let ended = server.wait()?;
    asked?;
    assert!(ended.success());
    Ok(())
}
