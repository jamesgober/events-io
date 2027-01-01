//! This version beside 0.7.0 to 0.7.4, for the letter of an
//! at-most-once effect left unsettled by a cancel or a compensation, and
//! for the snapshot that says what is running:
//!
//! - Directories this version writes with records the older versions never
//!   wrote, opened by those versions: whether they ignore the records, or
//!   refuse the directory. Each check builds a directory with ended runs,
//!   keeps a copy as it was, and writes the new records into the other.
//!   Then `compat look` (see tests/compat/compat.rs) of each older version
//!   opens a copy of each: every run must be found as it was, with no dead
//!   letter and nothing live. This version, opening the copy after them,
//!   must find what it finds in a copy no older version opened.
//! - Going back: a directory with such letters compacted by an older
//!   version, then opened by this one; a run cancelled while it pays,
//!   whose payment succeeded while it compensated, finished by each
//!   version: all refund it once, with its charge; and three runs that
//!   compensate, stopped at each point by one version and finished by
//!   another, both ways: each undo ends at most once, and a payment the
//!   directory holds as done is refunded. The older versions run the
//!   undos one at a time, in order, except where that payment succeeded
//!   while the release ran: from this version's snapshot they refund
//!   before the release ends, and from a log it did not compact they
//!   refund while the release runs.
//! - Over a link: an older connected process lists such letters and is
//!   refused their replay.
//!
//! Ignored unless asked for: the CI job `compat` runs them with
//! `EVENTS_IO_COMPAT_BIN` naming the directory of the `compat-v070`,
//! `compat-v071`, `compat-v072`, `compat-v073`, `compat-v074` and `compat-new` binaries.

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
    // 0.7.2 and older know no letter of a run that ended by intent.
    let mut want: String = runs.iter().map(|(r, s)| format!("{r} {s:?}\n")).collect();
    want.push_str("letters 0\nlive 0\n");
    for (name, from) in [("before", &before), ("with", &built)] {
        let dir = root.path().join(format!("new-{name}"));
        copy_dir(from, &dir)?;
        let ours = look(&bins, "new", &dir, &runs)?;
        println!("this version, {name} the records:\n{ours}");
        for version in ["v070", "v071", "v072", "v073", "v074"] {
            let dir = root.path().join(format!("{version}-{name}"));
            copy_dir(from, &dir)?;
            let said = look(&bins, version, &dir, &runs)?;
            println!("{version}, {name} the records:\n{said}");
            let want = if matches!(version, "v073" | "v074") {
                &ours
            } else {
                &want
            };
            assert_eq!(&said, want, "{version}, {name} the records");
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

/// Two dead runs, each with a step beside the one that failed, whose handler
/// hung past its timeout after its run had died: the verdicts are the last
/// records of both. The second one's step runs at most once.
fn dead_runs_with_verdicts(dir: &Path) -> Res<Vec<(RunId, RunStatus)>> {
    let engine = Engine::builder().dir(dir).workers(4).build()?;
    let (entered, go) = (
        Arc::new(AtomicU32::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    {
        let (entered, go) = (Arc::clone(&entered), Arc::clone(&go));
        engine.handler("hang", move |_| {
            entered.fetch_add(1, SeqCst);
            while !go.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Ok(())
        })?;
    }
    engine.handler("z", |_| Ok(()))?;
    {
        let entered = Arc::clone(&entered);
        engine.handler("b", move |ctx| {
            let n = u32::from(ctx.input().first().copied().unwrap_or_default());
            while entered.load(SeqCst) < n {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(StepError::permanent("refused"))
        })?;
    }
    for (name, effect) in [("d", Effect::AtLeastOnce), ("e", Effect::AtMostOnce)] {
        engine.pipeline(
            Pipeline::new(name)
                .on(&format!("{name}.go"))
                .step(Step::new("z"))
                .step(
                    Step::new("hang")
                        .after(["z"])
                        .effect(effect)
                        .timeout(Duration::from_secs(1)),
                )
                .step(Step::new("b").after(["z"])),
        )?;
    }
    let mut runs = Vec::new();
    for (n, topic) in [(1u8, "d.go"), (2, "e.go")] {
        let run = engine.emit(topic, &[n])?.runs[0];
        wait("the death", || {
            Ok(status(&engine, run)? == Some(RunStatus::DeadLettered))
        })?;
        wait("the verdict", || {
            let d = engine.monitor().run(run)?.ok_or("no run")?;
            Ok(d.steps
                .iter()
                .any(|s| s.name == "hang" && s.verdicts == [Verdict::TimedOut]))
        })?;
        runs.push((run, RunStatus::DeadLettered));
    }
    go.store(true, SeqCst);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(runs)
}

/// The verdict on a step of a run already in the dead letters, which no
/// older version records. They open the directory, find both runs in the
/// dead letters and nothing live, and compact it; this version then says of
/// both what it said before.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_older_versions_take_a_verdict_in_a_dead_run() -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let root = TempDir::new("compat-dead-verdict");
    let built = root.path().join("built");
    let runs = dead_runs_with_verdicts(&built)?;
    let statuses: String = runs.iter().map(|(r, s)| format!("{r} {s:?}\n")).collect();
    let copy = root.path().join("new");
    copy_dir(&built, &copy)?;
    let ours = look(&bins, "new", &copy, &runs)?;
    println!("this version:\n{ours}");
    assert!(ours.contains("step \"hang\" runs at most once and may have run"));
    for version in ["v070", "v071", "v072", "v073", "v074"] {
        for compact in [false, true] {
            let what = format!("{version}, compact {compact}");
            let mut tries = 0;
            let (dir, said) = loop {
                tries += 1;
                let dir = root.path().join(format!("{version}-{compact}-{tries}"));
                copy_dir(&built, &dir)?;
                if compact {
                    let exe =
                        bins.join(format!("compat-{version}{}", std::env::consts::EXE_SUFFIX));
                    let out = Command::new(&exe).arg("compact").arg(&dir).output()?;
                    assert!(
                        out.status.success(),
                        "{what}: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
                match look(&bins, version, &dir, &runs) {
                    Ok(said) => break (dir, said),
                    // 0.7.0 and 0.7.1 refuse about half of the directories
                    // they compacted while events came in, whatever is in
                    // them; 0.7.2 fixed it. This version opens them, and the
                    // old one gets another try.
                    Err(e)
                        if compact
                            && matches!(version, "v070" | "v071")
                            && tries < 40
                            && e.to_string().contains("names a pipeline version") =>
                    {
                        assert_eq!(look(&bins, "new", &dir, &runs)?, ours, "{what}");
                    }
                    Err(e) => return Err(e),
                }
            };
            println!("{what}:\n{said}");
            assert!(
                said.starts_with(&format!("{statuses}letters 2\n")),
                "{said}"
            );
            assert!(said.ends_with("live 0\n"), "{said}");
            let again = look(&bins, "new", &dir, &runs)?;
            assert_eq!(again, ours, "this version after {what}");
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

/// Letters of runs that ended by intent, after a compaction by an older
/// version. 0.7.2 and older keep such a run only in their history, and drop
/// what this version recorded after its end: the late success, the clean
/// failure and the discard. Back on this version, each run's letter says
/// its step may have run. 0.7.3 and later keep all of it.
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
    for version in ["v070", "v071", "v072", "v073", "v074"] {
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
        if matches!(version, "v073" | "v074") {
            assert_eq!(said, ours);
            continue;
        }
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
/// compaction of this version before the end or none. All agree: this
/// version, and 0.7.0 to 0.7.4, opening it next, take the payment made
/// after the cancel as the step done, from the log or from the snapshot
/// alike, release the seat again and then refund the payment, once, with
/// the charge it recorded, and say nothing. Nothing runs the payment again.
#[test]
#[ignore = "needs the compat binaries: see the module doc"]
fn compat_every_version_refunds_a_payment_made_while_a_cancelled_run_compensates() -> Res<()> {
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
        for version in ["v070", "v071", "v072", "v073", "v074", "new"] {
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

/// A connected process of an older version lists the letters of an engine of
/// this version, and replays them: an `EffectUnsettled` letter comes as
/// `EffectUnknown`, and the refusals, codes that 0.7.2 and older do not know,
/// come back there as `Remote` with their text. The connection goes on
/// serving.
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
        for v in ["v070", "v071", "v072", "v073", "v074", "new"] {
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
            let knows = matches!(v, "v073" | "v074" | "new");
            let (ended, still) = if knows {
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
            // These read the worker back from the sentence, and keep nothing
            // of the rest.
            if knows {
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

/// The points `compat back` stops a run of each kind at (as in
/// tests/compat/compat.rs).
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

/// The undo steps of each kind of run, in the order this version runs
/// them: the reverse of the order their steps completed in, with the
/// refund of a payment that succeeded while the run compensated after the
/// release already running.
fn back_order(kind: &str) -> &'static [&'static str] {
    match kind {
        "fail" => &["ub", "ua"],
        "cancel" => &["uy", "ux"],
        _ => &["release", "refund"],
    }
}

/// What one version finishing a directory another left came to.
struct Back {
    /// The breaks of the rules that hold for every version.
    broken: Vec<String>,
    /// Whether the undos ran in order, and one at a time.
    in_order: bool,
    alone: bool,
    /// The undos that ended, in order: in the writer, then the reader.
    ended: Vec<String>,
}

/// Judges a run `writer` left in `dir` and `reader` then finished, saying
/// `said`. Judged only on what the directory held when the reader opened
/// it (`DIR.held`: each step's state, as the writer applied it after its
/// record was written) and on the undos that ended: those whose handler
/// returned in the writer (`DIR.ended`) or in the reader. Not on starts: a
/// handler that starts again after a process ended is what at least once
/// means.
fn judge(kind: &str, dir: &Path, said: &str) -> Res<Back> {
    let with = |ext: &str| PathBuf::from(format!("{}.{ext}", dir.display()));
    let held = std::fs::read_to_string(with("held"))?;
    let writer = std::fs::read_to_string(with("ended"))?;
    let order = back_order(kind);
    let undo = |l: &str| -> Option<String> {
        let name = l.strip_suffix(" end")?;
        order.contains(&name).then(|| name.to_string())
    };
    let mut ended: Vec<String> = writer.lines().filter_map(undo).collect();
    let mut broken = Vec::new();
    let mut running: Vec<&str> = Vec::new();
    let mut alone = true;
    for l in said.lines() {
        if let Some(name) = l.strip_suffix(" start") {
            if order.contains(&name) {
                running.push(name);
                alone &= running.len() == 1;
            }
        } else if let Some(name) = undo(l) {
            running.retain(|r| *r != name);
            ended.push(name);
        }
    }
    for u in order {
        let n = ended.iter().filter(|e| e == u).count();
        if n > 1 {
            broken.push(format!("{u} ended {n} times"));
        }
    }
    if held.lines().any(|l| l == "pay Done") && !ended.iter().any(|e| e == "refund") {
        broken.push("the payment the directory holds as done was never refunded".into());
    }
    // A run that ended in the writer is gone from a directory it compacted,
    // since it keeps no history: the writer no longer held it either.
    let gone = match held.lines().next() {
        None => true,
        Some(l) => ["Completed", "Compensated", "Cancelled"]
            .iter()
            .any(|s| l == format!("status {s}")),
    };
    if !said.lines().any(|l| l.starts_with("status Some(")) && !gone {
        broken.push("the run is not found".into());
    }
    let place = |e: &String| order.iter().position(|o| *o == e.as_str());
    let in_order = ended.windows(2).all(|w| place(&w[0]) < place(&w[1]));
    Ok(Back {
        broken,
        in_order,
        alone,
        ended,
    })
}

/// Going back and forth at every point of three runs that compensate: one
/// that fails for good while another step still runs, one cancelled, and
/// one cancelled while its at-most-once payment runs, which succeeds while
/// the seat is released (`compat back`, tests/compat/compat.rs). The run is
/// held at each point between its records that a handler can hold it at,
/// the log compacted there or not, and the process ended with no stop.
/// Records written together, in one unit, cannot be parted, and neither
/// can records with no handler running between them. Then another version
/// finishes it (`compat finish-back`): each older version a directory this
/// one left, and this one a directory each older version left, compacted.
///
/// Judged only on what the directory held when the reader opened it, and
/// on the undos that ended, in the writer or the reader (see [`judge`]):
/// every undo ends at most once, no refund twice, and a payment the
/// directory holds as done is refunded. A version that makes the payment
/// late itself goes by its own rules: 0.7.2 and older drop that result, so
/// their run ends with no refund, and the point after it is never reached.
/// Order and overlap are counted for every reader, and fail only this
/// version as the reader: two undos at once always, and a wrong order where
/// this version compacted.
#[test]
#[ignore = "needs the compat binaries: EVENTS_IO_COMPAT_BIN"]
fn compat_going_back_and_forth_at_every_point_of_a_compensating_run_undoes_each_step_once()
-> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let exe = |v: &str| bins.join(format!("compat-{v}{}", std::env::consts::EXE_SUFFIX));
    let root = TempDir::new("compat-back");
    let with = |dir: &Path, ext: &str| PathBuf::from(format!("{}.{ext}", dir.display()));
    // Each directory a writer leaves, with the versions that finish it:
    // this version's, compacted at the point or not, by each older version
    // and this one; each older version's, compacted at the point, by this
    // one.
    let olds = ["v070", "v071", "v072", "v073", "v074"];
    let mut writes = Vec::new();
    for (kind, points) in BACK_POINTS {
        for point in *points {
            for how in ["compact", "plain"] {
                writes.push((
                    *kind,
                    *point,
                    "new",
                    how,
                    vec!["v070", "v071", "v072", "v073", "v074", "new"],
                ));
            }
            for old in olds {
                writes.push((*kind, *point, old, "compact", vec!["new"]));
            }
        }
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let lines = crate::locks::Mutex::new(Vec::<(String, Res2)>::new());
    type Res2 = Result<(Back, String), String>;
    std::thread::scope(|s| {
        for _ in 0..6 {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, SeqCst);
                    let Some((kind, point, writer, how, readers)) = writes.get(i) else {
                        return;
                    };
                    let name = format!("{kind}-{point}-{writer}-{how}");
                    let built = root.path().join(&name);
                    let wrote = Command::new(exe(writer))
                        .arg("back")
                        .arg(&built)
                        .args([kind, point, how])
                        .output();
                    let left = match wrote {
                        Err(e) => Err(e.to_string()),
                        Ok(out) if out.status.code() == Some(3) => Err(format!(
                            "skipped: {}",
                            String::from_utf8_lossy(&out.stdout).trim()
                        )),
                        Ok(out) if out.status.success() || !with(&built, "held").exists() => Err(
                            format!("did not stop: {}", String::from_utf8_lossy(&out.stderr)),
                        ),
                        Ok(_) if *how == "compact" && !built.join("log").join("head").exists() => {
                            Err("not compacted".into())
                        }
                        Ok(_) => Ok(()),
                    };
                    for reader in readers {
                        let case = format!("{kind} {point}, {how} by {writer}, then {reader}");
                        let got = left.clone().and_then(|()| {
                            let dir = root.path().join(format!("{name}-{reader}"));
                            copy_dir(&built, &dir).map_err(|e| e.to_string())?;
                            for ext in ["run", "held", "ended"] {
                                std::fs::copy(with(&built, ext), with(&dir, ext))
                                    .map_err(|e| e.to_string())?;
                            }
                            let out = Command::new(exe(reader))
                                .arg("finish-back")
                                .arg(&dir)
                                .output()
                                .map_err(|e| e.to_string())?;
                            let said = String::from_utf8_lossy(&out.stdout).into_owned();
                            if !out.status.success() {
                                return Err(format!(
                                    "{said}{}",
                                    String::from_utf8_lossy(&out.stderr)
                                ));
                            }
                            let back = judge(kind, &dir, &said).map_err(|e| e.to_string())?;
                            Ok((back, said))
                        });
                        lines
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push((case, got));
                    }
                }
            });
        }
    });
    let mut lines = lines
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    lines.sort_by(|a, b| a.0.cmp(&b.0));
    let mut failed = Vec::new();
    // Order and overlap, counted by reader.
    let mut counts = std::collections::BTreeMap::<String, [u32; 4]>::new();
    for (case, got) in &lines {
        let (back, said) = match got {
            Ok(b) => b,
            Err(e) if e.starts_with("skipped: unreachable") => {
                println!("{case}: {e}");
                continue;
            }
            Err(e) => {
                failed.push(format!("{case}: {e}"));
                continue;
            }
        };
        let reader = case.rsplit(' ').next().unwrap_or_default().to_string();
        let by_new = case.contains("compact by new");
        let c = counts
            .entry(format!(
                "{reader} reading {}",
                if case.contains("by new") {
                    "new"
                } else {
                    "older"
                }
            ))
            .or_default();
        c[0] += 1;
        c[1] += u32::from(back.in_order);
        c[2] += u32::from(back.alone);
        c[3] += u32::from(!back.ended.is_empty());
        let mut why = back.broken.clone();
        if reader == "new" && !back.alone {
            why.push("two undos at once".into());
        }
        if reader == "new" && by_new && !back.in_order {
            why.push("undos out of order".into());
        }
        println!(
            "{case}: ended {:?}, {}, {}{}",
            back.ended,
            if back.in_order {
                "in order"
            } else {
                "OUT OF ORDER"
            },
            if back.alone {
                "one at a time"
            } else {
                "TWO AT ONCE"
            },
            if why.is_empty() {
                String::new()
            } else {
                format!(", BROKEN: {why:?}")
            }
        );
        if !why.is_empty() {
            failed.push(format!("{case}: {why:?}\n{said}"));
        }
    }
    for (who, [n, in_order, alone, undid]) in &counts {
        println!("{who}: {n} runs, {undid} with undos, {in_order} in order, {alone} one at a time");
    }
    assert!(
        failed.is_empty(),
        "{} cases broke a rule:\n{}",
        failed.len(),
        failed.join("\n")
    );
    Ok(())
}

/// What one life of a chain did: the version, what it printed, and whether
/// it ended as it should.
type Life = (String, Result<String, String>);

/// Runs `version`'s compat program in `mode` on `dir`.
fn life(exe: &dyn Fn(&str) -> PathBuf, version: &str, mode: &str, dir: &Path) -> Life {
    let out = Command::new(exe(version)).arg(mode).arg(dir).output();
    let got = match out {
        Err(e) => Err(e.to_string()),
        Ok(out) => {
            let said = String::from_utf8_lossy(&out.stdout).into_owned();
            if out.status.success() {
                Ok(said)
            } else {
                Err(format!("{said}{}", String::from_utf8_lossy(&out.stderr)))
            }
        }
    };
    (version.to_owned(), got)
}

/// The undos a `hop` life started: it ends none, so two are two at once.
fn hop_undos(kind: &str, said: &str) -> Vec<String> {
    said.lines()
        .filter_map(|l| l.strip_suffix(" start"))
        .filter(|n| back_order(kind).contains(n))
        .map(str::to_owned)
        .collect()
}

/// Lives of an older version and this one in turn, on the three runs that
/// compensate of the going-back check, held at every point the first life
/// reaches, compacted there or not: an older version, this one, the same
/// older version, and this one again; and this one, an older version, and
/// this one again. The lives between the first and the last start what
/// their open starts and end nothing (`compat hop`): 0.7.2 then starts two
/// undos at once where one ran when the process ended, and its log holds a
/// start of each. Judged as the going-back check judges (see [`judge`]),
/// plus: with this version as the reader, never two undos at once, in the
/// life between as in the last.
#[test]
#[ignore = "needs the compat binaries: EVENTS_IO_COMPAT_BIN"]
fn compat_lives_of_an_older_version_and_this_one_in_turn_never_run_two_undos_at_once() -> Res<()> {
    let bins = PathBuf::from(std::env::var_os("EVENTS_IO_COMPAT_BIN").ok_or(
        "set EVENTS_IO_COMPAT_BIN to the directory of the compat binaries (tests/compat)",
    )?);
    let exe = |v: &str| bins.join(format!("compat-{v}{}", std::env::consts::EXE_SUFFIX));
    let root = TempDir::new("compat-turns");
    let with = |dir: &Path, ext: &str| PathBuf::from(format!("{}.{ext}", dir.display()));
    // The first life (kind, point, version, compacted or not), then the
    // lives that follow it, on a copy each.
    type First<'a> = (&'a str, &'a str, &'a str, &'a str);
    let mut writes: Vec<(First<'_>, Vec<Vec<&str>>)> = Vec::new();
    for (kind, points) in BACK_POINTS {
        for point in *points {
            for how in ["compact", "plain"] {
                for old in ["v070", "v071", "v072", "v073", "v074"] {
                    writes.push(((*kind, *point, old, how), vec![vec!["new", old, "new"]]));
                }
                writes.push((
                    (*kind, *point, "new", how),
                    vec![
                        vec!["v070", "new"],
                        vec!["v071", "new"],
                        vec!["v072", "new"],
                        vec!["v073", "new"],
                        vec!["v074", "new"],
                    ],
                ));
            }
        }
    }
    type Case = (String, Result<(Back, Vec<Life>), String>);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let cases = crate::locks::Mutex::new(Vec::<Case>::new());
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, SeqCst);
                    let Some(((kind, point, first, how), chains)) = writes.get(i) else {
                        return;
                    };
                    let name = format!("{kind}-{point}-{first}-{how}");
                    let built = root.path().join(&name);
                    let wrote = Command::new(exe(first))
                        .arg("back")
                        .arg(&built)
                        .args([kind, point, how])
                        .output();
                    let left = match wrote {
                        Err(e) => Err(e.to_string()),
                        Ok(out) if out.status.code() == Some(3) => Err(format!(
                            "skipped: {}",
                            String::from_utf8_lossy(&out.stdout).trim()
                        )),
                        Ok(out) if out.status.success() || !with(&built, "held").exists() => Err(
                            format!("did not stop: {}", String::from_utf8_lossy(&out.stderr)),
                        ),
                        Ok(_) if *how == "compact" && !built.join("log").join("head").exists() => {
                            Err("not compacted".into())
                        }
                        Ok(_) => Ok(()),
                    };
                    for chain in chains {
                        let case = format!(
                            "{kind} {point}, {how} by {first}, then {}",
                            chain.join(", ")
                        );
                        let got = left.clone().and_then(|()| {
                            let dir = root.path().join(format!("{name}-{}", chain.join("-")));
                            copy_dir(&built, &dir).map_err(|e| e.to_string())?;
                            for ext in ["run", "held", "ended"] {
                                std::fs::copy(with(&built, ext), with(&dir, ext))
                                    .map_err(|e| e.to_string())?;
                            }
                            let mut lives = Vec::new();
                            let (last, between) = chain.split_last().ok_or("no reader")?;
                            for v in between {
                                let l = life(&exe, v, "hop", &dir);
                                if let Err(e) = &l.1 {
                                    return Err(format!("{v} hop: {e}"));
                                }
                                lives.push(l);
                            }
                            let (_, said) = life(&exe, "new", "finish-back", &dir);
                            let said = said?;
                            let back = judge(kind, &dir, &said).map_err(|e| e.to_string())?;
                            debug_assert_eq!(*last, "new");
                            lives.push(("new".to_owned(), Ok(said)));
                            Ok((back, lives))
                        });
                        cases
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push((case, got));
                    }
                }
            });
        }
    });
    let mut cases = cases
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    cases.sort_by(|a, b| a.0.cmp(&b.0));
    let mut failed = Vec::new();
    let (mut judged, mut skipped) = (0, 0);
    for (case, got) in &cases {
        let (back, lives) = match got {
            Ok(b) => b,
            Err(e) if e.starts_with("skipped: unreachable") => {
                skipped += 1;
                continue;
            }
            Err(e) => {
                failed.push(format!("{case}: {e}"));
                continue;
            }
        };
        judged += 1;
        let kind = case.split(' ').next().unwrap_or_default();
        let mut why = back.broken.clone();
        if !back.alone {
            why.push("two undos at once in the last life".into());
        }
        for (i, (v, said)) in lives.iter().enumerate() {
            let Ok(said) = said else { continue };
            if v == "new" && i + 1 < lives.len() && hop_undos(kind, said).len() > 1 {
                why.push(format!("two undos at once in life {}", i + 2));
            }
        }
        let started: Vec<String> = lives
            .iter()
            .take(lives.len().saturating_sub(1))
            .map(|(v, s)| {
                format!(
                    "{v} started {:?}",
                    s.as_deref().map(|s| hop_undos(kind, s)).unwrap_or_default()
                )
            })
            .collect();
        println!(
            "{case}: {}; ended {:?}{}",
            started.join(", "),
            back.ended,
            if why.is_empty() {
                String::new()
            } else {
                format!(", BROKEN: {why:?}")
            }
        );
        if !why.is_empty() {
            let said = lives
                .last()
                .and_then(|(_, s)| s.as_ref().ok())
                .cloned()
                .unwrap_or_default();
            failed.push(format!("{case}: {why:?}\n{said}"));
        }
    }
    println!("{judged} chains judged, {skipped} points never reached");
    assert!(
        failed.is_empty(),
        "{} cases broke a rule:\n{}",
        failed.len(),
        failed.join("\n")
    );
    Ok(())
}
