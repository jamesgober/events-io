//! An open with no head marker: the file in a log directory that says
//! where the log starts once a compaction has cut its front away.
//!
//! - With the log's first segment still there, the open reads the log from
//!   its first segment, finds the last complete snapshot, and replays from
//!   it, as the open with the marker does: the records before it are read
//!   and passed over, never applied. Both opens start at the same snapshot
//!   and apply the same entries, and the engine comes to the state it had:
//!   every run as it stood, the dead letters, an at-most-once step that a
//!   replay ran once, and the newest version of each pipeline. There is no
//!   log with a marker and no complete snapshot after its start: the head
//!   is cut only at the start of a complete snapshot.
//! - With the first segments gone, where the log starts is lost: the open
//!   refuses the directory, says why, and changes nothing in it. A standby
//!   open records the term it took, as any standby open does first.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use super::*;
use crate::{ledger::tests::TempDir, pipeline::Step};

type Res<T> = Result<T, Box<dyn std::error::Error>>;

/// Waits up to 20 s for `cond`.
fn wait(what: &str, mut cond: impl FnMut() -> Res<bool>) -> Res<()> {
    let until = Instant::now() + Duration::from_secs(20);
    while !cond()? {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

fn open(dir: &Path, standby: bool) -> Result<Engine, OpenError> {
    Engine::builder()
        .dir(dir)
        .standby(standby)
        .workers(2)
        .build()
}

/// The handlers, with how often `pay` ran: its first attempt does not know
/// whether it paid.
fn handlers(engine: &Engine) -> Res<Arc<AtomicU32>> {
    let paid = Arc::new(AtomicU32::new(0));
    let p = Arc::clone(&paid);
    engine.handler("pay", move |_| {
        if p.fetch_add(1, SeqCst) == 0 {
            Err(StepError::unknown("the bank did not answer"))
        } else {
            Ok(())
        }
    })?;
    engine.handler("h", |_| Ok(()))?;
    engine.handler("h2", |_| Ok(()))?;
    engine.handler("bad", |_| Err(StepError::permanent("refused")))?;
    Ok(paid)
}

/// How each run stands, and the dead letters.
type State = (BTreeMap<RunId, String>, Vec<DeadLetter>);

fn state(engine: &Engine, runs: &[RunId]) -> Res<State> {
    let mut out = BTreeMap::new();
    for run in runs {
        let d = engine.monitor().run(*run)?.ok_or("a run is missing")?;
        let steps: Vec<String> = d
            .steps
            .iter()
            .map(|s| format!("{}:{:?}:{}", s.name, s.state, s.attempts))
            .collect();
        out.insert(
            *run,
            format!(
                "{} v{} {:?} {}",
                d.pipeline,
                d.version,
                d.status,
                steps.join(" ")
            ),
        );
    }
    Ok((out, engine.dead_letters().list()?))
}

/// The head markers of the log directories under `dir`.
fn markers(dir: &Path) -> Res<Vec<PathBuf>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let head = e.path().join("head");
        if e.file_type()?.is_dir()
            && e.file_name().to_string_lossy().starts_with("log")
            && head.exists()
        {
            out.push(head);
        }
    }
    Ok(out)
}

/// The name of the first segment file in the log directory of head marker
/// `head`.
fn first_segment(head: &Path) -> Res<String> {
    let log = head.parent().ok_or("no log directory")?;
    Ok(std::fs::read_dir(log)?
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with('0'))
        .min()
        .ok_or("no segment")?)
}

/// Copies directory `from` to `to`.
fn copy_dir(from: &Path, to: &Path) -> Res<()> {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        let dest = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            copy_dir(&e.path(), &dest)?;
        } else {
            std::fs::copy(e.path(), dest)?;
        }
    }
    Ok(())
}

/// Where the replay of an open of a copy of `dir` started, and how many
/// entries it applied.
fn replayed(dir: &Path, copy: &Path, standby: bool) -> Res<(Option<u64>, u64)> {
    copy_dir(dir, copy)?;
    let cfg = crate::ledger::LedgerConfig::default();
    let mut apply = |_: &Entry<'_>| Ok(());
    let (ledger, found) = if standby {
        crate::ledger::Ledger::open_dir_standby(
            copy,
            cfg,
            None,
            crate::ledger::FailureHook::default(),
            &mut apply,
        )?
    } else {
        crate::ledger::Ledger::open_dir(copy, cfg, &mut apply)?
    };
    drop(ledger);
    Ok((found.snapshot, found.entries))
}

/// Every file under `dir`, with its bytes.
fn files(dir: &Path) -> Res<BTreeMap<PathBuf, Vec<u8>>> {
    let mut out = BTreeMap::new();
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            out.extend(files(&e.path())?);
        } else {
            out.insert(e.path(), std::fs::read(e.path())?);
        }
    }
    Ok(out)
}

/// A life with runs of every kind, a pipeline defined twice, an
/// at-most-once step replayed, and compactions between them, then the
/// state it left; where an open's replay starts with the head markers and
/// without them; and the open after they are gone.
fn reads_from_the_start(standby: bool) -> Res<()> {
    let dir = TempDir::new(if standby {
        "no-head-standby"
    } else {
        "no-head"
    });
    let (before, runs) = {
        let engine = open(dir.path(), standby)?;
        let paid = handlers(&engine)?;
        let v1 = engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
        let mut runs = vec![engine.emit("go", b"one")?.runs[0]];
        engine.pipeline(Pipeline::new("d").on("d.go").step(Step::new("bad")))?;
        engine.pipeline(
            Pipeline::new("m")
                .on("m.go")
                .step(Step::new("pay").effect(Effect::AtMostOnce)),
        )?;
        engine.pipeline(
            Pipeline::new("w")
                .on("w.go")
                .step(Step::delay("later", Duration::from_secs(3600))),
        )?;
        runs.push(engine.emit("d.go", b"")?.runs[0]);
        let paying = engine.emit("m.go", b"")?.runs[0];
        runs.push(paying);
        runs.push(engine.emit("w.go", b"")?.runs[0]);
        wait("the letters", || {
            Ok(engine.dead_letters().list()?.len() == 2)
        })?;
        engine.inner().compact()?;
        // Defined again after the first snapshot, and run on both versions.
        let v2 = engine.pipeline(
            Pipeline::new("p")
                .on("go")
                .step(Step::new("h"))
                .step(Step::new("h2")),
        )?;
        assert_eq!((v1.version, v2.version), (1, 2));
        runs.push(engine.emit("go", b"two")?.runs[0]);
        let letter = engine
            .dead_letters()
            .list()?
            .into_iter()
            .find(|l| l.run == paying)
            .ok_or("no letter for the payment")?;
        assert_eq!(letter.kind, DeadLetterKind::EffectUnknown);
        engine.dead_letters().replay(paying)?;
        wait("the replayed payment", || {
            Ok(engine
                .monitor()
                .run(paying)?
                .is_some_and(|d| d.status == RunStatus::Completed))
        })?;
        assert_eq!(paid.load(SeqCst), 2, "the replay ran the payment once");
        wait("every run to settle", || {
            Ok(engine.monitor().snapshot()?.live_runs == 1)
        })?;
        engine.inner().compact()?;
        runs.push(engine.emit("go", b"three")?.runs[0]);
        wait("the last run", || {
            Ok(engine.monitor().snapshot()?.live_runs == 1)
        })?;
        let before = state(&engine, &runs)?;
        engine.shutdown(Duration::from_secs(5))?;
        (before, runs)
    };
    let heads = markers(dir.path())?;
    assert!(!heads.is_empty(), "the compactions wrote no head marker");
    let kept = TempDir::new("no-head-kept");
    let with = replayed(dir.path(), &kept.path().join("with"), standby)?;
    for h in &heads {
        let first = first_segment(h)?;
        assert!(
            !first
                .trim_start_matches('0')
                .starts_with(|c: char| c.is_ascii_digit()),
            "the first segment is gone: {first}"
        );
        std::fs::remove_file(h)?;
    }
    let without = replayed(dir.path(), &kept.path().join("without"), standby)?;
    println!("with the marker {with:?}, without it {without:?}");
    assert!(
        with.0.is_some(),
        "the open with the marker started at no snapshot"
    );
    assert_eq!(
        without, with,
        "where the replay started, and the entries it applied"
    );
    let engine = open(dir.path(), standby)?;
    let paid = handlers(&engine)?;
    let after = state(&engine, &runs)?;
    assert_eq!(after.0, before.0, "the runs");
    assert_eq!(after.1, before.1, "the dead letters");
    // The newest version stays the newest: a new event runs on it.
    let run = engine.emit("go", b"four")?.runs[0];
    wait("the new run", || {
        Ok(engine
            .monitor()
            .run(run)?
            .is_some_and(|d| d.status == RunStatus::Completed))
    })?;
    assert_eq!(engine.monitor().run(run)?.map(|d| d.version), Some(2));
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(paid.load(SeqCst), 0, "the payment did not run again");
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_an_open_with_no_head_marker_and_the_first_segment_kept_replays_from_the_same_snapshot()
-> Res<()> {
    reads_from_the_start(false)
}

#[test]
fn test_a_standby_open_with_no_head_marker_and_the_first_segment_kept_replays_from_the_same_snapshot()
-> Res<()> {
    reads_from_the_start(true)
}

/// A life whose compactions drop the log's first segments, and the open
/// after its head markers are gone.
fn start_lost(standby: bool) -> Res<()> {
    let dir = TempDir::new(if standby {
        "no-head-gone-standby"
    } else {
        "no-head-gone"
    });
    {
        let engine = Engine::builder()
            .dir(dir.path())
            .standby(standby)
            .workers(2)
            .segment_size(8 * 1024)
            .build()?;
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
        let payload = [b'x'; 1024];
        for _ in 0..3 {
            for _ in 0..40 {
                engine.emit("go", &payload)?;
            }
            wait("the runs", || {
                Ok(engine.monitor().snapshot()?.live_runs == 0)
            })?;
            engine.inner().compact()?;
        }
        engine.shutdown(Duration::from_secs(5))?;
    }
    let heads = markers(dir.path())?;
    assert!(!heads.is_empty(), "the compactions wrote no head marker");
    for h in &heads {
        let first = first_segment(h)?;
        assert!(
            first
                .trim_start_matches('0')
                .starts_with(|c: char| c.is_ascii_digit()),
            "the first segment is still there: {first}"
        );
        std::fs::remove_file(h)?;
    }
    let was = files(dir.path())?;
    let e = match Engine::builder()
        .dir(dir.path())
        .standby(standby)
        .workers(2)
        .segment_size(8 * 1024)
        .build()
    {
        Ok(engine) => {
            engine.shutdown(Duration::from_secs(5))?;
            return Err("the open took a log whose start is lost".into());
        }
        Err(e) => e,
    };
    let said = e.to_string();
    println!("{said}");
    assert!(matches!(e, OpenError::Corrupt { .. }), "{e:?}");
    assert_eq!(
        said,
        format!(
            "the ledger was not opened: the file `head` in the log directory, which says where \
             the log starts, is missing or cannot be read, and the start of the log is gone, so \
             where the log starts is not known. Nothing was changed{}. Restore that file, or the \
             whole ledger directory, from a backup, and do not delete the log's files.",
            if standby {
                ", except that this open had already taken its term in `owner`"
            } else {
                ""
            }
        )
    );
    // A standby open takes the next term before it reads the older logs,
    // so that an engine still writing them stops: the owner file records
    // it. Nothing else changes, and every later open is refused the same.
    let owner = dir.path().join("owner");
    let unchanged = |a: &BTreeMap<PathBuf, Vec<u8>>, b: &BTreeMap<PathBuf, Vec<u8>>| {
        a.iter()
            .chain(b.iter())
            .filter(|(k, _)| !standby || **k != owner)
            .all(|(k, _)| a.get(k) == b.get(k))
    };
    let now = files(dir.path())?;
    assert!(unchanged(&now, &was), "the open changed the directory");
    let again = Engine::builder()
        .dir(dir.path())
        .standby(standby)
        .workers(2)
        .segment_size(8 * 1024)
        .build()
        .err()
        .ok_or("a second open took the log")?;
    assert_eq!(again.to_string(), said);
    assert!(
        unchanged(&files(dir.path())?, &was),
        "a second open changed the directory"
    );
    Ok(())
}

#[test]
fn test_an_open_with_no_head_marker_and_the_first_segments_gone_is_refused_and_changes_nothing()
-> Res<()> {
    start_lost(false)
}

#[test]
fn test_a_standby_open_with_no_head_marker_and_the_first_segments_gone_is_refused_and_changes_nothing()
-> Res<()> {
    start_lost(true)
}
