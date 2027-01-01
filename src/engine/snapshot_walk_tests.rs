//! The walk of a run that failed while another of its steps still ran,
//! across a compaction and a restart. Step `c` fails for good while `b`
//! runs, so the run ends once `b` is done: `b`'s compensation first, then
//! `a`'s, one at a time. A compaction while `b` runs, or while `b`'s
//! compensation runs or waits for its retry, then a death: the next life
//! runs the compensations in that order, never side by side. Before 0.7.3
//! a snapshot did not say `b` was running, so its replay started `a`'s
//! compensation at once and, at the next open, beside `b`'s or before it.
//! Every log a test leaves is also checked by a compaction at every record
//! ([`super::compaction_check`]).
//!
//! Directories 0.7.2 wrote in the same case (`tests/fixtures/v072-walk`,
//! life one only, compacted while `b` ran) show what this version makes of
//! such a snapshot: one compensation at a time, `b`'s first where the log
//! says it started.

use crate::locks::Mutex;
use std::{
    sync::{
        Arc, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

use super::{
    alone_tests::{Hang, R, Res, kill, wait_for},
    *,
};
use crate::{Retry, ledger::tests::TempDir, pipeline::Step};

/// Where the first life is when the compaction comes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Compaction {
    None,
    /// `b` still runs; the run waits for it.
    WhileBRuns,
    /// `b` is done and its compensation runs.
    WhileItsUndoRuns,
    /// `b`'s compensation failed and waits for its retry.
    WhileItsUndoWaits,
}

/// How `b`'s compensation stands when the first life dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AtDeath {
    Running,
    WaitingForItsRetry,
}

#[derive(Clone, Default)]
struct Steps {
    b: Hang,
    in_b: Arc<AtomicBool>,
    undo_b: Hang,
    log: Arc<Mutex<Vec<String>>>,
}

impl Steps {
    fn note(&self, s: String) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(s);
    }

    fn log(&self) -> Vec<String> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn has(&self, s: &str) -> bool {
        self.log().iter().any(|l| l == s)
    }
}

/// The handlers of the first life (`first`) or of the next. In the first,
/// `b` holds until let go and `ub` holds, then fails to be tried again in
/// 5 s if `retry`; in the next, each compensation takes 50 ms.
fn handlers(engine: &Engine, first: bool, retry: bool) -> Res<Steps> {
    let s = Steps::default();
    engine.handler("a", |_| Ok(()))?;
    {
        let s = s.clone();
        engine.handler("b", move |_| {
            s.in_b.store(true, SeqCst);
            s.b.wait();
            Ok(())
        })?;
    }
    {
        let s = s.clone();
        engine.handler("c", move |_| {
            wait_for("b", || Ok(s.in_b.load(SeqCst)))
                .map_err(|e| StepError::retry(e.to_string()))?;
            Err(StepError::permanent("no"))
        })?;
    }
    for u in ["ua", "ub"] {
        let s = s.clone();
        engine.handler(u, move |_| {
            s.note(format!("{u} starts"));
            if first && u == "ub" {
                s.undo_b.wait();
                if retry {
                    s.note(format!("{u} fails"));
                    return Err(StepError::retry_after(Duration::from_secs(5), "later"));
                }
            } else {
                std::thread::sleep(Duration::from_millis(50));
            }
            s.note(format!("{u} ends"));
            Ok(())
        })?;
    }
    // `b` is declared first and completes last, so the order the steps
    // completed in is not the order they are declared in.
    let wait = Duration::from_millis(200);
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(
                Step::new("b")
                    .compensate("ub")
                    .timeout(Duration::from_secs(60))
                    .retries(Retry::attempts(5).backoff(wait, wait)),
            )
            .step(
                Step::new("a")
                    .compensate("ua")
                    .retries(Retry::attempts(5).backoff(wait, wait)),
            )
            .step(Step::new("c").after(["a"])),
    )?;
    Ok(s)
}

fn open(dir: &TempDir) -> Res<Engine> {
    Ok(crate::ledger::tests::reopened(|| {
        Engine::builder().dir(dir.path()).workers(4).build()
    })?)
}

fn status(engine: &Engine, run: RunId) -> Res<RunStatus> {
    Ok(engine.monitor().run(run)?.ok_or("no such run")?.status)
}

/// The log of `dir` holds the same state compacted at any record.
pub(super) fn same_compacted_anywhere(dir: &TempDir) -> R {
    let records = crate::ledger::records_of_dir(dir.path())?;
    super::compaction_check::same_compacted(&records, records.len())?;
    Ok(())
}

fn walk(compaction: Compaction, death: AtDeath) -> R {
    let retry = death == AtDeath::WaitingForItsRetry;
    let dir = TempDir::new("snapshot-walk");
    let engine = open(&dir)?;
    let s = handlers(&engine, true, retry)?;
    let run = engine.emit("go", b"")?.runs[0];
    wait_for("the end begun", || {
        Ok(status(&engine, run)? == RunStatus::Compensating)
    })?;
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !s.has("ua starts"),
        "a compensation ran beside b: {:?}",
        s.log()
    );
    if compaction == Compaction::WhileBRuns {
        engine.inner().compact()?;
    }
    s.b.release();
    wait_for("ub", || Ok(s.has("ub starts")))?;
    if compaction == Compaction::WhileItsUndoRuns {
        engine.inner().compact()?;
    }
    if retry {
        s.undo_b.release();
        wait_for("ub's failure", || Ok(s.has("ub fails")))?;
        engine.inner().ledger.commit(&[])?;
        if compaction == Compaction::WhileItsUndoWaits {
            engine.inner().compact()?;
        }
    }
    assert!(!s.has("ua starts"), "{:?}", s.log());
    kill(engine, &[&s.b, &s.undo_b])?;
    let engine = open(&dir)?;
    let next = handlers(&engine, false, retry)?;
    wait_for("the end", || {
        Ok(status(&engine, run)? == RunStatus::Compensated)
    })?;
    let log = next.log();
    assert_eq!(
        log,
        ["ub starts", "ub ends", "ua starts", "ua ends"],
        "{compaction:?}, {death:?}: not one at a time, b's first"
    );
    engine.shutdown(Duration::from_secs(5))?;
    same_compacted_anywhere(&dir)
}

#[test]
fn test_walk_after_a_death_while_the_undo_runs() -> R {
    walk(Compaction::None, AtDeath::Running)
}

#[test]
fn test_walk_after_a_death_while_the_undo_waits_for_its_retry() -> R {
    walk(Compaction::None, AtDeath::WaitingForItsRetry)
}

#[test]
fn test_walk_after_a_compaction_while_a_step_ran_then_a_death_in_the_undo() -> R {
    walk(Compaction::WhileBRuns, AtDeath::Running)
}

#[test]
fn test_walk_after_a_compaction_while_a_step_ran_then_a_death_in_the_undos_retry() -> R {
    walk(Compaction::WhileBRuns, AtDeath::WaitingForItsRetry)
}

#[test]
fn test_walk_after_a_compaction_while_the_undo_runs_then_a_death() -> R {
    walk(Compaction::WhileItsUndoRuns, AtDeath::Running)
}

#[test]
fn test_walk_after_a_compaction_while_the_undo_runs_then_a_death_in_its_retry() -> R {
    walk(Compaction::WhileItsUndoRuns, AtDeath::WaitingForItsRetry)
}

#[test]
fn test_walk_after_a_compaction_while_the_undo_waits_for_its_retry_then_a_death() -> R {
    walk(Compaction::WhileItsUndoWaits, AtDeath::WaitingForItsRetry)
}

/// Opens a copy of the directory 0.7.2 left in `case` and lets the run end.
/// Its snapshot does not say `b` was running; what the log recorded after
/// it does: `b` completed and `ub` started, and failed if `retry`.
fn written_by_0_7_2(case: &str, retry: bool) -> R {
    let from = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/v072-walk")
        .join(case)
        .join("log");
    let dir = TempDir::new("snapshot-walk-v072");
    let log = dir.path().join("log");
    std::fs::create_dir_all(&log)?;
    for f in std::fs::read_dir(&from)? {
        let f = f?;
        std::fs::copy(f.path(), log.join(f.file_name()))?;
    }
    let engine = open(&dir)?;
    engine.handler("junk", |_| Ok(()))?;
    let next = handlers(&engine, false, retry)?;
    let run = engine
        .inner()
        .shards
        .iter()
        .find_map(|sh| {
            lock(sh)
                .live
                .values()
                .find(|r| &*r.spec.name == "p")
                .map(|r| r.id)
        })
        .ok_or("no run of p")?;
    wait_for("the end", || {
        Ok(status(&engine, run)? == RunStatus::Compensated)
    })?;
    assert_eq!(
        next.log(),
        ["ub starts", "ub ends", "ua starts", "ua ends"],
        "{case}: not one at a time, b's first"
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_walk_of_a_snapshot_0_7_2_wrote_then_a_death_in_the_undo() -> R {
    written_by_0_7_2("run", false)
}

#[test]
fn test_walk_of_a_snapshot_0_7_2_wrote_then_a_death_in_the_undos_retry() -> R {
    written_by_0_7_2("retry", true)
}
