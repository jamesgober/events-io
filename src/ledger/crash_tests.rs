//! The ledger's crash suite: power cut at every operation of a workload, with
//! the outage kit's in-process disk, and a second cut during the recovery that
//! reopening does. Run with `RUSTFLAGS="--cfg outage" cargo test --lib crash`.
//!
//! What is checked on every crash state (DIRECTIVES section 4, Ledger):
//! - every entry acknowledged as durable is replayed;
//! - nothing is replayed that was never submitted;
//! - the reopened ledger's epoch is above every epoch acknowledged, so its
//!   tokens are above every token handed out before the crash;
//! - a snapshot interrupted anywhere recovers to a state that holds every
//!   acknowledged entry.

use std::{collections::BTreeSet, path::Path};

use outage::{
    Acks, Budget, Model, Outage,
    failpoint::{self, Action, When},
};

use super::{Entry, Ledger, LedgerConfig};
use crate::id::{EventId, RunId};

/// What the workload acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ack {
    /// The entry for run `n` is durable.
    Run(u8),
    /// The ledger opened in this epoch.
    Epoch(u32),
    /// This token was handed out.
    Token(u64),
}

const SEGMENT: u64 = 256;

/// The failpoint test arms a process-wide point, which would count the syncs
/// of crash tests running beside it; every crash test takes this lock.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(crate) fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The disk model for the code path wal-db was built with. On Unix a new or
/// renamed file is durable once its directory is flushed, and wal-db flushes
/// it: the strict rule. On Windows no directory can be flushed, and a name
/// change is durable with the next flush of the file: the ordered rule.
/// `--cfg windows_path` builds wal-db's Windows path on a Unix host.
pub(crate) fn model() -> Model {
    #[cfg(any(windows, windows_path))]
    let m = Model::ordered();
    #[cfg(not(any(windows, windows_path)))]
    let m = Model::strict();
    m
}

/// The syncs a failed-sync test fails: about `runs` of the `total` the
/// workload makes, spread evenly from the first.
pub(crate) fn sync_points(total: u64, runs: u64) -> impl Iterator<Item = u64> {
    let step = usize::try_from((total / runs.max(1)).max(1)).unwrap_or(usize::MAX);
    (1..=total).step_by(step)
}

fn cfg() -> LedgerConfig {
    LedgerConfig {
        segment_size: SEGMENT,
        max_record: 1024,
        pending_limit: 4096,
    }
}

fn run_started(n: u8) -> Entry<'static> {
    Entry::RunStarted {
        run: RunId::from_bytes([n; 16]),
        at_ms: u64::from(n),
        pipeline: "pipeline",
        version: 1,
        event: EventId::from_bytes([n; 16]),
    }
}

fn open(dir: &Path) -> Result<(Ledger, super::Recovered, BTreeSet<u8>), String> {
    let mut runs = BTreeSet::new();
    let (ledger, rec) = Ledger::open_dir(dir, cfg(), &mut |e| {
        if let Entry::RunStarted { run, .. } = e {
            runs.insert(run.to_bytes()[0]);
        }
        Ok(())
    })
    .map_err(|e| format!("open: {e}"))?;
    Ok((ledger, rec, runs))
}

/// Appends, a snapshot with compaction, more appends: every step boundary of
/// the ledger.
fn workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
    let (ledger, rec, _) = open(dir)?;
    acks.push(Ack::Epoch(rec.epoch));
    let t = ledger.next_token().map_err(|e| e.to_string())?;
    acks.push(Ack::Token(t.get()));

    for n in 0..4 {
        ledger
            .commit(&[run_started(n)])
            .map_err(|e| e.to_string())?;
        acks.push(Ack::Run(n));
    }
    // Submitted and never waited on: may or may not survive.
    ledger
        .submit(&[run_started(100), run_started(101)])
        .map_err(|e| e.to_string())?;
    // A batch of two in one commit.
    ledger
        .commit(&[run_started(4), run_started(5)])
        .map_err(|e| e.to_string())?;
    acks.push(Ack::Run(4));
    acks.push(Ack::Run(5));

    // Compaction: restate every live run, then cut the head.
    let snap = ledger.begin_snapshot().map_err(|e| e.to_string())?;
    let live: Vec<Entry<'_>> = [0, 1, 2, 3, 4, 5, 100, 101]
        .into_iter()
        .map(run_started)
        .collect();
    ledger.commit(&live).map_err(|e| e.to_string())?;
    snap.finish().map_err(|e| e.to_string())?;

    for n in 6..8 {
        ledger
            .commit(&[run_started(n)])
            .map_err(|e| e.to_string())?;
        acks.push(Ack::Run(n));
    }
    let t = ledger.next_token().map_err(|e| e.to_string())?;
    acks.push(Ack::Token(t.get()));
    ledger.close().map_err(|e| e.to_string())
}

fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
    let (ledger, rec, runs) = open(dir)?;
    for a in acked {
        match a {
            Ack::Run(n) if !runs.contains(n) => {
                return Err(format!("run {n} was acknowledged and is gone"));
            }
            Ack::Epoch(e) if rec.epoch <= *e => {
                return Err(format!(
                    "reopened in epoch {} after epoch {e} was acknowledged",
                    rec.epoch
                ));
            }
            _ => {}
        }
    }
    // A unit is one record: its entries survive together or not at all.
    for pair in [[4u8, 5], [100, 101]] {
        if runs.contains(&pair[0]) != runs.contains(&pair[1]) {
            return Err(format!("only part of the unit {pair:?} was replayed"));
        }
    }
    let submitted: BTreeSet<u8> = (0..8).chain([100, 101]).collect();
    if let Some(n) = runs.iter().find(|n| !submitted.contains(n)) {
        return Err(format!("run {n} was replayed but never submitted"));
    }
    let next = ledger.next_token().map_err(|e| e.to_string())?;
    for a in acked {
        if let Ack::Token(t) = a
            && next.get() <= *t
        {
            return Err(format!(
                "token {:x} after reopen is not above token {t:x} handed out before",
                next.get()
            ));
        }
    }
    ledger.close().map_err(|e| e.to_string())
}

#[test]
fn test_crash_ledger_every_state_keeps_every_acknowledged_entry() {
    let _serial = serial();
    let report = Outage::new().model(model()).run(workload, check);
    match report {
        Ok(r) => {
            println!("{r}");
            assert!(r.states_checked > 50, "{r}");
        }
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn test_crash_ledger_ordered_names_model_keeps_every_acknowledged_entry() {
    let _serial = serial();
    // The rule for code that cannot sync a directory (std on Windows).
    let report = Outage::new()
        .model(Model::ordered())
        .seed(3)
        .run(workload, check);
    if let Err(e) = report {
        panic!("{e}");
    }
}

#[test]
fn test_crash_ledger_small_workload_every_state_exhaustively() {
    let _serial = serial();
    fn small(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let (ledger, rec, _) = open(dir)?;
        acks.push(Ack::Epoch(rec.epoch));
        ledger
            .commit(&[run_started(0)])
            .map_err(|e| e.to_string())?;
        acks.push(Ack::Run(0));
        let snap = ledger.begin_snapshot().map_err(|e| e.to_string())?;
        ledger
            .commit(&[run_started(0)])
            .map_err(|e| e.to_string())?;
        snap.finish().map_err(|e| e.to_string())?;
        ledger
            .commit(&[run_started(1)])
            .map_err(|e| e.to_string())?;
        acks.push(Ack::Run(1));
        ledger.close().map_err(|e| e.to_string())
    }
    let report = Outage::new()
        .model(model())
        .budget(Budget::exhaustive())
        .recovery(Budget::new(32, 50_000))
        .run(small, check);
    if let Err(e) = report {
        panic!("{e}");
    }
}

#[test]
fn test_crash_ledger_failed_sync_is_never_acknowledged() {
    let _serial = serial();
    // The workload's syncs, counted on a run with none failing. How many
    // there are, and how many belong to the open before the first
    // acknowledgement, depends on the platform's code path in wal-db.
    let count = std::cell::Cell::new(0u64);
    let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
        |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
            let mut scope = failpoint::global_scope();
            scope.arm(
                "outage.fs.sync",
                When::Nth(u64::MAX),
                Action::Error(std::io::ErrorKind::Other),
            );
            let r = workload(dir, acks);
            count.set(scope.hits("outage.fs.sync"));
            r
        },
        |_dir, _acks: &[Ack]| Ok::<(), String>(()),
    );
    let total = count.get();
    assert!(total > 0, "the workload made no sync");
    let mut checked = 0u64;
    let mut tried = 0u64;
    let mut unreached = 0u64;
    for nth in sync_points(total, u64::MAX) {
        tried += 1;
        let fired = std::cell::Cell::new(false);
        let report = Outage::new().model(model()).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                // Armed for the workload only: the checks reopen the ledger,
                // whose committer thread would otherwise count and fail
                // syncs of its own.
                let mut scope = failpoint::global_scope();
                scope.arm(
                    "outage.fs.sync",
                    When::Nth(nth),
                    Action::Error(std::io::ErrorKind::Other),
                );
                // The workload stops at the first error, as an engine does.
                let _ = workload(dir, acks);
                fired.set(scope.hits("outage.fs.sync") >= nth);
                Ok(())
            },
            check,
        );
        // The count is not fixed: the batch submitted without a wait is
        // synced on its own or with the commit after it, as the committer's
        // timing falls. A run with one sync fewer never reaches the last.
        if !fired.get() {
            unreached += 1;
            continue;
        }
        match report {
            Ok(_) => checked += 1,
            // Nothing was acknowledged before the failed sync (a sync of the
            // open, or of the first writes), so there is nothing to check.
            // Which writes the first syncs carry depends on how the group
            // commits fall, so this can happen at any position, not only
            // before the first one checked; the count below keeps the test
            // from passing on nothing.
            Err(outage::Error::NoAcknowledgement) => {}
            Err(e) => panic!("sync {nth} of {total} failing: {e}"),
        }
    }
    assert!(
        unreached <= 1,
        "{unreached} of {tried} syncs were never reached; at most one may be"
    );
    assert!(
        checked * 2 >= tried,
        "only {checked} of {tried} failed syncs had anything to check"
    );
}
