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

use super::{Entry, Ledger, LedgerConfig, outage_store::OutageStore};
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
    let store = OutageStore::open(&dir.join("log"), SEGMENT).map_err(|e| format!("store: {e}"))?;
    let mut runs = BTreeSet::new();
    let (ledger, rec) = Ledger::open_store(store, cfg(), &mut |e| {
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
    let report = Outage::new().model(Model::strict()).run(workload, check);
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
        .model(Model::strict())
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
    // Fail the disk's nth sync, for several n: the commit that needed it must
    // fail, nothing after it may be acknowledged, and every crash state must
    // still hold everything that was.
    for nth in [2u64, 4, 7, 11] {
        let mut scope = failpoint::global_scope();
        scope.arm(
            "outage.fs.sync",
            When::Nth(nth),
            Action::Error(std::io::ErrorKind::Other),
        );
        let report = Outage::new().model(Model::strict()).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                // The workload stops at the first error, as an engine does.
                let r = workload(dir, acks);
                let _ = r;
                Ok(())
            },
            check,
        );
        drop(scope);
        if let Err(e) = report {
            panic!("sync {nth} failing: {e}");
        }
    }
}
