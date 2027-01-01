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

use std::{
    collections::BTreeSet,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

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
static SERIAL: crate::locks::Mutex<()> = crate::locks::Mutex::new(());

pub(crate) fn serial() -> crate::locks::MutexGuard<'static, ()> {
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

/// A snapshot whose first record holds the pipeline definitions too, as an
/// engine writes it: large enough that the model's 16-byte blocks tear it
/// at many places. Besides [`check`]: a `SnapshotBegin` replayed comes with
/// every definition of its record, and the head is never cut before the
/// snapshot is complete, so no acknowledged run is lost.
#[test]
fn test_crash_ledger_a_snapshot_begun_with_definitions_is_whole_or_absent() {
    let _serial = serial();
    const SPEC: &[u8] = &[b'd'; 200];
    fn defs() -> Vec<Entry<'static>> {
        ["a", "b", "c"]
            .into_iter()
            .map(|name| Entry::PipelineDefined {
                name,
                version: 7,
                spec: SPEC,
            })
            .collect()
    }
    fn begun(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let (ledger, rec, _) = open(dir)?;
        acks.push(Ack::Epoch(rec.epoch));
        for n in 0..3 {
            ledger
                .commit(&[run_started(n)])
                .map_err(|e| e.to_string())?;
            acks.push(Ack::Run(n));
        }
        let snap = ledger
            .begin_snapshot_with(&defs())
            .map_err(|e| e.to_string())?;
        let live: Vec<Entry<'_>> = (0..3).map(run_started).collect();
        ledger.commit(&live).map_err(|e| e.to_string())?;
        snap.finish().map_err(|e| e.to_string())?;
        ledger
            .commit(&[run_started(3)])
            .map_err(|e| e.to_string())?;
        acks.push(Ack::Run(3));
        ledger.close().map_err(|e| e.to_string())
    }
    fn whole(dir: &Path, acked: &[Ack]) -> Result<(), String> {
        CHECKS.fetch_add(1, Ordering::Relaxed);
        // The bytes of the definitions on the disk: some but not all of
        // them is a record torn inside. Other bytes can match by chance,
        // a few at most.
        let mut ds = 0;
        for e in outage::fs::read_dir(dir.join("log")).map_err(|e| e.to_string())? {
            let e = e.map_err(|e| e.to_string())?;
            let bytes = outage::fs::read(e.path()).map_err(|e| e.to_string())?;
            ds += bytes.iter().filter(|b| **b == b'd').count();
        }
        if (32..3 * SPEC.len() - 32).contains(&ds) {
            TORN.fetch_add(1, Ordering::Relaxed);
        }
        // After a `SnapshotBegin`, the definitions of version 7 that follow
        // it before any other entry.
        let mut after: Option<usize> = None;
        let mut seen = Vec::new();
        let mut runs = BTreeSet::new();
        let (ledger, _) = Ledger::open_dir(dir, cfg(), &mut |e| {
            match e {
                Entry::SnapshotBegin { .. } => after = Some(0),
                Entry::PipelineDefined { version: 7, .. } => {
                    if let Some(n) = after.as_mut() {
                        *n += 1;
                    }
                }
                Entry::RunStarted { run, .. } => {
                    runs.insert(run.to_bytes()[0]);
                    if let Some(n) = after.take() {
                        seen.push(n);
                    }
                }
                _ => {
                    if let Some(n) = after.take() {
                        seen.push(n);
                    }
                }
            }
            Ok(())
        })
        .map_err(|e| format!("open: {e}"))?;
        if let Some(n) = after.take() {
            seen.push(n);
        }
        // The pass that applies definitions first sees them before any
        // `SnapshotBegin`; each `SnapshotBegin` must then bring all three.
        if let Some(n) = seen.iter().find(|n| **n != 3) {
            return Err(format!("a snapshot began with {n} of its 3 definitions"));
        }
        for a in acked {
            if let Ack::Run(n) = a
                && !runs.contains(n)
            {
                return Err(format!("run {n} was acknowledged and is gone"));
            }
        }
        ledger.close().map_err(|e| e.to_string())
    }
    // Runs of the check: on each crash state, on each state of a second
    // crash inside recovery, and once on the final disk with no crash. And
    // those that found the first record torn.
    static CHECKS: AtomicUsize = AtomicUsize::new(0);
    static TORN: AtomicUsize = AtomicUsize::new(0);
    let report = Outage::new().model(model().block(16)).run(begun, whole);
    match report {
        Ok(r) => {
            let (checks, torn) = (CHECKS.load(Ordering::Relaxed), TORN.load(Ordering::Relaxed));
            println!(
                "{r}; the check ran {checks} times (on those states, and once on the final disk \
                 with no crash), {torn} of them on a disk with the first record torn inside"
            );
            assert!(r.states_checked > 50, "{r}");
            assert!(torn > 0, "no check found the first record torn: {r}");
        }
        Err(e) => panic!("{e}"),
    }
}

/// Threads committing at once, each through its own stripe: thread `t`'s
/// `i`th run is `t * 16 + i`, and a thread commits its runs one after
/// another. Each also submits one run without waiting, `t * 16 + 15`.
const THREADS: u8 = 4;
const PER_THREAD: u8 = 10;

fn many_writers(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
    let (ledger, rec, _) = open(dir)?;
    acks.push(Ack::Epoch(rec.epoch));
    let acks = crate::locks::Mutex::new(acks);
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let (ledger, acks) = (&ledger, &acks);
                scope.spawn(move || -> Result<(), String> {
                    for i in 0..PER_THREAD {
                        let n = t * 16 + i;
                        if i == PER_THREAD / 2 {
                            ledger
                                .submit(&[run_started(t * 16 + 15)])
                                .map_err(|e| e.to_string())?;
                        }
                        ledger
                            .commit(&[run_started(n)])
                            .map_err(|e| e.to_string())?;
                        acks.lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push(Ack::Run(n));
                    }
                    Ok(())
                })
            })
            .collect();
        handles
            .into_iter()
            .try_for_each(|h| h.join().unwrap_or_else(|_| Err("a writer panicked".into())))
    })?;
    ledger.close().map_err(|e| e.to_string())
}

fn check_many_writers(dir: &Path, acked: &[Ack]) -> Result<(), String> {
    let mut order = Vec::new();
    let (ledger, rec) = Ledger::open_dir(dir, cfg(), &mut |e| {
        if let Entry::RunStarted { run, .. } = e {
            order.push(run.to_bytes()[0]);
        }
        Ok(())
    })
    .map_err(|e| format!("open: {e}"))?;
    for a in acked {
        match a {
            Ack::Run(n) if !order.contains(n) => {
                return Err(format!("run {n} was acknowledged and is gone"));
            }
            Ack::Epoch(e) if rec.epoch <= *e => {
                return Err(format!("reopened in epoch {} after epoch {e}", rec.epoch));
            }
            _ => {}
        }
    }
    // Each thread's committed runs come back in its order, with none
    // missing before one that is there: a run was submitted only after the
    // one before it was durable.
    let mut next = [0u8; THREADS as usize];
    for &n in &order {
        let (t, i) = (n / 16, n % 16);
        if t >= THREADS || (i >= PER_THREAD && i != 15) {
            return Err(format!("run {n} was replayed but never submitted"));
        }
        if i == 15 {
            continue;
        }
        if i != next[usize::from(t)] {
            return Err(format!(
                "thread {t}: run {i} replayed after {:?}",
                next[usize::from(t)].checked_sub(1)
            ));
        }
        next[usize::from(t)] += 1;
    }
    ledger.close().map_err(|e| e.to_string())
}

#[test]
fn test_crash_ledger_writers_on_many_stripes_keep_their_order_and_every_ack() {
    let _serial = serial();
    let report = Outage::new()
        .model(model())
        .run(many_writers, check_many_writers);
    match report {
        Ok(r) => {
            println!("{r}");
            assert!(r.states_checked > 50, "{r}");
        }
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn test_crash_ledger_many_writers_with_a_failed_write_or_sync_keep_every_ack() {
    // Writes fail as well as syncs, with four writers on their own stripes:
    // whatever was acknowledged before the failure is there after every
    // crash, each thread's runs in its order, and nothing after the failure
    // is acknowledged.
    let _serial = serial();
    for point in ["outage.fs.write", "outage.fs.sync"] {
        let (mut checked, mut tried) = (0u32, 0u32);
        for nth in (1..=60u64).step_by(3) {
            let fired = std::cell::Cell::new(false);
            let report = Outage::new()
                .model(model())
                .budget(Budget::new(16, 2_000))
                .run(
                    |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                        // Armed for the workload only, as above.
                        let mut scope = failpoint::global_scope();
                        scope.arm(
                            point,
                            When::Nth(nth),
                            Action::Error(std::io::ErrorKind::Other),
                        );
                        let _ = many_writers(dir, acks);
                        fired.set(scope.hits(point) >= nth);
                        Ok(())
                    },
                    check_many_writers,
                );
            if !fired.get() {
                continue;
            }
            tried += 1;
            match report {
                Ok(_) => checked += 1,
                Err(outage::Error::NoAcknowledgement) => {}
                Err(e) => panic!("{point} {nth} failing: {e}"),
            }
        }
        assert!(
            tried >= 4 && checked * 2 >= tried,
            "{point}: {checked} of {tried} failures reached had anything to check"
        );
    }
}

/// Two threads, each on its own stripe. In round `k` one of them submits
/// run `2k` and then the other submits `2k + 1`, only after that submit
/// returned; the first goes first in even rounds and the second in odd
/// ones, so whichever stripes they hold, half the rounds put the later
/// number on the lower stripe. Each waits for its own run, and the one that
/// went second leads the next round, so every submit follows the one before
/// it. The log must hold the runs in that order.
///
/// Both runs of a round must be in one cut, or a merge in stripe order
/// would pass: the thread that goes first stops the committer on a unit of
/// its own (a cron tick, which the check ignores) before it submits, and
/// lets it go only once the other has submitted.
const ROUNDS: u8 = 8;

fn handed_over(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
    use std::sync::mpsc;

    let (ledger, rec, _) = open(dir)?;
    acks.push(Ack::Epoch(rec.epoch));
    let acks = crate::locks::Mutex::new(acks);
    let (to_b, from_a) = mpsc::channel::<()>();
    let (to_a, from_b) = mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let side = |me: u8, tell: mpsc::Sender<()>, hear: mpsc::Receiver<()>| {
            let (ledger, acks) = (&ledger, &acks);
            scope.spawn(move || -> Result<(), String> {
                for k in 0..ROUNDS {
                    let first = k % 2;
                    let run = 2 * k + u8::from(me != first);
                    let mut held = None;
                    if me == first {
                        // The committer, stopped on a unit before this
                        // round's two, takes both in its next cut.
                        let hold = ledger.hold();
                        let armed = hold.armed(super::hold::Point::BeforeWrite);
                        ledger
                            .submit(&[Entry::CronTick {
                                pipeline: "hold",
                                tick_ms: u64::from(k),
                            }])
                            .map_err(|e| e.to_string())?;
                        hold.wait_held();
                        held = Some(armed);
                    } else {
                        hear.recv().map_err(|e| e.to_string())?;
                    }
                    let ticket = ledger
                        .submit(&[run_started(run)])
                        .map_err(|e| e.to_string())?;
                    tell.send(()).map_err(|e| e.to_string())?;
                    if let Some(armed) = held {
                        // The other has submitted: let the committer go.
                        hear.recv().map_err(|e| e.to_string())?;
                        drop(armed);
                    }
                    ledger.wait(ticket).map_err(|e| e.to_string())?;
                    acks.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(Ack::Run(run));
                }
                Ok(())
            })
        };
        let a = side(0, to_b, from_b);
        let b = side(1, to_a, from_a);
        [a, b]
            .into_iter()
            .try_for_each(|h| h.join().unwrap_or_else(|_| Err("a writer panicked".into())))
    })?;
    ledger.close().map_err(|e| e.to_string())
}

fn check_handed_over(dir: &Path, acked: &[Ack]) -> Result<(), String> {
    let mut order = Vec::new();
    let (ledger, rec) = Ledger::open_dir(dir, cfg(), &mut |e| {
        if let Entry::RunStarted { run, .. } = e {
            order.push(run.to_bytes()[0]);
        }
        Ok(())
    })
    .map_err(|e| format!("open: {e}"))?;
    for a in acked {
        match a {
            Ack::Run(n) if !order.contains(n) => {
                return Err(format!("run {n} was acknowledged and is gone"));
            }
            Ack::Epoch(e) if rec.epoch <= *e => {
                return Err(format!("reopened in epoch {} after epoch {e}", rec.epoch));
            }
            _ => {}
        }
    }
    // Submitted one after another, each after the one before it returned:
    // the log holds a prefix of 0, 1, 2, ... in that order.
    for (i, &n) in order.iter().enumerate() {
        if usize::from(n) != i {
            return Err(format!("replayed {order:?}: run {n} at position {i}"));
        }
    }
    ledger.close().map_err(|e| e.to_string())
}

#[test]
fn test_crash_ledger_a_submit_after_another_returned_comes_after_it_across_stripes() {
    let _serial = serial();
    let report = Outage::new()
        .model(model())
        .run(handed_over, check_handed_over);
    match report {
        Ok(r) => {
            println!("{r}");
            assert!(r.states_checked > 50, "{r}");
        }
        Err(e) => panic!("{e}"),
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

/// Standby mode (D-076): an owner paused across a takeover, with a power
/// cut at every step of both engines. The crash suite's disk has no locks,
/// so every open plays an engine that took the directory from one that lost
/// its lock: the case the fence is for.
mod standby {
    use std::{collections::BTreeSet, path::Path, thread};

    use outage::{Acks, Budget, Outage};

    use super::{Ack, cfg, model, run_started, serial};
    use crate::ledger::{Entry, FailureHook, Ledger, Recovered, hold::Point};

    /// A run written by the paused owner after it wakes.
    const LATE: u8 = 50;

    fn open(dir: &Path) -> Result<(Ledger, Recovered, BTreeSet<u8>), String> {
        let mut runs = BTreeSet::new();
        let (ledger, rec) =
            Ledger::open_dir_standby(dir, cfg(), None, FailureHook::default(), &mut |e| {
                if let Entry::RunStarted { run, .. } = e {
                    runs.insert(run.to_bytes()[0]);
                }
                Ok(())
            })
            .map_err(|e| format!("open: {e}"))?;
        Ok((ledger, rec, runs))
    }

    fn filler(n: u8) -> Entry<'static> {
        static SPEC: [u8; 90] = [3u8; 90];
        Entry::PipelineDefined {
            name: if n.is_multiple_of(2) { "even" } else { "odd" },
            version: 1,
            spec: &SPEC,
        }
    }

    /// The old owner `a` is stopped at `point` inside a write, a new owner
    /// takes over and works, then `a` wakes. Returns what `a`'s paused call
    /// returned, which must not be an acknowledgement.
    fn across_takeover(
        dir: &Path,
        acks: &mut Acks<Ack>,
        a: &Ledger,
        point: Point,
        paused: impl FnOnce(&Ledger) -> Result<(), String> + Send,
    ) -> Result<Ledger, String> {
        let armed = a.hold().armed(point);
        thread::scope(|s| {
            let call = s.spawn(|| paused(a));
            a.hold().wait_held();
            // Released on every way out, an error included: the scope waits
            // for the paused call, which waits for the committer.
            let _armed = armed;
            let (b, rec, _) = open(dir)?;
            acks.push(Ack::Epoch(rec.epoch));
            b.commit(&[run_started(1)]).map_err(|e| e.to_string())?;
            acks.push(Ack::Run(1));
            a.hold().release();
            match call.join() {
                Ok(Ok(())) => Err("the paused owner was acknowledged after a takeover".into()),
                Ok(Err(_)) => Ok(b),
                Err(_) => Err("the paused owner panicked".into()),
            }
        })
    }

    /// After the takeover the new owner compacts (dropping the old log)
    /// and writes on.
    fn finish(b: &Ledger, acks: &mut Acks<Ack>, live: &[u8]) -> Result<(), String> {
        let snap = b.begin_snapshot().map_err(|e| e.to_string())?;
        let entries: Vec<Entry<'_>> = live.iter().copied().map(run_started).collect();
        b.commit(&entries).map_err(|e| e.to_string())?;
        snap.finish().map_err(|e| e.to_string())?;
        b.commit(&[run_started(2)]).map_err(|e| e.to_string())?;
        acks.push(Ack::Run(2));
        b.close().map_err(|e| e.to_string())
    }

    fn start(dir: &Path, acks: &mut Acks<Ack>) -> Result<Ledger, String> {
        let (a, rec, _) = open(dir)?;
        acks.push(Ack::Epoch(rec.epoch));
        a.commit(&[run_started(0)]).map_err(|e| e.to_string())?;
        acks.push(Ack::Run(0));
        Ok(a)
    }

    /// Paused with a batch taken and not yet written: once awake it writes
    /// the late run durably, past the bound the takeover fixed.
    fn before_write(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let a = start(dir, acks)?;
        let b = across_takeover(dir, acks, &a, Point::BeforeWrite, |a| {
            a.commit(&[run_started(LATE)]).map_err(|e| e.to_string())
        })?;
        drop(a);
        finish(&b, acks, &[0, 1])
    }

    /// Paused with the late run durable and not yet checked: the new owner
    /// may replay it (it is a crash's durable, unacknowledged record), and
    /// the old owner must not acknowledge it.
    fn after_durable(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let a = start(dir, acks)?;
        let b = across_takeover(dir, acks, &a, Point::AfterDurable, |a| {
            a.commit(&[run_started(LATE)]).map_err(|e| e.to_string())
        })?;
        drop(a);
        finish(&b, acks, &[0, 1, LATE])
    }

    /// Paused after its snapshot passed the owner check and before its head
    /// cut: the cut lands under the new owner, whose later replays (and the
    /// next taker's) start from that snapshot.
    fn late_head_cut(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let a = start(dir, acks)?;
        for n in 0..8 {
            a.commit(&[filler(n)]).map_err(|e| e.to_string())?;
        }
        let b = across_takeover(dir, acks, &a, Point::BeforeTruncate, |a| {
            let snap = a.begin_snapshot().map_err(|e| e.to_string())?;
            a.commit(&[run_started(0)]).map_err(|e| e.to_string())?;
            snap.finish().map(|_| ()).map_err(|e| e.to_string())
        })?;
        drop(a);
        b.commit(&[run_started(2)]).map_err(|e| e.to_string())?;
        acks.push(Ack::Run(2));
        b.close().map_err(|e| e.to_string())
    }

    /// The old owner commits while the taker is between appending its term
    /// and measuring the old log: the order that makes the bound safe.
    fn racing_takeover(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        use crate::locks::Mutex;
        use std::sync::Arc;
        let a = Arc::new(start(dir, acks)?);
        let acked = Arc::new(Mutex::new(false));
        let (a2, acked2) = (Arc::clone(&a), Arc::clone(&acked));
        crate::ledger::owner::pause::set(move || {
            let ok = a2.commit(&[run_started(LATE)]).is_ok();
            *acked2
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = ok;
        });
        let (b, rec, _) = open(dir)?;
        if *acked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            acks.push(Ack::Run(LATE));
        }
        acks.push(Ack::Epoch(rec.epoch));
        drop(a);
        b.commit(&[run_started(1)]).map_err(|e| e.to_string())?;
        acks.push(Ack::Run(1));
        finish(&b, acks, &[0, 1, LATE])
    }

    fn check(dir: &Path, acked: &[Ack], late_allowed: bool) -> Result<(), String> {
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
        if !late_allowed && runs.contains(&LATE) {
            return Err("a write the fenced owner made after the takeover was replayed".into());
        }
        let submitted: BTreeSet<u8> = [0, 1, 2, LATE].into_iter().collect();
        if let Some(n) = runs.iter().find(|n| !submitted.contains(n)) {
            return Err(format!("run {n} was replayed but never submitted"));
        }
        ledger.close().map_err(|e| e.to_string())
    }

    fn crash(
        workload: fn(&Path, &mut Acks<Ack>) -> Result<(), String>,
        late_allowed: bool,
        min_states: usize,
    ) {
        let _serial = serial();
        let report = Outage::new()
            .model(model())
            .recovery(Budget::new(8, 20_000))
            .run(workload, |dir, acked: &[Ack]| {
                check(dir, acked, late_allowed)
            });
        match report {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > min_states, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_standby_an_owner_paused_before_its_write_is_fenced_and_never_replayed() {
        crash(before_write, false, 40);
    }

    #[test]
    fn test_crash_standby_an_owner_paused_after_a_durable_write_acknowledges_nothing() {
        crash(after_durable, true, 40);
    }

    #[test]
    fn test_crash_standby_a_late_head_cut_by_a_paused_owner_leaves_every_replay_whole() {
        crash(late_head_cut, false, 40);
    }

    #[test]
    fn test_crash_standby_an_owner_writing_during_a_takeover_loses_nothing_acknowledged() {
        crash(racing_takeover, true, 40);
    }
}
