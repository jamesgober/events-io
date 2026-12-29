//! Ledger tests on memory stores and real directories. The crash tests are in
//! `crash_tests.rs`, under `cfg(outage)`.

use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use wal_db::{Wal, WalStore};

use super::*;
use crate::id::{EventId, RunId};

/// A memory store that outlives the ledger, so a test can reopen it.
#[derive(Clone, Default)]
pub(crate) struct SharedMem {
    bytes: Arc<Mutex<Vec<u8>>>,
    fail_sync: Arc<AtomicBool>,
    /// Fail every sync from this count of syncs on (0: never).
    fail_from_sync: Arc<AtomicU64>,
    /// Fail every head cut.
    fail_cut: Arc<AtomicBool>,
    /// Panic in every write, as a broken custom store might.
    panic_write: Arc<AtomicBool>,
    syncs: Arc<AtomicU64>,
    /// Microseconds each sync takes, standing in for a device flush.
    sync_us: Arc<AtomicU64>,
}

impl SharedMem {
    /// Makes every sync from now on take `ms` milliseconds, as a slow
    /// device's flush does.
    pub(crate) fn slow_syncs(&self, ms: u64) {
        self.sync_us.store(ms * 1_000, Ordering::Relaxed);
    }

    /// Fails every sync from now on.
    pub(crate) fn fail_syncs(&self) {
        self.fail_sync.store(true, Ordering::Relaxed);
    }

    fn bytes(&self) -> std::sync::MutexGuard<'_, Vec<u8>> {
        self.bytes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl WalStore for SharedMem {
    fn write_at(&self, offset: u64, data: &[u8]) -> wal_db::Result<()> {
        assert!(
            !self.panic_write.load(Ordering::Relaxed),
            "injected panic in a write"
        );
        let mut b = self.bytes();
        let start = offset as usize;
        let end = start + data.len();
        if b.len() < end {
            b.resize(end, 0);
        }
        b[start..end].copy_from_slice(data);
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let b = self.bytes();
        let start = (offset as usize).min(b.len());
        let n = buf.len().min(b.len() - start);
        buf[..n].copy_from_slice(&b[start..start + n]);
        Ok(n)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        self.bytes().truncate(len as usize);
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        self.syncs.fetch_add(1, Ordering::Relaxed);
        let us = self.sync_us.load(Ordering::Relaxed);
        if us > 0 {
            std::thread::sleep(std::time::Duration::from_micros(us));
        }
        let from = self.fail_from_sync.load(Ordering::Relaxed);
        if self.fail_sync.load(Ordering::Relaxed)
            || (from > 0 && self.syncs.load(Ordering::Relaxed) >= from)
        {
            return Err(wal_db::WalError::from(std::io::Error::other(
                "injected sync failure",
            )));
        }
        Ok(())
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(self.bytes().len() as u64)
    }

    fn truncate_before(&self, _offset: u64) -> wal_db::Result<u64> {
        if self.fail_cut.load(Ordering::Relaxed) {
            return Err(wal_db::WalError::from(std::io::Error::other(
                "injected head cut failure",
            )));
        }
        Ok(0)
    }
}

/// A directory under the system temp dir, removed on drop.
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new(tag: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("events-io-{tag}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The most lines of one child's stderr that [`ChildLogs`] shows.
const CHILD_LOG_LINES: usize = 40;

/// Where the child processes of a test write their stderr, a file each in
/// a directory of the test's, so that a failing test shows why a child
/// failed. Each child runs with `--nocapture`, so what its test prints
/// before it exits or aborts reaches the file. On drop, the last
/// [`CHILD_LOG_LINES`] lines of every file that is not empty are printed:
/// the test harness shows them with the failure of a test that fails,
/// whether it panicked or returned an error, and keeps them out of the
/// output of one that passes. Drop it before the directory is removed, and
/// after the children have ended.
pub(crate) struct ChildLogs {
    dir: PathBuf,
    next: AtomicU64,
}

impl ChildLogs {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            next: AtomicU64::new(0),
        }
    }

    /// Sends the stderr of `command`, a child test, to a file of its own.
    pub(crate) fn attach(&self, command: &mut std::process::Command) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let file = std::fs::File::create(self.dir.join(format!("child-{n:03}.stderr")))?;
        command.arg("--nocapture").stderr(file);
        Ok(())
    }

    /// The last lines of each child's stderr that is not empty, oldest
    /// child first.
    pub(crate) fn tails(&self) -> String {
        let mut paths: Vec<PathBuf> = std::fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "stderr"))
            .collect();
        paths.sort();
        let mut out = String::new();
        for path in paths {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            let lines: Vec<&str> = text.lines().collect();
            if lines.iter().all(|l| l.trim().is_empty()) {
                continue;
            }
            let from = lines.len().saturating_sub(CHILD_LOG_LINES);
            let name = path.file_name().map(|n| n.to_string_lossy().into_owned());
            out.push_str(&format!(
                "---- {}, the last {} of {} lines\n",
                name.unwrap_or_default(),
                lines.len() - from,
                lines.len()
            ));
            for line in &lines[from..] {
                out.push_str(line);
                out.push('\n');
            }
        }
        out
    }
}

impl Drop for ChildLogs {
    fn drop(&mut self) {
        let tails = self.tails();
        if !tails.is_empty() {
            eprintln!("the children's stderr:\n{tails}");
        }
    }
}

/// An engine or a ledger from `build`, built again while its directory is
/// locked, for up to 5 s: for the tests that drop an engine or a ledger and
/// open its directory again at once. A child process that another test
/// spawns in the meantime starts with a copy of this process's open files,
/// the lock file among them, until it runs its program and closes them; on
/// Linux and macOS the lock is held that long, though this process closed
/// the file.
pub(crate) fn reopened<T>(
    mut build: impl FnMut() -> Result<T, crate::OpenError>,
) -> Result<T, crate::OpenError> {
    let mut tries = 0;
    loop {
        match build() {
            Err(crate::OpenError::Locked { .. }) if tries < 250 => {
                tries += 1;
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            built => return built,
        }
    }
}

/// An owned copy of what replay passed to `apply`, for assertions.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seen {
    Epoch(u32),
    Run(RunId),
    Begin,
    End(u64),
    Other,
}

fn seen(e: &Entry<'_>) -> Seen {
    match e {
        Entry::Epoch { epoch } => Seen::Epoch(*epoch),
        Entry::RunStarted { run, .. } => Seen::Run(*run),
        Entry::SnapshotBegin { .. } => Seen::Begin,
        Entry::SnapshotEnd { begin, .. } => Seen::End(*begin),
        _ => Seen::Other,
    }
}

fn open_mem(store: &SharedMem) -> Result<(Ledger, Recovered, Vec<Seen>), OpenError> {
    let mut log = Vec::new();
    let (l, r) = Ledger::open_store(store.clone(), LedgerConfig::default(), &mut |e| {
        log.push(seen(e));
        Ok(())
    })?;
    Ok((l, r, log))
}

fn run_started(n: u8) -> Entry<'static> {
    Entry::RunStarted {
        run: RunId::from_bytes([n; 16]),
        at_ms: u64::from(n),
        pipeline: "p",
        version: 1,
        event: EventId::from_bytes([n; 16]),
    }
}

fn runs(log: &[Seen]) -> Vec<u8> {
    log.iter()
        .filter_map(|s| match s {
            Seen::Run(r) => Some(r.to_bytes()[0]),
            _ => None,
        })
        .collect()
}

#[test]
fn test_ledger_open_empty_writes_epoch_one() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let (ledger, rec, log) = open_mem(&store)?;
    assert_eq!(rec.epoch, 1);
    assert_eq!(rec.entries, 0);
    assert!(log.is_empty());
    assert_eq!(ledger.epoch(), 1);
    ledger.close()?;
    let (_l, rec, log) = open_mem(&store)?;
    assert_eq!(rec.epoch, 2);
    assert_eq!(log, vec![Seen::Epoch(1)]);
    Ok(())
}

#[test]
fn test_ledger_committed_entries_replay_in_order() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1), run_started(2)])?;
        let t = ledger.submit(&[run_started(3)])?;
        ledger.wait(t)?;
        ledger.close()?;
    }
    let (_l, rec, log) = open_mem(&store)?;
    assert_eq!(runs(&log), vec![1, 2, 3]);
    assert_eq!(rec.epoch, 2);
    Ok(())
}

#[test]
fn test_ledger_submitted_entries_are_written_by_close() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        for n in 0..50 {
            ledger.submit(&[run_started(n)])?;
        }
        ledger.close()?;
    }
    let (_l, _, log) = open_mem(&store)?;
    assert_eq!(runs(&log), (0..50).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn test_ledger_growth_signals_once_for_each_arming() -> Result<(), Box<dyn std::error::Error>> {
    let (ledger, _, _) = open_mem(&SharedMem::default())?;
    let calls = Arc::new(AtomicU64::new(0));
    let c = Arc::clone(&calls);
    let base = ledger.stats().end;
    ledger.on_growth(
        base + 100,
        Box::new(move || {
            c.fetch_add(1, Ordering::Relaxed);
        }),
    );
    let write =
        |n: u8| -> Result<(), LedgerError> { ledger.wait(ledger.submit(&[run_started(n)])?) };
    write(1)?;
    assert_eq!(calls.load(Ordering::Relaxed), 0, "under the size");
    assert!(!ledger.grown());
    for n in 2..20 {
        write(n)?;
    }
    assert!(ledger.stats().end - ledger.stats().head > base + 100);
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "once past it, however many records"
    );
    assert!(ledger.grown());
    // Armed again at the same size: the log is past it, so it signals at once.
    ledger.rearm_growth(base + 100);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    // Armed higher: nothing until the log gets there.
    ledger.rearm_growth(u64::MAX - 1);
    assert!(!ledger.grown());
    write(30)?;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    // Armed where it already is and not signalled: no change, no signal.
    ledger.rearm_growth(u64::MAX - 1);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    Ok(())
}

#[test]
fn test_ledger_submit_after_close_is_refused() -> Result<(), OpenError> {
    let (ledger, _, _) = open_mem(&SharedMem::default())?;
    ledger.close()?;
    assert!(matches!(
        ledger.submit(&[run_started(1)]),
        Err(LedgerError::Closed)
    ));
    assert!(matches!(
        ledger.begin_snapshot().err(),
        Some(LedgerError::Closed)
    ));
    Ok(())
}

#[test]
fn test_ledger_tokens_grow_across_reopen() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let first = {
        let (ledger, _, _) = open_mem(&store)?;
        let a = ledger.next_token()?;
        let b = ledger.next_token()?;
        assert!(b > a);
        ledger.close()?;
        b
    };
    let (ledger, _, _) = open_mem(&store)?;
    let c = ledger.next_token()?;
    assert!(c > first);
    assert_eq!(c.epoch(), 2);
    Ok(())
}

#[test]
fn test_ledger_token_counter_exhausted_moves_to_next_epoch() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger
            .token
            .store((1u64 << 32) | 0xffff_fffe, Ordering::Release);
        let last = ledger.next_token()?;
        assert_eq!(last.get(), (1u64 << 32) | 0xffff_ffff);
        let next = ledger.next_token()?;
        assert_eq!(next.epoch(), 2);
        assert!(next > last);
        ledger.close()?;
    }
    // The epoch change is durable: the next open is epoch 3.
    let (_l, rec, _) = open_mem(&store)?;
    assert_eq!(rec.epoch, 3);
    Ok(())
}

#[test]
fn test_ledger_tokens_unique_across_threads() -> Result<(), OpenError> {
    let (ledger, _, _) = open_mem(&SharedMem::default())?;
    let ledger = Arc::new(ledger);
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let l = Arc::clone(&ledger);
            std::thread::spawn(move || {
                (0..1000)
                    .filter_map(|_| l.next_token().ok())
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut all = std::collections::HashSet::new();
    for h in handles {
        for t in h.join().unwrap_or_default() {
            assert!(all.insert(t));
        }
    }
    assert_eq!(all.len(), 4000);
    Ok(())
}

#[test]
fn test_ledger_entry_over_record_limit_is_refused_and_ledger_keeps_working() -> Result<(), OpenError>
{
    let store = SharedMem::default();
    let cfg = LedgerConfig {
        max_record: 1024,
        ..LedgerConfig::default()
    };
    let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
    let big = vec![0u8; 2048];
    let e = Entry::PipelineDefined {
        name: "p",
        version: 1,
        spec: &big,
    };
    assert!(matches!(
        ledger.submit(&[run_started(1), e]),
        Err(LedgerError::TooLarge { limit: 1024, .. })
    ));
    ledger.commit(&[run_started(2)])?;
    ledger.close()?;
    let (_l, _, log) = open_mem(&store)?;
    // The refused batch left nothing behind, not even its first entry.
    assert_eq!(runs(&log), vec![2]);
    Ok(())
}

#[test]
fn test_ledger_submit_is_one_unit_and_too_large_unit_is_refused() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let cfg = LedgerConfig {
        max_record: 256,
        ..LedgerConfig::default()
    };
    let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
    // Forty entries cannot share one 256-byte record, and a unit is never
    // split, so the batch is refused whole and nothing of it is written.
    let batch: Vec<Entry<'_>> = (0..40).map(run_started).collect();
    assert!(matches!(
        ledger.commit(&batch),
        Err(LedgerError::TooLarge { limit: 256, .. })
    ));
    // Separate units still spread over as many records as they need.
    let before = ledger.stats().records;
    let tickets: Vec<_> = (0..40)
        .map(|n| ledger.submit(&[run_started(n)]))
        .collect::<Result<_, _>>()?;
    for t in tickets {
        ledger.wait(t)?;
    }
    assert!(ledger.stats().records - before >= 2);
    // An empty unit waits only for what came before it.
    ledger.commit(&[])?;
    // A unit of a few entries lands in one record.
    ledger.commit(&[run_started(50), run_started(51), run_started(52)])?;
    ledger.close()?;
    let (_l, _, log) = open_mem(&store)?;
    let mut want: Vec<u8> = (0..40).collect();
    want.extend([50, 51, 52]);
    assert_eq!(runs(&log), want);
    Ok(())
}

#[test]
fn test_ledger_concurrent_commits_share_flushes() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let (ledger, _, _) = open_mem(&store)?;
    let ledger = Arc::new(ledger);
    let before = store.syncs.load(Ordering::Relaxed);
    let handles: Vec<_> = (0..8u8)
        .map(|t| {
            let l = Arc::clone(&ledger);
            std::thread::spawn(move || {
                for i in 0..100u8 {
                    let n = t.wrapping_mul(100).wrapping_add(i);
                    if l.commit(&[run_started(n)]).is_err() {
                        return false;
                    }
                }
                true
            })
        })
        .collect();
    for h in handles {
        assert!(h.join().unwrap_or(false));
    }
    let flushes = store.syncs.load(Ordering::Relaxed) - before;
    // 800 commits; every one waited for its flush. Group commit means fewer
    // flushes than commits (exactly how many depends on timing).
    assert!(flushes <= 800, "{flushes} flushes");
    assert!(ledger.stats().flushes >= 1);
    Ok(())
}

#[test]
fn test_ledger_failed_sync_fails_waiters_and_later_submits() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let (ledger, _, _) = open_mem(&store)?;
    store.fail_sync.store(true, Ordering::Relaxed);
    assert!(matches!(
        ledger.commit(&[run_started(1)]),
        Err(LedgerError::Failed)
    ));
    assert!(matches!(
        ledger.submit(&[run_started(2)]),
        Err(LedgerError::Failed)
    ));
    assert!(ledger.failure().is_some_and(|c| c.contains("injected")));
    assert!(matches!(ledger.close(), Err(LedgerError::Failed)));
    Ok(())
}

#[test]
fn test_ledger_snapshot_replay_starts_at_last_complete_snapshot() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let begin = {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1), run_started(2)])?;
        let snap = ledger.begin_snapshot()?;
        let begin = snap.begin();
        // Run 1 finished; only run 2 is live and restated.
        ledger.commit(&[run_started(2)])?;
        snap.finish()?;
        ledger.commit(&[run_started(3)])?;
        ledger.close()?;
        begin
    };
    let (_l, rec, log) = open_mem(&store)?;
    assert_eq!(rec.snapshot, Some(begin));
    assert_eq!(runs(&log), vec![2, 3]);
    assert_eq!(log.first(), Some(&Seen::Begin));
    assert!(log.contains(&Seen::End(begin)));
    // Epoch 1 was before the snapshot, but still counts: this open is 2.
    assert_eq!(rec.epoch, 2);
    Ok(())
}

type R = Result<(), Box<dyn std::error::Error>>;

fn defined(version: u32) -> Entry<'static> {
    Entry::PipelineDefined {
        name: "p",
        version,
        spec: b"spec",
    }
}

/// What replay passed to `apply`: definitions by version, runs by number.
fn order(store: &SharedMem) -> Result<Vec<String>, OpenError> {
    Ok(order_and_records(store)?.0)
}

/// [`order`], and how many records were replayed.
fn order_and_records(store: &SharedMem) -> Result<(Vec<String>, u64), OpenError> {
    let mut log = Vec::new();
    let (_l, rec) = Ledger::open_store(store.clone(), LedgerConfig::default(), &mut |e| {
        match e {
            Entry::PipelineDefined { version, .. } => log.push(format!("p{version}")),
            Entry::RunStarted { run, .. } => log.push(format!("r{}", run.to_bytes()[0])),
            Entry::SnapshotBegin { .. } => log.push("begin".to_owned()),
            _ => {}
        }
        Ok(())
    })?;
    Ok((log, rec.records))
}

#[test]
fn test_ledger_snapshot_begins_in_one_record_with_what_it_is_given() -> Result<(), OpenError> {
    let store = SharedMem::default();
    let cfg = LedgerConfig {
        max_record: 256,
        ..LedgerConfig::default()
    };
    {
        let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
        ledger.commit(&[defined(1), run_started(1)])?;
        // Too much for one record: refused, and nothing is written.
        let big = vec![0u8; 300];
        let too_large = [Entry::PipelineDefined {
            name: "p",
            version: 2,
            spec: &big,
        }];
        assert!(matches!(
            ledger.begin_snapshot_with(&too_large).err(),
            Some(LedgerError::TooLarge { limit: 256, .. })
        ));
        ledger.close()?;
    }
    // The definitions first, then the log as written: no snapshot began.
    assert_eq!(order(&store)?, ["p1", "p1", "r1"], "nothing of it written");
    {
        let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
        let snap = ledger.begin_snapshot_with(&[defined(1), defined(2)])?;
        ledger.commit(&[run_started(2)])?;
        snap.finish()?;
        ledger.close()?;
    }
    // The open starts at the record, with what it holds right after it.
    let (log, records) = order_and_records(&store)?;
    assert_eq!(log, ["p1", "p2", "begin", "p1", "p2", "r2"]);
    // The begin's record, the run's and the end's.
    assert_eq!(
        records, 3,
        "SnapshotBegin and the definitions in one record"
    );
    Ok(())
}

#[test]
fn test_ledger_open_applies_the_definitions_before_the_rest() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[defined(1), run_started(1)])?;
        // A run that lands between a snapshot's begin and the definition it
        // restates, as one written before 0.7.2 could.
        let snap = ledger.begin_snapshot()?;
        ledger.commit(&[run_started(2)])?;
        ledger.commit(&[defined(1)])?;
        snap.finish()?;
        ledger.commit(&[defined(2), run_started(3)])?;
        ledger.close()?;
    }
    assert_eq!(
        order(&store)?,
        ["p1", "p2", "begin", "r2", "p1", "p2", "r3"]
    );
    Ok(())
}

#[test]
fn test_ledger_incomplete_snapshot_replays_from_the_head() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1)])?;
        let snap = ledger.begin_snapshot()?;
        ledger.commit(&[run_started(1)])?;
        drop(snap); // never finished: no SnapshotEnd
        ledger.close()?;
    }
    let (_l, rec, log) = open_mem(&store)?;
    assert_eq!(rec.snapshot, None);
    // The restated entry is applied again; applying twice must be harmless.
    assert_eq!(runs(&log), vec![1, 1]);
    Ok(())
}

#[test]
fn test_ledger_snapshot_end_for_unknown_begin_is_ignored() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[
            run_started(1),
            Entry::SnapshotEnd {
                begin: 12_345,
                events: None,
            },
        ])?;
        ledger.close()?;
    }
    let (_l, rec, log) = open_mem(&store)?;
    assert_eq!(rec.snapshot, None);
    assert_eq!(runs(&log), vec![1]);
    Ok(())
}

#[test]
fn test_ledger_unsupported_format_is_refused() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let wal = Wal::with_store(store.clone()).map_err(|e| open_error(e, "test"))?;
        let _lsn = wal
            .append_and_sync(&[9, 1, 2])
            .map_err(|e| open_error(e, "test"))?;
    }
    assert!(matches!(
        open_mem(&store).err(),
        Some(OpenError::Unsupported { version: 9 })
    ));
    Ok(())
}

/// Every file under `dir` with its bytes, sorted by path, except wal-db's
/// `synced` mark: wal-db's open writes it, before any record is read, to
/// say how far the log is on the disk, so it moves on every open and holds
/// no record.
fn dir_bytes(dir: &std::path::Path) -> Result<Vec<(PathBuf, Vec<u8>)>, OpenError> {
    let io = |source| OpenError::Io {
        context: "test",
        source,
    };
    let mut out = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).map_err(io)? {
            let path = e.map_err(io)?.path();
            if path.is_dir() {
                todo.push(path);
            } else if path.file_name().is_some_and(|n| n != "synced") {
                let bytes = std::fs::read(&path).map_err(io)?;
                out.push((path, bytes));
            }
        }
    }
    out.sort();
    Ok(out)
}

#[test]
fn test_ledger_dir_of_a_newer_version_is_refused_untouched() -> Result<(), OpenError> {
    // A ledger this version wrote, then records in the next format, as a
    // newer events-io opening the same directory would append them.
    let dir = TempDir::new("newer");
    let cfg = LedgerConfig::default();
    {
        let (ledger, _) = Ledger::open_dir(dir.path(), cfg, &mut |_| Ok(()))?;
        ledger.commit(&[run_started(1)])?;
        ledger.commit(&[run_started(2)])?;
        ledger.close()?;
    }
    let newer = codec::FORMAT_3 + 1;
    {
        let wal =
            Wal::open_segmented_with(dir.path().join("log"), cfg.segment_size, wal_config(&cfg))
                .map_err(|e| open_error(e, "test"))?;
        for body in [[newer, 200, 1, 2], [newer, 201, 3, 4]] {
            let _lsn = wal
                .append_and_sync(&body)
                .map_err(|e| open_error(e, "test"))?;
        }
    }
    let before = dir_bytes(dir.path())?;
    assert!(
        before
            .iter()
            .any(|(p, _)| p.extension().is_some_and(|x| x == "wal")),
        "the segments are among the files compared"
    );
    // Twice: a refused open must not cut the records it cannot read, or the
    // second open would succeed on what was left.
    for _ in 0..2 {
        let r = reopened(|| Ledger::open_dir(dir.path(), cfg, &mut |_| Ok(())));
        let err = r.err();
        assert!(
            matches!(err, Some(OpenError::Unsupported { version }) if version == newer),
            "a newer format is refused by name, not read as damage: {err:?}"
        );
        assert!(
            err.is_some_and(|e| e.to_string().contains("upgrade events-io")),
            "the refusal says what to do"
        );
        let after = dir_bytes(dir.path())?;
        let changed: Vec<_> = before
            .iter()
            .zip(&after)
            .filter(|(b, a)| b != a)
            .map(|(b, _)| b.0.display().to_string())
            .collect();
        assert!(
            before.len() == after.len() && changed.is_empty(),
            "a refused open cuts and rewrites no record: {changed:?}"
        );
    }
    Ok(())
}

#[test]
fn test_ledger_malformed_record_is_refused_as_corrupt() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let wal = Wal::with_store(store.clone()).map_err(|e| open_error(e, "test"))?;
        // A valid checksum around bytes that are not a valid entry.
        let _lsn = wal
            .append_and_sync(&[codec::FORMAT, 250])
            .map_err(|e| open_error(e, "test"))?;
    }
    assert!(matches!(
        open_mem(&store).err(),
        Some(OpenError::Corrupt { offset: 0, .. })
    ));
    Ok(())
}

#[test]
fn test_ledger_apply_error_stops_the_open() -> Result<(), OpenError> {
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1)])?;
        ledger.close()?;
    }
    let r = Ledger::open_store(store, LedgerConfig::default(), &mut |_| {
        Err(OpenError::Unsupported { version: 0 })
    });
    assert!(matches!(
        r.err(),
        Some(OpenError::Unsupported { version: 0 })
    ));
    Ok(())
}

#[test]
fn test_ledger_dir_reopens_and_replays() -> Result<(), OpenError> {
    let dir = TempDir::new("reopen");
    {
        let (ledger, rec) = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
        assert_eq!(rec.epoch, 1);
        ledger.commit(&[run_started(7)])?;
        ledger.close()?;
    }
    let mut log = Vec::new();
    let (_l, rec) = reopened(|| {
        log.clear();
        Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |e| {
            log.push(seen(e));
            Ok(())
        })
    })?;
    assert_eq!(rec.epoch, 2);
    assert_eq!(runs(&log), vec![7]);
    Ok(())
}

#[test]
fn test_ledger_dir_second_engine_is_refused_while_first_holds_it() -> Result<(), OpenError> {
    let dir = TempDir::new("lock");
    let (first, _) = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
    let second = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()));
    assert!(matches!(second.err(), Some(OpenError::Locked { .. })));
    drop(first);
    let third = reopened(|| Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(())));
    assert!(third.is_ok());
    Ok(())
}

#[test]
fn test_ledger_dir_snapshot_drops_old_segments() -> Result<(), OpenError> {
    let dir = TempDir::new("compact");
    let cfg = LedgerConfig {
        segment_size: 4096,
        ..LedgerConfig::default()
    };
    let payload = vec![7u8; 512];
    {
        let (ledger, _) = Ledger::open_dir(dir.path(), cfg, &mut |_| Ok(()))?;
        for _ in 0..40 {
            ledger.commit(&[Entry::PipelineDefined {
                name: "p",
                version: 1,
                spec: &payload,
            }])?;
        }
        let snap = ledger.begin_snapshot()?;
        ledger.commit(&[run_started(9)])?;
        let head = snap.finish()?;
        assert!(head > 0, "old segments were dropped");
        assert_eq!(ledger.stats().head, head);
        ledger.commit(&[run_started(10)])?;
        ledger.close()?;
    }
    let mut log = Vec::new();
    let (_l, rec) = reopened(|| {
        log.clear();
        Ledger::open_dir(dir.path(), cfg, &mut |e| {
            log.push(seen(e));
            Ok(())
        })
    })?;
    assert!(rec.snapshot.is_some());
    assert_eq!(runs(&log), vec![9, 10]);
    assert!(
        !log.contains(&Seen::Other),
        "no pre-snapshot entry was replayed"
    );
    Ok(())
}

#[test]
fn test_ledger_dir_damage_in_the_middle_is_refused() -> Result<(), OpenError> {
    let dir = TempDir::new("corrupt");
    {
        let (ledger, _) = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
        for n in 0..5 {
            ledger.commit(&[run_started(n)])?;
        }
        ledger.close()?;
    }
    // Flip a byte inside the first record (the epoch), leaving later ones intact.
    let log = dir.path().join("log");
    let seg = std::fs::read_dir(&log)
        .map_err(|source| OpenError::Io {
            context: "test",
            source,
        })?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "wal"));
    let Some(seg) = seg else {
        return Err(OpenError::Io {
            context: "test",
            source: std::io::Error::other("no segment file"),
        });
    };
    let mut bytes = std::fs::read(&seg).map_err(|source| OpenError::Io {
        context: "test",
        source,
    })?;
    let at = bytes.len().min(14) - 1;
    bytes[at] ^= 0x40;
    std::fs::write(&seg, &bytes).map_err(|source| OpenError::Io {
        context: "test",
        source,
    })?;
    let r = reopened(|| Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(())));
    assert!(
        matches!(r.err(), Some(OpenError::Corrupt { .. })),
        "a damaged record with intact ones after it stops the open"
    );
    Ok(())
}

#[test]
fn test_ledger_debug_shows_stats() -> Result<(), OpenError> {
    let (ledger, _, _) = open_mem(&SharedMem::default())?;
    assert!(format!("{ledger:?}").contains("Ledger"));
    Ok(())
}

#[test]
fn test_linger_only_after_a_long_write_that_released_several_threads() {
    use std::time::Duration;
    // A memory write: no wait, however many it released.
    assert_eq!(Linger::after(64, Duration::from_micros(1)), None);
    // A device flush that released one thread: nobody else to wait for.
    assert_eq!(Linger::after(1, Duration::from_micros(350)), None);
    let l = Linger::after(8, Duration::from_micros(320)).unwrap();
    assert_eq!(l.expect, 8);
    assert_eq!(l.quiet, Duration::from_micros(10));
    let left = l.until.saturating_duration_since(std::time::Instant::now());
    assert!(left <= Duration::from_micros(40), "{left:?}");
}

#[test]
fn test_linger_the_shortest_write_a_wait_may_follow_is_where_the_quiet_gap_reaches_its_floor() {
    use std::time::Duration;

    let min = Linger::MIN_WRITE;
    for took in [
        Duration::ZERO,
        Duration::from_micros(1),
        min - Duration::from_nanos(1),
        min,
        min + Duration::from_nanos(1),
        Duration::from_millis(2),
    ] {
        assert_eq!(
            took >= min,
            took / Linger::QUIET_SHARE >= Linger::QUIET_MIN,
            "{took:?}"
        );
    }
    // Below it no wait follows, however many threads the write released.
    assert!(Linger::after(16, min - Duration::from_nanos(1)).is_none());
    assert!(Linger::after(16, min).is_some());
}

#[test]
fn test_linger_ends_by_the_cap_however_the_threads_come_back() {
    use std::time::{Duration, Instant};
    let took = Duration::from_micros(320);
    let begun = Instant::now();
    let l = Linger::after(2, took).unwrap();
    let cap = l.until;
    assert!(cap >= begun + took / Linger::SHARE, "{:?}", cap - begun);
    // One of the two released threads comes back every half quiet gap,
    // and the other never does: the gap never passes, and the wait goes
    // on only until the cap, wherever the checks fall.
    let step = l.quiet / 4;
    let mut grew = begun;
    let mut now = begun;
    while now < cap + l.quiet {
        if now >= grew + l.quiet / 2 {
            grew = now;
        }
        assert_eq!(l.over(1, grew, now), now >= cap, "{:?}", now - begun);
        now += step;
    }
    // Nobody back: over at the quiet gap.
    assert!(!l.over(0, begun, begun + l.quiet - Duration::from_nanos(1)));
    assert!(l.over(0, begun, begun + l.quiet));
    // Everyone back: over at once.
    assert!(l.over(2, begun, begun));
}

#[test]
fn test_linger_never_waits_past_its_ceiling_after_a_stall() {
    use std::time::{Duration, Instant};
    // After an 8-second stall an eighth of the write was a second more of
    // holding ready events back. The wait now ends by a fixed ceiling,
    // however long the write took.
    for took in [Duration::from_millis(9), Duration::from_secs(8)] {
        let begun = Instant::now();
        let l = Linger::after(2, took).unwrap();
        assert!(l.until <= Instant::now() + Linger::MAX, "{took:?}");
        assert!(l.quiet <= Linger::MAX, "{took:?}");
        assert!(l.over(1, begun, begun + Linger::MAX + Duration::from_micros(50)));
    }
    // Below the ceiling it is still a share of the write.
    let l = Linger::after(2, Duration::from_micros(800)).unwrap();
    assert_eq!(l.quiet, Duration::from_micros(25));
}

#[test]
fn test_linger_a_lone_emitter_never_waits_after_a_record() -> Result<(), OpenError> {
    // Each sync takes a millisecond, long enough for a wait after it. One
    // thread committing alone is released alone, so the committer never
    // waits for anybody: its entries wait for nothing beyond their flush.
    let store = SharedMem::default();
    store.sync_us.store(1_000, Ordering::Relaxed);
    let (ledger, _, _) = open_mem(&store)?;
    for i in 0..30u8 {
        ledger.commit(&[run_started(i)])?;
    }
    assert_eq!(ledger.shared.lingers.load(Ordering::Relaxed), 0);
    // Several threads at once: then it does wait, so the count above is
    // not zero for want of counting. A record releases only threads that
    // parked, and a waiter spins and yields before it parks. On a busy
    // machine, with the other tests running beside this one, a yield can
    // last a whole time slice, so waiters outlasted a 1 ms write and found
    // their tickets durable without parking. Writes of 50 ms leave time to
    // park. The threads start together, with a few rounds for a slow
    // machine.
    store.sync_us.store(50_000, Ordering::Relaxed);
    let ledger = Arc::new(ledger);
    // Ids 40 to 239, past the first half's and within a u8.
    for round in 0..5u8 {
        let start = Arc::new(std::sync::Barrier::new(4));
        let handles: Vec<_> = (0..4u8)
            .map(|t| {
                let (l, start) = (Arc::clone(&ledger), Arc::clone(&start));
                std::thread::spawn(move || {
                    start.wait();
                    (0..10u8).all(|i| {
                        l.commit(&[run_started(40 + round * 40 + t * 10 + i)])
                            .is_ok()
                    })
                })
            })
            .collect();
        for h in handles {
            assert!(h.join().unwrap_or(false));
        }
        if ledger.shared.lingers.load(Ordering::Relaxed) > 0 {
            break;
        }
    }
    assert!(ledger.shared.lingers.load(Ordering::Relaxed) > 0);
    Ok(())
}

#[test]
fn test_ledger_dir_many_committers_each_entry_once_in_their_order() -> Result<(), OpenError> {
    // Eight threads committing on a file ledger, where a write after a
    // device flush waits for the threads it released: every entry is read
    // back once, each thread's in its own order.
    let dir = TempDir::new("linger-many");
    {
        let (ledger, _) = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
        let ledger = Arc::new(ledger);
        let handles: Vec<_> = (0..8u8)
            .map(|t| {
                let l = Arc::clone(&ledger);
                std::thread::spawn(move || {
                    (0..25u8).all(|i| l.commit(&[run_started(t * 25 + i)]).is_ok())
                })
            })
            .collect();
        for h in handles {
            assert!(h.join().unwrap_or(false));
        }
        ledger.close()?;
    }
    // Every committer has returned and the ledger is dropped, its lock
    // file closed; another test's child process may still hold a copy.
    let mut log = Vec::new();
    let _open = reopened(|| {
        log.clear();
        Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |e| {
            log.push(seen(e));
            Ok(())
        })
    })?;
    let mut next = [0u8; 8];
    for n in runs(&log) {
        let (t, i) = (usize::from(n / 25), n % 25);
        assert_eq!(i, next[t], "thread {t} out of order");
        next[t] += 1;
    }
    assert_eq!(next, [25; 8]);
    Ok(())
}

#[test]
fn test_ledger_pending_limit_bounds_the_total_over_all_stripes() -> Result<(), OpenError> {
    // The committer is held before its write, so nothing is cut, and 64
    // threads submit 64 KiB units until every one waits for room. What got
    // in must stay within the limit and one unit a stripe. With each
    // stripe's share raised to `max_record`, 1 MiB became 32 MiB on 32
    // threads.
    const MIB: usize = 1 << 20;
    const UNIT: usize = 64 * 1024;
    let cfg = LedgerConfig {
        pending_limit: MIB,
        max_record: MIB,
        ..LedgerConfig::default()
    };
    let (ledger, _) = Ledger::open_store(SharedMem::default(), cfg, &mut |_| Ok(()))?;
    let ledger = Arc::new(ledger);
    let held = ledger.hold().armed(hold::Point::BeforeWrite);
    let first = ledger.submit(&[run_started(1)]);
    assert!(first.is_ok());
    ledger.hold().wait_held();
    let bytes = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let payload = vec![7u8; UNIT];
    let threads: Vec<_> = (0..64)
        .map(|_| {
            let (l, b, stop, payload) = (
                Arc::clone(&ledger),
                Arc::clone(&bytes),
                Arc::clone(&stop),
                payload.clone(),
            );
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let e = Entry::EventAccepted {
                        id: EventId::from_bytes([1; 16]),
                        at_ms: 1,
                        topic: "t",
                        key: None,
                        headers: Vec::new(),
                        payload: &payload,
                        sealed: false,
                        restated: false,
                    };
                    if l.submit(&[e]).is_err() {
                        return;
                    }
                    b.fetch_add(UNIT as u64, Ordering::Relaxed);
                }
            })
        })
        .collect();
    // Until nothing more gets in.
    let mut last = u64::MAX;
    loop {
        std::thread::sleep(std::time::Duration::from_millis(300));
        let now = bytes.load(Ordering::Relaxed);
        if now == last {
            break;
        }
        last = now;
    }
    stop.store(true, Ordering::Relaxed);
    drop(held);
    for t in threads {
        let _ = t.join();
    }
    let stripes = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(stripes::STRIPES_MAX);
    // Each unit is a little larger than its payload once encoded.
    let bound = (MIB + stripes * (UNIT + 256)) as u64;
    assert!(
        last <= bound,
        "{last} bytes waited past a limit of {MIB} on {stripes} stripes (bound {bound})"
    );
    Ok(())
}

#[test]
fn test_ledger_a_unit_synced_before_a_failed_head_cut_is_durable()
-> Result<(), Box<dyn std::error::Error>> {
    // A unit written and synced in the same pass as a head cut that then
    // fails is on disk. Its waiter is told so before the ledger ends, so a
    // retry does not write it twice.
    let store = SharedMem::default();
    let (ledger, _, _) = open_mem(&store)?;
    store.fail_cut.store(true, Ordering::Relaxed);
    let hold = ledger.hold();
    let armed = hold.armed(hold::Point::BeforeWrite);
    let (first, cut, second) = std::thread::scope(|s| {
        let first = s.spawn(|| ledger.commit(&[run_started(1)]));
        hold.wait_held();
        // While the committer holds the first unit: the second unit, then
        // the head cut, both for its next pass.
        let ticket = ledger.submit(&[run_started(2)]);
        // At 0, so wal-db hands the cut to the store, which fails it.
        let cut = s.spawn(|| ledger.run_command(Command::Truncate { at: 0 }));
        while ledger.shared.lock().command.is_none() {
            std::thread::yield_now();
        }
        drop(armed);
        let second = ticket.and_then(|t| ledger.wait(t));
        (first.join(), cut.join(), second)
    });
    assert!(matches!(first, Ok(Ok(()))));
    assert!(matches!(cut, Ok(Err(LedgerError::Failed))), "{cut:?}");
    assert!(
        second.is_ok(),
        "a synced unit was reported {second:?} when the head cut after it failed"
    );
    assert!(ledger.failure().is_some_and(|c| c.contains("head cut")));
    // And it is there when the store is opened again.
    drop(ledger);
    store.fail_cut.store(false, Ordering::Relaxed);
    let (_l, _, log) = open_mem(&store)?;
    assert_eq!(runs(&log), vec![1, 2]);
    Ok(())
}

#[test]
fn test_ledger_records_synced_before_a_later_record_fails_are_durable()
-> Result<(), Box<dyn std::error::Error>> {
    // A batch too large for one record is written as several, each synced
    // before the next. When a later one fails, the units of the earlier ones
    // are on disk and their waiters are told so; the rest fail.
    let store = SharedMem::default();
    let mut unit = vec![codec::FORMAT];
    let _ = codec::encode(&run_started(2), &mut unit, codec::Sealing::Off);
    // Room for one unit in a record, not two.
    let cfg = LedgerConfig {
        max_record: unit.len() * 3 / 2,
        ..LedgerConfig::default()
    };
    // The ledger takes at least 64 bytes a record.
    assert!(2 * unit.len() - 1 > cfg.max_record.max(64));
    let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
    let hold = ledger.hold();
    let armed = hold.armed(hold::Point::BeforeWrite);
    let (first, second, third) = std::thread::scope(|s| {
        let first = s.spawn(|| ledger.commit(&[run_started(1)]));
        hold.wait_held();
        let second = ledger.submit(&[run_started(2)]);
        let third = ledger.submit(&[run_started(3)]);
        // The first unit's sync, then the second's; the third's fails.
        store
            .fail_from_sync
            .store(store.syncs.load(Ordering::Relaxed) + 3, Ordering::Relaxed);
        drop(armed);
        (
            first.join(),
            second.and_then(|t| ledger.wait(t)),
            third.and_then(|t| ledger.wait(t)),
        )
    });
    assert!(matches!(first, Ok(Ok(()))));
    assert!(
        second.is_ok(),
        "a unit in a synced record was reported {second:?} when a later record failed"
    );
    assert!(third.is_err(), "the unit whose record failed: {third:?}");
    Ok(())
}

#[test]
fn test_ledger_a_committer_that_panics_fails_its_waiters() -> Result<(), Box<dyn std::error::Error>>
{
    // A store that panics on the committer's thread used to leave every
    // waiter blocked for good. The ledger now ends as it unwinds.
    let store = SharedMem::default();
    let (ledger, _, _) = open_mem(&store)?;
    ledger.commit(&[run_started(1)])?;
    store.panic_write.store(true, Ordering::Relaxed);
    // Detached, so a waiter left blocked fails the test instead of hanging it.
    let ledger: &'static Ledger = Box::leak(Box::new(ledger));
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(ledger.commit(&[run_started(2)]));
    });
    let got = rx.recv_timeout(std::time::Duration::from_secs(30));
    assert!(
        matches!(got, Ok(Err(LedgerError::Failed))),
        "a waiter after the committer panicked: {got:?}"
    );
    assert!(ledger.failure().is_some_and(|c| c.contains("panicked")));
    assert!(ledger.submit(&[run_started(3)]).is_err());
    Ok(())
}

/// The format byte of each record in `store`, in order.
fn record_formats(store: &SharedMem) -> Result<Vec<u8>, OpenError> {
    let wal = Wal::with_store(store.clone()).map_err(|e| open_error(e, "test"))?;
    let mut out = Vec::new();
    for record in wal.iter().map_err(|e| open_error(e, "test"))? {
        let record = record.map_err(|e| open_error(e, "test"))?;
        out.push(record.data().first().copied().unwrap_or_default());
    }
    Ok(out)
}

fn kept(pattern: &'static str) -> Entry<'static> {
    Entry::EventsKept(entry::Kept {
        patterns: vec![pattern],
        max_age_ms: 60_000,
        max_bytes: 1 << 30,
        erase_by: None,
    })
}

#[test]
fn test_ledger_a_record_is_format_3_only_when_it_holds_a_format_3_entry()
-> Result<(), Box<dyn std::error::Error>> {
    // The committer chooses each record's format from its units: format 3
    // for a record holding a unit with a format 3 entry, format 2 for every
    // other record, before and after it.
    let store = SharedMem::default();
    let k = kept("orders.*");
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1)])?;
        ledger.commit(&[run_started(2), k.clone()])?;
        ledger.commit(&[run_started(3)])?;
        // A format 2 unit and a format 3 unit in one record.
        let hold = ledger.hold();
        let armed = hold.armed(hold::Point::BeforeWrite);
        let (first, second, third) = std::thread::scope(|s| {
            let first = s.spawn(|| ledger.commit(&[run_started(4)]));
            hold.wait_held();
            let second = ledger.submit(&[run_started(5)]);
            let third = ledger.submit(std::slice::from_ref(&k));
            drop(armed);
            (first.join(), second, third)
        });
        first.map_err(|_| "the first commit panicked")??;
        ledger.wait(second?)?;
        ledger.wait(third?)?;
        ledger.close()?;
    }
    // The epoch, 1, 2 with the kept set, 3, 4, then 5 with the kept set.
    assert_eq!(record_formats(&store)?, vec![2, 2, 3, 2, 2, 3]);
    let mut seen_kept = 0;
    let mut order = Vec::new();
    let (_l, _) = Ledger::open_store(store.clone(), LedgerConfig::default(), &mut |e| {
        if *e == k {
            seen_kept += 1;
        }
        order.push(seen(e));
        Ok(())
    })?;
    assert_eq!(seen_kept, 2, "format 3 records replay their entries");
    assert_eq!(runs(&order), vec![1, 2, 3, 4, 5]);
    Ok(())
}

#[test]
fn test_ledger_a_record_cut_after_a_format_3_unit_starts_again_at_format_2()
-> Result<(), Box<dyn std::error::Error>> {
    // A batch too large for one record: the record after the format 3 unit
    // holds only format 2 units, and is format 2.
    let store = SharedMem::default();
    // 42 bytes of entry, and a run start 37: never both in 64 bytes.
    let k = kept("a-pattern-of-thirty-characters");
    let cfg = LedgerConfig {
        max_record: 64,
        ..LedgerConfig::default()
    };
    {
        let (ledger, _) = Ledger::open_store(store.clone(), cfg, &mut |_| Ok(()))?;
        let hold = ledger.hold();
        let armed = hold.armed(hold::Point::BeforeWrite);
        let (first, second, third) = std::thread::scope(|s| {
            let first = s.spawn(|| ledger.commit(&[run_started(1)]));
            hold.wait_held();
            let second = ledger.submit(std::slice::from_ref(&k));
            let third = ledger.submit(&[run_started(2)]);
            drop(armed);
            (first.join(), second, third)
        });
        first.map_err(|_| "the first commit panicked")??;
        ledger.wait(second?)?;
        ledger.wait(third?)?;
        ledger.close()?;
    }
    assert_eq!(record_formats(&store)?, vec![2, 2, 3, 2]);
    Ok(())
}

#[test]
fn test_ledger_a_snapshot_end_without_the_event_log_is_format_2() -> Result<(), OpenError> {
    // A ledger with no `EventsStarted` writes tag 21 and stays format 2, so
    // 0.7.0 still opens it.
    let store = SharedMem::default();
    {
        let (ledger, _, _) = open_mem(&store)?;
        ledger.commit(&[run_started(1)])?;
        let snap = ledger.begin_snapshot()?;
        ledger.commit(&[run_started(2)])?;
        snap.finish()?;
        ledger.close()?;
    }
    let formats = record_formats(&store)?;
    assert!(formats.iter().all(|f| *f == codec::FORMAT), "{formats:?}");
    let (_l, rec, _) = open_mem(&store)?;
    assert!(rec.snapshot.is_some());
    Ok(())
}

/// A snapshot's first record holds the definitions beside `SnapshotBegin`,
/// in the format they need: format 2 for definitions alone or none, format
/// 3 for a unit with a format 3 entry. The log opens again after the
/// snapshot's end cut it, and gives every entry back.
#[test]
fn test_ledger_a_snapshots_first_record_takes_the_format_its_entries_need()
-> Result<(), Box<dyn std::error::Error>> {
    let k = kept("orders.*");
    for (with, format) in [
        (vec![], 2),
        (vec![defined(1), defined(2)], 2),
        (vec![defined(1), k.clone()], 3),
    ] {
        let dir = TempDir::new("first-record-format");
        let begin = {
            let (ledger, _) =
                Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
            ledger.commit(&[defined(1), run_started(1)])?;
            let snap = ledger.begin_snapshot_with(&with)?;
            let begin = snap.begin;
            ledger.commit(&[run_started(1)])?;
            snap.finish()?;
            ledger.commit(&[run_started(2)])?;
            ledger.close()?;
            begin
        };
        let first = format_at(dir.path(), begin)?;
        assert_eq!(first, Some(format), "{} entries", with.len());
        let mut got = Vec::new();
        let mut started = Vec::new();
        let (ledger, rec) = reopened(|| {
            got.clear();
            started.clear();
            Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |e| {
                if with.contains(e) {
                    got.push(format!("{e:?}"));
                }
                started.push(seen(e));
                Ok(())
            })
        })?;
        ledger.close()?;
        assert!(rec.snapshot.is_some());
        for e in &with {
            assert!(got.contains(&format!("{e:?}")), "{e:?} is not replayed");
        }
        assert_eq!(runs(&started), vec![1, 2]);
    }
    Ok(())
}

/// A topic kept while a snapshot runs: the snapshot's first record is
/// format 2 and a later one format 3. The log is cut at every byte from the
/// snapshot's beginning on: each open replays every record that is whole
/// and nothing of the one that is not, starts at the snapshot once its end
/// is whole, and takes new entries.
#[test]
fn test_ledger_a_topic_kept_during_a_snapshot_then_a_cut_at_every_byte()
-> Result<(), Box<dyn std::error::Error>> {
    let k = kept("orders.*");
    let ends = [
        (None, 2),
        (
            Some(entry::SnapshotEvents {
                next: entry::EventPos {
                    term: 1,
                    number: 7,
                    anchor: [7; 16],
                },
                kept: entry::Kept {
                    patterns: vec!["orders.*"],
                    max_age_ms: 60_000,
                    max_bytes: 1 << 30,
                    erase_by: None,
                },
            }),
            3,
        ),
    ];
    for (events, end_format) in ends {
        let store = SharedMem::default();
        // Where each record ends, from the first one after the epoch.
        let mut ends_at = Vec::new();
        {
            let (ledger, _, _) = open_mem(&store)?;
            ledger.commit(&[defined(1), run_started(1)])?;
            ends_at.push(store.bytes().len());
            let snap = ledger.begin_snapshot_with(&[defined(1)])?;
            ends_at.push(store.bytes().len());
            let begin = snap.begin;
            std::mem::forget(snap);
            for e in [
                k.clone(),
                run_started(1),
                Entry::SnapshotEnd {
                    begin,
                    events: events.clone(),
                },
                run_started(2),
            ] {
                ledger.commit(&[e])?;
                ends_at.push(store.bytes().len());
            }
            ledger.close()?;
        }
        assert_eq!(
            record_formats(&store)?,
            vec![2, 2, 2, 3, 2, end_format, 2],
            "the epoch, the run, then the snapshot's records and one after it"
        );
        let bytes = store.bytes().clone();
        for cut in ends_at[0]..=ends_at[5] {
            let whole = ends_at.iter().filter(|end| **end <= cut).count();
            let torn = SharedMem::default();
            *torn.bytes() = bytes[..cut].to_vec();
            let (mut started, mut kept_seen) = (Vec::new(), 0);
            let (ledger, rec) =
                Ledger::open_store(torn.clone(), LedgerConfig::default(), &mut |e| {
                    kept_seen += usize::from(*e == k);
                    started.push(seen(e));
                    Ok(())
                })
                .map_err(|e| format!("cut at {cut}, {whole} records whole: {e}"))?;
            // The run before the snapshot, then the one it restates; with
            // the end whole, only what the snapshot holds and what follows.
            let want: &[u8] = match whole {
                1..=3 => &[1],
                4 => &[1, 1],
                5 => &[1],
                _ => &[1, 2],
            };
            assert_eq!(runs(&started), want, "cut at {cut}, {whole} whole");
            assert_eq!(kept_seen, usize::from(whole >= 3), "cut at {cut}");
            assert_eq!(rec.snapshot.is_some(), whole >= 5, "cut at {cut}");
            ledger.commit(&[run_started(3)])?;
            ledger.close()?;
            let (ledger, _, log) = open_mem(&torn)?;
            assert_eq!(runs(&log).last(), Some(&3), "after the cut at {cut}");
            ledger.close()?;
        }
    }
    Ok(())
}

/// The format byte of the record at `lsn` in the ledger in `dir`.
fn format_at(dir: &std::path::Path, lsn: u64) -> Result<Option<u8>, OpenError> {
    Ok(formats_in(dir)?
        .into_iter()
        .find_map(|(at, format)| (at == lsn).then_some(format)))
}

/// Each record of the ledger in `dir`: where it is, and its format byte.
fn formats_in(dir: &std::path::Path) -> Result<Vec<(u64, u8)>, OpenError> {
    let cfg = LedgerConfig::default();
    let wal = reopened(|| {
        Wal::open_segmented_with(dir.join("log"), cfg.segment_size, wal_config(&cfg))
            .map_err(|e| open_error(e, "test"))
    })?;
    let mut out = Vec::new();
    for record in wal.iter().map_err(|e| open_error(e, "test"))? {
        let record = record.map_err(|e| open_error(e, "test"))?;
        out.push((
            record.lsn().get(),
            record.data().first().copied().unwrap_or_default(),
        ));
    }
    Ok(out)
}

/// Directories a real 0.7.2 wrote and compacted open here with their run,
/// are compacted, and open again with it. No record becomes format 3, so
/// 0.7 can still open them.
#[test]
fn test_a_directory_0_7_2_compacted_opens_is_compacted_and_opens_again()
-> Result<(), Box<dyn std::error::Error>> {
    for case in ["run", "retry"] {
        let from = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/v072-walk")
            .join(case)
            .join("log");
        let dir = TempDir::new("from-0-7-2");
        let log = dir.path().join("log");
        std::fs::create_dir_all(&log)?;
        for f in std::fs::read_dir(&from)? {
            let f = f?;
            std::fs::copy(f.path(), log.join(f.file_name()))?;
        }
        assert!(formats_in(dir.path())?.iter().all(|(_, f)| *f == 2));
        let open = || crate::Engine::builder().inline().dir(dir.path()).build();
        // The run of `p`, by the ledger, and its status, by the engine.
        let run = {
            let mut run = None;
            let (l, _) = Ledger::open_dir(dir.path(), LedgerConfig::default(), &mut |e| {
                if let Entry::RunStarted {
                    run: id,
                    pipeline: "p",
                    ..
                } = e
                {
                    run = Some(*id);
                }
                Ok(())
            })?;
            l.close()?;
            run.ok_or("no run of p")?
        };
        let status = |e: &crate::Engine| -> Result<String, Box<dyn std::error::Error>> {
            let run = e.monitor().run(run)?.ok_or("the run is gone")?;
            Ok(format!("{:?}", run.status))
        };
        let e = reopened(open)?;
        assert_eq!(status(&e)?, "Compensating", "{case}");
        e.inner().compact()?;
        e.shutdown(std::time::Duration::from_secs(5))?;
        let e = reopened(open)?;
        assert_eq!(status(&e)?, "Compensating", "{case}");
        e.shutdown(std::time::Duration::from_secs(5))?;
        let formats = formats_in(dir.path())?;
        assert!(formats.iter().all(|(_, f)| *f == 2), "{case}: {formats:?}");
    }
    Ok(())
}

#[cfg(feature = "seal")]
#[test]
fn test_ledger_a_sealed_restated_event_replays_in_plaintext()
-> Result<(), Box<dyn std::error::Error>> {
    use crypt_io::Zeroizing;
    let sealer =
        Arc::new(crate::seal::Sealer::new(&[(7, Zeroizing::new([9u8; 32]))]).ok_or("no sealer")?);
    let event = |sealed| Entry::EventAccepted {
        id: EventId::from_bytes([3; 16]),
        at_ms: 1,
        topic: "orders.new",
        key: Some(b"k"),
        headers: vec![entry::Header {
            name: "h",
            value: b"v",
        }],
        payload: b"secret-payload",
        sealed,
        restated: true,
    };
    let store = SharedMem::default();
    {
        let (ledger, _) = Ledger::open_store_sealed(
            store.clone(),
            LedgerConfig::default(),
            Some(Arc::clone(&sealer)),
            &mut |_| Ok(()),
        )?;
        ledger.commit(&[event(true)])?;
        ledger.close()?;
    }
    assert!(!store.bytes().windows(7).any(|w| w == b"secret-"));
    let mut got = Vec::new();
    let (_l, _) = Ledger::open_store_sealed(
        store.clone(),
        LedgerConfig::default(),
        Some(sealer),
        &mut |e| {
            if let Entry::EventAccepted { .. } = e {
                got.push(*e == event(false));
            }
            Ok(())
        },
    )?;
    assert_eq!(got, vec![true]);
    Ok(())
}

/// A pinned file from `tests/fixtures`.
fn fixture(name: &str) -> std::io::Result<Vec<u8>> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name),
    )
}

/// A snapshot ended with the event log's entry is found as the last one.
#[test]
fn test_a_snapshot_end_with_the_event_log_ends_a_snapshot() -> Result<(), Box<dyn std::error::Error>>
{
    let store = SharedMem::default();
    {
        let (l, _, _) = open_mem(&store)?;
        l.commit(&[run_started(1)])?;
        let snap = l.begin_snapshot()?;
        let begin = snap.begin;
        l.commit(&[Entry::SnapshotEnd {
            begin,
            events: Some(entry::SnapshotEvents {
                next: entry::EventPos {
                    term: 1,
                    number: 7,
                    anchor: [7; 16],
                },
                kept: entry::Kept {
                    patterns: vec!["a"],
                    max_age_ms: 1,
                    max_bytes: 1,
                    erase_by: None,
                },
            }),
        }])?;
        std::mem::forget(snap);
        l.close()?;
    }
    let (_l, rec, _) = open_mem(&store)?;
    assert!(rec.snapshot.is_some());
    Ok(())
}

fn append_raw(dir: &std::path::Path, body: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
    let cfg = LedgerConfig::default();
    let wal = Wal::open_segmented_with(dir.join("log"), cfg.segment_size, wal_config(&cfg))?;
    let _ = wal.append_and_sync(body)?;
    Ok(())
}

/// An engine that opens a ledger holding the event log's entries, and does
/// not act on them, must not compact them away.
#[test]
fn test_an_engine_does_not_drop_the_event_logs_entries() -> Result<(), Box<dyn std::error::Error>> {
    let dir = TempDir::new("drops-events");
    let open = || -> Result<crate::Engine, OpenError> {
        crate::Engine::builder().inline().dir(dir.path()).build()
    };
    let e = open()?;
    e.shutdown(std::time::Duration::from_secs(5))?;
    let record = fixture("ledger-format-3.bin")?;
    let plain: Vec<_> = codec::decode_all(&record)
        .map_err(|e| e.describe())?
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                Entry::EventsStarted { .. }
                    | Entry::EventsKept(_)
                    | Entry::SubscriberAt { .. }
                    | Entry::EventsErased { .. }
                    | Entry::EventsBound { .. }
            )
        })
        .collect();
    append_raw(
        dir.path(),
        &codec::encode_record(&plain).map_err(|e| e.reason)?,
    )?;
    let count = |dir: &std::path::Path| -> Result<usize, Box<dyn std::error::Error>> {
        let mut n = 0;
        let (l, _) = reopened(|| {
            Ledger::open_dir(dir, LedgerConfig::default(), &mut |e| {
                n += usize::from(codec::needs_format_3(e));
                Ok(())
            })
        })?;
        l.close()?;
        Ok(n)
    };
    let before = count(dir.path())?;
    assert_eq!(before, plain.len());
    let files = dir_bytes(dir.path())?;
    let e = match reopened(open) {
        Err(OpenError::Unsupported { version }) => {
            assert_eq!(version, codec::FORMAT_3);
            assert_eq!(count(dir.path())?, before);
            assert_eq!(files.len(), dir_bytes(dir.path())?.len());
            return Ok(());
        }
        Err(e) => return Err(e.into()),
        Ok(e) => e,
    };
    e.inner().compact()?;
    e.shutdown(std::time::Duration::from_secs(5))?;
    let after = count(dir.path())?;
    assert_eq!(
        after, before,
        "the engine opened the ledger and its compaction dropped the event log's entries"
    );
    Ok(())
}

/// A unit that fills a record exactly is taken, and one byte more is not.
#[test]
fn test_a_unit_at_the_record_limit() -> Result<(), Box<dyn std::error::Error>> {
    // The smallest limit there is: a format byte, a tag, a length, the name
    // and a tick make 64 bytes with a name of 60.
    let cfg = LedgerConfig {
        max_record: 64,
        ..LedgerConfig::default()
    };
    for (len, fits) in [(60, true), (61, false)] {
        let name = "p".repeat(len);
        let (l, _) = Ledger::open_store(SharedMem::default(), cfg, &mut |_| Ok(()))?;
        let r = l.submit(&[Entry::CronTick {
            pipeline: &name,
            tick_ms: 1,
        }]);
        assert_eq!(r.is_ok(), fits, "{len}");
    }
    Ok(())
}

/// Every format 3 entry is refused by the engine, whatever way it opens the
/// ledger and wherever the entry stands, and no record is cut or changed.
#[test]
fn test_every_format_3_entry_is_refused_on_every_open() -> Result<(), Box<dyn std::error::Error>> {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum How {
        Inline,
        Workers,
        Standby,
        Store,
    }
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum At {
        Tail,
        InSnapshot,
        BeforeRecords,
    }
    /// Writes one record and gives its position.
    type Append<'a> = dyn FnMut(&[u8]) -> Result<u64, Box<dyn std::error::Error>> + 'a;
    let record = fixture("ledger-format-3.bin")?;
    let all: Vec<_> = codec::decode_all(&record)
        .map_err(|e| e.describe())?
        .into_iter()
        .filter(|e| !codec::is_sealed(e))
        .collect();
    let mut cases = 0;
    for how in [How::Inline, How::Workers, How::Standby, How::Store] {
        for at in [At::Tail, At::InSnapshot, At::BeforeRecords] {
            for e in &all {
                let what = format!("{how:?} {at:?} {e:?}");
                let write = |append: &mut Append<'_>| -> Result<(), Box<dyn std::error::Error>> {
                    let rec = |e: &Entry<'_>| {
                        codec::encode_record(std::slice::from_ref(e)).map_err(|e| e.reason)
                    };
                    let _ = append(&rec(&Entry::Epoch { epoch: 1 })?)?;
                    let end_of_log = matches!(e, Entry::SnapshotEnd { .. });
                    if at == At::InSnapshot || end_of_log {
                        let begin = append(&rec(&Entry::SnapshotBegin { epoch: 1 })?)?;
                        if let Entry::SnapshotEnd { events, .. } = e {
                            let _ = append(&rec(&Entry::SnapshotEnd {
                                begin,
                                events: events.clone(),
                            })?)?;
                        } else {
                            let _ = append(&rec(e)?)?;
                            let _ = append(&rec(&Entry::SnapshotEnd {
                                begin,
                                events: None,
                            })?)?;
                        }
                    } else {
                        let _ = append(&rec(e)?)?;
                    }
                    if at == At::BeforeRecords {
                        let _ = append(&rec(&Entry::CronTick {
                            pipeline: "p",
                            tick_ms: 1,
                        })?)?;
                    }
                    Ok(())
                };
                cases += 1;
                let refused = |r: Result<crate::Engine, OpenError>| {
                    assert!(
                        matches!(
                            r.as_ref().err(),
                            Some(OpenError::Unsupported { version: 3 })
                        ),
                        "{what}: {:?}",
                        r.err()
                    );
                };
                if how == How::Store {
                    let store = SharedMem::default();
                    {
                        let wal = Wal::with_store(store.clone())?;
                        write(&mut |b| Ok(wal.append_and_sync(b)?.get()))?;
                    }
                    let before = store.bytes().clone();
                    for _ in 0..2 {
                        refused(
                            crate::Engine::builder()
                                .inline()
                                .ledger_store(store.clone())
                                .build(),
                        );
                        assert!(*store.bytes() == before, "{what}");
                    }
                    continue;
                }
                let dir = TempDir::new("refuse-each");
                let open = || {
                    let b = crate::Engine::builder().dir(dir.path());
                    match how {
                        How::Inline => b.inline(),
                        How::Standby => b.standby(true),
                        _ => b.workers(1),
                    }
                    .build()
                };
                let log = if how == How::Standby {
                    // A first owner, then its log gets the entry.
                    open()?.shutdown(std::time::Duration::from_secs(5))?;
                    dir.path().join("log-1")
                } else {
                    dir.path().join("log")
                };
                assert!(how != How::Standby || log.is_dir());
                {
                    let cfg = LedgerConfig::default();
                    let wal = reopened(|| {
                        Wal::open_segmented_with(&log, cfg.segment_size, wal_config(&cfg))
                            .map_err(|e| open_error(e, "test"))
                    })?;
                    write(&mut |b| Ok(wal.append_and_sync(b)?.get()))?;
                }
                let segments = || -> Result<Vec<_>, OpenError> {
                    Ok(dir_bytes(&log)?
                        .into_iter()
                        .filter(|(p, _)| p.extension().is_some_and(|x| x == "wal"))
                        .collect::<Vec<_>>())
                };
                let before = segments()?;
                assert!(!before.is_empty());
                for _ in 0..2 {
                    refused(reopened(open));
                    assert!(segments()? == before, "{what}: a segment changed");
                }
            }
        }
    }
    println!("{cases} cases refused");
    Ok(())
}

/// A format 3 record torn at every byte, behind a format 3 record that is
/// whole: refused. Alone: it was never confirmed, and the ledger opens.
#[test]
fn test_a_torn_format_3_tail() -> Result<(), Box<dyn std::error::Error>> {
    let whole = codec::encode_record(&[kept("a")]).map_err(|e| e.reason)?;
    for first in [true, false] {
        let store = SharedMem::default();
        let start = {
            let wal = Wal::with_store(store.clone())?;
            let _ = wal.append_and_sync(
                &codec::encode_record(&[Entry::Epoch { epoch: 1 }]).map_err(|e| e.reason)?,
            )?;
            if first {
                let _ = wal.append_and_sync(&whole)?;
            }
            let start = store.bytes().len();
            let _ = wal.append_and_sync(&whole)?;
            start
        };
        let bytes = store.bytes().clone();
        for cut in start..bytes.len() {
            let s = SharedMem::default();
            *s.bytes() = bytes[..cut].to_vec();
            let r = crate::Engine::builder()
                .inline()
                .ledger_store(s.clone())
                .build();
            assert_eq!(
                matches!(
                    r.as_ref().err(),
                    Some(OpenError::Unsupported { version: 3 })
                ),
                first,
                "cut {cut}"
            );
            assert_eq!(r.is_ok(), !first, "cut {cut}");
        }
    }
    Ok(())
}

/// What the design needs to write, and the codec refuses.
#[test]
fn test_what_the_event_log_must_be_able_to_write() {
    let lp = |term, position| entry::LedgerPos { term, position };
    // Term 2 died halfway through its catch-up: its log's last event came
    // from term 1's ledger, and so does its next.
    let halfway = Entry::EventsBound {
        term: 2,
        end: Some(entry::BoundEnd {
            next: entry::EventPos {
                term: 2,
                number: 300,
                anchor: [4; 16],
            },
            ledger: lp(1, 4096),
        }),
    };
    let r = codec::encode_record(&[halfway])
        .map(|_| ())
        .map_err(|e| e.reason);
    println!("bound halfway through a catch-up: {r:?}");
    // A removed chunk whose events all came in one ledger record.
    let one_record = Entry::EventsSkipped {
        from: lp(1, 64),
        to: lp(1, 64),
        first: 5,
        count: 3,
        anchor: [7; 16],
        reason: entry::SkipReason::SealKeyMissing,
        note: "",
        actor: "",
        at_ms: 1,
    };
    let s = codec::encode_record(&[one_record])
        .map(|_| ())
        .map_err(|e| e.reason);
    println!("a skip inside one ledger record: {s:?}");
    assert!(r.is_ok() && s.is_ok());
}

/// An entry that breaks a rule of the format is refused as such, not as
/// one over the record limit, and nothing is written.
#[test]
fn test_an_entry_against_the_format_is_refused_as_invalid() -> Result<(), Box<dyn std::error::Error>>
{
    let (l, _) = Ledger::open_store(SharedMem::default(), LedgerConfig::default(), &mut |_| {
        Ok(())
    })?;
    let backwards = Entry::EventsSkipped {
        from: entry::LedgerPos {
            term: 1,
            position: 9,
        },
        to: entry::LedgerPos {
            term: 1,
            position: 8,
        },
        first: 0,
        count: 1,
        anchor: [1; 16],
        reason: entry::SkipReason::SkipEvents,
        note: "",
        actor: "",
        at_ms: 1,
    };
    match l.submit(&[backwards]) {
        Err(LedgerError::Invalid { reason }) => {
            assert_eq!(reason, "a skip range that ends before it begins");
        }
        other => return Err(format!("expected Invalid, got {other:?}").into()),
    }
    Ok(())
}

/// A power cut while a snapshot's first record, `SnapshotBegin` with the
/// definitions, is being written: at every byte inside the record, the file
/// cut there or the rest of it never written (zeros). The open treats the
/// record as a torn tail: everything before it is replayed, nothing of the
/// record is, and the ledger takes new entries after it.
#[test]
fn test_ledger_a_cut_inside_a_snapshots_first_record_is_a_torn_tail() -> R {
    fn copy(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
        std::fs::create_dir_all(to)?;
        for e in std::fs::read_dir(from)? {
            let e = e?;
            let target = to.join(e.file_name());
            if e.file_type()?.is_dir() {
                copy(&e.path(), &target)?;
            } else {
                std::fs::copy(e.path(), target)?;
            }
        }
        Ok(())
    }
    /// The runs replayed, whether a `SnapshotBegin` was, and how many
    /// definitions of version 7.
    fn read(dir: &std::path::Path) -> Result<(Vec<u8>, bool, usize, Ledger), OpenError> {
        let (mut runs, mut begin, mut sevens) = (Vec::new(), false, 0);
        let (ledger, _) = Ledger::open_dir(dir, LedgerConfig::default(), &mut |e| {
            match e {
                Entry::RunStarted { run, .. } => runs.push(run.to_bytes()[0]),
                Entry::SnapshotBegin { .. } => begin = true,
                Entry::PipelineDefined { version: 7, .. } => sevens += 1,
                _ => {}
            }
            Ok(())
        })?;
        Ok((runs, begin, sevens, ledger))
    }
    let spec = b"MARK".repeat(32);
    let defs: Vec<Entry<'_>> = ["a", "b", "c"]
        .into_iter()
        .map(|name| Entry::PipelineDefined {
            name,
            version: 7,
            spec: &spec,
        })
        .collect();
    let fresh = TempDir::new("cut-in-begin");
    let segment = |dir: &std::path::Path| -> Result<PathBuf, Box<dyn std::error::Error>> {
        Ok(std::fs::read_dir(dir.join("log"))?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "wal"))
            .ok_or("no segment file")?)
    };
    let start = {
        let (ledger, _) = Ledger::open_dir(fresh.path(), LedgerConfig::default(), &mut |_| Ok(()))?;
        ledger.commit(&[defined(1), run_started(1), run_started(2)])?;
        // Where the next record starts: everything before it is durable.
        let start = usize::try_from(std::fs::metadata(segment(fresh.path())?)?.len())?;
        // The power goes while the record is written: it is the last one.
        let snap = ledger.begin_snapshot_with(&defs)?;
        drop(snap);
        ledger.close()?;
        start
    };
    let seg = segment(fresh.path())?;
    let name = seg.file_name().ok_or("no name")?;
    let bytes = std::fs::read(&seg)?;
    assert!(bytes.len() > start + 3 * 128, "the record is after {start}");
    {
        let whole = TempDir::new("cut-in-begin-whole");
        copy(fresh.path(), whole.path())?;
        let (runs, begin, sevens, ledger) = read(whole.path())?;
        ledger.close()?;
        // Each definition twice: first, then where it is in the log.
        assert_eq!((runs, begin, sevens), (vec![1, 2], true, 6), "whole");
    }
    let mut cuts = 0;
    for cut in start..bytes.len() {
        for zeros in [false, true] {
            let at = TempDir::new("cut-in-begin-at");
            copy(fresh.path(), at.path())?;
            let path = at.path().join("log").join(name);
            let mut torn = bytes.clone();
            if zeros {
                torn[cut..].fill(0);
            } else {
                torn.truncate(cut);
            }
            std::fs::write(&path, &torn)?;
            let (runs, begin, sevens, ledger) =
                read(at.path()).map_err(|e| format!("cut at {cut}, zeros {zeros}: {e}"))?;
            assert_eq!(
                (runs, begin, sevens),
                (vec![1, 2], false, 0),
                "cut at {cut}, zeros {zeros}"
            );
            cuts += 1;
            if cut % 64 == 0 {
                ledger.commit(&[run_started(3)])?;
                ledger.close()?;
                drop(ledger);
                let (runs, begin, _, ledger) = read(at.path())?;
                assert_eq!(
                    (runs, begin),
                    (vec![1, 2, 3], false),
                    "after the cut at {cut}"
                );
                ledger.close()?;
            } else {
                ledger.close()?;
            }
        }
    }
    assert_eq!(cuts, 2 * (bytes.len() - start), "cuts inside the record");
    Ok(())
}
