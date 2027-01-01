//! Standby mode on real directories (D-076): takeovers, the fence, and
//! engines paused across a takeover. The crash suite plays the same pauses
//! with a power cut at every step (`crash_tests.rs`).

use std::{collections::BTreeSet, path::Path, thread};

use super::{
    Entry, FailureHook, Ledger, LedgerConfig, Recovered, hold::Point, owner, tests::TempDir,
};
use crate::{
    error::{LedgerError, OpenError},
    id::{EventId, RunId},
};

type R = Result<(), Box<dyn std::error::Error>>;

fn cfg() -> LedgerConfig {
    LedgerConfig {
        segment_size: 4096,
        ..LedgerConfig::default()
    }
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

fn filler() -> Entry<'static> {
    static SPEC: [u8; 700] = [7u8; 700];
    Entry::PipelineDefined {
        name: "filler",
        version: 1,
        spec: &SPEC,
    }
}

type Opened = (Ledger, Recovered, BTreeSet<u8>);

fn collect(
    open: impl FnOnce(
        &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Ledger, Recovered), OpenError>,
) -> Result<Opened, OpenError> {
    let mut runs = BTreeSet::new();
    let (l, r) = open(&mut |e| {
        if let Entry::RunStarted { run, .. } = e {
            let _ = runs.insert(run.to_bytes()[0]);
        }
        Ok(())
    })?;
    Ok((l, r, runs))
}

/// Opens as an engine that holds the lock.
fn standby(dir: &Path) -> Result<Opened, OpenError> {
    collect(|apply| Ledger::open_dir_standby(dir, cfg(), None, FailureHook::default(), apply))
}

/// Opens as an engine that took the directory while another still believes
/// it owns it (its lock was lost): the case the fence is for.
fn lost_lock(dir: &Path) -> Result<Opened, OpenError> {
    collect(|apply| Ledger::take_over(dir, cfg(), None, None, FailureHook::default(), apply))
}

fn set(runs: &[u8]) -> BTreeSet<u8> {
    runs.iter().copied().collect()
}

#[test]
fn test_standby_each_open_takes_the_next_term_and_replays_the_older_logs() -> R {
    let dir = TempDir::new("standby-terms");
    {
        let (l, rec, _) = standby(dir.path())?;
        assert_eq!(rec.epoch, 1);
        l.commit(&[run_started(1)])?;
        l.close()?;
    }
    {
        let (l, rec, runs) = standby(dir.path())?;
        assert_eq!(rec.epoch, 2);
        assert_eq!(runs, set(&[1]));
        l.commit(&[run_started(2)])?;
        l.close()?;
    }
    let (_l, rec, runs) = standby(dir.path())?;
    assert_eq!(rec.epoch, 3);
    assert_eq!(runs, set(&[1, 2]));
    assert_eq!(owner::read_term(dir.path())?.term, 3);
    for t in 1..=3 {
        assert!(owner::log_dir(dir.path(), t).is_dir(), "log-{t}");
    }
    Ok(())
}

#[test]
fn test_standby_the_first_complete_snapshot_drops_the_fenced_logs() -> R {
    let dir = TempDir::new("standby-compact");
    {
        let (l, _, _) = standby(dir.path())?;
        l.commit(&[run_started(1)])?;
        l.close()?;
    }
    let (l, _, _) = standby(dir.path())?;
    assert!(owner::log_dir(dir.path(), 1).is_dir());
    assert!(dir.path().join("bound-1").is_file());
    let snap = l.begin_snapshot()?;
    l.commit(&[run_started(1)])?;
    let _ = snap.finish()?;
    assert!(!owner::log_dir(dir.path(), 1).exists(), "log-1 dropped");
    assert!(!dir.path().join("bound-1").exists(), "its bound dropped");
    l.commit(&[run_started(2)])?;
    // The directory lock goes with the ledger, not with close.
    drop(l);
    let (_l, rec, runs) = standby(dir.path())?;
    assert!(rec.snapshot.is_some());
    assert_eq!(runs, set(&[1, 2]));
    Ok(())
}

#[test]
fn test_standby_a_default_open_refuses_a_standby_directory() -> R {
    let dir = TempDir::new("standby-refuse");
    drop(standby(dir.path())?);
    let r = crate::ledger::tests::reopened(|| Ledger::open_dir(dir.path(), cfg(), &mut |_| Ok(())));
    assert!(
        matches!(r, Err(OpenError::InvalidConfig { what: "dir", .. })),
        "{:?}",
        r.err()
    );
    Ok(())
}

#[test]
fn test_standby_a_default_directory_is_taken_over_with_its_log() -> R {
    let dir = TempDir::new("standby-convert");
    {
        let (l, _) = Ledger::open_dir(dir.path(), cfg(), &mut |_| Ok(()))?;
        l.commit(&[run_started(5)])?;
        l.close()?;
    }
    let (l, rec, runs) = standby(dir.path())?;
    assert_eq!(rec.epoch, 2);
    assert_eq!(runs, set(&[5]));
    let snap = l.begin_snapshot()?;
    l.commit(&[run_started(5)])?;
    let _ = snap.finish()?;
    assert!(
        !dir.path().join("log").exists(),
        "the 0.5 log is dropped too"
    );
    Ok(())
}

#[test]
fn test_standby_a_takeover_fences_the_old_owner_at_its_next_write() -> R {
    let dir = TempDir::new("standby-fence");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    let (b, _, runs) = lost_lock(dir.path())?;
    assert_eq!(runs, set(&[1]));
    assert!(matches!(
        a.commit(&[run_started(2)]),
        Err(LedgerError::Failed)
    ));
    let why = a.failure().unwrap_or_default();
    assert!(why.contains("took the ledger directory over"), "{why}");
    b.commit(&[run_started(3)])?;
    b.close()?;
    drop(a);
    let (_c, _, runs) = standby(dir.path())?;
    // Run 2 reached the old owner's log and was never acknowledged; it lies
    // past the bound the takeover fixed.
    assert_eq!(runs, set(&[1, 3]));
    Ok(())
}

#[test]
fn test_standby_an_owner_paused_before_its_write_is_not_replayed_after_it_wakes() -> R {
    let dir = TempDir::new("standby-before");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    let armed = a.hold().armed(Point::BeforeWrite);
    thread::scope(|s| -> R {
        let _armed = armed;
        let late = s.spawn(|| a.commit(&[run_started(2)]));
        a.hold().wait_held();
        let (b, _, runs) = lost_lock(dir.path())?;
        assert_eq!(runs, set(&[1]));
        b.commit(&[run_started(3)])?;
        // The old owner wakes, writes run 2 durably, and is fenced before
        // telling anyone.
        a.hold().release();
        let r = late.join().map_err(|_| "the late commit panicked")?;
        assert!(matches!(r, Err(LedgerError::Failed)), "{r:?}");
        b.close()?;
        Ok(())
    })?;
    drop(a);
    let (_c, _, runs) = standby(dir.path())?;
    assert_eq!(runs, set(&[1, 3]), "the late write is past the bound");
    Ok(())
}

#[test]
fn test_standby_an_owner_paused_after_a_durable_write_acknowledges_nothing() -> R {
    let dir = TempDir::new("standby-after");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    let armed = a.hold().armed(Point::AfterDurable);
    thread::scope(|s| -> R {
        let _armed = armed;
        let paused = s.spawn(|| a.commit(&[run_started(2)]));
        a.hold().wait_held();
        // Run 2 is durable and was not acknowledged: the new owner replays
        // it, as after a crash at the same point.
        let (b, _, runs) = lost_lock(dir.path())?;
        assert_eq!(runs, set(&[1, 2]));
        a.hold().release();
        let r = paused.join().map_err(|_| "the paused commit panicked")?;
        assert!(matches!(r, Err(LedgerError::Failed)), "{r:?}");
        b.close()?;
        Ok(())
    })?;
    Ok(())
}

#[test]
fn test_standby_a_head_cut_made_late_by_a_paused_owner_leaves_the_replay_whole() -> R {
    let dir = TempDir::new("standby-cut");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    for _ in 0..24 {
        a.commit(&[filler()])?;
    }
    let armed = a.hold().armed(Point::BeforeTruncate);
    thread::scope(|s| -> R {
        let _armed = armed;
        // SnapshotEnd becomes durable and passes the owner check; the head
        // cut waits.
        let cut = s.spawn(|| -> Result<u64, LedgerError> {
            let snap = a.begin_snapshot()?;
            a.commit(&[run_started(1)])?;
            snap.finish()
        });
        a.hold().wait_held();
        let (b, rec, runs) = lost_lock(dir.path())?;
        assert!(rec.snapshot.is_some(), "the snapshot is inside the bound");
        assert_eq!(runs, set(&[1]));
        b.commit(&[run_started(2)])?;
        // The old owner wakes and cuts its own log's head under the new
        // owner, then fails its owner check.
        a.hold().release();
        let r = cut.join().map_err(|_| "the head cut panicked")?;
        assert!(matches!(r, Err(LedgerError::Failed)), "{r:?}");
        let first = owner::log_dir(dir.path(), 1).join(format!("{:020}.wal", 0));
        assert!(!first.exists(), "the late cut removed the first segment");
        b.close()?;
        Ok(())
    })?;
    drop(a);
    let (_c, _, runs) = standby(dir.path())?;
    assert_eq!(runs, set(&[1, 2]));
    Ok(())
}

#[test]
fn test_standby_an_unreadable_fenced_log_is_allowed_only_before_a_complete_snapshot() -> R {
    let dir = TempDir::new("standby-skip");
    let saved = TempDir::new("standby-skip-saved");
    {
        let (l, _, _) = standby(dir.path())?;
        for n in 0..6 {
            l.commit(&[run_started(n), filler()])?;
        }
        l.close()?;
    }
    let (l, _, _) = standby(dir.path())?;
    // Keep term 1's log and bound as they are before term 2's snapshot
    // drops them.
    copy_dir(&owner::log_dir(dir.path(), 1), saved.path())?;
    std::fs::copy(dir.path().join("bound-1"), saved.path().join("bound-1"))?;
    let snap = l.begin_snapshot()?;
    l.commit(&[run_started(0)])?;
    let _ = snap.finish()?;
    drop(l);
    // Put it back, damaged in the middle.
    copy_dir(saved.path(), &owner::log_dir(dir.path(), 1))?;
    std::fs::rename(
        owner::log_dir(dir.path(), 1).join("bound-1"),
        dir.path().join("bound-1"),
    )?;
    damage_middle(&owner::log_dir(dir.path(), 1))?;
    let (_l, _, runs) = standby(dir.path())?;
    assert_eq!(runs, set(&[0]), "replayed from term 2's snapshot");
    Ok(())
}

#[test]
fn test_standby_an_unreadable_fenced_log_with_no_later_snapshot_is_refused() -> R {
    let dir = TempDir::new("standby-refuse-damage");
    {
        let (l, _, _) = standby(dir.path())?;
        for n in 0..6 {
            l.commit(&[run_started(n), filler()])?;
        }
        l.close()?;
    }
    drop(standby(dir.path())?);
    damage_middle(&owner::log_dir(dir.path(), 1))?;
    let r = standby(dir.path());
    assert!(matches!(r, Err(OpenError::Corrupt { .. })), "{:?}", r.err());
    Ok(())
}

#[test]
fn test_standby_an_owner_writing_during_a_takeover_is_fenced_or_replayed() -> R {
    use crate::locks::Mutex;
    use std::sync::Arc;
    let dir = TempDir::new("standby-race");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    let a = Arc::new(a);
    let acked = Arc::new(Mutex::new(None));
    let (a2, acked2) = (Arc::clone(&a), Arc::clone(&acked));
    // The old owner commits while the takeover is between its two steps.
    owner::pause::set(move || {
        let ok = a2.commit(&[run_started(2)]).is_ok();
        *acked2
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(ok);
    });
    let (b, _, runs) = lost_lock(dir.path())?;
    let acked = *acked
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Run 2 was written durably either way. Acknowledged, it must be
    // replayed; the term was on the disk first, so it was not acknowledged.
    assert!(acked.is_some(), "the pause did not run");
    if acked == Some(true) {
        assert!(runs.contains(&2), "run 2 was acknowledged and is gone");
    }
    assert_eq!(
        acked,
        Some(false),
        "the old owner acknowledged after the term"
    );
    assert!(runs.contains(&2), "durable before the measure: replayed");
    b.close()?;
    Ok(())
}

#[test]
fn test_standby_the_failure_hook_runs_once_when_fenced_and_before_the_caller_learns() -> R {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let dir = TempDir::new("standby-hook");
    let calls = Arc::new(AtomicUsize::new(0));
    let hook = FailureHook::default();
    let c = Arc::clone(&calls);
    *hook.lock().map_err(|_| "poisoned")? = Some(Box::new(move || {
        let _ = c.fetch_add(1, Ordering::SeqCst);
    }));
    let (a, _, _) = collect(|apply| {
        Ledger::open_dir_standby(dir.path(), cfg(), None, Arc::clone(&hook), apply)
    })?;
    a.commit(&[run_started(1)])?;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(lost_lock(dir.path())?);
    assert!(a.commit(&[run_started(2)]).is_err());
    // The hook ran on the committer before the commit above was answered.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(hook.lock().map_err(|_| "poisoned")?.is_none(), "taken once");
    assert!(a.commit(&[run_started(3)]).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

/// The lock the standby waits on is the owner's directory lock.
#[cfg(not(outage))]
#[test]
fn test_standby_waits_for_the_owner_to_let_go() -> R {
    use std::{sync::mpsc, time::Duration};
    let dir = TempDir::new("standby-wait");
    let (a, _, _) = standby(dir.path())?;
    a.commit(&[run_started(1)])?;
    let (tx, rx) = mpsc::channel();
    let path = dir.path().to_path_buf();
    let waiter = thread::spawn(move || {
        let r = standby(&path).map(|(_, _, runs)| runs);
        let _ = tx.send(());
        r
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "the standby took the directory while the owner held it"
    );
    drop(a);
    rx.recv_timeout(Duration::from_secs(10))?;
    let runs = waiter.join().map_err(|_| "the standby panicked")??;
    assert_eq!(runs, set(&[1]));
    Ok(())
}

fn copy_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for e in std::fs::read_dir(from)? {
        let e = e?;
        if e.file_type()?.is_file() {
            let _ = std::fs::copy(e.path(), to.join(e.file_name()))?;
        }
    }
    Ok(())
}

/// Flips bytes in the middle of the log's first segment, where whole records
/// follow: real damage, which the strict open refuses.
fn damage_middle(log: &Path) -> std::io::Result<()> {
    let seg = std::fs::read_dir(log)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".wal"))
        })
        .min()
        .ok_or_else(|| std::io::Error::other("no segment"))?;
    let mut bytes = std::fs::read(&seg)?;
    let at = bytes.len() / 3;
    for b in &mut bytes[at..at + 16] {
        *b ^= 0xa5;
    }
    std::fs::write(&seg, bytes)
}
