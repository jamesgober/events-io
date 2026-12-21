//! Tests for the owner file, the bound files and the bounded store.

use std::io::Write as _;

use wal_db::{Lsn, Wal};

use super::*;
use crate::ledger::tests::TempDir;

type R = Result<(), Box<dyn std::error::Error>>;

fn append(dir: &Path, term: u64) -> io::Result<()> {
    let seen = read_term(dir)?;
    append_term(dir, seen, term)
}

#[test]
fn test_owner_a_missing_file_is_term_zero_and_appends_read_back() -> R {
    let dir = TempDir::new("owner-terms");
    std::fs::create_dir_all(dir.path())?;
    assert_eq!(read_term(dir.path())?.term, 0);
    append(dir.path(), 1)?;
    append(dir.path(), 2)?;
    let t = read_term(dir.path())?;
    assert_eq!((t.term, t.end, t.len), (2, 32, 32));
    Ok(())
}

#[test]
fn test_owner_a_torn_last_record_is_read_past_and_cut_by_the_next_append() -> R {
    let dir = TempDir::new("owner-torn");
    std::fs::create_dir_all(dir.path())?;
    append(dir.path(), 1)?;
    append(dir.path(), 2)?;
    // Half of a third record: its length reached the disk, not all of it.
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join(OWNER_FILE))?;
    f.write_all(&record(3)[..9])?;
    drop(f);
    let t = read_term(dir.path())?;
    assert_eq!((t.term, t.end, t.len), (2, 32, 41));
    append(dir.path(), 3)?;
    let t = read_term(dir.path())?;
    assert_eq!((t.term, t.end, t.len), (3, 48, 48));
    Ok(())
}

#[test]
fn test_owner_a_whole_length_record_with_bad_bytes_is_read_past() -> R {
    let dir = TempDir::new("owner-bad");
    std::fs::create_dir_all(dir.path())?;
    append(dir.path(), 1)?;
    let mut bad = record(2);
    bad[6] ^= 0x40;
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join(OWNER_FILE))?;
    f.write_all(&bad)?;
    drop(f);
    assert_eq!(read_term(dir.path())?.term, 1);
    Ok(())
}

#[test]
fn test_owner_a_torn_first_record_is_term_zero() -> R {
    let dir = TempDir::new("owner-first");
    std::fs::create_dir_all(dir.path())?;
    std::fs::write(dir.path().join(OWNER_FILE), &record(1)[..5])?;
    let t = read_term(dir.path())?;
    assert_eq!((t.term, t.end), (0, 0));
    append(dir.path(), 1)?;
    assert_eq!(read_term(dir.path())?.term, 1);
    Ok(())
}

#[test]
fn test_owner_a_file_with_no_whole_record_is_refused() -> R {
    let dir = TempDir::new("owner-junk");
    std::fs::create_dir_all(dir.path())?;
    std::fs::write(dir.path().join(OWNER_FILE), [0x5au8; 40])?;
    assert!(read_term(dir.path()).is_err());
    Ok(())
}

#[test]
fn test_owner_bounds_read_back_and_a_damaged_one_reads_as_none() -> R {
    let dir = TempDir::new("owner-bound");
    std::fs::create_dir_all(dir.path())?;
    assert_eq!(read_bound(dir.path(), 3)?, None);
    write_bound(dir.path(), 3, 12_345)?;
    assert_eq!(read_bound(dir.path(), 3)?, Some(12_345));
    // A bound file under another term's name is not that term's bound.
    std::fs::copy(bound_path(dir.path(), 3), bound_path(dir.path(), 4))?;
    assert_eq!(read_bound(dir.path(), 4)?, None);
    let mut bytes = std::fs::read(bound_path(dir.path(), 3))?;
    bytes[14] ^= 1;
    std::fs::write(bound_path(dir.path(), 3), &bytes)?;
    assert_eq!(read_bound(dir.path(), 3)?, None);
    Ok(())
}

#[test]
fn test_owner_log_terms_are_the_log_directories_in_order() -> R {
    let dir = TempDir::new("owner-logs");
    for name in ["log-10", "log", "log-2", "log-0", "log-x", "logs", "log-"] {
        std::fs::create_dir_all(dir.path().join(name))?;
    }
    std::fs::write(dir.path().join("log-3"), b"")?;
    // A file named like a log is listed too: take_over then fails to read
    // it as a log, which is what a stray file there deserves.
    assert_eq!(log_terms(dir.path())?, vec![0, 2, 3, 10]);
    assert_eq!(log_dir(dir.path(), 0), dir.path().join("log"));
    assert_eq!(log_dir(dir.path(), 7), dir.path().join("log-7"));
    Ok(())
}

#[test]
fn test_owner_take_over_bounds_every_older_log_once() -> R {
    let dir = TempDir::new("owner-take");
    std::fs::create_dir_all(dir.path())?;
    let first = take_over(dir.path(), 4096)?;
    assert_eq!((first.term, first.old.len()), (1, 0));
    let log = log_dir(dir.path(), 1);
    create_log_dir(&log, 1)?;
    {
        let wal = Wal::open_segmented(&log, 4096)?;
        let _ = wal.append_and_sync(b"one")?;
    }
    let second = take_over(dir.path(), 4096)?;
    assert_eq!(second.term, 2);
    let bound = second.old.first().map(|o| (o.term, o.bound));
    assert!(matches!(bound, Some((1, b)) if b > 0), "{bound:?}");
    // Bytes written after the bound was fixed do not move it.
    {
        let wal = Wal::open_segmented(&log, 4096)?;
        let _ = wal.append_and_sync(b"late")?;
    }
    let third = take_over(dir.path(), 4096)?;
    assert_eq!(third.term, 3);
    assert_eq!(third.old.first().map(|o| (o.term, o.bound)), bound);
    // The second taker never made its log: nothing to bound for it.
    assert_eq!(third.old.len(), 1);
    // A log at the term being taken means two takers at once.
    std::fs::create_dir_all(log_dir(dir.path(), 4))?;
    assert!(take_over(dir.path(), 4096).is_err());
    Ok(())
}

#[test]
fn test_owner_create_log_dir_refuses_one_already_there() -> R {
    let dir = TempDir::new("owner-mkdir");
    std::fs::create_dir_all(dir.path())?;
    let log = log_dir(dir.path(), 5);
    create_log_dir(&log, 5)?;
    assert!(matches!(
        create_log_dir(&log, 5),
        Err(crate::error::OpenError::Corrupt { .. })
    ));
    Ok(())
}

#[test]
fn test_owner_the_fence_passes_for_the_current_term_only() -> R {
    let dir = TempDir::new("owner-fence");
    std::fs::create_dir_all(dir.path())?;
    append(dir.path(), 1)?;
    let fence = Fence::new(dir.path().to_path_buf(), 1);
    fence.check()?;
    append(dir.path(), 2)?;
    let e = fence
        .check()
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(e.contains("took the ledger directory over"), "{e}");
    std::fs::remove_file(dir.path().join(OWNER_FILE))?;
    assert!(fence.check().is_err(), "a missing owner file fails closed");
    Ok(())
}

#[test]
fn test_owner_a_bounded_log_reads_to_its_bound_and_cuts_a_torn_record_in_memory() -> R {
    let dir = TempDir::new("owner-bounded");
    let log = dir.path().join("log-1");
    let (second, end) = {
        let wal = Wal::open_segmented(&log, 4096)?;
        let _ = wal.append_and_sync(b"first")?;
        let second = wal.append_and_sync(b"second")?;
        let _ = wal.append_and_sync(b"third, past the bound")?;
        (second, wal.len())
    };
    // The bound falls inside the second record: the taker measured while the
    // old engine was writing it.
    let bound = second.get() + 3;
    let store = Bounded::open(&log, 4096, bound)?;
    let wal = Wal::with_store_and_config(store, crate::ledger::wal_config(&Default::default()))?;
    let got: Vec<Vec<u8>> = wal
        .iter_from(Lsn::new(0))?
        .map(|r| r.map(|r| r.into_data()))
        .collect::<Result<_, _>>()?;
    assert_eq!(got, vec![b"first".to_vec()]);
    // Nothing was cut from the files: the old engine's bytes are all there.
    let all = Wal::open_segmented(&log, 4096)?;
    assert_eq!(all.len(), end);
    assert_eq!(all.iter()?.count(), 3);
    Ok(())
}

#[test]
fn test_owner_a_bounded_store_refuses_writes_past_its_bound() -> R {
    let dir = TempDir::new("owner-ro");
    let log = dir.path().join("log-1");
    {
        let wal = Wal::open_segmented(&log, 4096)?;
        let _ = wal.append_and_sync(b"record")?;
    }
    let store = Bounded::open(&log, 4096, 8)?;
    assert!(store.write_at(4, &[0; 8]).is_err());
    store.truncate(2)?;
    assert_eq!(store.len()?, 2);
    let mut buf = [0u8; 16];
    assert_eq!(store.read_at(0, &mut buf)?, 2);
    assert_eq!(store.read_at(2, &mut buf)?, 0);
    assert_eq!(store.truncate_before(100)?, 0);
    Ok(())
}
