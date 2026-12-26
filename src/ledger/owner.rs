//! Who owns a ledger directory in standby mode (D-076): the term file, the
//! bounds of fenced logs, and the takeover that moves ownership.
//!
//! # Layout
//!
//! - `owner`: append-only, one 16-byte record per takeover,
//!   `[magic u32][term u64][check u32]`, each appended and flushed. The
//!   current term is the last record whose check holds. Records are only
//!   appended and flushed, never renamed into place: a file flush carries
//!   its size and bytes on every platform, and std cannot make a rename
//!   durable on Windows.
//! - `log-<term>/`: the wal-db log only that term's engine writes. `log/`
//!   (the default layout) is term 0.
//! - `bound-<term>`: how far that term's log may be read, written once by the
//!   engine that fenced it.
//!
//! # Why a fenced engine acknowledges nothing the new owner misses
//!
//! In standby mode an engine acknowledges a record only after the record is
//! durable and a fresh read of `owner` still names its term (the committer
//! does this, see `Fence`). A taker appends its term and waits for the flush
//! before it measures the old log. So every acknowledged record was durable
//! before the taker measured, and lies inside the bound. Bytes the old engine
//! writes later lie past the bound and are never read.

#[cfg(all(test, outage))]
use outage::fs;
#[cfg(not(all(test, outage)))]
use std::fs;
use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use wal_db::{SegmentedStore, WalError, WalStore};

/// The term file's name.
pub(crate) const OWNER_FILE: &str = "owner";

const MAGIC: u32 = 0x4f57_4e31; // "OWN1"
const RECORD: u64 = 16;
const BOUND_MAGIC: u32 = 0x424e_4431; // "BND1"
const BOUND_LEN: usize = 24;

/// FNV-1a, folded to 32 bits. It finds a torn or damaged record; nothing
/// here defends against a writer that means harm. The slot file's records
/// use it too.
pub(crate) fn check(bytes: &[u8]) -> u32 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (h ^ (h >> 32)) as u32
}

fn record(term: u64) -> [u8; RECORD as usize] {
    let mut r = [0u8; RECORD as usize];
    r[..4].copy_from_slice(&MAGIC.to_le_bytes());
    r[4..12].copy_from_slice(&term.to_le_bytes());
    let c = check(&r[..12]);
    r[12..].copy_from_slice(&c.to_le_bytes());
    r
}

fn parse_record(r: &[u8]) -> Option<u64> {
    let magic = u32::from_le_bytes(r.get(..4)?.try_into().ok()?);
    let term = u64::from_le_bytes(r.get(4..12)?.try_into().ok()?);
    let c = u32::from_le_bytes(r.get(12..16)?.try_into().ok()?);
    (magic == MAGIC && c == check(&r[..12])).then_some(term)
}

/// What the term file holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Terms {
    /// The last term whose record holds, or 0 when there is none.
    pub(crate) term: u64,
    /// Where that record ends: the file is cut back to here before the next
    /// append, so a torn record never sits in front of a whole one.
    pub(crate) end: u64,
    /// The file's length.
    pub(crate) len: u64,
}

/// Reads the current term. A missing file is term 0. Only the last two
/// records' worth of bytes are read, so the check per commit stays small
/// however many takeovers the directory has seen.
///
/// # Errors
///
/// An I/O error, or a file with bytes in it and no record that holds.
pub(crate) fn read_term(dir: &Path) -> io::Result<Terms> {
    let path = dir.join(OWNER_FILE);
    let mut file = match fs::File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(Terms {
                term: 0,
                end: 0,
                len: 0,
            });
        }
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    // A taker cuts a torn record before it appends, so at most the last
    // record is torn (its length or its bytes): the one before it holds.
    let whole = len - len % RECORD;
    let from = whole.saturating_sub(2 * RECORD);
    let _ = file.seek(SeekFrom::Start(from))?;
    let mut buf = Vec::with_capacity(2 * RECORD as usize);
    let _ = Read::by_ref(&mut file)
        .take(whole - from)
        .read_to_end(&mut buf)?;
    let mut at = buf.len();
    while at >= RECORD as usize {
        if let Some(term) = parse_record(&buf[at - RECORD as usize..at]) {
            return Ok(Terms {
                term,
                end: from + at as u64,
                len,
            });
        }
        at -= RECORD as usize;
    }
    // No record holds and there is room for at most one: the first takeover
    // was cut short, before its flush returned, so no term was ever owned.
    if whole <= RECORD {
        return Ok(Terms {
            term: 0,
            end: 0,
            len,
        });
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "the ledger's owner file holds no whole record",
    ))
}

/// Appends `term` after `seen` (cutting a torn record first) and flushes it.
fn append_term(dir: &Path, seen: Terms, term: u64) -> io::Result<()> {
    let path = dir.join(OWNER_FILE);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    if seen.len != seen.end {
        file.set_len(seen.end)?;
    }
    let _ = file.seek(SeekFrom::Start(seen.end))?;
    file.write_all(&record(term))?;
    file.sync_all()?;
    drop(file);
    sync_dir(dir)
}

/// Flushes a directory's names where the platform can (as wal-db does: a
/// no-op on Windows, where a name is carried by the next flush of its file).
#[cfg(all(unix, not(windows_path)))]
fn sync_dir(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

#[cfg(any(not(unix), windows_path))]
#[allow(clippy::unnecessary_wraps)]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// The directory of term `t`'s log.
pub(crate) fn log_dir(dir: &Path, t: u64) -> PathBuf {
    if t == 0 {
        dir.join("log")
    } else {
        dir.join(format!("log-{t}"))
    }
}

/// Makes the log directory of a new term. One that is already there means
/// another engine took the same term: refused.
pub(crate) fn create_log_dir(log: &Path, term: u64) -> Result<(), crate::error::OpenError> {
    match fs::create_dir(log) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            Err(crate::error::OpenError::Corrupt {
                offset: 0,
                reason: format!(
                    "the log of term {term} already exists: another engine took over at the same time"
                ),
            })
        }
        Err(source) => Err(crate::error::OpenError::Io {
            context: "create the log directory",
            source,
        }),
    }
}

fn bound_path(dir: &Path, t: u64) -> PathBuf {
    dir.join(format!("bound-{t}"))
}

fn read_bound(dir: &Path, t: u64) -> io::Result<Option<u64>> {
    let bytes = match fs::read(bound_path(dir, t)) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if bytes.len() != BOUND_LEN {
        return Ok(None);
    }
    let field = |at: usize, n: usize| &bytes[at..at + n];
    let magic = u32::from_le_bytes(field(0, 4).try_into().unwrap_or_default());
    let term = u64::from_le_bytes(field(4, 8).try_into().unwrap_or_default());
    let bound = u64::from_le_bytes(field(12, 8).try_into().unwrap_or_default());
    let c = u32::from_le_bytes(field(20, 4).try_into().unwrap_or_default());
    Ok((magic == BOUND_MAGIC && term == t && c == check(&bytes[..20])).then_some(bound))
}

fn write_bound(dir: &Path, t: u64, bound: u64) -> io::Result<()> {
    let mut b = [0u8; BOUND_LEN];
    b[..4].copy_from_slice(&BOUND_MAGIC.to_le_bytes());
    b[4..12].copy_from_slice(&t.to_le_bytes());
    b[12..20].copy_from_slice(&bound.to_le_bytes());
    let c = check(&b[..20]);
    b[20..].copy_from_slice(&c.to_le_bytes());
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(bound_path(dir, t))?;
    file.write_all(&b)?;
    file.sync_all()?;
    drop(file);
    sync_dir(dir)
}

/// The terms of the log directories in `dir`, ascending.
fn log_terms(dir: &Path) -> io::Result<Vec<u64>> {
    let mut terms = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let t = if name == "log" {
            0
        } else if let Some(n) = name.strip_prefix("log-")
            && !n.is_empty()
            && n.bytes().all(|b| b.is_ascii_digit())
        {
            match n.parse::<u64>() {
                Ok(t) if t > 0 => t,
                _ => continue,
            }
        } else {
            continue;
        };
        terms.push(t);
    }
    terms.sort_unstable();
    Ok(terms)
}

/// Whether `dir` holds a standby layout (its default-mode open refuses it).
pub(crate) fn is_standby(dir: &Path) -> io::Result<bool> {
    fs::exists(dir.join(OWNER_FILE))
}

/// A fenced log and how far it may be read.
pub(crate) struct OldLog {
    pub(crate) term: u64,
    pub(crate) dir: PathBuf,
    pub(crate) bound: u64,
}

/// What a takeover produced.
pub(crate) struct Takeover {
    /// The term this engine now owns.
    pub(crate) term: u64,
    /// Every older log still present, in term order.
    pub(crate) old: Vec<OldLog>,
}

fn io_err(context: &'static str) -> impl FnOnce(io::Error) -> crate::error::OpenError {
    move |source| crate::error::OpenError::Io { context, source }
}

/// Takes `dir` over: appends the next term, then fixes the bound of every
/// older log that has none yet. The caller holds the directory lock (or, in
/// the crash suite, plays an engine whose lock was lost).
///
/// # Errors
///
/// An I/O error, or a log directory at or above the new term (another engine
/// took the same term).
pub(crate) fn take_over(
    dir: &Path,
    segment_size: u64,
) -> Result<Takeover, crate::error::OpenError> {
    let seen = read_term(dir).map_err(io_err("read the ledger's owner file"))?;
    let term = seen
        .term
        .checked_add(1)
        .ok_or(crate::error::OpenError::Ledger(
            crate::error::LedgerError::EpochsExhausted,
        ))?;
    append_term(dir, seen, term).map_err(io_err("write the ledger's owner file"))?;
    #[cfg(test)]
    pause::here();

    // Only now, with the new term on the disk, are the old logs measured: an
    // engine still writing one acknowledges nothing from here on.
    let mut old = Vec::new();
    for t in log_terms(dir).map_err(io_err("list the ledger directory"))? {
        if t >= term {
            return Err(crate::error::OpenError::Corrupt {
                offset: 0,
                reason: format!(
                    "the log of term {t} exists and this engine took term {term}: \
                     another engine took over at the same time"
                ),
            });
        }
        let log = log_dir(dir, t);
        let bound = match read_bound(dir, t).map_err(io_err("read a log's bound"))? {
            Some(b) => b,
            None => {
                let b = measure(&log, segment_size)?;
                write_bound(dir, t, b).map_err(io_err("write a log's bound"))?;
                b
            }
        };
        old.push(OldLog {
            term: t,
            dir: log,
            bound,
        });
    }
    Ok(Takeover { term, old })
}

/// A test's stop inside a takeover, between appending the term and
/// measuring the old logs: where the old engine's writes race the takeover.
/// Per thread, so takeovers in other tests run through.
#[cfg(test)]
pub(crate) mod pause {
    use std::cell::RefCell;

    type Hook = Box<dyn FnMut()>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Runs `f` inside the next takeover on this thread.
    pub(crate) fn set(f: impl FnMut() + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn here() {
        let hook = HOOK.with(|h| h.borrow_mut().take());
        if let Some(mut f) = hook {
            f();
        }
    }
}

/// Where a fenced log's segment files end now.
fn measure(log: &Path, segment_size: u64) -> Result<u64, crate::error::OpenError> {
    let store = SegmentedStore::open(log, segment_size)
        .map_err(|e| super::open_error(e, "measure a fenced log"))?;
    store
        .len()
        .map_err(|e| super::open_error(e, "measure a fenced log"))
}

/// Drops a fenced log once a later snapshot is complete. Errors are left for
/// the next compaction.
pub(crate) fn drop_log(dir: &Path, old: &OldLog) -> io::Result<()> {
    match fs::remove_dir_all(&old.dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    match fs::remove_file(bound_path(dir, old.term)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// The check the committer makes, in standby mode, after a write is durable
/// and before anyone is told.
#[derive(Debug)]
pub(crate) struct Fence {
    dir: PathBuf,
    term: u64,
}

impl Fence {
    pub(crate) fn new(dir: PathBuf, term: u64) -> Self {
        Self { dir, term }
    }

    /// Ok while `owner` still names this engine's term.
    pub(crate) fn check(&self) -> Result<(), WalError> {
        match read_term(&self.dir) {
            Ok(t) if t.term == self.term => Ok(()),
            Ok(t) => Err(WalError::Io {
                context: "checking the ledger's owner",
                source: io::Error::other(format!(
                    "another engine took the ledger directory over (term {}, this engine's {})",
                    t.term, self.term
                )),
            }),
            Err(e) => Err(WalError::Io {
                context: "checking the ledger's owner",
                source: e,
            }),
        }
    }
}

/// A fenced log, read no further than its bound.
///
/// Its engine may still be running and appending past the bound, so nothing
/// here changes the files: a cut (the strict open dropping a torn record at
/// the bound) only lowers the bound in memory, and the only write allowed is
/// wal-db's open writing again, unchanged, bytes below the bound that it
/// cannot vouch for.
pub(crate) struct Bounded {
    inner: SegmentedStore,
    bound: AtomicU64,
}

impl Bounded {
    pub(crate) fn open(log: &Path, segment_size: u64, bound: u64) -> Result<Self, WalError> {
        let inner = SegmentedStore::open(log, segment_size)?;
        Ok(Self {
            inner,
            bound: AtomicU64::new(bound),
        })
    }

    fn bound(&self) -> u64 {
        self.bound.load(Ordering::Acquire)
    }
}

impl WalStore for Bounded {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        let end = offset.saturating_add(bytes.len() as u64);
        if end > self.bound() {
            return Err(WalError::Io {
                context: "writing a fenced log",
                source: io::Error::other("a fenced log is not written past its bound"),
            });
        }
        self.inner.write_at(offset, bytes)
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let bound = self.bound();
        if offset >= bound {
            return Ok(0);
        }
        let room = usize::try_from(bound - offset).unwrap_or(usize::MAX);
        let n = buf.len().min(room);
        self.inner.read_at(offset, &mut buf[..n])
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        let _ = self.bound.fetch_min(len, Ordering::AcqRel);
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        self.inner.sync()
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(self.inner.len()?.min(self.bound()))
    }

    fn head(&self) -> wal_db::Result<u64> {
        Ok(self.inner.head()?.min(self.bound()))
    }

    fn truncate_before(&self, _offset: u64) -> wal_db::Result<u64> {
        self.head()
    }

    fn synced_to(&self) -> wal_db::Result<u64> {
        Ok(self.inner.synced_to()?.min(self.bound()))
    }

    fn mark_synced(&self, _offset: u64) -> wal_db::Result<()> {
        Ok(())
    }

    fn synced_mark(&self) -> wal_db::Result<wal_db::SyncedMark> {
        Ok(wal_db::SyncedMark::None)
    }

    fn mark_synced_exactly(&self, _offset: u64) -> wal_db::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
