//! The ledger: the durable log every event, run, task, checkpoint and result
//! is written to before anything depends on it (dev/PLAN.md section 6.4).
//!
//! # How writes reach the disk
//!
//! One committer thread owns the wal-db log. Callers hand it entries
//! ([`Ledger::submit`]); it gathers everything handed to it since its last
//! write into one wal-db record, appends it, flushes it, and wakes the callers
//! waiting on it ([`Ledger::wait`]). So many callers share one flush (group
//! commit), and the log is written one record at a time, each on stable
//! storage before the next is appended. That second property is what lets the
//! log open under wal-db's strict policy: a damaged record followed by intact
//! ones can only be real damage, never a crash, so the open refuses it instead
//! of cutting acknowledged entries (D-005, D-017).
//!
//! Order: entries reach the log in the order `submit` was called. A caller
//! that submits under a lock and applies the change under the same lock gets
//! log order equal to apply order, which recovery depends on (PLAN 6.3).
//!
//! # Epochs and tokens
//!
//! Every open appends `Epoch { n }`, one above the highest epoch in the log,
//! and waits for it before handing out a token. Tokens are the epoch in the
//! high 32 bits and a counter in the low 32, so they only grow across
//! restarts without a durable write per token (PLAN X-1).
//!
//! # Compaction
//!
//! A snapshot is written into the log itself: `SnapshotBegin` first in its
//! own record, with the entries the caller wants there (the pipeline
//! definitions), then the caller restates its live state as ordinary entries, then
//! `SnapshotEnd { begin }`, then the head of the log is cut at `begin`. On
//! open, the last complete snapshot is found and replay starts at its
//! `SnapshotBegin`; an incomplete snapshot is replayed like any other entries,
//! which is safe because applying an entry twice changes nothing (D-006).

pub(crate) mod codec;
pub(crate) mod entry;
pub(crate) mod mem;
pub(crate) mod owner;
mod stripes;
mod waiters;

#[cfg(all(test, outage))]
pub(crate) mod crash_tests;

use crate::locks::{Condvar, Mutex, MutexGuard};
use std::{
    cell::RefCell,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

pub(crate) use entry::Entry;
use wal_db::{Lsn, OpenPolicy, Wal, WalConfig, WalError, WalStore};

use crate::{
    error::{LedgerError, OpenError},
    id::Token,
    seal::Sealer,
};

/// Ledger settings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LedgerConfig {
    /// Size of one segment file of a ledger directory.
    pub(crate) segment_size: u64,
    /// Largest record, in bytes. One entry may use all of it but the format
    /// byte; the committer splits a larger batch into several records.
    pub(crate) max_record: usize,
    /// Bytes of entries waiting for the committer before `submit` waits for
    /// room, over all stripes: each takes its share, and may go over it by
    /// one unit.
    pub(crate) pending_limit: usize,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            segment_size: 64 * 1024 * 1024,
            max_record: 32 * 1024 * 1024,
            pending_limit: 64 * 1024 * 1024,
        }
    }
}

/// What opening found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Recovered {
    /// The epoch this open wrote.
    pub(crate) epoch: u32,
    /// Records read in the replay pass.
    pub(crate) records: u64,
    /// Entries passed to the apply function.
    pub(crate) entries: u64,
    /// Where the last complete snapshot began, if replay started there.
    pub(crate) snapshot: Option<u64>,
    /// Bytes of a torn tail cut at open.
    pub(crate) cut_on_open: u64,
    /// Fenced logs a standby takeover replayed, dropped by the next
    /// compaction.
    pub(crate) fenced_logs: usize,
}

/// Counters for monitoring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LedgerStats {
    /// Log position after the last record written.
    pub(crate) end: u64,
    /// Lowest position still in the log.
    pub(crate) head: u64,
    /// Records written by this open.
    pub(crate) records: u64,
    /// Flushes made by this open.
    pub(crate) flushes: u64,
}

/// A position in the submission order. Every ticket at or below the
/// committer's durable mark is on stable storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Ticket(u64);

enum Command {
    /// `SnapshotBegin`, then the entries encoded in `with`, in one record.
    SnapshotBegin {
        epoch: u32,
        with: Vec<u8>,
    },
    Truncate {
        at: u64,
    },
}

struct State {
    command: Option<Command>,
    command_result: Option<u64>,
    failed: bool,
    cause: Option<String>,
    closing: bool,
    closed: bool,
    stats: LedgerStats,
    /// Threads waiting on `done` for a command's result.
    waiting: usize,
}

struct Shared {
    state: Mutex<State>,
    /// Callers wait here for a command's result.
    done: Condvar,
    /// Callers wait here for durability, each woken only for its own ticket.
    durable: waiters::Waiters,
    /// Submitted units, waiting for the committer (no format byte).
    stripes: stripes::Stripes,
    max_record: usize,
    /// Seals the payload fields of entries marked sealed (D-062).
    sealer: Option<Arc<Sealer>>,
    /// Tells the engine when the log has grown past its compaction size.
    growth: Growth,
    /// Where the freeze tests stop the committer.
    #[cfg(test)]
    hold: hold::Hold,
    /// How many times the committer waited after a record, for the tests.
    #[cfg(test)]
    lingers: std::sync::atomic::AtomicU64,
}

/// The committer's signal that the log grew past a size: whatever writes
/// to the ledger, an emit that starts no run included, a compaction is
/// considered once the log is large enough. Before it, only a run that
/// finished asked, so emits that matched no pipeline never did.
struct Growth {
    /// Signal once the log (end less head) is larger than this; `u64::MAX`
    /// for never.
    at: AtomicU64,
    /// Set by the committer when it signals; cleared by `rearm`. One signal
    /// for each arming, so the hook runs at most once between two looks.
    signalled: AtomicBool,
    /// What a signal calls: it must only flag and wake, never wait on a
    /// lock an emitter may hold while it waits for the committer.
    hook: OnceLock<Box<dyn Fn() + Send + Sync>>,
}

impl Growth {
    fn new() -> Self {
        Self {
            at: AtomicU64::new(u64::MAX),
            signalled: AtomicBool::new(false),
            hook: OnceLock::new(),
        }
    }

    /// After a record: signals if the log is past the size and this arming
    /// has not signalled yet. One load and a compare when it has nothing to do.
    fn check(&self, size: u64) {
        if size > self.at.load(Ordering::Relaxed)
            && !self.signalled.swap(true, Ordering::AcqRel)
            && let Some(hook) = self.hook.get()
        {
            hook();
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // A poisoned lock means a thread panicked while holding it. Nothing
        // here panics while holding it, and the state stays consistent at
        // every step, so the data is usable.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn wait_done<'a>(&self, mut guard: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        guard.waiting += 1;
        let mut guard = self
            .done
            .wait(guard)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.waiting -= 1;
        guard
    }
}

/// The exclusive lock on a ledger directory, held for the engine's life.
#[derive(Debug)]
pub(crate) struct DirLock {
    _file: fs::File,
}

#[cfg(not(all(test, outage)))]
impl DirLock {
    /// Takes the lock on `dir/LOCK`, or fails at once with
    /// [`OpenError::Locked`] when another process (or another engine in this
    /// one) holds it.
    pub(crate) fn acquire(dir: &Path) -> Result<Self, OpenError> {
        let path = dir.join("LOCK");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| OpenError::Io {
                context: "open the ledger lock file",
                source,
            })?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(fs::TryLockError::WouldBlock) => Err(OpenError::Locked {
                dir: dir.to_path_buf(),
            }),
            Err(fs::TryLockError::Error(source)) => Err(OpenError::Io {
                context: "lock the ledger directory",
                source,
            }),
        }
    }

    /// Takes the lock on `dir/LOCK`, waiting for as long as another process
    /// holds it: how a standby waits for the owner to go away.
    pub(crate) fn wait(dir: &Path) -> Result<Self, OpenError> {
        let path = dir.join("LOCK");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| OpenError::Io {
                context: "open the ledger lock file",
                source,
            })?;
        file.lock().map_err(|source| OpenError::Io {
            context: "lock the ledger directory",
            source,
        })?;
        Ok(Self { _file: file })
    }
}

/// The durable log.
pub(crate) struct Ledger {
    shared: Arc<Shared>,
    committer: Mutex<Option<JoinHandle<()>>>,
    /// The next token to hand out, minus one.
    token: AtomicU64,
    /// Serialises the rare epoch change when a token counter runs out.
    epoch_change: Mutex<()>,
    /// One snapshot at a time.
    snapshot: Mutex<()>,
    _lock: Option<DirLock>,
}

impl std::fmt::Debug for Ledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

fn wal_config(cfg: &LedgerConfig) -> WalConfig {
    let max = u32::try_from(cfg.max_record).unwrap_or(u32::MAX);
    WalConfig::new()
        .with_max_record_size(max)
        .with_open_policy(OpenPolicy::Strict)
}

fn open_error(e: WalError, context: &'static str) -> OpenError {
    match e {
        // Where the log starts is lost: said plainly, with what to do.
        WalError::Corruption { offset, reason } if reason.to_string().contains("head marker") => {
            OpenError::Corrupt {
                offset,
                reason: crate::error::start_lost(false),
            }
        }
        WalError::Corruption { offset, reason } => OpenError::Corrupt {
            offset,
            reason: reason.to_string(),
        },
        WalError::Io { context: _, source } => OpenError::Io { context, source },
        // wal-db's own lock, inside the directory events-io already locked:
        // only another program opening the log directly can hold it.
        WalError::Locked { path } => OpenError::Locked { dir: path },
        other => OpenError::Io {
            context,
            source: std::io::Error::other(other.to_string()),
        },
    }
}

impl Ledger {
    /// Opens (or creates) the ledger in directory `dir`: takes the directory
    /// lock, replays the log into `apply`, writes the new epoch, and starts
    /// the committer.
    #[cfg(test)]
    pub(crate) fn open_dir(
        dir: &Path,
        cfg: LedgerConfig,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        Self::open_dir_sealed(dir, cfg, None, apply)
    }

    /// [`open_dir`](Self::open_dir) with the seal keys, which open sealed
    /// entries on replay and seal the entries marked sealed from then on.
    pub(crate) fn open_dir_sealed(
        dir: &Path,
        cfg: LedgerConfig,
        sealer: Option<Arc<Sealer>>,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        // The crash suite runs this path on outage's simulated disk, which
        // wal-db's stores also use under `--cfg outage`. That disk has no
        // locks, so there the directory lock is left out, as wal-db leaves
        // out its own.
        #[cfg(all(test, outage))]
        let (made, lock) = (outage::fs::create_dir_all(dir), None);
        #[cfg(not(all(test, outage)))]
        let made = fs::create_dir_all(dir);
        made.map_err(|source| OpenError::Io {
            context: "create the ledger directory",
            source,
        })?;
        #[cfg(not(all(test, outage)))]
        let lock = Some(DirLock::acquire(dir)?);
        if owner::is_standby(dir).map_err(|source| OpenError::Io {
            context: "read the ledger directory",
            source,
        })? {
            return Err(OpenError::InvalidConfig {
                what: "dir",
                reason: format!(
                    "{} holds a standby ledger; open it with Builder::standby(true)",
                    dir.display()
                ),
            });
        }
        let log: PathBuf = dir.join("log");
        let wal =
            Wal::open_segmented_with(&log, cfg.segment_size, wal_config(&cfg).with_lock(true))
                .map_err(|e| open_error(e, "open the log"))?;
        Self::open_wal(wal, cfg, lock, sealer, None, apply)
    }

    /// Opens the ledger in `dir` as its owner in standby mode (D-076): waits
    /// for the directory lock, takes the next term (fencing any engine still
    /// writing the directory), replays every older log up to its bound, and
    /// writes from then on to a log of its own term, checking after every
    /// durable write that the directory is still its own.
    pub(crate) fn open_dir_standby(
        dir: &Path,
        cfg: LedgerConfig,
        sealer: Option<Arc<Sealer>>,
        hook: FailureHook,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        // No locks on the crash suite's simulated disk: there every engine
        // plays one whose lock was lost, which is what the fence is for.
        #[cfg(all(test, outage))]
        let (made, lock) = (outage::fs::create_dir_all(dir), None);
        #[cfg(not(all(test, outage)))]
        let made = fs::create_dir_all(dir);
        made.map_err(|source| OpenError::Io {
            context: "create the ledger directory",
            source,
        })?;
        #[cfg(not(all(test, outage)))]
        let lock = Some(DirLock::wait(dir)?);
        Self::take_over(dir, cfg, lock, sealer, hook, apply).map_err(|e| match e {
            // It took its term before it read the older logs.
            OpenError::Corrupt { offset, reason }
                if reason.starts_with(crate::error::START_LOST) =>
            {
                OpenError::Corrupt {
                    offset,
                    reason: crate::error::start_lost(true),
                }
            }
            other => other,
        })
    }

    /// The takeover itself, by an engine that holds the lock or (in tests)
    /// plays one that lost it.
    fn take_over(
        dir: &Path,
        cfg: LedgerConfig,
        lock: Option<DirLock>,
        sealer: Option<Arc<Sealer>>,
        hook: FailureHook,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        let took = owner::take_over(dir, cfg.segment_size)?;
        let log = owner::log_dir(dir, took.term);
        owner::create_log_dir(&log, took.term)?;
        let wal =
            Wal::open_segmented_with(&log, cfg.segment_size, wal_config(&cfg).with_lock(true))
                .map_err(|e| open_error(e, "open the log"))?;
        let standby = Standby {
            fence: owner::Fence::new(dir.to_path_buf(), took.term),
            dir: dir.to_path_buf(),
            old: took.old,
            hook,
        };
        Self::open_wal(wal, cfg, lock, sealer, Some(standby), apply)
    }

    /// Opens a ledger on any wal-db store (memory, a custom backend, the crash
    /// suite's simulated disk). No directory lock is taken.
    #[cfg(test)]
    pub(crate) fn open_store<S: WalStore + 'static>(
        store: S,
        cfg: LedgerConfig,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        Self::open_store_sealed(store, cfg, None, apply)
    }

    /// [`open_store`](Self::open_store) with the seal keys.
    pub(crate) fn open_store_sealed<S: WalStore + 'static>(
        store: S,
        cfg: LedgerConfig,
        sealer: Option<Arc<Sealer>>,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        let wal = Wal::with_store_and_config(store, wal_config(&cfg))
            .map_err(|e| open_error(e, "open the log"))?;
        Self::open_wal(wal, cfg, None, sealer, None, apply)
    }

    fn open_wal<S: WalStore + 'static>(
        wal: Wal<S>,
        cfg: LedgerConfig,
        lock: Option<DirLock>,
        sealer: Option<Arc<Sealer>>,
        standby: Option<Standby>,
        apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    ) -> Result<(Self, Recovered), OpenError> {
        let mut recovered = Recovered {
            cut_on_open: wal.truncated_on_open(),
            ..Recovered::default()
        };

        // Pass 1: the highest epoch, and where the last complete snapshot
        // began, in every log: the fenced ones of a standby directory (in
        // term order), then this engine's. Every record is decoded, so damage
        // the checksum missed is found here, before anything is applied.
        let old: Vec<Result<OldWal, OpenError>> = standby
            .as_ref()
            .map(|s| s.old.iter().map(|l| open_old(l, &cfg)).collect())
            .unwrap_or_default();
        let current = scan(&wal)?;
        // (index into the chain, position); this engine's log is last.
        let mut last_complete: Option<(usize, u64)> =
            current.last_complete.map(|begin| (old.len(), begin));
        if last_complete.is_none() {
            last_complete = old.iter().enumerate().rev().find_map(|(i, o)| {
                o.as_ref()
                    .ok()
                    .and_then(|o| o.scan.last_complete.map(|b| (i, b)))
            });
        }
        // A fenced log that could not be read is allowed only before the
        // last complete snapshot, which restates everything before it.
        let first = last_complete.map_or(0, |(i, _)| i);
        let mut max_epoch = current.max_epoch;
        let mut chain: Vec<(usize, Wal<owner::Bounded>)> = Vec::new();
        for (i, o) in old.into_iter().enumerate() {
            match o {
                Ok(o) => {
                    max_epoch = max_epoch.max(o.scan.max_epoch);
                    if i >= first {
                        chain.push((i, o.wal));
                    }
                }
                Err(e) if i >= first => return Err(e),
                Err(_) => {}
            }
        }

        // Pass 2: replay from the last complete snapshot, or from the head.
        recovered.snapshot = last_complete.map(|(_, b)| b);
        recovered.fenced_logs = standby.as_ref().map_or(0, |s| s.old.len());
        let from = |i: usize| match last_complete {
            Some((at, begin)) if at == i => Lsn::new(begin),
            _ => Lsn::new(0),
        };
        let here = standby.as_ref().map_or(0, |s| s.old.len());
        // The pipeline definitions first. Before 0.7.2 a snapshot restated
        // them as units after its `SnapshotBegin`, and a run started on
        // another thread could land between the two; the head cut then took
        // the older definition away, so such a run names a version defined
        // only after it. Applying a definition twice changes nothing.
        for (i, w) in &chain {
            replay_definitions(w, from(*i), apply)?;
        }
        replay_definitions(&wal, from(here), apply)?;
        for (i, w) in &chain {
            replay(w, from(*i), sealer.as_deref(), apply, &mut recovered)?;
        }
        drop(chain);
        replay(&wal, from(here), sealer.as_deref(), apply, &mut recovered)?;

        let epoch = max_epoch
            .checked_add(1)
            .ok_or(OpenError::Ledger(LedgerError::EpochsExhausted))?;
        recovered.epoch = epoch;

        // The head is where the log's first record is now: positions are
        // never renumbered, so after a cut `end` alone counts everything ever
        // written, and the size (end less head) must not.
        let end = wal.len();
        let stats = LedgerStats {
            end,
            head: current.first.unwrap_or(end),
            records: 0,
            flushes: 0,
        };
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                command: None,
                command_result: None,
                failed: false,
                cause: None,
                closing: false,
                closed: false,
                stats,
                waiting: 0,
            }),
            done: Condvar::new(),
            durable: waiters::Waiters::new(),
            stripes: {
                let n = std::thread::available_parallelism().map_or(1, usize::from);
                let n = n.min(stripes::STRIPES_MAX);
                // Each stripe's share of the limit. A stripe takes a unit
                // whenever what it holds is within its share, so an empty
                // stripe takes a unit of any size: the total waiting is at
                // most `pending_limit` and one unit a stripe.
                stripes::Stripes::new(n, cfg.pending_limit / n)
            },
            max_record: cfg.max_record.max(64),
            sealer,
            growth: Growth::new(),
            #[cfg(test)]
            hold: hold::Hold::default(),
            #[cfg(test)]
            lingers: std::sync::atomic::AtomicU64::new(0),
        });
        let worker = Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("events-io-ledger".into())
            .spawn(move || match standby {
                None => committer(wal, &worker, Plain),
                Some(s) => committer(wal, &worker, s),
            })
            .map_err(|source| OpenError::Io {
                context: "start the ledger thread",
                source,
            })?;

        let ledger = Self {
            shared,
            committer: Mutex::new(Some(handle)),
            token: AtomicU64::new(u64::from(epoch) << 32),
            epoch_change: Mutex::new(()),
            snapshot: Mutex::new(()),
            _lock: lock,
        };
        ledger.commit(&[Entry::Epoch { epoch }])?;
        Ok((ledger, recovered))
    }

    /// Hands `entries` to the committer and returns at once. They reach the
    /// log in submission order and as one unit: always in the same record,
    /// so after a crash either all of them are there or none is. A unit that
    /// cannot fit in one record is refused with `TooLarge`. Wait on the
    /// ticket for durability.
    pub(crate) fn submit(&self, entries: &[Entry<'_>]) -> Result<Ticket, LedgerError> {
        thread_local! {
            /// Where a submit encodes, and seals, before it takes the lock.
            static UNIT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
        }
        // The buffer is gone while this thread's thread-locals are being
        // destroyed, as when a thread-local's destructor emits what it held:
        // a panic there would abort the process, so such a submit encodes
        // into a buffer of its own. So does one that finds the buffer in use.
        let out = match UNIT.try_with(|cell| {
            cell.try_borrow_mut()
                .map(|mut unit| self.encode_and_append(entries, &mut unit))
        }) {
            Ok(Ok(out)) => out,
            Ok(Err(_)) | Err(_) => self.submit_unbuffered(entries),
        };
        if let Ok(t) = &out {
            submitted::set(t.0);
        }
        out
    }

    /// A submit without this thread's buffer. Out of line: it happens only
    /// as a thread ends.
    #[cold]
    #[inline(never)]
    fn submit_unbuffered(&self, entries: &[Entry<'_>]) -> Result<Ticket, LedgerError> {
        self.encode_and_append(entries, &mut Vec::new())
    }

    /// Encodes `entries` into `unit`, seals them, and appends them.
    #[inline]
    fn encode_and_append(
        &self,
        entries: &[Entry<'_>],
        unit: &mut Vec<u8>,
    ) -> Result<Ticket, LedgerError> {
        let shared = &*self.shared;
        unit.clear();
        let encoded = encode_unit(shared, entries, unit);
        let out = match encoded {
            Ok(()) => self.append(unit),
            Err(e) => {
                // A ledger that cannot take anything says so first, as
                // when the encoding was done under its lock.
                let st = shared.lock();
                if st.failed {
                    Err(LedgerError::Failed)
                } else if st.closing {
                    Err(LedgerError::Closed)
                } else {
                    Err(e)
                }
            }
        };
        if unit.capacity() > UNIT_KEPT {
            *unit = Vec::new();
        }
        out
    }

    /// Appends one encoded unit to this thread's stripe and hands out its
    /// ticket.
    fn append(&self, unit: &[u8]) -> Result<Ticket, LedgerError> {
        let shared = &*self.shared;
        if unit.is_empty() {
            // Nothing to write: the ticket is durable once everything
            // submitted before it is.
            let st = shared.lock();
            if st.failed {
                return Err(LedgerError::Failed);
            }
            if st.closing {
                return Err(LedgerError::Closed);
            }
            return Ok(Ticket(shared.stripes.last()));
        }
        match shared.stripes.append(unit) {
            Ok(n) => Ok(Ticket(n)),
            Err(stripes::Refused::Failed) => Err(LedgerError::Failed),
            Err(stripes::Refused::Closing) => Err(LedgerError::Closed),
        }
    }

    /// Waits until everything up to `ticket` is on stable storage.
    pub(crate) fn wait(&self, ticket: Ticket) -> Result<(), LedgerError> {
        self.woke(self.shared.durable.wait(ticket.0))
    }

    /// As [`Ledger::wait`], for a thread the committer should not wait for
    /// after a record: the engine's acknowledger, which waits on every
    /// run's records and would otherwise make one emitter two threads.
    pub(crate) fn wait_uncounted(&self, ticket: Ticket) -> Result<(), LedgerError> {
        self.woke(self.shared.durable.wait_uncounted(ticket.0))
    }

    fn woke(&self, woke: waiters::Woke) -> Result<(), LedgerError> {
        match woke {
            waiters::Woke::Durable => Ok(()),
            waiters::Woke::Ended => {
                if self.shared.lock().failed {
                    Err(LedgerError::Failed)
                } else {
                    Err(LedgerError::Closed)
                }
            }
        }
    }

    /// Whether everything up to `ticket` (a [`submitted::here`] stamp) is
    /// on stable storage: what a step rests on, before it is dispatched
    /// (D-089).
    pub(crate) fn is_durable(&self, ticket: u64) -> bool {
        self.shared.durable.is_durable(ticket)
    }

    /// Waits until everything up to `ticket` (a [`submitted::here`] stamp)
    /// is on stable storage.
    pub(crate) fn wait_stamp(&self, ticket: u64) -> Result<(), LedgerError> {
        self.wait(Ticket(ticket))
    }

    /// How many times the committer waited after a record.
    #[cfg(test)]
    pub(crate) fn lingers(&self) -> u64 {
        self.shared.lingers.load(Ordering::Relaxed)
    }

    /// Submits `entries` and waits until they are durable.
    pub(crate) fn commit(&self, entries: &[Entry<'_>]) -> Result<(), LedgerError> {
        let t = self.submit(entries)?;
        self.wait(t)
    }

    /// Hands out the next token. Tokens only grow, across restarts.
    pub(crate) fn next_token(&self) -> Result<Token, LedgerError> {
        loop {
            let cur = self.token.load(Ordering::Acquire);
            if cur & 0xffff_ffff == 0xffff_ffff {
                self.change_epoch(cur)?;
                continue;
            }
            if self
                .token
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(Token::from_u64(cur + 1));
            }
        }
    }

    /// The current epoch's counter ran out: write the next epoch durably,
    /// then start counting in it.
    fn change_epoch(&self, seen: u64) -> Result<(), LedgerError> {
        let _guard = self
            .epoch_change
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.token.load(Ordering::Acquire) != seen {
            return Ok(()); // another thread changed it
        }
        let epoch = ((seen >> 32) as u32)
            .checked_add(1)
            .ok_or(LedgerError::EpochsExhausted)?;
        self.commit(&[Entry::Epoch { epoch }])?;
        self.token.store(u64::from(epoch) << 32, Ordering::Release);
        Ok(())
    }

    /// Sets the token counter, for the tests that reach the end of an
    /// epoch's counter.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn set_token(&self, token: u64) {
        self.token.store(token, Ordering::Release);
    }

    /// The epoch tokens are being handed out in.
    pub(crate) fn epoch(&self) -> u32 {
        (self.token.load(Ordering::Acquire) >> 32) as u32
    }

    /// Starts a snapshot: writes `SnapshotBegin` as its own durable record
    /// and returns a guard that knows its position. The caller then submits
    /// its live state and calls [`Snapshot::finish`].
    #[cfg(test)]
    pub(crate) fn begin_snapshot(&self) -> Result<Snapshot<'_>, LedgerError> {
        self.begin_snapshot_with(&[])
    }

    /// [`begin_snapshot`](Self::begin_snapshot), with `with` in the same
    /// record after `SnapshotBegin`, so no unit another thread submits can
    /// come between them, and replay meets them before anything else. Every
    /// version since 0.2.0 reads such a record: a snapshot begins at a
    /// record whose first entry is `SnapshotBegin`, and the rest of it is
    /// replayed. Nothing is written if `with` does not fit in one record.
    pub(crate) fn begin_snapshot_with(
        &self,
        with: &[Entry<'_>],
    ) -> Result<Snapshot<'_>, LedgerError> {
        let mut unit = Vec::new();
        encode_unit(&self.shared, with, &mut unit)?;
        // The format byte and `SnapshotBegin`, at most 6 bytes.
        if unit.len() + 16 > self.shared.max_record {
            return Err(LedgerError::TooLarge {
                size: unit.len(),
                limit: self.shared.max_record,
            });
        }
        let guard = self
            .snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let begin = self.run_command(Command::SnapshotBegin {
            epoch: self.epoch(),
            with: unit,
        })?;
        Ok(Snapshot {
            ledger: self,
            begin,
            _guard: guard,
        })
    }

    fn run_command(&self, command: Command) -> Result<u64, LedgerError> {
        let shared = &*self.shared;
        let mut st = shared.lock();
        if st.failed {
            return Err(LedgerError::Failed);
        }
        if st.closing {
            return Err(LedgerError::Closed);
        }
        st.command = Some(command);
        st.command_result = None;
        shared.stripes.wake();
        loop {
            if let Some(result) = st.command_result.take() {
                return Ok(result);
            }
            if st.failed {
                return Err(LedgerError::Failed);
            }
            if st.closed {
                return Err(LedgerError::Closed);
            }
            st = shared.wait_done(st);
        }
    }

    /// Counters for monitoring.
    pub(crate) fn stats(&self) -> LedgerStats {
        self.shared.lock().stats
    }

    /// Calls `hook` from the committer once the log (end less head) grows
    /// past `at`, once for each arming. `hook` runs on the committer's
    /// thread: it must only flag and wake, never wait on a lock that an
    /// emitter may hold while it waits for the committer. Set once.
    pub(crate) fn on_growth(&self, at: u64, hook: Box<dyn Fn() + Send + Sync>) {
        let _ = self.shared.growth.hook.set(hook);
        self.rearm_growth(at);
    }

    /// Whether the log grew past the armed size since the last `rearm_growth`.
    pub(crate) fn grown(&self) -> bool {
        self.shared.growth.signalled.load(Ordering::Acquire)
    }

    /// Arms the growth signal again, at `at`. The size goes first, so the
    /// committer that sees the flag clear compares against the new size.
    /// Nothing to do, and no write, when it is armed at `at` and has not
    /// signalled: the engine calls this after every finished run.
    pub(crate) fn rearm_growth(&self, at: u64) {
        let g = &self.shared.growth;
        if g.at.load(Ordering::Relaxed) == at && !g.signalled.load(Ordering::Acquire) {
            return;
        }
        g.at.store(at, Ordering::Relaxed);
        g.signalled.store(false, Ordering::Release);
        // A log already past `at` signals on its next record; check now so
        // that an idle ledger signals too.
        let st = self.shared.lock().stats;
        g.check(st.end.saturating_sub(st.head));
    }

    /// What made the ledger fail, if it failed.
    pub(crate) fn failure(&self) -> Option<String> {
        self.shared.lock().cause.clone()
    }

    /// Whether the ledger failed, without its lock: for a check made after
    /// every finished run. It turns true just after `failure` has a cause.
    pub(crate) fn failed(&self) -> bool {
        self.shared.stripes.failed()
    }

    /// Where the freeze tests stop this ledger's committer.
    #[cfg(test)]
    pub(crate) fn hold(&self) -> &hold::Hold {
        &self.shared.hold
    }

    /// Writes everything submitted, stops the committer and joins it.
    pub(crate) fn close(&self) -> Result<(), LedgerError> {
        // Appends are refused first, so the committer's last cut holds every
        // unit that got in.
        self.shared.stripes.close();
        {
            let mut st = self.shared.lock();
            st.closing = true;
        }
        self.shared.stripes.wake();
        self.shared.done.notify_all();
        let handle = self
            .committer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(h) = handle {
            // The committer does not panic; if it did, report it as a failure.
            if h.join().is_err() {
                return Err(LedgerError::Failed);
            }
        }
        if self.shared.lock().failed {
            Err(LedgerError::Failed)
        } else {
            Ok(())
        }
    }
}

impl Drop for Ledger {
    fn drop(&mut self) {
        // Errors were already reported to whoever waited; nothing more to say.
        let _ = self.close();
    }
}

/// A snapshot in progress (see [`Ledger::begin_snapshot`]).
pub(crate) struct Snapshot<'a> {
    ledger: &'a Ledger,
    begin: u64,
    _guard: MutexGuard<'a, ()>,
}

impl Snapshot<'_> {
    /// Where the snapshot began.
    #[cfg(test)]
    pub(crate) fn begin(&self) -> u64 {
        self.begin
    }

    /// Marks the snapshot complete (durably), then cuts the log's head at its
    /// beginning. Returns the new head, which a segmented log rounds down to a
    /// segment boundary and a single-file log leaves at 0.
    pub(crate) fn finish(self) -> Result<u64, LedgerError> {
        self.ledger
            .commit(&[Entry::SnapshotEnd { begin: self.begin }])?;
        self.ledger
            .run_command(Command::Truncate { at: self.begin })
    }
}

/// A decoder over one record, with errors mapped to [`OpenError`].
fn decoder(
    record: &wal_db::Record,
    lsn: u64,
) -> Result<impl Iterator<Item = Result<Entry<'_>, OpenError>>, OpenError> {
    let d = codec::Decoder::new(record.data()).map_err(|e| map_decode(e, lsn))?;
    Ok(d.map(move |r| r.map_err(|e| map_decode(e, lsn))))
}

fn map_decode(e: codec::DecodeError, lsn: u64) -> OpenError {
    match e {
        codec::DecodeError::Unsupported { version } => OpenError::Unsupported { version },
        codec::DecodeError::Sealed(crate::seal::OpenFailure::UnknownKey(id)) => {
            OpenError::UnknownSealKey { id }
        }
        other => OpenError::Corrupt {
            offset: lsn,
            reason: other.describe(),
        },
    }
}

/// What pass 1 found in one log.
struct Scan {
    max_epoch: u32,
    last_complete: Option<u64>,
    /// The position of the first record the log still holds.
    first: Option<u64>,
}

/// Pass 1 over one log: the highest epoch, and where its last complete
/// snapshot began. A snapshot begins and ends in the log of the engine that
/// wrote it, so positions are matched within one log.
fn scan<S: WalStore>(wal: &Wal<S>) -> Result<Scan, OpenError> {
    let mut max_epoch: u32 = 0;
    let mut begins: Vec<u64> = Vec::new();
    let mut last_complete: Option<u64> = None;
    let mut first: Option<u64> = None;
    for record in wal.iter().map_err(|e| open_error(e, "read the log"))? {
        let record = record.map_err(|e| open_error(e, "read the log"))?;
        let lsn = record.lsn().get();
        first.get_or_insert(lsn);
        for (i, item) in decoder(&record, lsn)?.enumerate() {
            match item? {
                Entry::Epoch { epoch } => max_epoch = max_epoch.max(epoch),
                Entry::SnapshotBegin { epoch } => {
                    max_epoch = max_epoch.max(epoch);
                    // A snapshot begins in a record of its own, so its
                    // position is the record's.
                    if i == 0 {
                        begins.push(lsn);
                    }
                }
                Entry::SnapshotEnd { begin } if begins.contains(&begin) => {
                    last_complete = Some(begin);
                }
                _ => {}
            }
        }
    }
    Ok(Scan {
        max_epoch,
        last_complete,
        first,
    })
}

/// The ticket of this thread's last submit, for what a step rests on
/// (D-089): the engine applies the entries it submits on the thread that
/// submitted them, right after, so a step that an entry makes ready, or
/// whose progress it records, is stamped with that entry's ticket. A replay
/// sets it to 0: what it applies is on the disk.
pub(crate) mod submitted {
    use std::cell::Cell;

    thread_local! {
        static LAST: Cell<u64> = const { Cell::new(0) };
    }

    /// The ticket of this thread's last submit, 0 during a replay.
    pub(crate) fn here() -> u64 {
        LAST.with(Cell::get)
    }

    pub(super) fn set(ticket: u64) {
        LAST.with(|c| c.set(ticket));
    }
}

/// Passes the pipeline definitions from `from` on to `apply`, and nothing
/// else. A definition is never sealed, so nothing is opened.
fn replay_definitions<S: WalStore>(
    wal: &Wal<S>,
    from: Lsn,
    apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
) -> Result<(), OpenError> {
    submitted::set(0);
    for record in wal
        .iter_from(from)
        .map_err(|e| open_error(e, "read the log"))?
    {
        let record = record.map_err(|e| open_error(e, "read the log"))?;
        let lsn = record.lsn().get();
        for item in decoder(&record, lsn)? {
            let entry = item?;
            if matches!(
                entry,
                Entry::PipelineDefined { .. } | Entry::PipelineDefinedBy { .. }
            ) {
                apply(&entry)?;
            }
        }
    }
    Ok(())
}

/// Pass 2 over one log: every entry from `from` on, into `apply`.
fn replay<S: WalStore>(
    wal: &Wal<S>,
    from: Lsn,
    sealer: Option<&Sealer>,
    apply: &mut dyn FnMut(&Entry<'_>) -> Result<(), OpenError>,
    recovered: &mut Recovered,
) -> Result<(), OpenError> {
    submitted::set(0);
    // The plaintext of one sealed entry at a time.
    let mut opened = Vec::new();
    for record in wal
        .iter_from(from)
        .map_err(|e| open_error(e, "read the log"))?
    {
        let record = record.map_err(|e| open_error(e, "read the log"))?;
        recovered.records += 1;
        let lsn = record.lsn().get();
        for item in decoder(&record, lsn)? {
            let entry = item?;
            if codec::is_sealed(&entry) {
                // Opened into plaintext and decoded again; one that does not
                // open stops the open, never passed on sealed.
                opened.clear();
                opened.push(codec::FORMAT);
                codec::open_entry(&entry, sealer, &mut opened).map_err(|e| map_decode(e, lsn))?;
                let mut d = codec::Decoder::new(&opened).map_err(|e| map_decode(e, lsn))?;
                let Some(plain) = d.next() else {
                    return Err(map_decode(
                        codec::DecodeError::Malformed {
                            at: 0,
                            reason: "an opened entry is empty",
                        },
                        lsn,
                    ));
                };
                apply(&plain.map_err(|e| map_decode(e, lsn))?)?;
            } else {
                apply(&entry)?;
            }
            recovered.entries += 1;
        }
    }
    Ok(())
}

/// A fenced log, opened and scanned.
struct OldWal {
    wal: Wal<owner::Bounded>,
    scan: Scan,
}

/// Opens and scans a fenced log, up to three times: a paused engine waking
/// to finish its head cut can remove segments under a scan, and since it
/// writes its head marker before it removes anything, the next try starts
/// at the new head.
fn open_old(log: &owner::OldLog, cfg: &LedgerConfig) -> Result<OldWal, OpenError> {
    let once = || -> Result<OldWal, OpenError> {
        let store = owner::Bounded::open(&log.dir, cfg.segment_size, log.bound)
            .map_err(|e| open_error(e, "open a fenced log"))?;
        let wal = Wal::with_store_and_config(store, wal_config(cfg))
            .map_err(|e| open_error(e, "open a fenced log"))?;
        let scan = scan(&wal)?;
        Ok(OldWal { wal, scan })
    };
    let mut tries = 0;
    loop {
        tries += 1;
        match once() {
            Ok(o) => return Ok(o),
            Err(e) if tries >= 3 => return Err(e),
            Err(_) => {}
        }
    }
}

/// What the committer of a standby ledger keeps (D-076).
struct Standby {
    fence: owner::Fence,
    dir: PathBuf,
    /// Fenced logs still on the disk, dropped after this engine's first
    /// complete snapshot.
    old: Vec<owner::OldLog>,
    /// Run once if the ledger fails (see [`FailureHook`]).
    hook: FailureHook,
}

/// What a standby ledger runs once, on its committer thread with its state
/// locked, when it fails (most often: another engine took the directory
/// over). Whoever takes it out of the slot runs it, so it runs once: the
/// committer when the ledger fails, or the engine if it fills the slot after
/// the ledger already failed. It must not block or call the ledger. It lives
/// with the standby committer, not in the ledger's shared state, so a plain
/// ledger is laid out as before standby existed.
pub(crate) type FailureHook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// A submit's buffer above this size is let go after use, so one large
/// unit does not hold memory on its thread for good.
const UNIT_KEPT: usize = 64 * 1024;

/// Encodes, and seals where the engine seals, one unit of entries into
/// `unit`, checking it fits in one record. Runs before the ledger's lock is
/// taken.
fn encode_unit(
    shared: &Shared,
    entries: &[Entry<'_>],
    unit: &mut Vec<u8>,
) -> Result<(), LedgerError> {
    let sealing = || match &shared.sealer {
        Some(s) => codec::Sealing::With(s),
        None => codec::Sealing::Off,
    };
    for e in entries {
        let result = codec::encode(e, unit, sealing());
        if let Err(codec::EncodeError {
            reason,
            sealing: true,
        }) = result
        {
            // Nothing is written in plaintext in its place.
            return Err(LedgerError::Io {
                context: "seal an entry",
                source: std::io::Error::other(reason),
            });
        }
        if result.is_err() || unit.len() + 1 > shared.max_record {
            return Err(LedgerError::TooLarge {
                size: unit.len(),
                limit: shared.max_record,
            });
        }
    }
    Ok(())
}

/// The committer thread: writes what callers submitted, one durable record at
/// a time, then runs any command.
/// How long the committer waits, after a long write, for the threads that
/// write released to submit again before it cuts the next record.
///
/// The waiters a record makes durable are woken one after another, and the
/// first to submit again would otherwise start the next record with only
/// the few that were awake by then: at 8 emitters on a durable engine, 5
/// units a record where 8 were waiting. Waiting for them fills the record,
/// and costs at most a share of the write just done, and never more than
/// [`Linger::MAX`]: up to `until`, and only while units keep coming, at
/// most `quiet` apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Linger {
    /// Waits begun once every released thread has submitted again.
    expect: u64,
    until: Instant,
    quiet: Duration,
}

impl Linger {
    /// The longest wait, as a share of the write: an eighth.
    const SHARE: u32 = 8;
    /// The longest wait whatever the write took. A flush takes well under a
    /// millisecond on the disks the share is for; after a stall of seconds,
    /// an eighth of it would hold ready events back for as long again.
    const MAX: Duration = Duration::from_millis(1);
    /// The longest gap between two threads coming back, as a share of the
    /// write.
    const QUIET_SHARE: u32 = 32;
    /// No wait when the gap would be shorter than this: polling costs a
    /// yield, about a microsecond, so a memory engine's writes never wait.
    const QUIET_MIN: Duration = Duration::from_micros(2);

    /// The shortest write a wait may follow: one whose quiet gap reaches
    /// `QUIET_MIN`. A memory ledger's writes are far shorter, so it never
    /// lingers and its waits never count.
    const MIN_WRITE: Duration = Self::QUIET_MIN.saturating_mul(Self::QUIET_SHARE);

    /// Whether the wait is over at `now`: every released thread is back
    /// (`back` of them came), none came for the quiet gap since `grew`, the
    /// last time the count grew (or the wait began), or the cap set when the
    /// wait began has passed. Threads that keep coming one at a time, short
    /// of all of them, keep it going only until the cap.
    fn over(&self, back: u64, grew: Instant, now: Instant) -> bool {
        back >= self.expect || now >= self.until.min(grew + self.quiet)
    }

    /// The wait after a write that took `took` and released `released`
    /// parked threads, if any.
    fn after(released: usize, took: Duration) -> Option<Self> {
        let quiet = took / Self::QUIET_SHARE;
        (released > 1 && quiet >= Self::QUIET_MIN).then(|| Self {
            expect: u64::try_from(released).unwrap_or(u64::MAX),
            until: Instant::now() + (took / Self::SHARE).min(Self::MAX),
            quiet: quiet.min(Self::MAX),
        })
    }
}

/// Publishes a write long enough to wait after, counting the waits that
/// begin from just before it, and returns the wait, if any. Kept out of line,
/// off a memory ledger's path.
#[inline(never)]
fn publish_and_linger(shared: &Shared, upto: u64, took: Duration) -> Option<Linger> {
    shared.durable.linger_begin();
    let released = shared.durable.publish(upto, took);
    let linger = Linger::after(released, took);
    if linger.is_none() {
        shared.durable.linger_end();
    }
    linger
}

/// The ledger is about to fail, after `synced` of the cut's `units` units
/// reached stable storage: a later record of the cut, or the command after
/// it, failed. Those units are on disk, so their waiters are told so before
/// the ledger ends, and a retry does not write them twice. A cut's units are
/// numbered consecutively up to `upto`, so the first `synced` end at `upto`
/// less the rest. In standby mode only once the directory is still this
/// engine's. Out of line: it runs once, as the ledger fails.
#[cold]
#[inline(never)]
fn publish_synced<M: Mode>(
    shared: &Shared,
    mode: &mut M,
    upto: u64,
    units: usize,
    synced: usize,
    took: Duration,
) {
    if M::CHECKS && mode.after_durable(false, shared).is_err() {
        return;
    }
    let unsynced = u64::try_from(units.saturating_sub(synced)).unwrap_or(u64::MAX);
    shared.durable.publish(upto.saturating_sub(unsynced), took);
}

/// Ends the ledger when the committer's thread unwinds, as a custom store
/// that panics makes it: every waiter is then told the ledger failed,
/// instead of waiting for good on a committer that is gone.
/// A standby ledger's failure hook runs then too, as in [`failed`].
struct EndOnUnwind<'a>(&'a Shared, Option<FailureHook>);

impl Drop for EndOnUnwind<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let mut st = self.0.lock();
        st.failed = true;
        st.cause = Some("the ledger thread panicked".to_owned());
        st.closed = true;
        let hook = self.1.as_ref().and_then(|h| {
            h.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        });
        if let Some(f) = hook {
            f();
        }
        drop(st);
        self.0.stripes.fail();
        self.0.durable.end();
        self.0.done.notify_all();
    }
}

fn committer<S: WalStore, M: Mode>(wal: Wal<S>, shared: &Shared, mut mode: M) {
    let _end = EndOnUnwind(shared, mode.failure_hook());
    shared.stripes.register_committer();
    let mut cut = stripes::Cut::default();
    let mut record: Vec<u8> = Vec::new();
    let mut linger: Option<Linger> = None;
    loop {
        let (command, closing) = {
            let mut st = shared.lock();
            let linger = linger.take();
            let lingered = linger.is_some();
            #[cfg(test)]
            if lingered {
                shared
                    .lingers
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            // The last time the count of threads back grew, and to what.
            let mut seen = (0u64, Instant::now());
            loop {
                if st.command.is_some() || st.closing {
                    break;
                }
                if !shared.stripes.any() {
                    // A command or the close set under this lock is seen
                    // above; one set after it unparks the sleep.
                    drop(st);
                    shared.stripes.sleep();
                    st = shared.lock();
                    continue;
                }
                let Some(l) = linger else {
                    break;
                };
                // Threads back in a wait, not units: in a pipeline most
                // units are workers' completions that nobody waits on, and
                // counting them cut the record before the emitters it
                // released had sent again (B-8: 9 of 16 in each record).
                let waiting = shared.durable.returned();
                let now = Instant::now();
                if waiting > seen.0 {
                    seen = (waiting, now);
                }
                if l.over(waiting, seen.1, now) {
                    break;
                }
                // A timed wait would sleep a millisecond or more on some
                // systems; a yield also lets a late waiter run where threads
                // outnumber processors.
                drop(st);
                std::thread::yield_now();
                st = shared.lock();
            }
            if lingered {
                shared.durable.linger_end();
            }
            // The command is taken before the cut: every unit submitted
            // before the command was set is then in the cut, ahead of it.
            (st.command.take(), st.closing)
        };
        shared.stripes.cut(&mut cut);
        if cut.bounds.is_empty() && command.is_none() {
            if closing && !shared.stripes.any() {
                shared.lock().closed = true;
                shared.durable.end();
                shared.done.notify_all();
                return;
            }
            continue;
        }
        let (buf, bounds, upto) = (&cut.bytes, &cut.bounds, cut.upto);

        #[cfg(test)]
        if !buf.is_empty() {
            match shared.hold.at_batch(hold::Point::BeforeWrite, buf, bounds) {
                hold::Stop::Go => {}
                hold::Stop::Kill => {
                    // The process died before this write: nothing of it,
                    // and nothing after it, reaches the log.
                    failed_with(
                        shared,
                        shared.lock(),
                        "killed before a write".to_owned(),
                        &mut mode,
                    );
                    return;
                }
                hold::Stop::Die(k) => {
                    // The process dies at this batch's unit `k`: the units
                    // before it reach the log and nobody hears of them.
                    if let Some(end) = bounds.get(k).copied().filter(|_| k > 0) {
                        let mut written = (0u64, 0u64);
                        let mut synced = 0usize;
                        let _ = write_batch(
                            &wal,
                            &buf[..end],
                            &bounds[..k],
                            shared.max_record,
                            &mut record,
                            &mut written,
                            &mut synced,
                        );
                    }
                    died(shared);
                    return;
                }
            }
        }
        // Each write comes late, as on a slow disk, so a handler that ends
        // the process at once does so before its `TaskStarted` is written
        // (the CI job "A step dead-lettered for aborting"). Never set in a
        // published build.
        #[cfg(events_io_slow_writes)]
        if !buf.is_empty() {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let mut written = (0u64, 0u64);
        // Units of this cut on stable storage, from its first.
        let mut synced = 0usize;
        let write_start = Instant::now();
        let mut result = write_batch(
            &wal,
            buf,
            bounds,
            shared.max_record,
            &mut record,
            &mut written,
            &mut synced,
        );
        // The write alone: a head cut or an owner check after it says
        // nothing about how long the next flush will take.
        let took = write_start.elapsed();
        let mut command_result = None;
        if result.is_ok()
            && let Some(cmd) = command
        {
            let truncated = matches!(cmd, Command::Truncate { .. });
            #[cfg(test)]
            if truncated {
                let _ = shared.hold.at(hold::Point::BeforeTruncate);
            }
            match run(&wal, cmd, &mut record) {
                Ok(v) => command_result = Some((v, truncated)),
                Err(e) => result = Err(e),
            }
        }
        let mut owner_refused = false;
        if M::CHECKS && result.is_ok() {
            result = mode.after_durable(command_result.is_some_and(|(_, t)| t), shared);
            owner_refused = result.is_err();
        }
        if result.is_err() && !owner_refused && synced > 0 {
            publish_synced(shared, &mut mode, upto, bounds.len(), synced, took);
        }

        let mut st = shared.lock();
        st.stats.records += written.0;
        st.stats.flushes += written.1;
        match result {
            Ok(()) => {
                st.stats.end = wal.len();
                if let Some((v, truncated)) = command_result {
                    if truncated {
                        st.stats.head = v;
                    }
                    st.command_result = Some(v);
                }
            }
            Err(e) => {
                failed(shared, st, &e, &mut mode);
                return;
            }
        }
        let command_waiter = command_result.is_some() && st.waiting > 0;
        let size = st.stats.end.saturating_sub(st.stats.head);
        drop(st);
        shared.growth.check(size);
        // One compare decides: a memory ledger's write is never long enough,
        // and publishes as it did before the wait counted threads.
        linger = if took >= Linger::MIN_WRITE {
            publish_and_linger(shared, upto, took)
        } else {
            shared.durable.publish(upto, took);
            None
        };
        if command_waiter {
            shared.done.notify_all();
        }
    }
}

/// What the committer does after a durable write and before anyone is told,
/// by mode. Plain mode does nothing, and its committer is compiled without
/// the check at all, so a plain engine's hot loop is unchanged by standby.
trait Mode: Send + 'static {
    /// Whether `after_durable` does anything.
    const CHECKS: bool;
    fn after_durable(&mut self, truncated: bool, shared: &Shared) -> Result<(), WalError>;
    /// The ledger failed; its state is locked.
    fn on_failed(&mut self) {}
    /// What runs if the committer's thread unwinds (see [`EndOnUnwind`]).
    fn failure_hook(&self) -> Option<FailureHook> {
        None
    }
}

/// An engine that owns its directory alone.
struct Plain;

impl Mode for Plain {
    const CHECKS: bool = false;
    #[inline(always)]
    fn after_durable(&mut self, _: bool, _: &Shared) -> Result<(), WalError> {
        Ok(())
    }
}

impl Mode for Standby {
    const CHECKS: bool = true;
    #[inline(always)]
    fn after_durable(&mut self, truncated: bool, shared: &Shared) -> Result<(), WalError> {
        fenced(self, truncated, shared)
    }

    fn failure_hook(&self) -> Option<FailureHook> {
        Some(Arc::clone(&self.hook))
    }

    fn on_failed(&mut self) {
        let hook = self
            .hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(f) = hook {
            f();
        }
    }
}

/// The ledger failed: refuse everything from now on, run the failure hook,
/// and wake every waiter. Out of line: the committer's loop never takes it
/// while the ledger works.
#[cold]
#[inline(never)]
fn failed<M: Mode>(shared: &Shared, st: MutexGuard<'_, State>, e: &WalError, mode: &mut M) {
    failed_with(shared, st, e.to_string(), mode);
}

/// The committer of a process that died ([`hold::Hold::die_at_record`]):
/// nothing more reaches the log and every wait fails, while appends still
/// succeed, as the rest of a dying process goes on for a moment without
/// knowing. Whatever it does without waiting for the log shows.
#[cfg(test)]
fn died(shared: &Shared) {
    shared.lock().closed = true;
    shared.durable.end();
    shared.done.notify_all();
}

/// [`failed`], with the cause as text.
#[cold]
#[inline(never)]
fn failed_with<M: Mode>(
    shared: &Shared,
    mut st: MutexGuard<'_, State>,
    cause: String,
    mode: &mut M,
) {
    st.failed = true;
    st.cause = Some(cause);
    st.closed = true;
    // Under the state lock, before any caller learns of the failure; the
    // engine checks `failure` (under the same lock) after filling the slot.
    mode.on_failed();
    drop(st);
    shared.stripes.fail();
    shared.durable.end();
    shared.done.notify_all();
}

/// In standby mode, after a write is durable and before anyone is told: is
/// the directory still this engine's? After the first head cut, which
/// follows a complete snapshot, the fenced logs are no longer needed.
#[cold]
#[inline(never)]
fn fenced(s: &mut Standby, truncated: bool, shared: &Shared) -> Result<(), WalError> {
    #[cfg(test)]
    let _ = shared.hold.at(hold::Point::AfterDurable);
    #[cfg(not(test))]
    let _ = shared;
    s.fence.check()?;
    if truncated {
        let dir = &s.dir;
        s.old.retain(|old| owner::drop_log(dir, old).is_err());
    }
    Ok(())
}

fn run<S: WalStore>(wal: &Wal<S>, command: Command, record: &mut Vec<u8>) -> Result<u64, WalError> {
    match command {
        Command::SnapshotBegin { epoch, with } => {
            record.clear();
            record.push(codec::FORMAT);
            // A two-field entry cannot exceed any limit, and `with` was
            // checked to fit beside it.
            let _ = codec::encode(&Entry::SnapshotBegin { epoch }, record, codec::Sealing::Off);
            record.extend_from_slice(&with);
            wal.append_and_sync(record).map(Lsn::get)
        }
        Command::Truncate { at } => wal.truncate_before(Lsn::new(at)).map(Lsn::get),
    }
}

/// Writes the entries in `buf` (split at `bounds`) as records of at most
/// `max_record` bytes, each appended and flushed before the next. Inlined
/// into the committer's loop, as it was before the loop became generic over
/// its mode.
#[inline(always)]
fn write_batch<S: WalStore>(
    wal: &Wal<S>,
    buf: &[u8],
    bounds: &[usize],
    max_record: usize,
    record: &mut Vec<u8>,
    written: &mut (u64, u64),
    synced: &mut usize,
) -> Result<(), WalError> {
    if buf.is_empty() {
        return Ok(());
    }
    record.clear();
    record.push(codec::FORMAT);
    for (i, start) in bounds.iter().enumerate() {
        let end = bounds.get(i + 1).copied().unwrap_or(buf.len());
        let entry = &buf[*start..end];
        if record.len() > 1 && record.len() + entry.len() > max_record {
            let _lsn = wal.append_and_sync(record)?;
            written.0 += 1;
            written.1 += 1;
            *synced = i;
            record.clear();
            record.push(codec::FORMAT);
        }
        record.extend_from_slice(entry);
    }
    let _lsn = wal.append_and_sync(record)?;
    written.0 += 1;
    written.1 += 1;
    *synced = bounds.len();
    Ok(())
}

/// Points where the freeze tests stop the committer, to play an engine
/// paused across a takeover.
#[cfg(test)]
pub(crate) mod hold {
    use crate::locks::{Condvar, Mutex, MutexGuard};
    use std::{
        sync::PoisonError,
        time::{Duration, Instant},
    };

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Point {
        /// A batch taken, before it is written.
        BeforeWrite,
        /// A write durable, before the owner check (standby mode).
        AfterDurable,
        /// Before a head cut.
        BeforeTruncate,
    }

    /// What the committer does with a batch at a stop.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Stop {
        /// Writes it.
        Go,
        /// Drops it and fails, as after a failed write.
        Kill,
        /// Writes its first units, this many, and dies (see
        /// [`Hold::die_at_record`]).
        Die(usize),
    }

    #[derive(Debug, Default)]
    struct State {
        /// Records still to go before the committer dies
        /// ([`Hold::die_at_record`]).
        die_in: Option<u64>,
        /// The committer dies at the first record holding an entry this
        /// accepts ([`Hold::die_at_entry`]).
        die_at: Option<fn(&super::Entry<'_>) -> bool>,
        /// The committer died there.
        died: bool,
        armed: Option<Point>,
        held: bool,
        released: bool,
        /// Released by [`Hold::kill`]: the committer drops what it holds.
        killed: bool,
        /// Stop only at a batch holding an entry this accepts.
        when: Option<fn(&super::Entry<'_>) -> bool>,
        /// The entries of the batch a filtered stop took, as shown.
        taken: Vec<String>,
    }

    /// One stop, armed by a test, taken once by the committer.
    #[derive(Debug, Default)]
    pub(crate) struct Hold {
        state: Mutex<State>,
        cv: Condvar,
    }

    /// Releases its stop when dropped (see [`Hold::armed`]).
    pub(crate) struct Armed<'a>(&'a Hold);

    impl Drop for Armed<'_> {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    /// Kills its stop when dropped (see [`Hold::armed_to_kill`]).
    pub(crate) struct ToKill<'a>(&'a Hold);

    impl Drop for ToKill<'_> {
        fn drop(&mut self) {
            self.0.kill();
        }
    }

    impl Hold {
        fn lock(&self) -> MutexGuard<'_, State> {
            self.state.lock().unwrap_or_else(PoisonError::into_inner)
        }

        /// The committer stops the next time it reaches `p`.
        pub(crate) fn arm(&self, p: Point) {
            let mut st = self.lock();
            *st = State {
                armed: Some(p),
                ..State::default()
            };
        }

        /// [`arm`](Self::arm), stopping only at a batch that holds an entry
        /// `when` accepts; the batches before it go through. Armed with its
        /// filter at once: armed first and filtered after, a batch that
        /// came between was stopped whatever it held.
        pub(crate) fn arm_when(&self, p: Point, when: fn(&super::Entry<'_>) -> bool) {
            *self.lock() = State {
                armed: Some(p),
                when: Some(when),
                ..State::default()
            };
        }

        /// [`armed_to_kill`](Self::armed_to_kill), at the first batch that
        /// holds an entry `when` accepts.
        pub(crate) fn armed_to_kill_when(
            &self,
            p: Point,
            when: fn(&super::Entry<'_>) -> bool,
        ) -> ToKill<'_> {
            self.arm_when(p, when);
            ToKill(self)
        }

        /// Waits until the committer is stopped. A committer that never
        /// gets there (the call that should reach it failed first) fails
        /// the test instead of hanging it.
        pub(crate) fn wait_held(&self) {
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut st = self.lock();
            while !st.held {
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "the committer never reached the hold");
                st = self
                    .cv
                    .wait_timeout(st, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }

        /// Arms `p` and returns a guard that releases the stop when dropped,
        /// so a test that fails while the committer is stopped ends instead
        /// of waiting on it forever.
        pub(crate) fn armed(&self, p: Point) -> Armed<'_> {
            self.arm(p);
            Armed(self)
        }

        /// Arms `p` and returns a guard that kills the stop when dropped:
        /// the batch held there never reaches the log, as when the process
        /// dies before the write, and a test that fails ends too. Only the
        /// counting tests use it, which loom's build leaves out.
        #[cfg_attr(events_io_loom, allow(dead_code))]
        pub(crate) fn armed_to_kill(&self, p: Point) -> ToKill<'_> {
            self.arm(p);
            ToKill(self)
        }

        /// [`armed`](Self::armed), at the first batch that holds an entry
        /// `when` accepts.
        pub(crate) fn armed_when(
            &self,
            p: Point,
            when: fn(&super::Entry<'_>) -> bool,
        ) -> Armed<'_> {
            self.arm_when(p, when);
            Armed(self)
        }

        /// Lets the committer go on without writing what it holds: it fails
        /// as after a failed write, and the ledger takes nothing more.
        pub(crate) fn kill(&self) {
            let mut st = self.lock();
            st.killed = true;
            st.released = true;
            drop(st);
            self.cv.notify_all();
        }

        /// The entries of the batch a filtered stop took, as shown. For the
        /// kill tests, which the loom build leaves out.
        #[cfg(not(events_io_loom))]
        pub(crate) fn taken(&self) -> Vec<String> {
            self.lock().taken.clone()
        }

        /// Lets the committer go on.
        pub(crate) fn release(&self) {
            let mut st = self.lock();
            st.released = true;
            drop(st);
            self.cv.notify_all();
        }

        /// The committer dies when it reaches record `n` (0 is the next one
        /// it writes; records count units, one per submit): the records
        /// before it reach the log, that one and every later one never do,
        /// every wait fails from then on, and appends still succeed, so
        /// whatever the engine does without waiting for the log goes on.
        /// It does not block, and a process that writes fewer records lives
        /// on.
        pub(crate) fn die_at_record(&self, n: u64) {
            *self.lock() = State {
                die_in: Some(n),
                ..State::default()
            };
        }

        /// [`die_at_record`](Self::die_at_record), at the first record that
        /// holds an entry `when` accepts: the records before it reach the
        /// log, that one and every later one never do. It does not block.
        /// For the random lives, which the loom build leaves out.
        #[cfg(not(events_io_loom))]
        pub(crate) fn die_at_entry(&self, when: fn(&super::Entry<'_>) -> bool) {
            *self.lock() = State {
                die_at: Some(when),
                ..State::default()
            };
        }

        /// The records still to go before the committer dies, if it is to.
        pub(crate) fn left(&self) -> Option<u64> {
            self.lock().die_in
        }

        /// Whether the committer died at the record
        /// [`die_at_record`](Self::die_at_record) named.
        pub(crate) fn died(&self) -> bool {
            self.lock().died
        }

        /// [`at`](Self::at) for a batch of units (`buf` split at `bounds`,
        /// each without its record's format byte), which an armed filter
        /// looks into.
        pub(super) fn at_batch(&self, p: Point, buf: &[u8], bounds: &[usize]) -> Stop {
            let when = {
                let mut st = self.lock();
                if p == Point::BeforeWrite
                    && let Some(n) = st.die_in
                {
                    let units = bounds.len() as u64;
                    if n < units {
                        st.die_in = None;
                        st.died = true;
                        return Stop::Die(usize::try_from(n).unwrap_or(0));
                    }
                    st.die_in = Some(n - units);
                }
                if p == Point::BeforeWrite
                    && let Some(when) = st.die_at
                {
                    for (i, start) in bounds.iter().enumerate() {
                        let end = bounds.get(i + 1).copied().unwrap_or(buf.len());
                        let mut record = vec![super::codec::FORMAT];
                        record.extend_from_slice(&buf[*start..end]);
                        if super::codec::decode_all(&record).is_ok_and(|es| es.iter().any(when)) {
                            st.die_at = None;
                            st.died = true;
                            return Stop::Die(i);
                        }
                    }
                }
                if st.armed != Some(p) {
                    return Stop::Go;
                }
                st.when
            };
            if let Some(when) = when {
                let mut taken = Vec::new();
                let mut wanted = false;
                for (i, start) in bounds.iter().enumerate() {
                    let end = bounds.get(i + 1).copied().unwrap_or(buf.len());
                    let mut record = vec![super::codec::FORMAT];
                    record.extend_from_slice(&buf[*start..end]);
                    if let Ok(es) = super::codec::decode_all(&record) {
                        wanted |= es.iter().any(when);
                        taken.extend(es.iter().map(|e| format!("{e:?}")));
                    }
                }
                if !wanted {
                    return Stop::Go;
                }
                self.lock().taken = taken;
            }
            if self.at(p) { Stop::Kill } else { Stop::Go }
        }

        /// Stops here if armed for `p`, until released. True if the stop
        /// was killed: the committer must not write what it holds.
        pub(super) fn at(&self, p: Point) -> bool {
            let mut st = self.lock();
            if st.armed != Some(p) {
                return false;
            }
            st.held = true;
            self.cv.notify_all();
            while !st.released {
                st = self.cv.wait(st).unwrap_or_else(PoisonError::into_inner);
            }
            st.armed = None;
            st.killed
        }
    }
}

#[cfg(test)]
mod standby_tests;
#[cfg(test)]
pub(crate) mod tests;

/// The records of the log in `store`, each as written, from the first the
/// store still holds: what the tests' check of compaction cuts the log at.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn records_of<S: WalStore>(store: S) -> Result<Vec<Vec<u8>>, OpenError> {
    let wal = Wal::with_store_and_config(store, wal_config(&LedgerConfig::default()))
        .map_err(|e| open_error(e, "open the log"))?;
    records_in(&wal)
}

/// [`records_of`] the ledger in directory `dir`, which nothing holds open:
/// in standby mode, the log of each term in turn.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn records_of_dir(dir: &Path) -> Result<Vec<Vec<u8>>, OpenError> {
    records_of_dir_sized(dir, LedgerConfig::default().segment_size)
}

/// [`records_of_dir`] of a ledger written with segments of `segment_size`.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn records_of_dir_sized(
    dir: &Path,
    segment_size: u64,
) -> Result<Vec<Vec<u8>>, OpenError> {
    let io = |source| OpenError::Io {
        context: "read the ledger directory",
        source,
    };
    // The crash suite's simulated disk, which wal-db reads under the flag.
    #[cfg(outage)]
    let entries = outage::fs::read_dir(dir);
    #[cfg(not(outage))]
    let entries = fs::read_dir(dir);
    let mut logs: Vec<(u64, PathBuf)> = Vec::new();
    for e in entries.map_err(io)? {
        let e = e.map_err(io)?;
        let name = e.file_name().to_string_lossy().into_owned();
        let term = if name == "log" {
            Some(0)
        } else {
            name.strip_prefix("log-").and_then(|t| t.parse().ok())
        };
        if let Some(t) = term {
            logs.push((t, e.path()));
        }
    }
    logs.sort();
    let cfg = LedgerConfig::default();
    let mut out = Vec::new();
    for (_, log) in logs {
        let wal = Wal::open_segmented_with(&log, segment_size, wal_config(&cfg))
            .map_err(|e| open_error(e, "open the log"))?;
        out.extend(records_in(&wal)?);
    }
    Ok(out)
}

#[cfg(all(test, not(events_io_loom)))]
fn records_in<S: WalStore>(wal: &Wal<S>) -> Result<Vec<Vec<u8>>, OpenError> {
    let mut out = Vec::new();
    for record in wal
        .iter_from(Lsn::new(0))
        .map_err(|e| open_error(e, "read the log"))?
    {
        out.push(
            record
                .map_err(|e| open_error(e, "read the log"))?
                .data()
                .to_vec(),
        );
    }
    Ok(out)
}
