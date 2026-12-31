//! The memory engine's log: held in memory, and able to drop its head.
//!
//! wal-db's `MemStore` keeps every byte ever written. It cannot drop a
//! prefix, so `truncate_before` leaves it whole. A memory engine compacts
//! like any other, and over `MemStore` its compactions freed nothing: its
//! memory grew with every event for as long as it ran, a few hundred bytes
//! for each finished one-step run. This store keeps offsets as they are (a record
//! keeps its position for life, as `WalStore` requires) and frees every
//! byte below the cut.

use crate::locks::{Mutex, MutexGuard};
use std::{io, sync::PoisonError};

use wal_db::{WalError, WalStore};

/// A log in memory whose head can be cut.
#[derive(Debug, Default)]
pub(crate) struct MemLog {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The offset of `bytes[0]`: everything below it was cut.
    head: u64,
    bytes: Vec<u8>,
}

impl State {
    fn end(&self) -> u64 {
        self.head.saturating_add(self.bytes.len() as u64)
    }

    /// Where `offset` falls in `bytes`, if it is at or past the head.
    fn index(&self, offset: u64) -> Option<usize> {
        offset
            .checked_sub(self.head)
            .and_then(|o| usize::try_from(o).ok())
    }
}

impl MemLog {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn outside(context: &'static str) -> WalError {
    WalError::Io {
        context,
        source: io::Error::other("offset below the memory log's head"),
    }
}

impl WalStore for MemLog {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        let mut s = self.lock();
        let start = s
            .index(offset)
            .ok_or_else(|| outside("write to the memory log"))?;
        let end = start
            .checked_add(bytes.len())
            .ok_or_else(|| outside("write to the memory log"))?;
        if s.bytes.len() < end {
            // Zero-fill any gap, as a file would.
            s.bytes.resize(end, 0);
        }
        if let Some(to) = s.bytes.get_mut(start..end) {
            to.copy_from_slice(bytes);
        }
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let s = self.lock();
        let start = s
            .index(offset)
            .ok_or_else(|| outside("read the memory log"))?;
        let from = s.bytes.get(start..).unwrap_or(&[]);
        let n = from.len().min(buf.len());
        if let (Some(to), Some(from)) = (buf.get_mut(..n), from.get(..n)) {
            to.copy_from_slice(from);
        }
        Ok(n)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        let mut s = self.lock();
        match s.index(len) {
            Some(keep) => s.bytes.truncate(keep),
            None => {
                // Below the head: nothing survives, and the log is empty at `len`.
                s.bytes = Vec::new();
                s.head = len;
            }
        }
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        Ok(())
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(self.lock().end())
    }

    fn head(&self) -> wal_db::Result<u64> {
        Ok(self.lock().head)
    }

    fn truncate_before(&self, offset: u64) -> wal_db::Result<u64> {
        let mut s = self.lock();
        let to = offset.min(s.end());
        if let Some(cut) = s.index(to).filter(|&cut| cut > 0) {
            // What survives is copied out, so the memory below the cut goes
            // back to the allocator instead of staying as capacity.
            s.bytes = s.bytes.get(cut..).unwrap_or(&[]).to_vec();
            s.head = to;
        }
        Ok(s.head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mem_log_keeps_offsets_and_frees_what_it_cuts() -> wal_db::Result<()> {
        let log = MemLog::new();
        log.write_at(0, b"abcdef")?;
        log.write_at(6, b"ghij")?;
        assert_eq!((log.head()?, log.len()?), (0, 10));
        assert_eq!(log.truncate_before(4)?, 4);
        assert_eq!((log.head()?, log.len()?), (4, 10));
        assert_eq!(log.lock().bytes.capacity(), 6, "the cut part is freed");
        let mut buf = [0u8; 8];
        assert_eq!(log.read_at(4, &mut buf)?, 6);
        assert_eq!(&buf[..6], b"efghij");
        assert!(log.read_at(3, &mut buf).is_err(), "below the head");
        assert!(log.write_at(2, b"x").is_err(), "below the head");
        // Past the end it stops at the end; behind the head it changes nothing.
        assert_eq!(log.truncate_before(99)?, 10);
        assert_eq!(log.truncate_before(5)?, 10);
        log.write_at(12, b"kl")?;
        assert_eq!(log.len()?, 14);
        assert_eq!(log.read_at(10, &mut buf)?, 4);
        assert_eq!(&buf[..4], b"\0\0kl", "a gap reads as zeros");
        log.truncate(11)?;
        assert_eq!(log.len()?, 11);
        log.truncate(3)?;
        assert_eq!((log.head()?, log.len()?), (3, 3));
        Ok(())
    }
}
