//! A segmented wal-db store over `outage::fs`, for the crash suite only.
//!
//! wal-db's own stores call `std::fs` directly, so outage cannot see their
//! writes (gap G-W1 in dev/PLAN.md). This store does the same job through the
//! simulated disk: one file per segment, a removed or created segment made
//! durable by syncing the directory, positioned reads and writes. It follows
//! the `WalStore` contract as wal-db documents it; it is test code, and the
//! crash suite tests the ledger's protocol on top of it.

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
};

use outage::fs::{self, File};
use wal_db::{WalError, WalStore};

struct Inner {
    files: BTreeMap<u64, File>,
    /// The exact record boundary the log starts at, kept durably in `HEAD`.
    head: u64,
    dirty: Vec<u64>,
    names_changed: bool,
}

pub(crate) struct OutageStore {
    dir: PathBuf,
    segment: u64,
    inner: Mutex<Inner>,
}

fn name(index: u64) -> String {
    format!("{index:08}.seg")
}

fn io_err(e: io::Error) -> WalError {
    WalError::from(e)
}

#[cfg(unix)]
fn write_all_at(f: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = f.write_at(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn write_all_at(f: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_write(buf, offset)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short write"));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn read_at(f: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    f.read_at(buf, offset)
}

#[cfg(windows)]
fn read_at(f: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    f.seek_read(buf, offset)
}

impl OutageStore {
    pub(crate) fn open(dir: &Path, segment: u64) -> io::Result<Self> {
        let created = !fs::exists(dir)?;
        fs::create_dir_all(dir)?;
        if created && let Some(parent) = dir.parent() {
            fs::File::open(parent)?.sync_all()?;
        }
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let file_name = entry.file_name();
            let Some(text) = file_name.to_str() else {
                continue;
            };
            let Some(stem) = text.strip_suffix(".seg") else {
                continue;
            };
            let Ok(index) = stem.parse::<u64>() else {
                continue;
            };
            let f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(entry.path())?;
            files.insert(index, f);
        }
        let head = match fs::read(dir.join("HEAD")) {
            Ok(bytes) if bytes.len() == 8 => {
                let mut b = [0u8; 8];
                b.copy_from_slice(&bytes);
                u64::from_le_bytes(b)
            }
            Ok(_) => 0,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        Ok(Self {
            dir: dir.to_path_buf(),
            segment,
            inner: Mutex::new(Inner {
                files,
                head,
                dirty: Vec::new(),
                names_changed: false,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn file<'a>(&self, inner: &'a mut Inner, index: u64) -> io::Result<&'a File> {
        match inner.files.entry(index) {
            std::collections::btree_map::Entry::Occupied(e) => Ok(e.into_mut()),
            std::collections::btree_map::Entry::Vacant(e) => {
                let f = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(self.dir.join(name(index)))?;
                inner.names_changed = true;
                Ok(e.insert(f))
            }
        }
    }

    fn sync_dir(&self) -> io::Result<()> {
        fs::File::open(&self.dir)?.sync_all()
    }
}

impl WalStore for OutageStore {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        let mut inner = self.lock();
        let mut at = offset;
        let mut rest = bytes;
        while !rest.is_empty() {
            let index = at / self.segment;
            let within = at % self.segment;
            let room = (self.segment - within) as usize;
            let (now, later) = rest.split_at(room.min(rest.len()));
            let f = self.file(&mut inner, index).map_err(io_err)?;
            write_all_at(f, now, within).map_err(io_err)?;
            if !inner.dirty.contains(&index) {
                inner.dirty.push(index);
            }
            at += now.len() as u64;
            rest = later;
        }
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let inner = self.lock();
        let mut done = 0usize;
        while done < buf.len() {
            let at = offset + done as u64;
            let index = at / self.segment;
            let within = at % self.segment;
            let Some(f) = inner.files.get(&index) else {
                break;
            };
            let room = (self.segment - within) as usize;
            let want = room.min(buf.len() - done);
            let n = read_at(f, &mut buf[done..done + want], within).map_err(io_err)?;
            done += n;
            if n < want {
                break;
            }
        }
        Ok(done)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        let mut inner = self.lock();
        let keep_index = len / self.segment;
        let within = len % self.segment;
        let beyond: Vec<u64> = inner
            .files
            .keys()
            .copied()
            .filter(|i| *i > keep_index)
            .collect();
        for index in beyond {
            inner.files.remove(&index);
            fs::remove_file(self.dir.join(name(index))).map_err(io_err)?;
            inner.names_changed = true;
        }
        if let Some(f) = inner.files.get(&keep_index) {
            f.set_len(within).map_err(io_err)?;
            f.sync_all().map_err(io_err)?;
        }
        if inner.names_changed {
            self.sync_dir().map_err(io_err)?;
            inner.names_changed = false;
        }
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        let mut inner = self.lock();
        let dirty = std::mem::take(&mut inner.dirty);
        for index in dirty {
            if let Some(f) = inner.files.get(&index) {
                f.sync_data().map_err(io_err)?;
            }
        }
        if inner.names_changed {
            self.sync_dir().map_err(io_err)?;
            inner.names_changed = false;
        }
        Ok(())
    }

    fn len(&self) -> wal_db::Result<u64> {
        // The log is contiguous: it ends in the first segment that is not
        // full. Segments after a short one hold the rest of a write that a
        // crash tore, and are not part of the log (truncate removes them).
        // This would also hide real damage (a middle segment cut short with
        // intact records after it) instead of refusing it, which the outage
        // kit never produces; wal-db's own segmented store reads such a gap
        // as zeros so strict open refuses it.
        let inner = self.lock();
        let mut end = inner.head;
        let first = inner.head / self.segment;
        for ((index, f), expect) in inner.files.range(first..).zip(first..) {
            if *index != expect {
                break;
            }
            let flen = f.metadata().map_err(io_err)?.len();
            end = index * self.segment + flen;
            if flen < self.segment {
                break;
            }
        }
        Ok(end)
    }

    fn head(&self) -> wal_db::Result<u64> {
        Ok(self.lock().head)
    }

    fn truncate_before(&self, offset: u64) -> wal_db::Result<u64> {
        let end = self.len()?;
        let mut inner = self.lock();
        let new_head = offset.clamp(inner.head, end);
        // The head is durable before anything is removed, as wal-db's own
        // segmented store does it.
        let path = self.dir.join("HEAD");
        let created = !fs::exists(&path).map_err(io_err)?;
        let f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(io_err)?;
        write_all_at(&f, &new_head.to_le_bytes(), 0).map_err(io_err)?;
        f.sync_data().map_err(io_err)?;
        if created {
            self.sync_dir().map_err(io_err)?;
        }
        inner.head = new_head;
        let last = inner.files.keys().next_back().copied();
        let keep_from = new_head / self.segment;
        let drop: Vec<u64> = inner
            .files
            .keys()
            .copied()
            .filter(|i| *i < keep_from && Some(*i) != last)
            .collect();
        for index in &drop {
            inner.files.remove(index);
            fs::remove_file(self.dir.join(name(*index))).map_err(io_err)?;
        }
        if !drop.is_empty() {
            self.sync_dir().map_err(io_err)?;
        }
        Ok(new_head)
    }
}
