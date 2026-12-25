//! The slot file (D-088): which step each local worker thread is running,
//! so that the open after an unclean stop knows what the dead process ran.
//!
//! # Layout
//!
//! `slots` in a durable engine's ledger directory, beside `log/`:
//! - a header of 64 bytes at offset 0: magic, version, state (running or
//!   stopped), the open number, the slot count, how many processes in a row
//!   died while a suspect waited and none ran alone, how long this process
//!   has lived, how long each of the last four processes that ended
//!   uncleanly lived (newest first), the boot (Linux and Android), and a
//!   check. Times are in milliseconds, held to `u32::MAX`;
//! - one slot of 64 bytes per local worker thread, from offset 64: the run,
//!   the step, the token, the `alone` flag, the open number it was written
//!   under, and a check. An empty slot is all zeros;
//! - the suspect table after the slots: 1,024 entries of 32 bytes, each a
//!   run, a step, its suspicions, the open it first became a suspect at, and
//!   a check.
//!
//! Every record is 64-byte aligned or inside one, so no write crosses a
//! sector. Slots, table entries and the header are written in place without
//! a flush: bytes in the page cache outlive the process that wrote them,
//! whatever ends it, and only a power loss or a crash of the system loses
//! them. The open rewrites the whole file, with one flush.
//!
//! Nothing here ever fails an open: a record whose check fails is ignored, a
//! file too short, longer than the largest valid one, or with a wrong magic
//! or version is treated as no file, and a file that cannot be read or
//! written turns counting off.

#[cfg(all(test, outage))]
use outage::fs;
#[cfg(not(all(test, outage)))]
use std::fs;
use std::{
    collections::HashMap,
    io,
    path::Path,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{id::RunId, ledger::owner::check};

/// The file's name in the ledger directory.
pub(crate) const FILE: &str = "slots";

const MAGIC: u32 = 0x534c_5431; // "SLT1"
const VERSION: u16 = 1;
const HEADER: usize = 64;
const SLOT: usize = 64;
const ENTRY: usize = 32;
/// The most suspects the table keeps.
pub(crate) const TABLE: usize = 1024;

const RUNNING: u8 = 1;
const STOPPED: u8 = 2;
/// A slot's flag: its step runs alone.
const ALONE: u8 = 1;

/// The suspicions that make a step a suspect, which runs alone.
pub(crate) const SUSPECT: u16 = 2;

/// No slot: a worker that has none writes nothing.
pub(crate) const NO_PLACE: u32 = u32::MAX;

/// The most slots a file has: workers past it note nothing.
pub(crate) const MAX_SLOTS: usize = 4096;

/// How many unclean lives the header keeps.
pub(crate) const LIVES: usize = 4;

fn u16_at(b: &[u8], at: usize) -> u16 {
    let mut a = [0u8; 2];
    a.copy_from_slice(&b[at..at + 2]);
    u16::from_le_bytes(a)
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(a)
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(a)
}

fn run_at(b: &[u8], at: usize) -> RunId {
    let mut a = [0u8; 16];
    a.copy_from_slice(&b[at..at + 16]);
    RunId::from_bytes(a)
}

/// The file's header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    /// `running` (true) or `stopped`.
    pub(crate) running: bool,
    pub(crate) open: u64,
    pub(crate) slots: u32,
    pub(crate) quiet_deaths: u32,
    /// How long the process that writes the file has lived.
    pub(crate) lived_ms: u64,
    /// How long each of the last four processes that ended uncleanly
    /// lived, newest first; 0 where none.
    pub(crate) lives: [u64; LIVES],
    /// The boot the file was written in (Linux); zeros where unknown.
    pub(crate) boot: [u8; 16],
}

/// A time in milliseconds as the header keeps it.
fn ms32(ms: u64) -> [u8; 4] {
    u32::try_from(ms).unwrap_or(u32::MAX).to_le_bytes()
}

impl Header {
    fn encode(&self) -> [u8; HEADER] {
        let mut b = [0u8; HEADER];
        b[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        b[4..6].copy_from_slice(&VERSION.to_le_bytes());
        b[6] = if self.running { RUNNING } else { STOPPED };
        b[8..16].copy_from_slice(&self.open.to_le_bytes());
        b[16..20].copy_from_slice(&self.slots.to_le_bytes());
        b[20..24].copy_from_slice(&self.quiet_deaths.to_le_bytes());
        b[24..28].copy_from_slice(&ms32(self.lived_ms));
        for (i, l) in self.lives.iter().enumerate() {
            b[28 + 4 * i..32 + 4 * i].copy_from_slice(&ms32(*l));
        }
        b[44..60].copy_from_slice(&self.boot);
        let c = check(&b[..60]);
        b[60..64].copy_from_slice(&c.to_le_bytes());
        b
    }

    fn decode(b: &[u8]) -> Option<Self> {
        let b = b.get(..HEADER)?;
        if u32_at(b, 0) != MAGIC || u16_at(b, 4) != VERSION || u32_at(b, 60) != check(&b[..60]) {
            return None;
        }
        let running = match b[6] {
            RUNNING => true,
            STOPPED => false,
            _ => return None,
        };
        let mut boot = [0u8; 16];
        boot.copy_from_slice(&b[44..60]);
        let mut lives = [0u64; LIVES];
        for (i, l) in lives.iter_mut().enumerate() {
            *l = u64::from(u32_at(b, 28 + 4 * i));
        }
        Some(Self {
            running,
            open: u64_at(b, 8),
            slots: u32_at(b, 16),
            quiet_deaths: u32_at(b, 20),
            lived_ms: u64::from(u32_at(b, 24)),
            lives,
            boot,
        })
    }
}

/// What a slot says its worker runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) token: u64,
    pub(crate) alone: bool,
}

fn encode_slot(r: &Record, open: u64) -> [u8; SLOT] {
    let mut b = [0u8; SLOT];
    b[0..16].copy_from_slice(&r.run.to_bytes());
    b[16..18].copy_from_slice(&r.step.to_le_bytes());
    b[18] = if r.alone { ALONE } else { 0 };
    b[20..28].copy_from_slice(&r.token.to_le_bytes());
    b[28..36].copy_from_slice(&open.to_le_bytes());
    let c = check(&b[..36]);
    b[36..40].copy_from_slice(&c.to_le_bytes());
    b
}

/// A slot's record and the open number it was written under; `None` for an
/// empty slot or one whose check fails.
fn decode_slot(b: &[u8]) -> Option<(Record, u64)> {
    let b = b.get(..SLOT)?;
    if u32_at(b, 36) != check(&b[..36]) || b[18] & !ALONE != 0 {
        return None;
    }
    Some((
        Record {
            run: run_at(b, 0),
            step: u16_at(b, 16),
            token: u64_at(b, 20),
            alone: b[18] & ALONE != 0,
        },
        u64_at(b, 28),
    ))
}

/// A step in the suspect table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Suspect {
    pub(crate) suspicions: u16,
    /// The open it first became a suspect at: suspects run alone in this
    /// order.
    pub(crate) since: u64,
}

fn encode_entry(run: RunId, step: u16, s: Suspect) -> [u8; ENTRY] {
    let mut b = [0u8; ENTRY];
    b[0..16].copy_from_slice(&run.to_bytes());
    b[16..18].copy_from_slice(&step.to_le_bytes());
    b[18..20].copy_from_slice(&s.suspicions.to_le_bytes());
    b[20..28].copy_from_slice(&s.since.to_le_bytes());
    let c = check(&b[..28]);
    b[28..32].copy_from_slice(&c.to_le_bytes());
    b
}

fn decode_entry(b: &[u8]) -> Option<(RunId, u16, Suspect)> {
    let b = b.get(..ENTRY)?;
    if u32_at(b, 28) != check(&b[..28]) {
        return None;
    }
    let s = Suspect {
        suspicions: u16_at(b, 18),
        since: u64_at(b, 20),
    };
    (s.suspicions > 0).then(|| (run_at(b, 0), u16_at(b, 16), s))
}

/// The length of a file with `slots` slots.
fn file_len(slots: u32) -> usize {
    HEADER + SLOT * slots as usize + ENTRY * TABLE
}

/// The length of the largest valid file: anything longer is damaged, and
/// is not read.
pub(crate) const MAX_LEN: u64 = (HEADER + SLOT * MAX_SLOTS + ENTRY * TABLE) as u64;

/// A file as the open found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) header: Header,
    /// Each slot's record and the open it was written under.
    pub(crate) slots: Vec<Option<(Record, u64)>>,
    pub(crate) table: Vec<(RunId, u16, Suspect)>,
}

/// Reads a file's bytes: `None` for one too short, with a wrong magic or
/// version, or whose header's check fails, which is treated as no file.
pub(crate) fn parse(bytes: &[u8]) -> Option<Found> {
    let header = Header::decode(bytes)?;
    if header.slots as usize > MAX_SLOTS || bytes.len() < file_len(header.slots) {
        return None;
    }
    let slots = (0..header.slots as usize)
        .map(|i| decode_slot(&bytes[HEADER + i * SLOT..]))
        .collect();
    let at = HEADER + SLOT * header.slots as usize;
    let table = (0..TABLE)
        .filter_map(|i| decode_entry(&bytes[at + i * ENTRY..]))
        .collect();
    Some(Found {
        header,
        slots,
        table,
    })
}

/// What reading the file found.
#[derive(Debug)]
pub(crate) enum Read {
    /// There is no file.
    Missing,
    /// A file too short, longer than the largest valid one, with a wrong
    /// magic or version, or a damaged header: treated as no file, and
    /// rewritten.
    Damaged,
    Found(Found),
    /// The file could not be read: counting is off for this open.
    Failed(io::Error),
}

/// Reads `slots` in `dir`. Its length is looked at first: a file longer
/// than the largest valid one is damaged, and none of it is read.
pub(crate) fn read(dir: &Path) -> Read {
    let path = dir.join(FILE);
    match fs::metadata(&path) {
        Ok(m) if m.len() > MAX_LEN => return Read::Damaged,
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Read::Missing,
        Err(e) => return Read::Failed(e),
    }
    match fs::read(&path) {
        Ok(bytes) if bytes.len() as u64 > MAX_LEN => Read::Damaged,
        Ok(bytes) => parse(&bytes).map_or(Read::Damaged, Read::Found),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Read::Missing,
        Err(e) => Read::Failed(e),
    }
}

/// What the open decided from the file and the replayed ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Judged {
    /// This open's number.
    pub(crate) open: u64,
    pub(crate) table: HashMap<(RunId, u16), Suspect>,
    /// Slots marked `alone` whose step had two suspicions or more and is
    /// still current: each is counted with a `crashed` verdict.
    pub(crate) counted: Vec<Record>,
    /// The last four unclean lives, newest first, the one that just ended
    /// included.
    pub(crate) lives: [u64; LIVES],
    /// The last process stopped cleanly (`stopped`): no quiet wait.
    pub(crate) clean: bool,
    pub(crate) quiet_deaths: u32,
}

/// Decides what the last process left: `current` says whether the replayed
/// ledger has a step running under a slot's token (its `TaskStarted` is the
/// step's last, with no verdict or result after it), and `live` whether a
/// run is live. A file in state `running` was left by a process that died
/// or was not shut down: each slot written under its open number whose
/// step is still current gains a suspicion, and one marked `alone` whose
/// step had two or more already is counted. On another boot the slots are
/// ignored: the system went down, which is no step's fault.
pub(crate) fn judge(
    found: Option<&Found>,
    boot: [u8; 16],
    current: impl Fn(&Record) -> bool,
    live: impl Fn(RunId) -> bool,
) -> Judged {
    let Some(f) = found else {
        return Judged {
            open: 1,
            table: HashMap::new(),
            counted: Vec::new(),
            lives: [0; LIVES],
            clean: false,
            quiet_deaths: 0,
        };
    };
    let open = f.header.open.saturating_add(1);
    let mut table: HashMap<(RunId, u16), Suspect> = HashMap::new();
    for (run, step, s) in &f.table {
        let e = table.entry((*run, *step)).or_insert(*s);
        if s.suspicions > e.suspicions {
            *e = *s;
        }
    }
    let mut j = Judged {
        open,
        table,
        counted: Vec::new(),
        lives: f.header.lives,
        clean: !f.header.running,
        quiet_deaths: 0,
    };
    if !f.header.running {
        return j;
    }
    // The life that just ended uncleanly, newest first; the oldest goes.
    j.lives.rotate_right(1);
    j.lives[0] = f.header.lived_ms;
    j.quiet_deaths = f.header.quiet_deaths;
    let other_boot = f.header.boot != [0; 16] && boot != [0; 16] && f.header.boot != boot;
    if other_boot {
        return j;
    }
    let before = j.table.clone();
    let suspect_waited = before
        .iter()
        .any(|((run, _), s)| s.suspicions >= SUSPECT && live(*run));
    let mut any_alone = false;
    for (r, written) in f.slots.iter().flatten() {
        if *written != f.header.open || !current(r) {
            continue;
        }
        let had = before.get(&(r.run, r.step)).map_or(0, |s| s.suspicions);
        let e = j.table.entry((r.run, r.step)).or_insert(Suspect {
            suspicions: 0,
            since: open,
        });
        e.suspicions = e.suspicions.saturating_add(1);
        if r.alone {
            any_alone = true;
            if had >= SUSPECT {
                j.counted.push(*r);
            }
        }
    }
    if any_alone {
        j.quiet_deaths = 0;
    } else if suspect_waited {
        j.quiet_deaths = j.quiet_deaths.saturating_add(1);
    }
    j
}

/// The table as the open writes it: runs no longer live dropped, and past
/// [`TABLE`] entries the ones with the fewest suspicions, so the steps
/// closest to a count stay. In the order written, so an entry's index is
/// its place in the file.
pub(crate) fn kept(
    table: &HashMap<(RunId, u16), Suspect>,
    live: impl Fn(RunId) -> bool,
) -> Vec<(RunId, u16, Suspect)> {
    let mut v: Vec<(RunId, u16, Suspect)> = table
        .iter()
        .filter(|((run, _), _)| live(*run))
        .map(|((run, step), s)| (*run, *step, *s))
        .collect();
    v.sort_by(|a, b| {
        b.2.suspicions
            .cmp(&a.2.suspicions)
            .then(a.2.since.cmp(&b.2.since))
            .then(a.0.cmp(&b.0))
            .then(a.1.cmp(&b.1))
    });
    v.truncate(TABLE);
    v
}

/// The boot this process runs in: `/proc/sys/kernel/random/boot_id` on
/// Linux and Android, zeros elsewhere (Windows has no boot identity std can
/// read without unsafe code).
pub(crate) fn boot() -> [u8; 16] {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Ok(s) = std::fs::read_to_string("/proc/sys/kernel/random/boot_id") {
        return parse_boot(&s);
    }
    [0; 16]
}

/// A boot id as Linux writes it (32 hex digits with dashes) as 16 bytes;
/// zeros for anything else.
#[cfg(any(
    target_os = "linux",
    target_os = "android",
    all(test, not(events_io_loom))
))]
fn parse_boot(s: &str) -> [u8; 16] {
    let mut out = [0u8; 16];
    let digits: Vec<u8> = s
        .bytes()
        .filter_map(|c| char::from(c).to_digit(16))
        .filter_map(|d| u8::try_from(d).ok())
        .collect();
    if digits.len() == 32 {
        for (i, pair) in digits.chunks(2).enumerate() {
            out[i] = (pair[0] << 4) | pair[1];
        }
    }
    out
}

#[cfg(unix)]
fn write_at(f: &fs::File, buf: &[u8], at: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(buf, at)
}

#[cfg(windows)]
fn write_at(f: &fs::File, buf: &[u8], at: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0usize;
    while done < buf.len() {
        let n = f.seek_write(&buf[done..], at + done as u64)?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        done += n;
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn write_at(_: &fs::File, _: &[u8], _: u64) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

/// The slot file of one open. Each worker writes only its own slot, so slot
/// writes take no lock; the header's writes take the header lock, a leaf
/// lock held for one write.
pub(crate) struct SlotFile {
    file: fs::File,
    slots: u32,
    open: u64,
    boot: [u8; 16],
    quiet_deaths: u32,
    lives: [u64; LIVES],
    /// Set when a write failed: nothing more is written.
    off: AtomicBool,
    why: Mutex<Option<String>>,
    /// The header lock: whether `stopped` was written, after which no tick
    /// writes `running` again.
    header: Mutex<bool>,
}

impl SlotFile {
    /// Opens (or creates) the file in `dir` for this open, with `slots`
    /// slots. Writes nothing: [`rewrite`](Self::rewrite) does.
    pub(crate) fn create(dir: &Path, slots: u32, judged: &Judged) -> io::Result<Self> {
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(FILE))?;
        Ok(Self {
            file,
            slots,
            open: judged.open,
            boot: boot(),
            quiet_deaths: judged.quiet_deaths,
            lives: judged.lives,
            off: AtomicBool::new(false),
            why: Mutex::new(None),
            header: Mutex::new(false),
        })
    }

    fn header(&self, running: bool, lived_ms: u64) -> Header {
        Header {
            running,
            open: self.open,
            slots: self.slots,
            quiet_deaths: self.quiet_deaths,
            lived_ms,
            lives: self.lives,
            boot: self.boot,
        }
    }

    /// Writes the whole file as the open leaves it: state `running` under
    /// this open's number, every slot zeroed, and `table` in order. One
    /// write and one flush, the only flush of an open.
    pub(crate) fn rewrite(&self, table: &[(RunId, u16, Suspect)]) -> io::Result<()> {
        let mut buf = vec![0u8; file_len(self.slots)];
        buf[..HEADER].copy_from_slice(&self.header(true, 0).encode());
        let at = HEADER + SLOT * self.slots as usize;
        for (i, (run, step, s)) in table.iter().take(TABLE).enumerate() {
            buf[at + i * ENTRY..at + (i + 1) * ENTRY]
                .copy_from_slice(&encode_entry(*run, *step, *s));
        }
        let r = write_at(&self.file, &buf, 0)
            .and_then(|()| self.file.set_len(buf.len() as u64))
            .and_then(|()| self.file.sync_all());
        if let Err(e) = &r {
            self.fail(format!("the slot file could not be written: {e}"));
        }
        r
    }

    /// The number of slots.
    pub(crate) fn slots(&self) -> u32 {
        self.slots
    }

    fn put(&self, at: usize, bytes: &[u8]) {
        if self.off.load(Ordering::Relaxed) {
            return;
        }
        if let Err(e) = write_at(&self.file, bytes, at as u64) {
            self.fail(format!("the slot file could not be written: {e}"));
        }
    }

    /// Writes slot `place` (no flush).
    pub(crate) fn set(&self, place: u32, r: &Record) {
        if place < self.slots {
            self.put(HEADER + SLOT * place as usize, &encode_slot(r, self.open));
        }
    }

    /// Zeroes slot `place` (no flush).
    pub(crate) fn clear(&self, place: u32) {
        if place < self.slots {
            self.put(HEADER + SLOT * place as usize, &[0u8; SLOT]);
        }
    }

    /// Rewrites table entry `index` (no flush).
    pub(crate) fn put_entry(&self, index: usize, run: RunId, step: u16, s: Suspect) {
        if index < TABLE {
            let at = HEADER + SLOT * self.slots as usize + ENTRY * index;
            self.put(at, &encode_entry(run, step, s));
        }
    }

    /// Zeroes table entry `index` (no flush).
    pub(crate) fn drop_entry(&self, index: usize) {
        if index < TABLE {
            let at = HEADER + SLOT * self.slots as usize + ENTRY * index;
            self.put(at, &[0u8; ENTRY]);
        }
    }

    /// Rewrites the header with `lived_ms` (no flush), unless `stopped` was
    /// written.
    pub(crate) fn tick(&self, lived_ms: u64) {
        let stopped = self.header.lock().unwrap_or_else(PoisonError::into_inner);
        if !*stopped {
            self.put(0, &self.header(true, lived_ms).encode());
        }
    }

    /// Writes the state `stopped`, with a flush: nothing the process still
    /// runs is counted.
    pub(crate) fn stop(&self, lived_ms: u64) {
        let mut stopped = self.header.lock().unwrap_or_else(PoisonError::into_inner);
        *stopped = true;
        if self.off.load(Ordering::Relaxed) {
            return;
        }
        let r = write_at(&self.file, &self.header(false, lived_ms).encode(), 0)
            .and_then(|()| self.file.sync_data());
        if let Err(e) = r {
            self.fail(format!("the slot file could not be written: {e}"));
        }
    }

    /// Turns counting off: nothing more is written.
    pub(crate) fn fail(&self, why: String) {
        self.off.store(true, Ordering::Relaxed);
        let mut w = self.why.lock().unwrap_or_else(PoisonError::into_inner);
        if w.is_none() {
            *w = Some(why);
        }
    }

    /// Why counting is off, if it is.
    pub(crate) fn failure(&self) -> Option<String> {
        self.why
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The process dies here, for the tests: nothing more reaches the file,
    /// as nothing more would from a dead process.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn die(&self) {
        self.off.store(true, Ordering::Relaxed);
    }

    /// Flushes what was written, for the power cut tests that need a slot
    /// on the disk.
    #[cfg(all(test, outage))]
    pub(crate) fn sync(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use super::*;

    fn rid(n: u8) -> RunId {
        RunId::from_bytes([n; 16])
    }

    fn header(open: u64, running: bool, slots: u32) -> Header {
        Header {
            running,
            open,
            slots,
            quiet_deaths: 0,
            lived_ms: 5_000,
            lives: [3_000, 2_000, 0, 0],
            boot: [0; 16],
        }
    }

    fn file(h: Header, slots: &[Option<Record>], table: &[(RunId, u16, Suspect)]) -> Vec<u8> {
        let mut b = vec![0u8; file_len(h.slots)];
        b[..HEADER].copy_from_slice(&h.encode());
        for (i, r) in slots.iter().enumerate() {
            if let Some(r) = r {
                b[HEADER + i * SLOT..HEADER + (i + 1) * SLOT]
                    .copy_from_slice(&encode_slot(r, h.open));
            }
        }
        let at = HEADER + SLOT * h.slots as usize;
        for (i, (run, step, s)) in table.iter().enumerate() {
            b[at + i * ENTRY..at + (i + 1) * ENTRY].copy_from_slice(&encode_entry(*run, *step, *s));
        }
        b
    }

    fn rec(n: u8, alone: bool) -> Record {
        Record {
            run: rid(n),
            step: 0,
            token: u64::from(n),
            alone,
        }
    }

    #[test]
    fn test_records_round_trip_and_an_empty_slot_is_none() {
        let h = header(7, true, 3);
        assert_eq!(Header::decode(&h.encode()), Some(h));
        let r = rec(4, true);
        assert_eq!(decode_slot(&encode_slot(&r, 7)), Some((r, 7)));
        assert_eq!(decode_slot(&[0u8; SLOT]), None);
        let s = Suspect {
            suspicions: 2,
            since: 5,
        };
        assert_eq!(
            decode_entry(&encode_entry(rid(1), 3, s)),
            Some((rid(1), 3, s))
        );
        assert_eq!(decode_entry(&[0u8; ENTRY]), None);
    }

    #[test]
    fn test_a_damaged_file_is_no_file_and_a_damaged_record_is_ignored() {
        let h = header(2, true, 2);
        let good = file(h, &[Some(rec(1, false)), Some(rec(2, false))], &[]);
        assert!(parse(&good).is_some());
        // Too short, wrong magic, unknown version, a header whose check fails.
        assert!(parse(&good[..good.len() - 1]).is_none());
        let mut magic = good.clone();
        magic[0] ^= 1;
        assert!(parse(&magic).is_none());
        let mut version = good.clone();
        version[4] = 9;
        assert!(parse(&version).is_none());
        let mut torn = good.clone();
        torn[30] ^= 1;
        assert!(parse(&torn).is_none());
        // A slot whose check fails is ignored, and the other kept.
        let mut slot = good;
        slot[HEADER + 3] ^= 1;
        assert!(parse(&slot).is_some_and(|f| f.slots[0].is_none() && f.slots[1].is_some()));
    }

    #[test]
    fn test_judge_counts_only_alone_slots_of_suspects_and_only_after_a_death() {
        let two = Suspect {
            suspicions: 2,
            since: 1,
        };
        let h = header(3, true, 3);
        let bytes = file(
            h,
            &[Some(rec(1, true)), Some(rec(2, false)), Some(rec(3, true))],
            &[(rid(1), 0, two)],
        );
        let f = parse(&bytes);
        let j = judge(f.as_ref(), [0; 16], |_| true, |_| true);
        assert_eq!(j.open, 4);
        assert_eq!(j.lives, [5_000, 3_000, 2_000, 0]);
        assert!(!j.clean);
        // Run 1 was a suspect running alone: counted. Run 3 had no
        // suspicions before: only a suspicion.
        assert_eq!(j.counted, vec![rec(1, true)]);
        assert_eq!(j.table[&(rid(1), 0)].suspicions, 3);
        assert_eq!(j.table[&(rid(2), 0)].suspicions, 1);
        assert_eq!(j.table[&(rid(3), 0)].suspicions, 1);
        assert_eq!(j.quiet_deaths, 0);
        // Stopped: nothing counts, and the quiet deaths go back to 0.
        let mut stopped = h;
        stopped.running = false;
        stopped.quiet_deaths = 4;
        let bytes = file(stopped, &[Some(rec(1, true))], &[(rid(1), 0, two)]);
        let j = judge(parse(&bytes).as_ref(), [0; 16], |_| true, |_| true);
        assert!(j.counted.is_empty());
        assert_eq!(j.table[&(rid(1), 0)].suspicions, 2);
        assert_eq!((j.quiet_deaths, j.lives), (0, [3_000, 2_000, 0, 0]));
        assert!(j.clean);
        // A step no longer current, or a slot from an older open, is ignored.
        let bytes = file(h, &[Some(rec(1, true))], &[(rid(1), 0, two)]);
        let j = judge(parse(&bytes).as_ref(), [0; 16], |_| false, |_| true);
        assert!(j.counted.is_empty());
        assert_eq!(j.table[&(rid(1), 0)].suspicions, 2);
        // A suspect waited and none ran alone: a quiet death.
        let bytes = file(h, &[Some(rec(2, false))], &[(rid(1), 0, two)]);
        let j = judge(parse(&bytes).as_ref(), [0; 16], |_| true, |_| true);
        assert_eq!(j.quiet_deaths, 1);
        // Another boot: the slots are ignored.
        let mut booted = h;
        booted.boot = [1; 16];
        let bytes = file(booted, &[Some(rec(1, true))], &[(rid(1), 0, two)]);
        let j = judge(parse(&bytes).as_ref(), [2; 16], |_| true, |_| true);
        assert!(j.counted.is_empty());
        assert_eq!(j.table[&(rid(1), 0)].suspicions, 2);
    }

    /// A slot written under an older open than the header's (left by a
    /// process before the last) is ignored, though its step is current.
    #[test]
    fn test_a_slot_of_an_older_open_is_ignored() {
        let two = Suspect {
            suspicions: 2,
            since: 1,
        };
        let h = header(3, true, 1);
        let mut bytes = file(h, &[], &[(rid(1), 0, two)]);
        bytes[HEADER..HEADER + SLOT].copy_from_slice(&encode_slot(&rec(1, true), 2));
        let j = judge(parse(&bytes).as_ref(), [0; 16], |_| true, |_| true);
        assert!(j.counted.is_empty());
        assert_eq!(j.table[&(rid(1), 0)].suspicions, 2);
    }

    /// Each unclean stop adds its life in front and drops the oldest of
    /// four; a clean one adds none.
    #[test]
    fn test_the_header_keeps_the_last_four_unclean_lives() {
        let mut h = header(3, true, 1);
        h.lives = [4_000, 3_000, 2_000, 1_000];
        let j = judge(
            parse(&file(h, &[], &[])).as_ref(),
            [0; 16],
            |_| true,
            |_| true,
        );
        assert_eq!(j.lives, [5_000, 4_000, 3_000, 2_000]);
        h.running = false;
        let j = judge(
            parse(&file(h, &[], &[])).as_ref(),
            [0; 16],
            |_| true,
            |_| true,
        );
        assert_eq!(j.lives, [4_000, 3_000, 2_000, 1_000]);
        assert!(j.clean);
        // Held to u32::MAX milliseconds, not wrapped.
        h.lived_ms = u64::MAX;
        assert_eq!(
            Header::decode(&h.encode()).map(|h| h.lived_ms),
            Some(u64::from(u32::MAX))
        );
    }

    /// A file longer than the largest valid one is damaged, and is not
    /// read.
    #[test]
    fn test_a_file_longer_than_the_largest_valid_one_is_damaged() -> std::io::Result<()> {
        let dir = crate::ledger::tests::TempDir::new("slots-long");
        std::fs::create_dir_all(dir.path())?;
        let h = header(2, true, 2);
        let mut b = file(h, &[Some(rec(1, false))], &[]);
        std::fs::write(dir.path().join(FILE), &b)?;
        assert!(matches!(read(dir.path()), Read::Found(_)));
        b.resize(usize::try_from(MAX_LEN).unwrap_or(usize::MAX) + 1, 0);
        std::fs::write(dir.path().join(FILE), &b)?;
        assert!(matches!(read(dir.path()), Read::Damaged));
        Ok(())
    }

    /// Once `stopped` is written, a tick writes nothing.
    #[test]
    fn test_no_tick_after_stopped() -> Result<(), Box<dyn std::error::Error>> {
        let dir = crate::ledger::tests::TempDir::new("slots-stopped");
        std::fs::create_dir_all(dir.path())?;
        let j = judge(None, [0; 16], |_| true, |_| true);
        let f = SlotFile::create(dir.path(), 1, &j)?;
        f.rewrite(&[])?;
        f.tick(1_000);
        f.stop(2_000);
        f.tick(3_000);
        let found = parse(&std::fs::read(dir.path().join(FILE))?).ok_or("unreadable")?;
        assert!(!found.header.running);
        assert_eq!(found.header.lived_ms, 2_000);
        Ok(())
    }

    #[test]
    fn test_a_boot_id_reads_as_sixteen_bytes() {
        let b = parse_boot("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0\n");
        assert_eq!(b[0], 0x0f);
        assert_eq!(b[15], 0xf0);
        assert_eq!(parse_boot("garbage"), [0; 16]);
    }

    #[test]
    fn test_the_table_keeps_live_runs_and_the_most_suspected() {
        let mut t = HashMap::new();
        for i in 0..(TABLE as u32 + 10) {
            let mut b = [0u8; 16];
            b[..4].copy_from_slice(&i.to_le_bytes());
            let s = Suspect {
                suspicions: if i < 10 { 1 } else { 3 },
                since: 1,
            };
            t.insert((RunId::from_bytes(b), 0), s);
        }
        t.insert(
            (rid(255), 0),
            Suspect {
                suspicions: 9,
                since: 1,
            },
        );
        let kept = kept(&t, |r| r != rid(255));
        assert_eq!(kept.len(), TABLE);
        assert!(kept.iter().all(|(_, _, s)| s.suspicions == 3));
    }
}
