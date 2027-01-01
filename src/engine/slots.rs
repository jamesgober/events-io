//! The slot file (D-088): which step each local worker thread is running,
//! so that the open after an unclean stop knows what the dead process ran.
//!
//! # Layout
//!
//! `slots` in a durable engine's ledger directory, beside `log/`:
//! - a header of 64 bytes at offset 0: magic, version, state (running or
//!   stopped), whether this life marks suspects, whether one got the mark
//!   and whether one waits, the open number, the slot count, how many
//!   processes in a row died while a suspect waited and none was marked,
//!   the free lives owed when this life began, how many marking lives in a
//!   row before it left a suspect waiting, how long this process has
//!   lived, how long each of the last four processes that ended uncleanly
//!   lived (newest first), the boot (Linux and Android), and a check. Times
//!   are in milliseconds, held to `u32::MAX`;
//! - one slot of 64 bytes per local worker thread, from offset 64: the run,
//!   the step, the token, the `alone` flag, the open number it was written
//!   under, how long the process had lived when the step's handler or
//!   condition started, and a check. An empty slot is all zeros;
//! - the suspect table after the slots: 1,024 entries of 64 bytes, each a
//!   run, a step, its suspicions, the open it first became a suspect at,
//!   how far into its run its last death came, the open it was last marked
//!   in, and a check.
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

use crate::locks::Mutex;
#[cfg(all(test, outage))]
use outage::fs;
#[cfg(not(all(test, outage)))]
use std::fs;
use std::{
    collections::HashMap,
    io,
    path::Path,
    sync::{
        PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use super::rules::{self, Ended, Next};
use crate::{id::RunId, ledger::owner::check};

/// The file's name in the ledger directory.
pub(crate) const FILE: &str = "slots";

const MAGIC: u32 = 0x534c_5431; // "SLT1"
const VERSION: u16 = 1;
const HEADER: usize = 64;
const SLOT: usize = 64;
const ENTRY: usize = 64;
/// The most suspects the table keeps.
pub(crate) const TABLE: usize = 1024;

const RUNNING: u8 = 1;
const STOPPED: u8 = 2;
/// A slot's flag: its step holds the mark.
const ALONE: u8 = 1;

/// The header's flags: this life marks suspects, one got the mark in it,
/// one waits.
const MARKING: u8 = 1;
const MARKED: u8 = 2;
const WAITING: u8 = 4;

/// The suspicions that make a step a suspect.
pub(crate) const SUSPECT: u16 = rules::SUSPECT;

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
    /// This life marks suspects.
    pub(crate) marking: bool,
    /// A suspect got the mark in this life.
    pub(crate) marked: bool,
    /// A suspect waits: held aside, or given the mark and not started.
    pub(crate) waiting: bool,
    pub(crate) open: u64,
    pub(crate) slots: u32,
    /// Held to `u16::MAX`.
    pub(crate) quiet_deaths: u32,
    /// Free lives owed when this life began.
    pub(crate) owed: u8,
    /// Marking lives in a row before this one that left a suspect waiting.
    pub(crate) waited: u8,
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
        let flag = |on: bool, f: u8| if on { f } else { 0 };
        b[7] =
            flag(self.marking, MARKING) | flag(self.marked, MARKED) | flag(self.waiting, WAITING);
        b[8..16].copy_from_slice(&self.open.to_le_bytes());
        b[16..20].copy_from_slice(&self.slots.to_le_bytes());
        b[20..22].copy_from_slice(
            &u16::try_from(self.quiet_deaths)
                .unwrap_or(u16::MAX)
                .to_le_bytes(),
        );
        b[22] = self.owed;
        b[23] = self.waited;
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
        if b[7] & !(MARKING | MARKED | WAITING) != 0 {
            return None;
        }
        let mut boot = [0u8; 16];
        boot.copy_from_slice(&b[44..60]);
        let mut lives = [0u64; LIVES];
        for (i, l) in lives.iter_mut().enumerate() {
            *l = u64::from(u32_at(b, 28 + 4 * i));
        }
        Some(Self {
            running,
            marking: b[7] & MARKING != 0,
            marked: b[7] & MARKED != 0,
            waiting: b[7] & WAITING != 0,
            open: u64_at(b, 8),
            slots: u32_at(b, 16),
            quiet_deaths: u32::from(u16_at(b, 20)),
            owed: b[22],
            waited: b[23],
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
    /// How long the process had lived when the handler or condition
    /// started, on the clock the header's time lived is on.
    pub(crate) start: u64,
}

fn encode_slot(r: &Record, open: u64) -> [u8; SLOT] {
    let mut b = [0u8; SLOT];
    b[0..16].copy_from_slice(&r.run.to_bytes());
    b[16..18].copy_from_slice(&r.step.to_le_bytes());
    b[18] = if r.alone { ALONE } else { 0 };
    b[20..28].copy_from_slice(&r.token.to_le_bytes());
    b[28..36].copy_from_slice(&open.to_le_bytes());
    b[36..40].copy_from_slice(&ms32(r.start));
    let c = check(&b[..60]);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// A slot's record and the open number it was written under; `None` for an
/// empty slot or one whose check fails.
fn decode_slot(b: &[u8]) -> Option<(Record, u64)> {
    let b = b.get(..SLOT)?;
    if u32_at(b, 60) != check(&b[..60]) || b[18] & !ALONE != 0 {
        return None;
    }
    Some((
        Record {
            run: run_at(b, 0),
            step: u16_at(b, 16),
            token: u64_at(b, 20),
            alone: b[18] & ALONE != 0,
            start: u64::from(u32_at(b, 36)),
        },
        u64_at(b, 28),
    ))
}

/// A step in the suspect table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Suspect {
    pub(crate) suspicions: u16,
    /// The open it first became a suspect at.
    pub(crate) since: u64,
    /// How far into its run its last unclean death came, in ms.
    pub(crate) age_ms: u64,
    /// The open it was last marked in; 0 if never.
    pub(crate) marked: u64,
}

impl Suspect {
    /// A step's first suspicion, at open `open`.
    pub(crate) fn first(open: u64) -> Self {
        Self {
            suspicions: 0,
            since: open,
            age_ms: 0,
            marked: 0,
        }
    }
}

fn encode_entry(run: RunId, step: u16, s: Suspect) -> [u8; ENTRY] {
    let mut b = [0u8; ENTRY];
    b[0..16].copy_from_slice(&run.to_bytes());
    b[16..18].copy_from_slice(&step.to_le_bytes());
    b[18..20].copy_from_slice(&s.suspicions.to_le_bytes());
    b[20..28].copy_from_slice(&s.since.to_le_bytes());
    b[28..32].copy_from_slice(&ms32(s.age_ms));
    b[32..40].copy_from_slice(&s.marked.to_le_bytes());
    let c = check(&b[..60]);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

fn decode_entry(b: &[u8]) -> Option<(RunId, u16, Suspect)> {
    let b = b.get(..ENTRY)?;
    if u32_at(b, 60) != check(&b[..60]) {
        return None;
    }
    let s = Suspect {
        suspicions: u16_at(b, 18),
        since: u64_at(b, 20),
        age_ms: u64::from(u32_at(b, 28)),
        marked: u64_at(b, 32),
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

/// Writes by hand the start of `run`'s slot in the file in `dir`, for the
/// tests that need a death at a given age.
#[cfg(all(test, not(events_io_loom)))]
pub(crate) fn set_start(dir: &Path, run: RunId, start: u64) -> io::Result<()> {
    let path = dir.join(FILE);
    let mut b = std::fs::read(&path)?;
    let slots = b.get(16..20).map_or(0, |h| u32_at(h, 0)) as usize;
    for i in 0..slots {
        let off = HEADER + i * SLOT;
        if let Some((r, open)) = b.get(off..).and_then(decode_slot)
            && r.run == run
        {
            b[off..off + SLOT].copy_from_slice(&encode_slot(&Record { start, ..r }, open));
        }
    }
    std::fs::write(&path, b)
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
    /// The last process stopped cleanly (`stopped`) and lived at least
    /// [`rules::SAVED_SHORT_MS`] longer than the longest of the last unclean
    /// lives ([`rules::waives_wait`]): no quiet wait.
    pub(crate) clean: bool,
    pub(crate) quiet_deaths: u32,
    /// What this life starts with: whether it may mark ([`rules::marks`]).
    pub(crate) next: Next,
}

/// Decides what the last process left: `current` says whether a slot shows
/// an attempt that ran and whose end the replayed ledger does not hold
/// ([`rules::ran_unended`](super::rules::ran_unended)), and `live` whether
/// a run is live. A file in state `running` was left by a process that died
/// or was not shut down. Of the slots written under its open number, the
/// one with the newest token per step is judged: if it is current, the
/// step gains a suspicion, and if it is marked `alone` and the step had two
/// or more already, it is counted. On another boot the slots are ignored:
/// the system went down, which is no step's fault.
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
            next: Next::default(),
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
    let h = &f.header;
    let waives = rules::waives_wait(!h.running, h.lived_ms, &h.lives);
    let next = rules::next_life(Ended {
        marking: h.marking,
        marked: h.marked,
        waiting: h.waiting,
        clean: !h.running,
        short: !h.running && !waives,
        owed: h.owed,
        waited: h.waited,
    });
    let mut j = Judged {
        open,
        table,
        counted: Vec::new(),
        lives: f.header.lives,
        clean: waives,
        quiet_deaths: 0,
        next,
    };
    if !h.running {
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
    // Per step, only the slot with the newest token is judged: one death
    // gives one suspicion, however many workers named the step (an
    // abandoned handler beside the attempt that replaced it).
    let mut newest: HashMap<(RunId, u16), u64> = HashMap::new();
    for (r, written) in f.slots.iter().flatten() {
        if *written == f.header.open {
            let n = newest.entry((r.run, r.step)).or_insert(r.token);
            *n = (*n).max(r.token);
        }
    }
    for (r, written) in f.slots.iter().flatten() {
        if *written != f.header.open
            || newest.get(&(r.run, r.step)) != Some(&r.token)
            || !current(r)
        {
            continue;
        }
        // A second slot under the same token is not judged again.
        newest.remove(&(r.run, r.step));
        let had = before.get(&(r.run, r.step)).map_or(0, |s| s.suspicions);
        let e = j
            .table
            .entry((r.run, r.step))
            .or_insert(Suspect::first(open));
        e.suspicions = e.suspicions.saturating_add(1);
        e.age_ms = rules::death_age(f.header.lived_ms, r.start);
        if r.alone {
            any_alone = true;
        }
        if rules::counted(r.alone, had) {
            j.counted.push(*r);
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
    /// This life marks suspects, and what it began with.
    marking: AtomicBool,
    next: Next,
    /// A suspect got the mark in this life; one waits.
    marked: AtomicBool,
    waiting: AtomicBool,
    /// The time lived the header last said.
    lived: AtomicU64,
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
    pub(crate) fn create(
        dir: &Path,
        slots: u32,
        judged: &Judged,
        marking: bool,
    ) -> io::Result<Self> {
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
            marking: AtomicBool::new(marking),
            next: judged.next,
            marked: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            lived: AtomicU64::new(0),
            off: AtomicBool::new(false),
            why: Mutex::new(None),
            header: Mutex::new(false),
        })
    }

    fn header(&self, running: bool, lived_ms: u64) -> Header {
        Header {
            running,
            marking: self.marking.load(Ordering::Acquire),
            marked: self.marked.load(Ordering::Acquire),
            waiting: self.waiting.load(Ordering::Acquire),
            open: self.open,
            slots: self.slots,
            quiet_deaths: self.quiet_deaths,
            owed: self.next.owed,
            waited: self.next.waited,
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
        self.lived.fetch_max(lived_ms, Ordering::AcqRel);
        if !*stopped {
            self.put(0, &self.header(true, lived_ms).encode());
        }
    }

    /// Whether this life marks suspects.
    pub(crate) fn marking(&self) -> bool {
        self.marking.load(Ordering::Acquire)
    }

    /// Whether this life marks suspects, as the open decides it before the
    /// rewrite.
    pub(crate) fn set_marking(&self, marking: bool) {
        self.marking.store(marking, Ordering::Release);
    }

    /// This open's number.
    pub(crate) fn open(&self) -> u64 {
        self.open
    }

    /// A suspect got the mark: the header says so at once (no flush).
    pub(crate) fn set_marked(&self) {
        if !self.marked.swap(true, Ordering::AcqRel) {
            self.tick(self.lived.load(Ordering::Acquire));
        }
    }

    /// Whether a suspect waits: the header says so at once when it changes
    /// (no flush).
    pub(crate) fn set_waiting(&self, waiting: bool) {
        if self.waiting.swap(waiting, Ordering::AcqRel) != waiting {
            self.tick(self.lived.load(Ordering::Acquire));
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
            marking: false,
            marked: false,
            waiting: false,
            open,
            slots,
            quiet_deaths: 0,
            owed: 0,
            waited: 0,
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
            start: 1_000,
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
            age_ms: 0,
            marked: 0,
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
            age_ms: 0,
            marked: 0,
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
        // Run 1 was a suspect that held the mark: counted. Run 3 had no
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
        // A suspect waited and none held the mark: a quiet death.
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
            age_ms: 0,
            marked: 0,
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
        // A clean life of 5 s after one of 4 s does not waive the wait: it
        // must outlast the saved ages by 2 s. One of 6 s does.
        assert!(!j.clean);
        h.lived_ms = 6_000;
        let j = judge(
            parse(&file(h, &[], &[])).as_ref(),
            [0; 16],
            |_| true,
            |_| true,
        );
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
        let f = SlotFile::create(dir.path(), 1, &j, false)?;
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
                age_ms: 0,
                marked: 0,
            };
            t.insert((RunId::from_bytes(b), 0), s);
        }
        t.insert(
            (rid(255), 0),
            Suspect {
                suspicions: 9,
                since: 1,
                age_ms: 0,
                marked: 0,
            },
        );
        let kept = kept(&t, |r| r != rid(255));
        assert_eq!(kept.len(), TABLE);
        assert!(kept.iter().all(|(_, _, s)| s.suspicions == 3));
    }
}
