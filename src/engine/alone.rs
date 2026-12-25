//! Counting a step that kills the engine's own process (D-088).
//!
//! A local worker notes the step it runs in its slot of the slot file
//! ([`super::slots`]) before the step's condition or handler starts, and
//! clears it as soon as they return. The open after an unclean stop gives
//! each step still current in a slot a suspicion. A step with two
//! suspicions or more is a suspect: it is held aside until this process has
//! lived longer than the last four processes that ended uncleanly, plus a
//! tenth and 2 s (the quiet wait, 10 s to 10 minutes, none after a clean
//! stop); then the workers stop taking other tasks, the ones running return
//! (the drain, given up after the shorter of `crash_window` and 10 s, and
//! tried again later), and the suspect runs alone, its slot marked `alone`
//! if no abandoned handler still runs and no other engine in this process
//! counts. Only a death while that mark is set is counted, at the next
//! open, as a `crashed` verdict through the fence path, so the poison limit
//! (`max_replacements`) applies as for any verdict. A suspect that writes
//! a checkpoint with new data while it runs alone made progress: its
//! suspicions go down to one, so a death after that counts nothing.
//!
//! Other local handlers start again when the suspect's handler returns or
//! panics, when a verdict fences it, when the hold passes (the shorter of
//! `crash_window` and half the step's timeout), or when `shutdown` begins:
//! then the mark is cleared, under the slot lock the suspect's worker also
//! takes for its clear, so a slot the worker cleared is never set again.
//! While the gate holds local work back, local leases do not run their
//! clocks (the closed time, [`Closed`]).
//!
//! The slot lock and the header lock are leaf locks, each held for one
//! positioned write. The process-wide list of counting engines is taken
//! before a slot lock, never after. Under `--cfg events_io_loom` the hold,
//! the closed time and the list's rules run on loom's primitives, for the
//! models at the end of this file.

#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::{
    Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, PoisonError, Weak},
};

use super::{
    Inner,
    ctx::Task,
    monitor::{self, ComponentHealth, Health, Stuck, Verdict, WorkerSlot},
    shard_of,
    slots::{self, LIVES, NO_PLACE, Read, Record, SUSPECT, SlotFile, Suspect},
};
use crate::{
    core::{Shard, StepState},
    id::{RunId, Token},
    ledger::Ledger,
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The quiet wait is at least this long.
pub(crate) const QUIET_MIN_MS: u64 = 10_000;
/// And at most this long.
pub(crate) const QUIET_MAX_MS: u64 = 600_000;
/// How often the header is rewritten while local work is in flight, and how
/// long other handlers run between two suspects.
pub(crate) const TICK_MS: u64 = 1_000;
/// A drain stops the others for at most this long, if `crash_window` is not
/// shorter.
pub(crate) const DRAIN_MS: u64 = 10_000;
/// After a drain that gave up, the others run for four times as long as it
/// lasted, and at least this long.
pub(crate) const REST_MIN_MS: u64 = 4_000;
/// A local lease's deadlines move later by at most half its timeout plus
/// this, whatever the closed time says.
pub(crate) const MOVE_EXTRA_MS: u64 = 10_000;

/// The most slots a file has: workers past it note nothing.
pub(crate) const MAX_PLACES: usize = slots::MAX_SLOTS;

/// How long the quiet wait is after the open: none after a clean stop,
/// else the longest of the last unclean lives plus a tenth and 2 s, held
/// to 10 s at least and 10 minutes at most.
pub(crate) fn quiet_need(lives: &[u64; LIVES], clean: bool) -> u64 {
    if clean {
        return 0;
    }
    let longest = lives.iter().copied().max().unwrap_or(0);
    longest
        .saturating_add(longest / 10)
        .saturating_add(2 * TICK_MS)
        .clamp(QUIET_MIN_MS, QUIET_MAX_MS)
}

/// How much later a local lease's deadlines are: the closed time since it
/// was taken, at most half its timeout plus [`MOVE_EXTRA_MS`].
pub(crate) fn moved(closed_since: u64, timeout_ms: u64) -> u64 {
    closed_since.min((timeout_ms / 2).saturating_add(MOVE_EXTRA_MS))
}

/// What the last processes left, as the open read it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Past {
    /// Processes in a row that died while a suspect waited and none ran
    /// alone.
    pub(crate) quiet_deaths: u32,
    /// The last four unclean lives, newest first.
    pub(crate) lives: [u64; LIVES],
    /// The last process stopped cleanly.
    pub(crate) clean: bool,
}

/// What the open found in the slot file and did about it.
pub(crate) struct Opened {
    pub(crate) file: Option<SlotFile>,
    pub(crate) note: Option<String>,
    pub(crate) table: Vec<(RunId, u16, Suspect)>,
    pub(crate) past: Past,
    /// The steps counted, for the snapshot's recent fences.
    pub(crate) stuck: Vec<Stuck>,
}

impl Opened {
    fn off(note: String) -> Self {
        Self {
            file: None,
            note: Some(note),
            table: Vec::new(),
            past: Past::default(),
            stuck: Vec::new(),
        }
    }
}

/// Reads the slot file in `dir` after the ledger's replay into `shards`,
/// before `after_recovery`; counts each step that was running alone when
/// the last process died, through the fence path, so the poison check is
/// the monitor's; then rewrites the file with `places` slots, its one flush,
/// once those counts are durable. Never an open error: a file that cannot
/// be read or written turns counting off.
pub(crate) fn open_slots(
    dir: &Path,
    places: u32,
    shards: &mut [Shard],
    ledger: &Ledger,
    now: u64,
) -> Opened {
    let (found, damaged) = match slots::read(dir) {
        Read::Missing => (None, false),
        Read::Damaged => (None, true),
        Read::Found(f) => (Some(f), false),
        Read::Failed(e) => {
            return Opened::off(format!(
                "counting is off: the slot file cannot be read: {e}"
            ));
        }
    };
    let judged = {
        let shards = &*shards;
        let current = |r: &Record| {
            shards[shard_of(&r.run)]
                .live
                .get(&r.run)
                .and_then(|run| run.steps.get(usize::from(r.step)))
                .is_some_and(|s| {
                    s.state
                        == StepState::Running {
                            token: Token::from_u64(r.token),
                        }
                })
        };
        let live = |run: RunId| shards[shard_of(&run)].live.contains_key(&run);
        slots::judge(found.as_ref(), slots::boot(), current, live)
    };
    let file = match SlotFile::create(dir, places, &judged) {
        Ok(f) => f,
        Err(e) => {
            return Opened::off(format!(
                "counting is off: the slot file cannot be written: {e}"
            ));
        }
    };
    let mut stuck = Vec::new();
    let mut last = None;
    for r in &judged.counted {
        let sh = &mut shards[shard_of(&r.run)];
        let token = Token::from_u64(r.token);
        let Some(run) = sh.live.get(&r.run) else {
            continue;
        };
        let Some(st) = run.steps.get(usize::from(r.step)) else {
            continue;
        };
        if st.state != (StepState::Running { token }) {
            continue;
        }
        let why = monitor::poison(run, r.step, Verdict::Crashed);
        let pipeline = run.spec.name.to_string();
        let step = run
            .spec
            .steps
            .get(usize::from(r.step))
            .map_or_else(String::new, |s| s.name.to_string());
        let entries = monitor::fence_entries(
            r.run,
            r.step,
            token,
            Verdict::Crashed,
            now,
            run.is_compensation(r.step),
            why.as_deref(),
        );
        match ledger.submit(&entries) {
            Ok(t) => last = Some(t),
            Err(e) => {
                file.fail(format!("a count could not be recorded: {e}"));
                break;
            }
        }
        for e in &entries {
            sh.apply(e);
        }
        stuck.push(Stuck {
            run: r.run,
            pipeline,
            step,
            verdict: Verdict::Crashed,
            worker: None,
            at_ms: now,
            dead_lettered: why.is_some(),
        });
    }
    // The counts are durable before the slots that made them are zeroed.
    if let Some(t) = last
        && let Err(e) = ledger.wait(t)
    {
        file.fail(format!("a count could not be recorded: {e}"));
    }
    let table = {
        let shards = &*shards;
        slots::kept(&judged.table, |run| {
            shards[shard_of(&run)].live.contains_key(&run)
        })
    };
    if file.failure().is_none() {
        let _ = file.rewrite(&table);
    }
    Opened {
        file: Some(file),
        note: damaged.then(|| {
            "the slot file was damaged; it was rewritten and nothing was counted from it".to_owned()
        }),
        table,
        past: Past {
            quiet_deaths: judged.quiet_deaths,
            lives: judged.lives,
            clean: judged.clean,
        },
        stuck,
    }
}

/// The suspect that runs alone, its slot marked so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) token: u64,
    pub(crate) place: u32,
    pub(crate) run: RunId,
    pub(crate) step: u16,
}

/// The hold of a suspect that runs alone, and the slot lock: the suspect's
/// worker and the monitor write its slot under it, so its end and the
/// suspect's return are ordered and only one of them ends the hold.
pub(crate) struct Hold {
    /// The slot lock, and the suspect while it holds the others.
    held: Mutex<Option<Held>>,
    /// The token held (0: none) and since when, for the monitor to look at
    /// without the lock.
    token: AtomicU64,
    since: AtomicU64,
}

impl Hold {
    pub(crate) fn new() -> Self {
        Self {
            held: Mutex::new(None),
            token: AtomicU64::new(0),
            since: AtomicU64::new(0),
        }
    }

    /// A suspect starts alone at `now`.
    pub(crate) fn begin(&self, h: Held, now: u64) {
        *lock(&self.held) = Some(h);
        self.since.store(now, Ordering::Release);
        self.token.store(h.token, Ordering::Release);
    }

    /// The token held (0: none), and since when.
    pub(crate) fn held(&self) -> (u64, u64) {
        let token = self.token.load(Ordering::Acquire);
        (token, self.since.load(Ordering::Acquire))
    }

    /// Before the condition or handler: `write(alone)` writes the slot
    /// under the lock, marked `alone` only while the hold lasts.
    pub(crate) fn starting(&self, token: u64, write: impl FnOnce(bool)) {
        let h = lock(&self.held);
        write(h.is_some_and(|h| h.token == token));
    }

    /// The handler returned: `clear` zeroes the slot under the lock. True
    /// if this ended the hold, so the suspect returned while it ran alone.
    pub(crate) fn returned(&self, token: u64, clear: impl FnOnce()) -> bool {
        let mut h = lock(&self.held);
        let first = h.is_some_and(|h| h.token == token);
        if first {
            *h = None;
            self.token.store(0, Ordering::Release);
        }
        clear();
        first
    }

    /// The hold ran out, a verdict fenced the suspect, `shutdown` began,
    /// another engine opened, or it ended without running its handler:
    /// `rewrite` writes its slot without the mark, under the lock, if it
    /// still holds the others. True if this ended the hold.
    pub(crate) fn cut(&self, token: u64, rewrite: impl FnOnce(&Held)) -> bool {
        let mut h = lock(&self.held);
        match *h {
            Some(x) if x.token == token => {
                *h = None;
                self.token.store(0, Ordering::Release);
                rewrite(&x);
                true
            }
            _ => false,
        }
    }
}

/// The time the gate held local work back (draining, or a suspect alone),
/// on the judging clock. A local lease keeps the total when it is taken,
/// and its deadlines move later by what was added since (D-088).
///
/// Changed under a leaf lock; read with one atomic load. The packed value
/// is the total while the gate is open, and `CLOSED` plus when it closed
/// less the total before while it is closed.
pub(crate) struct Closed {
    state: Mutex<(u64, Option<u64>)>,
    packed: AtomicU64,
}

const CLOSED: u64 = 1 << 63;

impl Closed {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new((0, None)),
            packed: AtomicU64::new(0),
        }
    }

    /// The gate closed at `now`.
    pub(crate) fn close(&self, now: u64) {
        let mut st = lock(&self.state);
        if st.1.is_none() {
            let since = now.max(st.0);
            st.1 = Some(since);
            self.packed
                .store(CLOSED | (since - st.0), Ordering::Release);
        }
    }

    /// The gate opened at `now`.
    pub(crate) fn open(&self, now: u64) {
        let mut st = lock(&self.state);
        if let Some(since) = st.1.take() {
            st.0 = st.0.saturating_add(now.saturating_sub(since));
            self.packed.store(st.0 & !CLOSED, Ordering::Release);
        }
    }

    /// Whether the gate is closed, as last told.
    pub(crate) fn is_closed(&self) -> bool {
        self.packed.load(Ordering::Acquire) & CLOSED != 0
    }

    /// The closed time in all at `now`.
    pub(crate) fn at(&self, now: u64) -> u64 {
        let p = self.packed.load(Ordering::Acquire);
        if p & CLOSED == 0 {
            p
        } else {
            now.saturating_sub(p & !CLOSED)
        }
    }
}

/// An engine in the process-wide list of the engines that count (12.6 of
/// the design): `key` is its core's address, `group` the process's (one
/// group per test in the tests, which run side by side in one process).
pub(crate) struct Member<W> {
    pub(crate) group: u64,
    pub(crate) key: usize,
    pub(crate) core: W,
}

/// Whether another engine of `group` than `key` is in the list.
pub(crate) fn shared<W>(list: &[Member<W>], group: u64, key: usize) -> bool {
    list.iter().any(|m| m.group == group && m.key != key)
}

/// The open durable engines that keep a slot file. Taken before any lock
/// of an engine, never while one is held.
static COUNTING: std::sync::Mutex<Vec<Member<Weak<Inner>>>> = std::sync::Mutex::new(Vec::new());

fn counting() -> std::sync::MutexGuard<'static, Vec<Member<Weak<Inner>>>> {
    let mut list = COUNTING.lock().unwrap_or_else(PoisonError::into_inner);
    list.retain(|m| m.core.strong_count() > 0);
    list
}

/// This process's group in the list: one for the whole process.
#[cfg(not(test))]
fn group() -> u64 {
    0
}

/// In the tests, many engines of unrelated tests run side by side in one
/// process: each test thread is a group of its own, and an engine opened
/// on an unnamed thread is a group of its own. Taken once, on the thread
/// that opens the engine.
#[cfg(test)]
fn group() -> u64 {
    use std::hash::{Hash, Hasher};
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    match std::thread::current().name() {
        Some(name) => {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            name.hash(&mut h);
            h.finish() | (1 << 63)
        }
        None => NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    }
}

/// Why a suspect starts without the `alone` mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Why {
    /// Abandoned handlers still run: one may be what ends the process.
    Abandoned,
    /// Another engine in this process counts.
    Shared,
    /// The slot file cannot be written.
    Off,
    /// Its worker has no slot in the file.
    NoSlot,
    /// `shutdown` began.
    Stopping,
}

impl Why {
    fn text(self) -> &'static str {
        match self {
            Self::Abandoned => "abandoned handlers still run (their count is in the workers part)",
            Self::Shared => "counting is held back while another engine in this process counts",
            Self::Off => "counting is off",
            Self::NoSlot => "its worker has no slot in the slot file",
            Self::Stopping => "the engine is shutting down",
        }
    }
}

/// What the suspect a worker took is doing, for health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Alone,
    /// The hold ran out; it runs on with the others.
    RanOut,
    /// Started without the mark.
    Unmarked(Why),
    /// Lost the mark while it ran alone.
    Lost(Why),
}

/// Why a hold ends before its suspect returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cut {
    /// The hold ran out.
    RanOut,
    /// A verdict fenced the suspect.
    Fenced,
    /// Another engine opened in this process.
    Shared,
    /// `shutdown` began.
    Stopping,
}

#[derive(Debug, Clone)]
struct Shown {
    token: u64,
    pipeline: Arc<str>,
    step: Box<str>,
    phase: Phase,
}

/// An engine's alone state: the slot file of a durable engine, the suspect
/// table, the hold, the quiet wait and the drains.
pub(crate) struct Alone {
    /// None for a memory engine, an engine in standby mode, a custom store,
    /// or a file that could not be read.
    pub(crate) file: Option<SlotFile>,
    /// What health says when nothing is counted, or what the open found.
    note: Option<String>,
    /// Whether the table holds a suspect: one load per local task while it
    /// does not.
    any: AtomicBool,
    /// The suspect table: each step's suspicions and its entry's index in
    /// the file. A leaf lock.
    table: Mutex<HashMap<(RunId, u16), (Suspect, usize)>>,
    pub(crate) hold: Hold,
    /// The gate's closed time, on the judging clock.
    pub(crate) closed: Closed,
    /// How long a suspect holds the others at most (`Builder::crash_window`).
    hold_ms: u64,
    /// How long the hold under way lasts: `hold_ms`, or half the step's
    /// timeout if shorter.
    hold_for: AtomicU64,
    /// What the time lived must pass before a suspect starts alone.
    need_ms: u64,
    /// The time lived passed `need_ms`: later suspects do not wait.
    released: AtomicBool,
    /// When the header is next rewritten; 0 while no local work is in
    /// flight.
    tick_at: AtomicU64,
    /// When the last hold ended or the last drain gave up (0: never).
    reopened_at: AtomicU64,
    /// How long the others run after that before the next drain.
    rest_ms: AtomicU64,
    /// When the drain under way began (0: none).
    drain_at: AtomicU64,
    /// How many drains gave up.
    gave_up: AtomicU64,
    /// When each suspect was first held aside in this process. A leaf lock.
    waiting: Mutex<HashMap<(RunId, u16), u64>>,
    /// Which slots of the file workers hold. A leaf lock.
    places: Mutex<Vec<bool>>,
    shown: Mutex<Option<Shown>>,
    past: Past,
    /// Its group in the list of counting engines, taken on the thread
    /// that opened it.
    group: u64,
}

impl Alone {
    /// An engine that counts nothing: `note` says why.
    pub(crate) fn off(note: &str, hold_ms: u64) -> Self {
        Self::new(None, Some(note.to_owned()), &[], Past::default(), hold_ms)
    }

    /// An engine with `file`, the table as the open wrote it, and what the
    /// open found.
    pub(crate) fn new(
        file: Option<SlotFile>,
        note: Option<String>,
        table: &[(RunId, u16, Suspect)],
        past: Past,
        hold_ms: u64,
    ) -> Self {
        let places = file.as_ref().map_or(0, |f| f.slots() as usize);
        let table: HashMap<(RunId, u16), (Suspect, usize)> = table
            .iter()
            .enumerate()
            .map(|(i, (run, step, s))| ((*run, *step), (*s, i)))
            .collect();
        let any = file.is_some() && table.values().any(|(s, _)| s.suspicions >= SUSPECT);
        Self {
            file,
            note,
            any: AtomicBool::new(any),
            table: Mutex::new(table),
            hold: Hold::new(),
            closed: Closed::new(),
            hold_ms,
            hold_for: AtomicU64::new(hold_ms),
            need_ms: quiet_need(&past.lives, past.clean),
            released: AtomicBool::new(false),
            tick_at: AtomicU64::new(0),
            reopened_at: AtomicU64::new(0),
            rest_ms: AtomicU64::new(TICK_MS),
            drain_at: AtomicU64::new(0),
            gave_up: AtomicU64::new(0),
            waiting: Mutex::new(HashMap::new()),
            places: Mutex::new(vec![false; places]),
            shown: Mutex::new(None),
            past,
            group: group(),
        }
    }

    /// Whether any step is a suspect.
    pub(crate) fn any(&self) -> bool {
        self.any.load(Ordering::Relaxed)
    }

    /// Where `step` of `run` goes among the suspects held aside, if it is
    /// one: they run alone in the order they became suspects.
    pub(crate) fn suspect(&self, run: RunId, step: u16) -> Option<u64> {
        let t = lock(&self.table);
        let (s, index) = t.get(&(run, step))?;
        (s.suspicions >= SUSPECT)
            .then(|| s.since.saturating_mul(2048).saturating_add(*index as u64))
    }

    /// A suspect was held aside at `now`: when it first was in this
    /// process is kept, for health.
    pub(crate) fn held_aside(&self, run: RunId, step: u16, now: u64) {
        lock(&self.waiting).entry((run, step)).or_insert(now);
    }

    /// The suspicions of `step` of `run`, for the tests.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn suspicions(&self, run: RunId, step: u16) -> u16 {
        lock(&self.table)
            .get(&(run, step))
            .map_or(0, |(s, _)| s.suspicions)
    }

    /// A suspect returned while it ran alone: it is not the cause, and
    /// loses its suspicions.
    fn clear_suspect(&self, run: RunId, step: u16) {
        let mut t = lock(&self.table);
        if let Some((_, index)) = t.remove(&(run, step)) {
            if let Some(f) = &self.file {
                f.drop_entry(index);
            }
            let any = t.values().any(|(s, _)| s.suspicions >= SUSPECT);
            self.any.store(any, Ordering::Relaxed);
        }
    }

    /// A suspect running alone made progress: its suspicions go down to
    /// one, in the table and in its entry of the file (no flush), so a
    /// death after this is not counted.
    fn lower_suspect(&self, run: RunId, step: u16) {
        let mut t = lock(&self.table);
        if let Some((s, index)) = t.get_mut(&(run, step))
            && s.suspicions >= SUSPECT
        {
            s.suspicions = 1;
            if let Some(f) = &self.file {
                f.put_entry(*index, run, step, *s);
            }
            let any = t.values().any(|(s, _)| s.suspicions >= SUSPECT);
            self.any.store(any, Ordering::Relaxed);
        }
    }

    /// A free slot of the file for a new worker, or [`NO_PLACE`]: such a
    /// worker notes nothing.
    pub(crate) fn take_place(&self) -> u32 {
        let mut p = lock(&self.places);
        match p.iter().position(|taken| !taken) {
            Some(i) => {
                p[i] = true;
                u32::try_from(i).unwrap_or(NO_PLACE)
            }
            None => NO_PLACE,
        }
    }

    /// A worker's thread ended: its slot is free again.
    pub(crate) fn free_place(&self, place: u32) {
        if let Some(taken) = lock(&self.places).get_mut(place as usize) {
            *taken = false;
        }
    }
}

impl Inner {
    /// The suspicions of `step` of `run`, for the tests.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn suspicions(&self, run: RunId, step: u16) -> u16 {
        self.alone.suspicions(run, step)
    }

    /// The process dies here, for the tests: nothing more reaches the slot
    /// file, and a later shutdown or drop does not write `stopped`.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn die(&self) {
        if let Some(f) = &self.alone.file {
            f.die();
        }
    }

    /// Flushes the slot file, for the power cut tests that need a slot on
    /// the disk.
    #[cfg(all(test, outage, not(events_io_loom)))]
    pub(crate) fn sync_slots(&self) -> std::io::Result<()> {
        self.alone.file.as_ref().map_or(Ok(()), SlotFile::sync)
    }

    /// The quiet wait is over, for the power cut tests: their recoveries
    /// run to idle, and a step that was in flight at two cuts waits for it.
    #[cfg(all(test, outage, not(events_io_loom)))]
    pub(crate) fn pass_quiet(&self) {
        self.alone.released.store(true, Ordering::Release);
    }

    /// This core's key in the list of counting engines.
    fn key(&self) -> usize {
        std::ptr::from_ref(self) as usize
    }

    /// A durable engine that keeps a slot file opened: it joins the list
    /// of counting engines, and ends the hold of every other one in this
    /// process, under the list's lock.
    pub(crate) fn join_counting(self: &Arc<Self>) {
        if self.alone.file.is_none() {
            return;
        }
        let group = self.alone.group;
        // Dropped after the lock: the last handle of another core must not
        // be dropped under it.
        let mut others: Vec<Arc<Inner>> = Vec::new();
        {
            let mut list = counting();
            for m in list.iter().filter(|m| m.group == group) {
                if let Some(o) = m.core.upgrade() {
                    let (held, _) = o.alone.hold.held();
                    if held != 0 {
                        o.alone_cut(held, Cut::Shared);
                    }
                    others.push(o);
                }
            }
            list.push(Member {
                group,
                key: self.key(),
                core: Arc::downgrade(self),
            });
        }
        drop(others);
    }

    /// `shutdown` began: the engine leaves the list of counting engines,
    /// and a suspect running alone loses its mark before anything waits,
    /// so a kill while the handlers finish is not counted.
    pub(crate) fn alone_quit(&self) {
        let key = self.key();
        let mut list = counting();
        list.retain(|m| m.key != key);
        let (held, _) = self.alone.hold.held();
        if held != 0 {
            self.alone_cut(held, Cut::Stopping);
        }
    }

    /// Writes the worker's slot before `task`'s condition or handler
    /// starts.
    pub(crate) fn slot_set(&self, task: &Task, worker: &WorkerSlot) {
        let Some(f) = &self.alone.file else {
            return;
        };
        let r = Record {
            run: task.run,
            step: task.step,
            token: task.token.get(),
            alone: false,
        };
        if task.alone {
            self.alone
                .hold
                .starting(r.token, |alone| f.set(worker.place, &Record { alone, ..r }));
        } else {
            f.set(worker.place, &r);
        }
    }

    /// Clears the worker's slot as soon as `task`'s condition or handler
    /// returns. A suspect that returns while it ran alone ends the hold and
    /// loses its suspicions.
    pub(crate) fn slot_clear(&self, task: &Task, worker: &WorkerSlot) {
        let Some(f) = &self.alone.file else {
            return;
        };
        if task.alone {
            let token = task.token.get();
            if self.alone.hold.returned(token, || f.clear(worker.place)) {
                self.alone.clear_suspect(task.run, task.step);
                self.alone_ended();
            }
        } else {
            f.clear(worker.place);
        }
    }

    /// A checkpoint of `task` is durable: a suspect running alone that
    /// wrote new data (not what the step had before this attempt) made
    /// progress, and its suspicions go down to one.
    pub(crate) fn alone_progress(&self, task: &Task, state: &[u8]) {
        if !task.alone || self.alone.hold.held().0 != task.token.get() {
            return;
        }
        if task.resume.as_ref().is_some_and(|(_, old)| **old == *state) {
            return;
        }
        self.alone.lower_suspect(task.run, task.step);
    }

    /// Why a suspect taken by a worker in slot `place` cannot be marked
    /// now, if it cannot; `shared` says whether another engine in this
    /// process counts.
    fn unmarked_why(&self, place: Option<u32>, shared: bool) -> Option<Why> {
        let Some(f) = &self.alone.file else {
            return Some(Why::Off);
        };
        if f.failure().is_some() {
            Some(Why::Off)
        } else if shared {
            Some(Why::Shared)
        } else if self.zombies() > 0 {
            Some(Why::Abandoned)
        } else if place.is_some_and(|p| p >= f.slots()) {
            Some(Why::NoSlot)
        } else {
            None
        }
    }

    /// A worker took `task`, a suspect, from the gate: it runs alone, its
    /// slot marked so, unless it cannot be marked ([`Why`]). Then it starts
    /// unmarked and stays a suspect, and the others start again at once.
    /// The decision and the start of the hold are made under the list of
    /// counting engines' lock, which an engine opening beside this one
    /// takes to end its hold.
    pub(crate) fn alone_start(&self, task: &mut Task, worker: &WorkerSlot) {
        let raw = self.raw();
        self.alone.drain_at.store(0, Ordering::Release);
        self.alone.rest_ms.store(TICK_MS, Ordering::Release);
        lock(&self.alone.waiting).remove(&(task.run, task.step));
        let why = {
            let list = counting();
            let shared = shared(&list, self.alone.group, self.key());
            let why = if self.running() {
                self.unmarked_why(Some(worker.place), shared)
            } else {
                Some(Why::Stopping)
            };
            if why.is_none() {
                task.alone = true;
                let timeout = task
                    .spec
                    .steps
                    .get(usize::from(task.step))
                    .map_or(u64::MAX, |s| s.watch.timeout_ms);
                self.alone
                    .hold_for
                    .store(self.alone.hold_ms.min(timeout / 2), Ordering::Release);
                self.alone.hold.begin(
                    Held {
                        token: task.token.get(),
                        place: worker.place,
                        run: task.run,
                        step: task.step,
                    },
                    raw,
                );
            }
            why
        };
        let step = task
            .spec
            .steps
            .get(usize::from(task.step))
            .map_or_else(Box::default, |s| Box::from(&*s.name));
        *lock(&self.alone.shown) = Some(Shown {
            token: task.token.get(),
            pipeline: Arc::clone(&task.spec.name),
            step,
            phase: why.map_or(Phase::Alone, Phase::Unmarked),
        });
        if why.is_none() {
            // The monitor plans the hold's end.
            self.mon.wake.poke();
        } else {
            self.alone.reopened_at.store(raw, Ordering::Release);
            if self.queue.reopen() {
                self.alone.closed.open(self.mono());
            }
        }
    }

    /// A suspect's task is over, whether its handler ran or not.
    pub(crate) fn alone_finish(&self, task: &Task) {
        let token = task.token.get();
        if task.alone && self.alone.hold.cut(token, |_| {}) {
            self.alone_ended();
        }
        let mut shown = lock(&self.alone.shown);
        if shown.as_ref().is_some_and(|s| s.token == token) {
            *shown = None;
        }
    }

    /// Ends the hold of the suspect running under `token`, if it still holds
    /// the others: its slot loses the `alone` mark.
    pub(crate) fn alone_cut(&self, token: u64, why: Cut) {
        let Some(f) = &self.alone.file else {
            return;
        };
        let cut = self.alone.hold.cut(token, |h| {
            f.set(
                h.place,
                &Record {
                    run: h.run,
                    step: h.step,
                    token: h.token,
                    alone: false,
                },
            );
        });
        if !cut {
            return;
        }
        {
            let mut shown = lock(&self.alone.shown);
            if let Some(s) = shown.as_mut().filter(|s| s.token == token) {
                match why {
                    Cut::RanOut => s.phase = Phase::RanOut,
                    Cut::Shared => s.phase = Phase::Lost(Why::Shared),
                    Cut::Stopping => s.phase = Phase::Lost(Why::Stopping),
                    Cut::Fenced => *shown = None,
                }
            }
        }
        // At shutdown the gate stays closed: the queue stops a moment
        // later, and no task held back starts in between.
        if why != Cut::Stopping {
            self.alone_ended();
        }
    }

    /// The hold ended: the other local handlers run again.
    fn alone_ended(&self) {
        self.alone.reopened_at.store(self.raw(), Ordering::Release);
        if self.queue.reopen() {
            self.alone.closed.open(self.mono());
        }
    }

    /// The run `run` ended: its suspects held aside leave the gate's queue.
    pub(crate) fn alone_run_ended(&self, run: RunId) {
        if self.alone.file.is_none() || self.queue.aside_len() == 0 {
            return;
        }
        self.queue.remove_aside(|t| t.run == run);
        lock(&self.alone.waiting).retain(|(r, _), _| *r != run);
        self.gate_settled(self.mono());
    }

    /// The closed time follows the gate: open once the queue's gate is
    /// open, whatever opened it.
    fn gate_settled(&self, now: u64) {
        if self.alone.closed.is_closed() && !self.queue.closed() {
            self.alone.closed.open(now);
        }
    }

    /// Drops the suspects held aside whose step no longer runs under their
    /// token (their run ended, or a verdict fenced them).
    fn prune_aside(&self) {
        let keys = self.queue.aside_keys(|t| (t.run, t.step, t.token.get()));
        let stale: Vec<u64> = keys
            .iter()
            .filter(|(run, step, token)| {
                !self
                    .shard(run)
                    .live
                    .get(run)
                    .and_then(|r| r.steps.get(usize::from(*step)))
                    .is_some_and(|s| {
                        s.state
                            == StepState::Running {
                                token: Token::from_u64(*token),
                            }
                    })
            })
            .map(|(_, _, token)| *token)
            .collect();
        if stale.is_empty() {
            return;
        }
        self.queue.remove_aside(|t| stale.contains(&t.token.get()));
        let left: Vec<(RunId, u16)> = self
            .queue
            .aside_keys(|t| (t.run, t.step))
            .into_iter()
            .collect();
        lock(&self.alone.waiting).retain(|k, _| left.contains(k));
    }

    /// The longest a drain lasts.
    fn drain_ms(&self) -> u64 {
        self.alone.hold_ms.min(DRAIN_MS)
    }

    /// The monitor's part, at each wake-up: ends a hold that ran out,
    /// rewrites the header about once a second while local work is in
    /// flight (at once when it starts after an idle time), and once the
    /// quiet wait is over drains the gate for the next suspect, a second
    /// after the last hold ended, giving a drain up after
    /// [`drain_ms`](Self::drain_ms) and trying again after a rest of four
    /// times its length. Returns when to look again, on the judging clock
    /// `now`.
    pub(crate) fn alone_tick(&self, now: u64) -> Option<u64> {
        let f = self.alone.file.as_ref()?;
        let raw = self.raw();
        let mut due = u64::MAX;
        let (held, since) = self.alone.hold.held();
        if held != 0 {
            let until = since.saturating_add(self.alone.hold_for.load(Ordering::Acquire));
            if raw >= until {
                self.alone_cut(held, Cut::RanOut);
            } else {
                due = until;
            }
        }
        if self.queue.busy() {
            let at = self.alone.tick_at.load(Ordering::Acquire);
            let at = if at == 0 || raw >= at {
                f.tick(raw);
                let next = raw.saturating_add(TICK_MS);
                self.alone.tick_at.store(next, Ordering::Release);
                next
            } else {
                at
            };
            due = due.min(at);
            if self.queue.aside_len() > 0 {
                self.prune_aside();
            }
            if self.queue.aside_len() > 0 {
                if let Some(left) = self.quiet_left(raw) {
                    due = due.min(raw.saturating_add(left));
                } else if self.alone.hold.held().0 == 0 {
                    due = due.min(self.drain_tick(raw, now));
                }
            }
        } else {
            self.alone.tick_at.store(0, Ordering::Release);
        }
        self.gate_settled(now);
        (due != u64::MAX).then(|| now.saturating_add(due.saturating_sub(raw)))
    }

    /// The drain's part of a tick at `raw` (`now` on the judging clock):
    /// begins one after the rest, or gives one up that ran too long.
    /// Returns when to look again on the raw clock.
    fn drain_tick(&self, raw: u64, now: u64) -> u64 {
        let began = self.alone.drain_at.load(Ordering::Acquire);
        if began != 0 {
            if !self.queue.draining() {
                // A worker took the suspect, or the gate opened.
                self.alone.drain_at.store(0, Ordering::Release);
                return u64::MAX;
            }
            let until = began.saturating_add(self.drain_ms());
            if raw < until {
                return until;
            }
            self.alone.drain_at.store(0, Ordering::Release);
            if self.queue.give_up() {
                self.alone.gave_up.fetch_add(1, Ordering::AcqRel);
                self.alone.closed.open(now);
                let rest = raw.saturating_sub(began).saturating_mul(4).max(REST_MIN_MS);
                self.alone.rest_ms.store(rest, Ordering::Release);
                self.alone.reopened_at.store(raw, Ordering::Release);
                return raw.saturating_add(rest);
            }
            return u64::MAX;
        }
        let reopened = self.alone.reopened_at.load(Ordering::Acquire);
        let after = reopened.saturating_add(self.alone.rest_ms.load(Ordering::Acquire));
        if reopened != 0 && raw < after {
            return after;
        }
        if self.queue.drain() {
            self.alone.closed.close(now);
            self.alone.drain_at.store(raw.max(1), Ordering::Release);
            return raw.saturating_add(self.drain_ms());
        }
        u64::MAX
    }

    /// How long the quiet wait has left at `raw`, or `None` once it is over
    /// (for good: later suspects in this process do not wait).
    fn quiet_left(&self, raw: u64) -> Option<u64> {
        if self.alone.released.load(Ordering::Acquire) {
            return None;
        }
        // The time lived is the time since the open.
        if raw > self.alone.need_ms {
            self.alone.released.store(true, Ordering::Release);
            return None;
        }
        Some(self.alone.need_ms - raw + 1)
    }

    /// The inline runner's part, between steps (it has no monitor): the
    /// header about once a second, and the first suspect held aside once
    /// the quiet wait is over.
    pub(crate) fn alone_inline(&self) -> Option<Task> {
        let f = self.alone.file.as_ref()?;
        let raw = self.raw();
        let at = self.alone.tick_at.load(Ordering::Acquire);
        if at == 0 || raw >= at {
            f.tick(raw);
            self.alone
                .tick_at
                .store(raw.saturating_add(TICK_MS), Ordering::Release);
        }
        if self.queue.aside_len() == 0 || self.quiet_left(raw).is_some() {
            return None;
        }
        self.queue.take_aside()
    }

    /// Writes `stopped` at shutdown: nothing still running is counted.
    pub(crate) fn alone_stop(&self) {
        if let Some(f) = &self.alone.file {
            f.stop(self.raw());
        }
    }

    /// The `local alone` health part: `Ok` while no suspect waits or runs,
    /// `Slow` otherwise, naming the step, how long it has waited and why.
    pub(crate) fn alone_health(&self) -> ComponentHealth {
        const PART: &str = "local alone";
        let Some(f) = &self.alone.file else {
            return ComponentHealth {
                component: PART,
                health: Health::Ok,
                detail: self.alone.note.clone().unwrap_or_default(),
            };
        };
        let raw = self.raw();
        let mut parts: Vec<String> = Vec::new();
        let shown = lock(&self.alone.shown).clone();
        let waiting = self.queue.aside_len();
        let shared = shared(&counting(), self.alone.group, self.key());
        if let Some(s) = &shown {
            let name = format!("{}/{}", s.pipeline, s.step);
            parts.push(match s.phase {
                Phase::Alone => {
                    let (_, since) = self.alone.hold.held();
                    let left = since
                        .saturating_add(self.alone.hold_for.load(Ordering::Acquire))
                        .saturating_sub(raw);
                    format!(
                        "{name} runs alone: {} s left of its hold",
                        left.div_ceil(1_000)
                    )
                }
                Phase::RanOut => {
                    format!("{name} runs on with the others: its hold ran out")
                }
                Phase::Unmarked(why) => {
                    format!("{name} started without the alone mark: {}", why.text())
                }
                Phase::Lost(why) => {
                    format!("{name} runs on without the alone mark: {}", why.text())
                }
            });
        }
        if waiting > 0
            && let Some((run, step, first)) = self.queue.peek_aside(|t| {
                let step = t
                    .spec
                    .steps
                    .get(usize::from(t.step))
                    .map_or("", |s| &*s.name);
                (t.run, t.step, format!("{}/{step}", t.spec.name))
            })
        {
            let since = lock(&self.alone.waiting)
                .get(&(run, step))
                .copied()
                .unwrap_or(raw);
            let waited = raw.saturating_sub(since) / 1_000;
            let why = match self.quiet_left(raw) {
                Some(left) => format!("for the quiet time: {} s left", left.div_ceil(1_000)),
                None if shown.is_some() && self.alone.hold.held().0 != 0 => {
                    "for the suspect running alone to return".to_owned()
                }
                None => format!(
                    "for the other local handlers: {} running, {} drains gave up",
                    self.queue.active(),
                    self.alone.gave_up.load(Ordering::Acquire)
                ),
            };
            let mut line = format!("{first} has waited {waited} s {why}");
            if let Some(w) = self.unmarked_why(None, shared) {
                line.push_str("; it will start without the alone mark: ");
                line.push_str(w.text());
            }
            parts.push(line);
            if waiting > 1 {
                parts.push(format!("{} more suspects wait", waiting - 1));
            }
        }
        let slow = !parts.is_empty();
        if !slow {
            parts.push("no suspect waits or runs".to_owned());
        }
        if shared {
            parts.push(Why::Shared.text().to_owned());
        }
        let gave_up = self.alone.gave_up.load(Ordering::Acquire);
        if gave_up > 0 && waiting == 0 {
            parts.push(format!(
                "{gave_up} drains gave up waiting for the other local handlers"
            ));
        }
        if self.alone.past.quiet_deaths > 0 {
            parts.push(format!(
                "the process ended {} times in a row, after about {} s, with no suspect running alone, and nothing was counted",
                self.alone.past.quiet_deaths,
                self.alone.past.lives[0].div_ceil(1_000)
            ));
        }
        if let Some(why) = f.failure() {
            parts.push(format!("counting is off: {why}"));
        } else if let Some(note) = &self.alone.note {
            parts.push(note.clone());
        }
        ComponentHealth {
            component: PART,
            health: if slow { Health::Slow } else { Health::Ok },
            detail: parts.join("; "),
        }
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::{Engine, Pipeline, ledger::tests::TempDir, pipeline::Step};

    type R = Result<(), Box<dyn std::error::Error>>;

    /// An inline engine on a directory with `n` runs emitted, their tasks
    /// queued, and the quiet wait over.
    fn inline(
        tag: &str,
        hold: Duration,
        n: usize,
    ) -> Result<(TempDir, Engine), Box<dyn std::error::Error>> {
        let dir = TempDir::new(tag);
        let engine = Engine::builder()
            .inline()
            .dir(dir.path())
            .crash_window(hold)
            .build()?;
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
        for _ in 0..n {
            engine.emit("go", b"")?;
        }
        engine.inner().alone.released.store(true, Ordering::Release);
        Ok((dir, engine))
    }

    fn tick(inner: &Inner) {
        let _ = inner.alone_tick(inner.mono());
    }

    #[test]
    fn test_the_quiet_wait_is_the_longest_of_four_lives_with_a_margin() {
        assert_eq!(quiet_need(&[11_600, 0, 0, 0], false), 14_760);
        // The longest of the four, not the newest.
        assert_eq!(quiet_need(&[2_000, 14_000, 3_000, 1_000], false), 17_400);
        assert_eq!(quiet_need(&[0; LIVES], false), QUIET_MIN_MS);
        assert_eq!(quiet_need(&[3_600_000, 0, 0, 0], false), QUIET_MAX_MS);
        // After a clean stop, none.
        assert_eq!(quiet_need(&[60_000, 0, 0, 0], true), 0);
    }

    #[test]
    fn test_a_lease_moves_by_the_closed_time_up_to_half_its_timeout_and_10_s() {
        assert_eq!(moved(5_000, 60_000), 5_000);
        assert_eq!(moved(100_000, 4_000), 12_000);
        assert_eq!(moved(0, 4_000), 0);
    }

    /// After a hold ends the others run for a second before the next drain.
    #[test]
    fn test_the_others_run_a_second_between_two_suspects() -> R {
        let (_dir, engine) = inline("alone-rest", Duration::from_secs(60), 1)?;
        let inner = engine.inner();
        let t = inner.queue.try_pop().ok_or("no task")?;
        inner.queue.push_aside(0, t);
        inner.alone_ended();
        tick(inner);
        assert!(!inner.queue.closed(), "drained within the second");
        inner.jump(1_001);
        tick(inner);
        assert!(inner.queue.draining());
        assert!(inner.alone.closed.is_closed());
        Ok(())
    }

    /// A drain gives up after the shorter of `crash_window` and 10 s, the
    /// others then run for four times as long (4 s at least), and the
    /// drain is tried again.
    #[test]
    fn test_a_drain_gives_up_and_rests_four_times_as_long() -> R {
        for (hold, d) in [(2_000, 2_000), (60_000, DRAIN_MS)] {
            let (_dir, engine) = inline("alone-drain", Duration::from_millis(hold), 2)?;
            let inner = engine.inner();
            let a = inner.queue.try_pop().ok_or("no task")?;
            let b = inner.queue.try_pop().ok_or("no task")?;
            inner.queue.push_aside(0, a);
            inner.queue.push(b);
            // A task taken and not done: the drain cannot finish.
            let _taken = inner.queue.pop();
            tick(inner);
            assert!(inner.queue.draining());
            inner.jump(d - 300);
            tick(inner);
            assert!(inner.queue.draining(), "gave up early");
            inner.jump(301);
            tick(inner);
            assert!(!inner.queue.closed(), "never gave up");
            assert!(!inner.alone.closed.is_closed());
            assert_eq!(inner.alone.gave_up.load(Ordering::Acquire), 1);
            let rest = inner.alone.rest_ms.load(Ordering::Acquire);
            assert!((4 * d..4 * d + 1_200).contains(&rest), "{rest}");
            inner.jump(rest - 300);
            tick(inner);
            assert!(!inner.queue.closed(), "drained during the rest");
            inner.jump(301);
            tick(inner);
            assert!(inner.queue.draining(), "not tried again");
            assert!(
                inner.alone_health().detail.contains("1 drains gave up"),
                "{}",
                inner.alone_health().detail
            );
        }
        Ok(())
    }

    /// A drain that gave up after 1 s rests 4 s, not 4 times 1 s.
    #[test]
    fn test_the_rest_after_a_drain_is_at_least_4_s() -> R {
        let (_dir, engine) = inline("alone-rest-min", Duration::from_secs(1), 2)?;
        let inner = engine.inner();
        let a = inner.queue.try_pop().ok_or("no task")?;
        let b = inner.queue.try_pop().ok_or("no task")?;
        inner.queue.push_aside(0, a);
        inner.queue.push(b);
        let _taken = inner.queue.pop();
        tick(inner);
        inner.jump(1_001);
        tick(inner);
        assert!(!inner.queue.closed());
        inner.jump(REST_MIN_MS - 100);
        tick(inner);
        assert!(!inner.queue.closed(), "rested less than 4 s");
        Ok(())
    }

    /// A worker that has no slot in the file starts a suspect unmarked.
    #[test]
    fn test_a_worker_without_a_slot_starts_a_suspect_unmarked() -> R {
        let (_dir, engine) = inline("alone-no-slot", Duration::from_secs(60), 1)?;
        let inner = engine.inner();
        let mut t = inner.queue.try_pop().ok_or("no task")?;
        inner.alone_start(&mut t, &WorkerSlot::placed(9, NO_PLACE));
        assert!(!t.alone);
        assert_eq!(inner.alone.hold.held().0, 0);
        assert!(
            inner.alone_health().detail.contains(Why::NoSlot.text()),
            "{}",
            inner.alone_health().detail
        );
        Ok(())
    }

    /// shutdown takes the mark off and leaves the gate closed, so no task
    /// held back starts before the queue stops.
    #[test]
    fn test_shutdown_takes_the_mark_off_and_starts_nothing_held_back() -> R {
        let (dir, engine) = inline("alone-quit", Duration::from_secs(60), 2)?;
        let inner = engine.inner();
        let a = inner.queue.try_pop().ok_or("no task")?;
        inner.queue.push_aside(0, a);
        tick(inner);
        let (mut t, alone) = inner.queue.take_unless(|| false).ok_or("no suspect")?;
        assert!(alone);
        inner.alone_start(&mut t, &WorkerSlot::placed(0, 0));
        inner.slot_set(&t, &WorkerSlot::placed(0, 0));
        assert_ne!(inner.alone.hold.held().0, 0, "not marked");
        inner.alone_quit();
        assert_eq!(inner.alone.hold.held().0, 0);
        let Read::Found(f) = slots::read(dir.path()) else {
            return Err("no slot file".into());
        };
        assert!(f.slots.iter().flatten().all(|(r, _)| !r.alone));
        assert!(inner.queue.closed(), "the gate opened at shutdown");
        Ok(())
    }

    /// A suspect whose run ended is dropped before a drain: the gate does
    /// not close for nothing.
    #[test]
    fn test_a_drain_skips_a_suspect_whose_run_ended() -> R {
        let (_dir, engine) = inline("alone-stale", Duration::from_secs(60), 1)?;
        let inner = engine.inner();
        let t = inner.queue.try_pop().ok_or("no task")?;
        let run = t.run;
        engine.cancel(run)?;
        inner.queue.push_aside(0, t);
        tick(inner);
        assert_eq!(inner.queue.aside_len(), 0);
        assert!(!inner.queue.closed(), "drained for a run that ended");
        Ok(())
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`.

    use loom::{
        sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        },
        thread,
    };

    use super::*;

    const EMPTY: u8 = 0;
    const MARKED: u8 = 1;
    const UNMARKED: u8 = 2;

    fn held(token: u64) -> Held {
        Held {
            token,
            place: 0,
            run: RunId::from_bytes([1; 16]),
            step: 0,
        }
    }

    /// The suspect's handler returns while the hold runs out and a verdict
    /// fences it: exactly one of them ends the hold, and the slot the
    /// worker cleared is never written again, so a slot is never left
    /// marked `alone` after its handler returned.
    #[test]
    fn loom_the_hold_ends_once_and_a_cleared_slot_stays_clear() {
        loom::model(|| {
            let hold = Arc::new(Hold::new());
            let slot = Arc::new(AtomicU8::new(EMPTY));
            hold.begin(held(7), 1);
            hold.starting(7, |alone| {
                slot.store(if alone { MARKED } else { UNMARKED }, Ordering::Release);
            });
            assert_eq!(slot.load(Ordering::Acquire), MARKED);
            let cutters: Vec<_> = (0..2)
                .map(|_| {
                    let (hold, slot) = (Arc::clone(&hold), Arc::clone(&slot));
                    thread::spawn(move || hold.cut(7, |_| slot.store(UNMARKED, Ordering::Release)))
                })
                .collect();
            let returned = hold.returned(7, || slot.store(EMPTY, Ordering::Release));
            let ended = cutters
                .into_iter()
                .map(|c| c.join())
                .filter(|c| matches!(c, Ok(true)))
                .count()
                + usize::from(returned);
            assert_eq!(ended, 1);
            assert_eq!(slot.load(Ordering::Acquire), EMPTY);
            assert_eq!(hold.held().0, 0);
        });
    }

    /// The monitor reads the hold without its lock, then cuts the token it
    /// read: a suspect that returned and a next one that began meanwhile
    /// keep their hold, as a cut of an old token does nothing.
    #[test]
    fn loom_an_old_hold_running_out_never_ends_the_next() {
        loom::model(|| {
            let hold = Arc::new(Hold::new());
            hold.begin(held(1), 1);
            let h2 = Arc::clone(&hold);
            let worker = thread::spawn(move || {
                let _ = h2.returned(1, || {});
                h2.begin(held(2), 2);
            });
            let (token, _) = hold.held();
            let cut = token != 0 && hold.cut(token, |_| {});
            let _ = worker.join();
            if token == 1 {
                // Its cut ended hold 1 or nothing; hold 2 stands.
                assert_eq!(hold.held().0, 2);
            } else if token == 2 {
                assert!(cut);
                assert_eq!(hold.held().0, 0);
            }
        });
    }

    /// The monitor gives up a drain while the last task taken is done: the
    /// worker then takes either the suspect, alone, and the give-up does
    /// nothing, or the next task with the gate open, and the suspect stays
    /// aside. A suspect never starts beside a task taken.
    #[test]
    fn loom_a_drain_that_gives_up_never_starts_the_suspect_beside_a_task() {
        use super::super::queue::Queue;
        loom::model(|| {
            let q = Arc::new(Queue::new());
            q.push(1u8);
            assert_eq!(q.take_unless(|| false), Some((1, false)));
            q.push_aside(0, 9u8);
            q.push(2u8);
            assert!(q.drain());
            let q2 = Arc::clone(&q);
            let monitor = thread::spawn(move || q2.give_up());
            q.done();
            let got = q.take_unless(|| false);
            let gave_up = monitor.join().unwrap_or(false);
            match got {
                Some((9, true)) => {
                    assert!(!gave_up);
                    assert_eq!(q.aside_len(), 0);
                }
                other => {
                    assert_eq!(other, Some((2, false)));
                    assert!(gave_up);
                    assert_eq!(q.aside_len(), 1);
                }
            }
        });
    }

    /// The gate closes on the monitor and opens on a worker at the same
    /// time: the closed time read meanwhile is one the two left in some
    /// order, and an open before the close does nothing.
    #[test]
    fn loom_the_closed_time_follows_the_gate_in_either_order() {
        loom::model(|| {
            let c = Arc::new(Closed::new());
            let c2 = Arc::clone(&c);
            let monitor = thread::spawn(move || c2.close(10));
            let c3 = Arc::clone(&c);
            let worker = thread::spawn(move || c3.open(20));
            let seen = c.at(30);
            assert!([0, 20, 10].contains(&seen), "{seen}");
            let _ = monitor.join();
            let _ = worker.join();
            // Opened after it closed: 10 in all. Opened first: still closed
            // since 10.
            let end = c.at(30);
            assert_eq!(end, if c.is_closed() { 20 } else { 10 });
        });
    }

    /// An engine opens beside one whose worker is starting a suspect: the
    /// decision to mark and the start of the hold happen under the list's
    /// lock, which the opening engine takes to end the hold, so the hold
    /// never stands once both are in the list.
    #[test]
    fn loom_an_engine_that_opens_beside_another_ends_its_hold() {
        loom::model(|| {
            const A: usize = 1;
            const B: usize = 2;
            let list = Arc::new(Mutex::new(vec![Member {
                group: 0,
                key: A,
                core: (),
            }]));
            let hold = Arc::new(Hold::new());
            let (l2, h2) = (Arc::clone(&list), Arc::clone(&hold));
            let worker = thread::spawn(move || {
                let list = lock(&l2);
                if !shared(&list, 0, A) {
                    h2.begin(held(7), 1);
                }
            });
            {
                let mut list = lock(&list);
                let (token, _) = hold.held();
                if token != 0 {
                    let _ = hold.cut(token, |_| {});
                }
                list.push(Member {
                    group: 0,
                    key: B,
                    core: (),
                });
            }
            let _ = worker.join();
            assert_eq!(hold.held().0, 0);
        });
    }
}
