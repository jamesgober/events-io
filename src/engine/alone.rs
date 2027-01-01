//! Counting a step that kills the engine's own process (D-088).
//!
//! A local worker notes the step it runs in its slot of the slot file
//! ([`super::slots`]), with the time its handler or condition starts, and
//! clears it as soon as they return. The open after an unclean stop gives
//! each step still current in a slot a suspicion, and notes how far into
//! its run the death came. A step with two suspicions is a suspect. A
//! return, or progress (a checkpoint with new data, or a sub-task recorded
//! for the first time), takes all its suspicions away, in any life.
//!
//! Each life is a marking life or a free one, decided at the open from
//! what the last life left ([`super::rules::next_life`]); a life with no
//! suspect is free. In a free life suspects run at once and nothing is
//! counted. In a marking life suspects are held aside until this process
//! has lived longer than the last four that ended uncleanly, plus a tenth
//! and 2 s (the quiet wait, 10 s to 10 minutes, none after a clean stop of
//! a life at least 2 s longer than those four).
//! Nothing else is held back. Then the suspects whose last death came
//! early enough in their run for the window ([`super::rules::eligible`])
//! are marked one at a time, the least recently marked first: each goes
//! to the front of the queue, and the next free worker runs it beside the
//! others, its slot marked `alone`. The rest then start together,
//! unmarked. Whenever no mark is possible (an abandoned handler, another
//! counting engine in the process, a file that cannot be written), the
//! suspects run at once instead.
//!
//! Only a death while the mark is set is counted, at the next open, as a
//! `crashed` verdict through the fence path, so the poison limit
//! (`max_replacements`) applies as for any verdict; the app crashes before
//! a step's last progress are not counted again. The mark comes off when
//! the suspect's handler returns or panics, makes progress, is fenced by a
//! verdict, when its window (`crash_window`, counted from its handler's
//! start) ends, or when `shutdown` begins: it is cleared under the slot
//! lock the suspect's worker also takes for its clear, so a slot the
//! worker cleared is never set again. The next suspect is then marked,
//! and the first runs on unmarked.
//!
//! The slot lock and the header lock are leaf locks, each held for one
//! positioned write. Under `--cfg events_io_loom` the hold runs on loom's
//! primitives, for the models at the end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::sync::{
    Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[cfg(not(all(test, events_io_loom)))]
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, PoisonError, Weak},
};

use super::{
    Inner,
    ctx::Task,
    monitor::{self, ComponentHealth, Health, Stuck, Verdict, WorkerSlot},
    rules::{self, Cand},
    shard_of,
    slots::{self, LIVES, NO_PLACE, Read, Record, SUSPECT, SlotFile, Suspect},
};
use crate::{
    core::{FenceCtx, Shard, StepState},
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
/// How often the header is rewritten while local work is in flight.
pub(crate) const TICK_MS: u64 = rules::SAVE_MS;

/// The most slots a file has: workers past it note nothing.
pub(crate) const MAX_PLACES: usize = slots::MAX_SLOTS;

/// How long the quiet wait is after the open: none after a clean stop
/// that waives it ([`rules::waives_wait`]), else the longest of the last
/// unclean lives plus a tenth and 2 s, held to 10 s at least and 10
/// minutes at most.
pub(crate) fn quiet_need(lives: &[u64; LIVES], clean: bool) -> u64 {
    if clean {
        return 0;
    }
    let longest = lives.iter().copied().max().unwrap_or(0);
    longest
        .saturating_add(longest / 10)
        .saturating_add(rules::SAVED_SHORT_MS)
        .clamp(QUIET_MIN_MS, QUIET_MAX_MS)
}

/// What the last processes left, as the open read it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Past {
    /// Processes in a row that died while a suspect waited and none was
    /// marked.
    pub(crate) quiet_deaths: u32,
    /// The last four unclean lives, newest first.
    pub(crate) lives: [u64; LIVES],
    /// The last process stopped cleanly, and lived at least 2 s longer than
    /// the longest of the last unclean lives ([`rules::waives_wait`]).
    pub(crate) clean: bool,
}

/// Whether slot `r` shows an attempt that ran and has no recorded end in
/// the replayed `shards`, at an open of epoch `epoch` ([`rules::ran_unended`]).
pub(super) fn ran_unended(shards: &[Shard], r: &Record, epoch: u32) -> bool {
    let sh = &shards[shard_of(&r.run)];
    let Some(step) = sh
        .live
        .get(&r.run)
        .and_then(|run| run.steps.get(usize::from(r.step)))
    else {
        return false;
    };
    let run = sh.live.get(&r.run);
    let seen = rules::Seen {
        live: true,
        again: run.is_some_and(|run| run.ending.is_none() || run.is_compensation(r.step)),
        settled: matches!(
            step.state,
            StepState::Done { .. } | StepState::Skipped | StepState::Failed
        ),
        running: match step.state {
            StepState::Running { token } => Some(token.get()),
            _ => None,
        },
        newest: step.newest.get(),
    };
    rules::ran_unended(r.token, epoch, &seen)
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
/// before `after_recovery`; counts each step that held the mark when the
/// last process died, through the fence path, so the poison check is the
/// monitor's; decides whether this life marks; then rewrites the file with
/// `places` slots, its one flush, once those counts are durable. Never an
/// open error: a file that cannot be read or written turns counting off.
pub(crate) fn open_slots(
    dir: &Path,
    places: u32,
    shards: &mut [Shard],
    ledger: &Ledger,
    now: u64,
    marks: bool,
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
    let epoch = ledger.epoch();
    let judged = {
        let shards = &*shards;
        // The slot is the evidence that its attempt ran; the ledger says
        // only whether that attempt ended (`rules::ran_unended`).
        let current = |r: &Record| ran_unended(shards, r, epoch);
        let live = |run: RunId| shards[shard_of(&run)].live.contains_key(&run);
        slots::judge(found.as_ref(), slots::boot(), current, live)
    };
    let file = match SlotFile::create(dir, places, &judged, false) {
        Ok(f) => f,
        Err(e) => {
            return Opened::off(format!(
                "counting is off: the slot file cannot be written: {e}"
            ));
        }
    };
    let mut stuck = Vec::new();
    let mut last = None;
    // These fences are app crashes: the epoch is this open's, and nothing
    // else was recorded since it began.
    for sh in shards.iter_mut() {
        sh.fences = FenceCtx {
            epoch: ledger.epoch(),
            fresh: true,
        };
    }
    for r in &judged.counted {
        if !ran_unended(shards, r, epoch) {
            continue;
        }
        let sh = &mut shards[shard_of(&r.run)];
        let token = Token::from_u64(r.token);
        let Some(run) = sh.live.get(&r.run) else {
            continue;
        };
        let end = monitor::poison_end(run, r.step);
        let why = monitor::letter_reason(monitor::poison(run, r.step, Verdict::Crashed), end);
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
            end,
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
    for sh in shards.iter_mut() {
        sh.fences = FenceCtx::default();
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
    // A life marks if one is not owed free and a suspect is left, and
    // never in the inline runner, which has no window.
    let suspects = table.iter().any(|(_, _, s)| s.suspicions >= SUSPECT);
    file.set_marking(marks && rules::marks(judged.next, suspects));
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

/// The suspect that holds the mark, its slot marked `alone`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) token: u64,
    pub(crate) place: u32,
    pub(crate) run: RunId,
    pub(crate) step: u16,
    /// When its handler started (0: not yet), for its slot.
    pub(crate) start: u64,
}

/// The hold of the suspect that holds the mark, and the slot lock: the
/// suspect's worker and the monitor write its slot under it, so its end and
/// the suspect's return are ordered and only one of them ends the hold.
pub(crate) struct Hold {
    /// The slot lock, and the suspect while it holds the mark.
    held: Mutex<Option<Held>>,
    /// The token held (0: none) and when its handler started (0: not
    /// yet), for the monitor to look at without the lock.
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

    /// A worker took the marked suspect: its window starts with its
    /// handler ([`starting`](Self::starting)).
    pub(crate) fn begin(&self, h: Held) {
        *lock(&self.held) = Some(h);
        self.since.store(0, Ordering::Release);
        self.token.store(h.token, Ordering::Release);
    }

    /// The token held (0: none), and when its handler started (0: not
    /// yet).
    pub(crate) fn held(&self) -> (u64, u64) {
        let token = self.token.load(Ordering::Acquire);
        (token, self.since.load(Ordering::Acquire))
    }

    /// Before the condition or handler, at `now`: `write(alone)` writes the
    /// slot under the lock, marked `alone` only while the hold lasts, whose
    /// window starts now.
    pub(crate) fn starting(&self, token: u64, now: u64, write: impl FnOnce(bool)) {
        let mut h = lock(&self.held);
        let marked = match h.as_mut() {
            Some(x) if x.token == token => {
                x.start = now;
                true
            }
            _ => false,
        };
        if marked {
            self.since.store(now.max(1), Ordering::Release);
        }
        write(marked);
    }

    /// An at-most-once suspect's effect record is being flushed: `clear`
    /// zeroes the slot under the lock. The hold lasts, but its window
    /// stands still until [`starting`](Self::starting) writes the slot
    /// again before the handler, and an end of the hold in the meantime
    /// writes nothing to the slot.
    pub(crate) fn pause(&self, token: u64, clear: impl FnOnce()) {
        let mut h = lock(&self.held);
        if let Some(x) = h.as_mut().filter(|x| x.token == token) {
            x.start = 0;
            self.since.store(0, Ordering::Release);
        }
        clear();
    }

    /// The handler returned: `clear` zeroes the slot under the lock. True
    /// if this ended the hold, so the suspect returned while marked.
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

    /// The window ended, the suspect made progress, a verdict fenced it,
    /// another engine opened, `shutdown` began, or it ended without running
    /// its handler: `rewrite` writes its slot without the mark, under the
    /// lock, if it still holds it. True if this ended the hold.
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

/// An engine in the process-wide list of the engines that count: `key` is
/// its core's address, `group` the process's (one group per test in the
/// tests, which run side by side in one process).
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
static COUNTING: crate::locks::Mutex<Vec<Member<Weak<Inner>>>> =
    crate::locks::Mutex::new(Vec::new());

fn counting() -> crate::locks::MutexGuard<'static, Vec<Member<Weak<Inner>>>> {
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

/// Why a suspect starts without the `alone` mark, or loses it.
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
    /// It made progress, and is a suspect no more.
    Progress,
}

impl Why {
    fn text(self) -> &'static str {
        match self {
            Self::Abandoned => "abandoned handlers still run (their count is in the workers part)",
            Self::Shared => "counting is held back while another engine in this process counts",
            Self::Off => "counting is off",
            Self::NoSlot => "its worker has no slot in the slot file",
            Self::Stopping => "the engine is shutting down",
            Self::Progress => "it made progress",
        }
    }
}

/// What the suspect a worker took is doing, for health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Marked,
    /// Its window ended; it runs on unmarked.
    RanOut,
    /// Started without the mark.
    Unmarked(Why),
    /// Lost the mark before its window ended.
    Lost(Why),
}

/// Why a hold ends before its suspect returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cut {
    /// The window ended.
    RanOut,
    /// A verdict fenced the suspect.
    Fenced,
    /// The suspect made progress.
    Progress,
    /// Another engine opened in this process.
    Shared,
    /// `shutdown` began.
    Stopping,
}

/// A suspect that runs without the mark although its last death came too
/// late for the window: health names it while it runs.
#[derive(Debug, Clone)]
struct Late {
    token: u64,
    run: RunId,
    step: u16,
    name: String,
    age_ms: u64,
}

#[derive(Debug, Clone)]
struct Shown {
    token: u64,
    pipeline: Arc<str>,
    step: Box<str>,
    phase: Phase,
}

/// An engine's part in counting: the slot file of a durable engine, the
/// suspect table, the hold and the quiet wait.
pub(crate) struct Alone {
    /// None for a memory engine, an engine in standby mode, a custom store,
    /// or a file that could not be read.
    pub(crate) file: Option<SlotFile>,
    /// What health says when nothing is counted, or what the open found.
    note: Option<String>,
    /// Whether suspects are held aside: a marking life, before its marks
    /// are over, with a suspect in the table that could be marked in it.
    /// One load per local task.
    any: AtomicBool,
    /// Whether the table has any entry, so that a return or progress looks
    /// it up: one load per local task while it has none.
    entries: AtomicBool,
    /// The suspect table: each step's suspicions and its entry's index in
    /// the file. A leaf lock.
    table: Mutex<HashMap<(RunId, u16), (Suspect, usize)>>,
    pub(crate) hold: Hold,
    /// How long a marked suspect's window lasts (`Builder::crash_window`).
    window_ms: u64,
    /// This open's number, and whether this life marks.
    open: u64,
    marking: bool,
    /// False for the inline runner, whose lives mark no one.
    marks: bool,
    /// The suspect moved to the front of the queue with the mark, until a
    /// worker takes it (0: none).
    reserved: AtomicU64,
    /// What the time lived must pass before a suspect is marked.
    need_ms: u64,
    /// The time lived passed `need_ms`: later suspects do not wait.
    released: AtomicBool,
    /// When the header is next rewritten; 0 while no local work is in
    /// flight.
    tick_at: AtomicU64,
    /// When each suspect was first held aside in this process. A leaf lock.
    waiting: Mutex<HashMap<(RunId, u16), u64>>,
    /// Which slots of the file workers hold. A leaf lock.
    places: Mutex<Vec<bool>>,
    shown: Mutex<Option<Shown>>,
    /// The suspects that started unmarked because no mark was possible,
    /// and why, for health.
    unmarked: Mutex<Option<String>>,
    /// The suspects that run unmarked, their last death too late for the
    /// window, for health. A leaf lock.
    late: Mutex<Vec<Late>>,
    /// Whether `late` has any, so a return looks only then.
    any_late: AtomicBool,
    past: Past,
    /// Its group in the list of counting engines, taken on the thread
    /// that opened it.
    group: u64,
}

impl Alone {
    /// An engine that counts nothing: `note` says why.
    pub(crate) fn off(note: &str, window_ms: u64) -> Self {
        Self::new(
            None,
            Some(note.to_owned()),
            &[],
            Past::default(),
            window_ms,
            true,
        )
    }

    /// An engine with `file`, the table as the open wrote it, and what the
    /// open found.
    pub(crate) fn new(
        file: Option<SlotFile>,
        note: Option<String>,
        table: &[(RunId, u16, Suspect)],
        past: Past,
        window_ms: u64,
        marks: bool,
    ) -> Self {
        let places = file.as_ref().map_or(0, |f| f.slots() as usize);
        let open = file.as_ref().map_or(0, SlotFile::open);
        let marking = file.as_ref().is_some_and(SlotFile::marking);
        let table: HashMap<(RunId, u16), (Suspect, usize)> = table
            .iter()
            .enumerate()
            .map(|(i, (run, step, s))| ((*run, *step), (*s, i)))
            .collect();
        // Decided once, from every suspect in the table, whether its step
        // runs now, waits for a retry or is not due yet: when none could be
        // marked in this life, a quiet wait would protect no mark, so there
        // is none, and suspects run at once, unmarked.
        let any = marking
            && table.iter().any(|((run, step), (s, _))| {
                let c = Cand {
                    run: *run,
                    step: *step,
                    suspicions: s.suspicions,
                    since: s.since,
                    age_ms: s.age_ms,
                    marked: s.marked,
                };
                rules::eligible(&c, window_ms, open)
            });
        let entries = file.is_some() && !table.is_empty();
        Self {
            file,
            note,
            any: AtomicBool::new(any),
            entries: AtomicBool::new(entries),
            table: Mutex::new(table),
            hold: Hold::new(),
            window_ms,
            open,
            marking,
            marks,
            reserved: AtomicU64::new(0),
            need_ms: quiet_need(&past.lives, past.clean),
            released: AtomicBool::new(false),
            tick_at: AtomicU64::new(0),
            waiting: Mutex::new(HashMap::new()),
            places: Mutex::new(vec![false; places]),
            shown: Mutex::new(None),
            unmarked: Mutex::new(None),
            late: Mutex::new(Vec::new()),
            any_late: AtomicBool::new(false),
            past,
            group: group(),
        }
    }

    /// Whether suspects are held aside now.
    pub(crate) fn any(&self) -> bool {
        self.any.load(Ordering::Relaxed)
    }

    /// Where `step` of `run` goes among the suspects held aside, if it is
    /// one: in the order they became suspects (the mark's own order is
    /// decided when one is marked).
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
        if let Some(f) = &self.file {
            f.set_waiting(true);
        }
    }

    /// The suspicions of `step` of `run`, for the tests.
    #[cfg(all(test, not(events_io_loom)))]
    pub(crate) fn suspicions(&self, run: RunId, step: u16) -> u16 {
        lock(&self.table)
            .get(&(run, step))
            .map_or(0, |(s, _)| s.suspicions)
    }

    /// A step returned or made progress: it is not the cause, and loses
    /// all its suspicions (no flush).
    fn clear_suspect(&self, run: RunId, step: u16) {
        if !self.entries.load(Ordering::Relaxed) {
            return;
        }
        let mut t = lock(&self.table);
        if let Some((_, index)) = t.remove(&(run, step)) {
            if let Some(f) = &self.file {
                f.drop_entry(index);
            }
            self.entries.store(!t.is_empty(), Ordering::Relaxed);
        }
    }

    /// How far into its run the last death of `step` of `run` came, if it
    /// is a suspect and that was too late for the window.
    fn too_late(&self, run: RunId, step: u16) -> Option<u64> {
        if !self.entries.load(Ordering::Relaxed) {
            return None;
        }
        let t = lock(&self.table);
        let (s, _) = t.get(&(run, step))?;
        (s.suspicions >= SUSPECT && !rules::in_window(s.age_ms, self.window_ms)).then_some(s.age_ms)
    }

    /// What health says of a suspect whose last death, `age_ms` into its
    /// run, came too late for the window.
    fn late_text(&self, age_ms: u64) -> String {
        format!(
            "its last death came about {} s into its run, later than a window of {} s counts (crash_window less 2 s), so its crashes are not counted; a larger crash_window would count them",
            age_ms.saturating_add(500) / 1_000,
            self.window_ms.div_ceil(1_000)
        )
    }

    /// A suspect got the mark in open `open`: its entry says so (no flush).
    fn note_marked(&self, run: RunId, step: u16) {
        let mut t = lock(&self.table);
        if let Some((s, index)) = t.get_mut(&(run, step)) {
            s.marked = self.open;
            if let Some(f) = &self.file {
                f.put_entry(*index, run, step, *s);
            }
        }
    }

    /// The suspects held aside as the mark's order sees them, with their
    /// tokens.
    fn cands(&self, aside: &[(RunId, u16, u64)]) -> Vec<(Cand, u64)> {
        let t = lock(&self.table);
        aside
            .iter()
            .filter_map(|(run, step, token)| {
                let (s, _) = t.get(&(*run, *step))?;
                Some((
                    Cand {
                        run: *run,
                        step: *step,
                        suspicions: s.suspicions,
                        since: s.since,
                        age_ms: s.age_ms,
                        marked: s.marked,
                    },
                    *token,
                ))
            })
            .collect()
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
                    o.mon.wake.poke();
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
    /// the header notes whether a suspect still waits, and a marked
    /// suspect loses its mark before anything waits, so a kill while the
    /// handlers finish is not counted.
    pub(crate) fn alone_quit(&self) {
        let key = self.key();
        let mut list = counting();
        list.retain(|m| m.key != key);
        if let Some(f) = &self.alone.file {
            f.set_waiting(self.suspect_waits());
        }
        self.alone.reserved.store(0, Ordering::Release);
        let (held, _) = self.alone.hold.held();
        if held != 0 {
            self.alone_cut(held, Cut::Stopping);
        }
    }

    /// Whether a suspect waits: held aside, or given the mark and not yet
    /// started.
    fn suspect_waits(&self) -> bool {
        self.queue.aside_len() > 0 || self.alone.reserved.load(Ordering::Acquire) != 0
    }

    /// Writes the worker's slot before `task`'s condition or handler
    /// starts, with the time it starts.
    pub(crate) fn slot_set(&self, task: &Task, worker: &WorkerSlot) {
        let Some(f) = &self.alone.file else {
            return;
        };
        let start = self.raw();
        let r = Record {
            run: task.run,
            step: task.step,
            token: task.token.get(),
            alone: false,
            start,
        };
        if task.alone {
            self.alone.hold.starting(r.token, start, |alone| {
                f.set(worker.place, &Record { alone, ..r });
            });
            // The monitor plans the window's end.
            self.mon.wake.poke();
        } else {
            f.set(worker.place, &r);
            // A suspect too late for the window: health names it while it
            // runs, in any life.
            if let Some(age_ms) = self.alone.too_late(task.run, task.step) {
                let step = task
                    .spec
                    .steps
                    .get(usize::from(task.step))
                    .map_or("", |s| &*s.name);
                let mut late = lock(&self.alone.late);
                late.retain(|l| l.token != r.token);
                late.push(Late {
                    token: r.token,
                    run: task.run,
                    step: task.step,
                    name: format!("{}/{step}", task.spec.name),
                    age_ms,
                });
                self.alone.any_late.store(true, Ordering::Release);
            }
        }
    }

    /// Clears the worker's slot as soon as `task`'s condition or handler
    /// returns: the step loses its suspicions. A suspect that returns
    /// while marked ends the hold, and the next is marked.
    pub(crate) fn slot_clear(&self, task: &Task, worker: &WorkerSlot) {
        let Some(f) = &self.alone.file else {
            return;
        };
        let ended = task.alone
            && self
                .alone
                .hold
                .returned(task.token.get(), || f.clear(worker.place));
        if !task.alone {
            f.clear(worker.place);
        }
        if self.alone.any_late.load(Ordering::Acquire) {
            let mut late = lock(&self.alone.late);
            late.retain(|l| l.token != task.token.get());
            self.alone
                .any_late
                .store(!late.is_empty(), Ordering::Release);
        }
        self.alone.clear_suspect(task.run, task.step);
        if ended {
            self.mon.wake.poke();
        }
    }

    /// Zeroes the worker's slot while at-most-once `task`'s effect record
    /// is flushed, between its condition and its handler: a death in that
    /// wait gives no suspicion and counts nothing. The step keeps its
    /// suspicions, and a marked suspect its mark, with its window standing
    /// still; [`slot_set`](Self::slot_set) writes the slot again before the
    /// handler, and the window starts then.
    pub(crate) fn slot_pause(&self, task: &Task, worker: &WorkerSlot) {
        let Some(f) = &self.alone.file else {
            return;
        };
        if task.alone {
            self.alone
                .hold
                .pause(task.token.get(), || f.clear(worker.place));
        } else {
            f.clear(worker.place);
        }
    }

    /// `task` made progress: a checkpoint with new data, or a sub-task
    /// recorded for the first time. The step loses its suspicions, and a
    /// marked suspect its mark, so the next is marked.
    pub(crate) fn alone_progress(&self, task: &Task) {
        self.alone.clear_suspect(task.run, task.step);
        if task.alone {
            self.alone_cut(task.token.get(), Cut::Progress);
        }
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

    /// Why no suspect can be marked now, by any worker, if none can.
    fn mark_blocked(&self) -> Option<Why> {
        if !self.running() {
            return Some(Why::Stopping);
        }
        let shared = shared(&counting(), self.alone.group, self.key());
        self.unmarked_why(None, shared)
    }

    /// A worker took `task`, the suspect given the mark: it runs marked,
    /// its window starting with its handler, unless it cannot be ([`Why`]).
    /// Then it runs unmarked and stays a suspect. The decision and the
    /// start of the hold are made under the list of counting engines'
    /// lock, which an engine opening beside this one takes to end it.
    pub(crate) fn alone_start(&self, task: &mut Task, worker: &WorkerSlot) {
        let token = task.token.get();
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
                self.alone.hold.begin(Held {
                    token,
                    place: worker.place,
                    run: task.run,
                    step: task.step,
                    start: 0,
                });
            }
            why
        };
        task.alone = why.is_none();
        let _ = self
            .alone
            .reserved
            .compare_exchange(token, 0, Ordering::AcqRel, Ordering::Acquire);
        if why.is_none() {
            self.alone.note_marked(task.run, task.step);
            if let Some(f) = &self.alone.file {
                f.set_marked();
            }
        }
        let step = task
            .spec
            .steps
            .get(usize::from(task.step))
            .map_or_else(Box::default, |s| Box::from(&*s.name));
        *lock(&self.alone.shown) = Some(Shown {
            token,
            pipeline: Arc::clone(&task.spec.name),
            step,
            phase: why.map_or(Phase::Marked, Phase::Unmarked),
        });
        // The monitor plans the window, or marks the next.
        self.mon.wake.poke();
    }

    /// A suspect's task is over, whether its handler ran or not.
    pub(crate) fn alone_finish(&self, task: &Task) {
        let token = task.token.get();
        if task.alone && self.alone.hold.cut(token, |_| {}) {
            self.mon.wake.poke();
        }
        let _ = self
            .alone
            .reserved
            .compare_exchange(token, 0, Ordering::AcqRel, Ordering::Acquire);
        let mut shown = lock(&self.alone.shown);
        if shown.as_ref().is_some_and(|s| s.token == token) {
            *shown = None;
        }
    }

    /// Ends the hold of the suspect under `token`, if it still holds the
    /// mark: its slot loses the `alone` mark, and the next may be marked.
    pub(crate) fn alone_cut(&self, token: u64, why: Cut) {
        let Some(f) = &self.alone.file else {
            return;
        };
        // A slot is written only once the handler started.
        let cut = self.alone.hold.cut(token, |h| {
            if h.start != 0 {
                f.set(
                    h.place,
                    &Record {
                        run: h.run,
                        step: h.step,
                        token: h.token,
                        alone: false,
                        start: h.start,
                    },
                );
            }
        });
        if !cut {
            return;
        }
        {
            let mut shown = lock(&self.alone.shown);
            if let Some(s) = shown.as_mut().filter(|s| s.token == token) {
                match why {
                    Cut::RanOut => s.phase = Phase::RanOut,
                    Cut::Progress => s.phase = Phase::Lost(Why::Progress),
                    Cut::Shared => s.phase = Phase::Lost(Why::Shared),
                    Cut::Stopping => s.phase = Phase::Lost(Why::Stopping),
                    Cut::Fenced => *shown = None,
                }
            }
        }
        self.mon.wake.poke();
    }

    /// The run `run` ended: its suspects held aside go to the workers,
    /// which find them over and record them as any queued task that was
    /// not run.
    pub(crate) fn alone_run_ended(&self, run: RunId) {
        if self.alone.file.is_none() || self.queue.aside_len() == 0 {
            return;
        }
        self.queue.release_aside(|t| t.run == run);
        lock(&self.alone.waiting).retain(|(r, _), _| *r != run);
        if let Some(f) = &self.alone.file {
            f.set_waiting(self.suspect_waits());
        }
        self.mon.wake.poke();
    }

    /// Hands the suspects held aside whose step no longer runs under their
    /// token (their run ended, or a verdict fenced them) to the workers.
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
        self.queue.release_aside(|t| stale.contains(&t.token.get()));
        let left: Vec<(RunId, u16)> = self.queue.aside_keys(|t| (t.run, t.step));
        lock(&self.alone.waiting).retain(|k, _| left.contains(k));
    }

    /// The marks of this life are over: the suspects held aside start
    /// together, unmarked, and later ones run at once. `why` says why no
    /// mark is possible, if that is why.
    fn marks_over(&self, why: Option<Why>) {
        if let Some(why) = why {
            let names = self.queue.aside_keys(|t| {
                let step = t
                    .spec
                    .steps
                    .get(usize::from(t.step))
                    .map_or("", |s| &*s.name);
                format!("{}/{step}", t.spec.name)
            });
            if let Some(first) = names.first() {
                let more = match names.len() - 1 {
                    0 => String::new(),
                    n => format!(" and {n} more suspects"),
                };
                *lock(&self.alone.unmarked) = Some(format!(
                    "{first}{more} started without the alone mark: {}",
                    why.text()
                ));
            }
        }
        self.alone.any.store(false, Ordering::Relaxed);
        self.queue.release_aside(|_| true);
        lock(&self.alone.waiting).clear();
    }

    /// The suspect held aside that is marked next, by its token, if one is
    /// eligible.
    fn next_marked(&self) -> Option<u64> {
        let aside = self.queue.aside_keys(|t| (t.run, t.step, t.token.get()));
        let cands = self.alone.cands(&aside);
        let c: Vec<Cand> = cands.iter().map(|(c, _)| *c).collect();
        rules::next_marked(&c, self.alone.window_ms, self.alone.open).map(|i| cands[i].1)
    }

    /// The monitor's part, at each wake-up: ends a window that ran out,
    /// rewrites the header about once a second while local work is in
    /// flight (at once when it starts after an idle time), and in a marking
    /// life, once the quiet wait is over, gives the mark to the next
    /// eligible suspect whenever none holds it, or starts the rest once
    /// none is left. Suspects run at once whenever no mark is possible.
    /// Returns when to look again, on the judging clock `now`.
    pub(crate) fn alone_tick(&self, now: u64) -> Option<u64> {
        let f = self.alone.file.as_ref()?;
        let raw = self.raw();
        let mut due = u64::MAX;
        let (held, since) = self.alone.hold.held();
        if held != 0 && since != 0 {
            let until = since.saturating_add(self.alone.window_ms);
            if raw >= until {
                self.alone_cut(held, Cut::RanOut);
            } else {
                due = until;
            }
        }
        if !self.running() {
            return (due != u64::MAX).then(|| now.saturating_add(due.saturating_sub(raw)));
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
        } else {
            self.alone.tick_at.store(0, Ordering::Release);
        }
        if self.queue.aside_len() > 0 {
            self.prune_aside();
        }
        if self.queue.aside_len() > 0 {
            if let Some(why) = self.mark_blocked() {
                self.marks_over(Some(why));
            } else if let Some(left) = self.quiet_left(raw) {
                due = due.min(raw.saturating_add(left));
            } else if self.alone.hold.held().0 == 0
                && self.alone.reserved.load(Ordering::Acquire) == 0
            {
                match self.next_marked() {
                    Some(token) => {
                        self.alone.reserved.store(token, Ordering::Release);
                        let moved = self
                            .queue
                            .promote(|t| t.token.get() == token, |t| t.alone = true);
                        if !moved {
                            self.alone.reserved.store(0, Ordering::Release);
                        }
                    }
                    None => self.marks_over(None),
                }
            }
        }
        f.set_waiting(self.suspect_waits());
        (due != u64::MAX).then(|| now.saturating_add(due.saturating_sub(raw)))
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
    /// header about once a second, and once the quiet wait is over the next
    /// suspect held aside, given the mark if one is eligible and a mark is
    /// possible, else unmarked. It ends no window early.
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
        if self.queue.aside_len() == 0 {
            return None;
        }
        let mark = self.mark_blocked().is_none();
        if mark && self.quiet_left(raw).is_some() {
            return None;
        }
        let next = if mark { self.next_marked() } else { None };
        let mut t = match next {
            Some(token) => self.queue.take_aside_where(|t| t.token.get() == token)?,
            None => self.queue.take_aside()?,
        };
        t.alone = next.is_some();
        if t.alone {
            self.alone.reserved.store(t.token.get(), Ordering::Release);
        }
        f.set_waiting(self.suspect_waits());
        Some(t)
    }

    /// Writes `stopped` at shutdown: nothing still running is counted.
    pub(crate) fn alone_stop(&self) {
        if let Some(f) = &self.alone.file {
            f.stop(self.raw());
        }
    }

    /// The `local alone` health part: `Ok` while no suspect waits or holds
    /// the mark, `Slow` otherwise, naming the step, how long it has waited
    /// and why.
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
                Phase::Marked => {
                    let (_, since) = self.alone.hold.held();
                    let left = if since == 0 {
                        self.alone.window_ms
                    } else {
                        since
                            .saturating_add(self.alone.window_ms)
                            .saturating_sub(raw)
                    };
                    format!(
                        "{name} holds the alone mark: {} s left of its window",
                        left.div_ceil(1_000)
                    )
                }
                Phase::RanOut => {
                    format!("{name} runs on without the alone mark: its window ended")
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
                None => "for the suspect that holds the alone mark".to_owned(),
            };
            let mut line = format!("{first} has waited {waited} s {why}");
            if let Some(age_ms) = self.alone.too_late(run, step) {
                line.push_str("; it will start without the alone mark: ");
                line.push_str(&self.alone.late_text(age_ms));
            } else if let Some(w) = self.unmarked_why(None, shared) {
                line.push_str("; it will start without the alone mark: ");
                line.push_str(w.text());
            }
            parts.push(line);
            if waiting > 1 {
                parts.push(format!("{} more suspects wait", waiting - 1));
            }
        }
        if self.alone.any_late.load(Ordering::Acquire) {
            // While it runs: one no longer current under its token is gone.
            // The shards are looked at outside the leaf lock.
            let all: Vec<Late> = lock(&self.alone.late).clone();
            let gone: Vec<u64> = all
                .iter()
                .filter(|l| {
                    !self
                        .shard(&l.run)
                        .live
                        .get(&l.run)
                        .and_then(|r| r.steps.get(usize::from(l.step)))
                        .is_some_and(|s| {
                            s.state
                                == StepState::Running {
                                    token: Token::from_u64(l.token),
                                }
                        })
                })
                .map(|l| l.token)
                .collect();
            if !gone.is_empty() {
                let mut late = lock(&self.alone.late);
                late.retain(|l| !gone.contains(&l.token));
                self.alone
                    .any_late
                    .store(!late.is_empty(), Ordering::Release);
            }
            for l in all.iter().filter(|l| !gone.contains(&l.token)) {
                parts.push(format!(
                    "{} runs without the alone mark: {}",
                    l.name,
                    self.alone.late_text(l.age_ms)
                ));
            }
        }
        let slow = !parts.is_empty();
        if !slow {
            parts.push("no suspect waits or holds the alone mark".to_owned());
        }
        if let Some(line) = lock(&self.alone.unmarked).clone() {
            parts.push(line);
        }
        if !self.alone.marks && self.alone.entries.load(Ordering::Relaxed) {
            parts.push(
                "the inline runner marks no suspect: suspects run at once, and a crash is not counted"
                    .to_owned(),
            );
        } else if !self.alone.marking && self.alone.entries.load(Ordering::Relaxed) {
            parts.push("this life marks no suspect: suspects run at once".to_owned());
        }
        if shared {
            parts.push(Why::Shared.text().to_owned());
        }
        if self.alone.past.quiet_deaths > 0 {
            // The inline runner's header stands still while a step runs, so
            // the age it saved says nothing of how long the process lived.
            let after = if self.alone.marks {
                format!(
                    ", after about {} s",
                    self.alone.past.lives[0].div_ceil(1_000)
                )
            } else {
                String::new()
            };
            parts.push(format!(
                "the process ended {} times in a row{after}, with no suspect marked, and nothing was counted",
                self.alone.past.quiet_deaths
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

    /// An inline engine on a directory with `n` runs emitted and their
    /// tasks queued, in a marking life with the quiet wait over.
    fn inline(
        tag: &str,
        window: Duration,
        n: usize,
    ) -> Result<(TempDir, Engine), Box<dyn std::error::Error>> {
        let dir = TempDir::new(tag);
        let engine = Engine::builder()
            .inline()
            .inline_marks()
            .dir(dir.path())
            .crash_window(window)
            .build()?;
        engine.handler("h", |_| Ok(()))?;
        engine.pipeline(Pipeline::new("p").on("go").step(Step::new("h")))?;
        for _ in 0..n {
            engine.emit("go", b"")?;
        }
        engine.inner().alone.released.store(true, Ordering::Release);
        Ok((dir, engine))
    }

    /// Makes `t` a suspect whose last death came `age_ms` into its run, and
    /// holds it aside.
    fn aside(inner: &Inner, t: Task, age_ms: u64) {
        let mut s = Suspect::first(1);
        s.suspicions = SUSPECT;
        s.age_ms = age_ms;
        {
            let mut table = lock(&inner.alone.table);
            let at = table.len();
            table.insert((t.run, t.step), (s, at));
        }
        inner.alone.entries.store(true, Ordering::Relaxed);
        inner.queue.push_aside(0, t);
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

    /// The eligible suspects are marked one at a time: each goes to the
    /// front of the queue with the mark, the next only when the hold of
    /// the one before ends, at the end of its window here; one whose death
    /// came too late for the window is not marked, and starts with the
    /// rest once the marks are over.
    #[test]
    fn test_suspects_are_marked_one_at_a_time_and_the_rest_start_together() -> R {
        let (_dir, engine) = inline("alone-order", Duration::from_secs(10), 3)?;
        let inner = engine.inner();
        let (a, b, c) = (
            inner.queue.try_pop().ok_or("no task")?,
            inner.queue.try_pop().ok_or("no task")?,
            inner.queue.try_pop().ok_or("no task")?,
        );
        let (ra, rb, rc) = (a.run, b.run, c.run);
        aside(inner, a, 0);
        // Too late for a window of 10 s: 8 s at most.
        aside(inner, b, 8_001);
        aside(inner, c, 8_000);
        tick(inner);
        let mut first = inner.queue.try_pop().ok_or("none marked")?;
        assert!(first.alone);
        assert!(inner.queue.try_pop().is_none(), "two at once");
        inner.alone_start(&mut first, &WorkerSlot::placed(0, 0));
        inner.slot_set(&first, &WorkerSlot::placed(0, 0));
        tick(inner);
        assert!(inner.queue.try_pop().is_none(), "marked during a hold");
        inner.jump(10_001);
        tick(inner);
        assert_eq!(inner.alone.hold.held().0, 0, "the window did not end");
        tick(inner);
        let mut second = inner.queue.try_pop().ok_or("no second")?;
        assert!(second.alone);
        let mut both = [first.run, second.run];
        both.sort();
        let mut want = [ra, rc];
        want.sort();
        assert_eq!(both, want);
        inner.alone_start(&mut second, &WorkerSlot::placed(0, 0));
        inner.slot_set(&second, &WorkerSlot::placed(0, 0));
        // It returns: the hold ends, and the last one starts unmarked.
        inner.slot_clear(&second, &WorkerSlot::placed(0, 0));
        tick(inner);
        let rest = inner.queue.try_pop().ok_or("the rest did not start")?;
        assert_eq!(rest.run, rb);
        assert!(!rest.alone);
        assert!(!inner.alone.any());
        Ok(())
    }

    /// When no mark is possible, suspects held aside start at once, before
    /// the quiet wait is over.
    #[test]
    fn test_suspects_start_at_once_when_no_mark_is_possible() -> R {
        let (_dir, engine) = inline("alone-no-mark", Duration::from_secs(10), 1)?;
        let inner = engine.inner();
        inner.alone.released.store(false, Ordering::Release);
        let a = inner.queue.try_pop().ok_or("no task")?;
        aside(inner, a, 0);
        tick(inner);
        assert!(
            inner.queue.try_pop().is_none(),
            "the quiet wait was skipped"
        );
        inner.pretend_abandoned();
        tick(inner);
        let t = inner.queue.try_pop().ok_or("still aside")?;
        assert!(!t.alone);
        inner.pretend_returned();
        Ok(())
    }

    /// A marked suspect whose task ends before its handler starts (its
    /// step no longer runs under its token) gives up the mark, and the
    /// next suspect is marked.
    #[test]
    fn test_a_marked_suspect_that_never_starts_gives_up_the_mark() -> R {
        let (_dir, engine) = inline("alone-never-starts", Duration::from_secs(60), 2)?;
        let inner = engine.inner();
        let a = inner.queue.try_pop().ok_or("no task")?;
        let b = inner.queue.try_pop().ok_or("no task")?;
        aside(inner, a, 0);
        aside(inner, b, 0);
        tick(inner);
        let mut first = inner.queue.try_pop().ok_or("none marked")?;
        inner.alone_start(&mut first, &WorkerSlot::placed(0, 0));
        assert!(first.alone);
        assert_ne!(inner.alone.hold.held().0, 0);
        // No handler ran.
        inner.alone_finish(&first);
        assert_eq!(inner.alone.hold.held().0, 0, "the mark was kept");
        tick(inner);
        let second = inner.queue.try_pop().ok_or("the next was not marked")?;
        assert!(second.alone);
        assert_ne!(second.run, first.run);
        Ok(())
    }

    /// The window starts with the handler of the suspect that holds the
    /// mark, by its token: another task's start leaves it unstarted and
    /// writes its slot unmarked.
    #[test]
    fn test_only_the_marked_suspects_start_starts_the_window() {
        let hold = Hold::new();
        hold.begin(Held {
            token: 7,
            place: 0,
            run: RunId::from_bytes([1; 16]),
            step: 0,
            start: 0,
        });
        let mut wrote = None;
        hold.starting(8, 500, |alone| wrote = Some(alone));
        assert_eq!(wrote, Some(false));
        assert_eq!(hold.held(), (7, 0));
        hold.starting(7, 900, |alone| wrote = Some(alone));
        assert_eq!(wrote, Some(true));
        assert_eq!(hold.held(), (7, 900));
    }

    /// While an at-most-once suspect's effect record is flushed its slot is
    /// cleared and its window stands still, the hold kept: the window
    /// starts again with its handler, and an end of the hold in the wait
    /// finds no start, so it writes nothing to the slot.
    #[test]
    fn test_the_effect_records_wait_keeps_the_hold_and_stops_the_window() {
        let held = |hold: &Hold| {
            hold.begin(Held {
                token: 7,
                place: 0,
                run: RunId::from_bytes([1; 16]),
                step: 0,
                start: 0,
            });
            hold.starting(7, 500, |_| {});
        };
        let hold = Hold::new();
        held(&hold);
        let mut cleared = false;
        hold.pause(7, || cleared = true);
        assert!(cleared);
        assert_eq!(hold.held(), (7, 0));
        let mut wrote = None;
        hold.starting(7, 900, |alone| wrote = Some(alone));
        assert_eq!(wrote, Some(true));
        assert_eq!(hold.held(), (7, 900));

        let hold = Hold::new();
        held(&hold);
        hold.pause(7, || {});
        let mut start = None;
        assert!(hold.cut(7, |h| start = Some(h.start)));
        assert_eq!(start, Some(0));
        hold.starting(7, 900, |alone| wrote = Some(alone));
        assert_eq!(wrote, Some(false));
        assert_eq!(hold.held(), (0, 0));

        // Another task's wait leaves the hold as it was.
        let hold = Hold::new();
        held(&hold);
        cleared = false;
        hold.pause(8, || cleared = true);
        assert!(cleared);
        assert_eq!(hold.held(), (7, 500));
    }

    /// Health names a suspect too late for the window only while its step
    /// still runs under its token: one whose slot was never cleared (its
    /// handler abandoned after a verdict, say) is dropped at the next look.
    #[test]
    fn test_health_drops_a_late_suspect_no_longer_current() -> R {
        let (_dir, engine) = inline("alone-late-gone", Duration::from_secs(10), 1)?;
        let inner = engine.inner();
        let t = inner.queue.try_pop().ok_or("no task")?;
        {
            let mut s = Suspect::first(1);
            s.suspicions = SUSPECT;
            s.age_ms = 12_000;
            lock(&inner.alone.table).insert((t.run, t.step), (s, 0));
            inner.alone.entries.store(true, Ordering::Relaxed);
        }
        inner.slot_set(&t, &WorkerSlot::placed(0, 0));
        let named =
            |h: &ComponentHealth| h.detail.matches("p/h runs without the alone mark").count();
        assert_eq!(named(&inner.alone_health()), 1);
        lock(&inner.alone.late).push(Late {
            token: t.token.get() + 1,
            run: t.run,
            step: t.step,
            name: "p/h".to_owned(),
            age_ms: 12_000,
        });
        let h = inner.alone_health();
        assert_eq!(named(&h), 1, "{}", h.detail);
        assert_eq!(lock(&inner.alone.late).len(), 1);
        // Its handler returns: the list lets it go at once, so a process
        // whose health nobody reads keeps no entry for a step that ended.
        inner.slot_clear(&t, &WorkerSlot::placed(0, 0));
        assert!(lock(&inner.alone.late).is_empty());
        assert!(!inner.alone.any_late.load(Ordering::Acquire));
        Ok(())
    }

    /// A suspect given the mark and not yet taken by a worker still waits:
    /// the header says so, with nobody held aside.
    #[test]
    fn test_a_suspect_marked_and_not_yet_started_counts_as_waiting() -> R {
        let (dir, engine) = inline("alone-reserved", Duration::from_secs(60), 1)?;
        let inner = engine.inner();
        let a = inner.queue.try_pop().ok_or("no task")?;
        aside(inner, a, 0);
        tick(inner);
        assert_eq!(inner.queue.aside_len(), 0);
        assert_ne!(inner.alone.reserved.load(Ordering::Acquire), 0);
        let Read::Found(f) = slots::read(dir.path()) else {
            return Err("no slot file".into());
        };
        assert!(f.header.waiting, "{:?}", f.header);
        Ok(())
    }

    /// Once the marks of a marking life are over, a suspect whose task is
    /// readied later in the same life is queued at once, unmarked, and not
    /// held aside.
    #[test]
    fn test_a_later_suspect_runs_at_once_after_the_marks_are_over() -> R {
        let dir = TempDir::new("alone-later");
        let engine = Engine::builder()
            .inline()
            .inline_marks()
            .dir(dir.path())
            .build()?;
        engine.handler("a", |_| Ok(()))?;
        engine.handler("b", |_| Ok(()))?;
        engine.pipeline(
            Pipeline::new("p")
                .on("go")
                .step(Step::new("a"))
                .step(Step::new("b").after(["a"])),
        )?;
        let inner = engine.inner();
        inner.alone.released.store(true, Ordering::Release);
        let r = engine.emit("go", b"")?.runs[0];
        let first = inner.queue.try_pop().ok_or("no task")?;
        engine.emit("go", b"")?;
        let other = inner.queue.try_pop().ok_or("no task")?;
        // A marking life with a suspect whose death came too late for the
        // window: the marks are over at the first look.
        inner.alone.any.store(true, Ordering::Relaxed);
        aside(inner, other, 60_000);
        tick(inner);
        assert!(!inner.queue.try_pop().ok_or("still aside")?.alone);
        // Step b of the first run is a suspect, readied now.
        {
            let mut s = Suspect::first(1);
            s.suspicions = SUSPECT;
            let mut table = lock(&inner.alone.table);
            let at = table.len();
            table.insert((r, 1), (s, at));
        }
        inner.run_inline(&first);
        let later = inner
            .queue
            .try_pop()
            .ok_or("the later suspect was held aside")?;
        assert_eq!((later.run, later.step, later.alone), (r, 1, false));
        assert_eq!(inner.queue.aside_len(), 0);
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

    /// shutdown takes the mark off, and the header says a suspect waits.
    #[test]
    fn test_shutdown_takes_the_mark_off_and_notes_a_waiting_suspect() -> R {
        let (dir, engine) = inline("alone-quit", Duration::from_secs(60), 2)?;
        let inner = engine.inner();
        let a = inner.queue.try_pop().ok_or("no task")?;
        let b = inner.queue.try_pop().ok_or("no task")?;
        aside(inner, a, 0);
        aside(inner, b, 0);
        tick(inner);
        let mut t = inner.queue.try_pop().ok_or("no suspect")?;
        assert!(t.alone);
        inner.alone_start(&mut t, &WorkerSlot::placed(0, 0));
        inner.slot_set(&t, &WorkerSlot::placed(0, 0));
        assert_ne!(inner.alone.hold.held().0, 0, "not marked");
        inner.alone_quit();
        assert_eq!(inner.alone.hold.held().0, 0);
        let Read::Found(f) = slots::read(dir.path()) else {
            return Err("no slot file".into());
        };
        assert!(f.slots.iter().flatten().all(|(r, _)| !r.alone));
        assert!(f.header.marked);
        assert!(f.header.waiting);
        Ok(())
    }

    /// A suspect whose run ended goes to a worker, which finds it over and
    /// records it as not run: it is not dropped, and not marked.
    #[test]
    fn test_a_suspect_whose_run_ended_goes_to_a_worker() -> R {
        let (_dir, engine) = inline("alone-stale", Duration::from_secs(60), 2)?;
        let inner = engine.inner();
        let t = inner.queue.try_pop().ok_or("no task")?;
        let u = inner.queue.try_pop().ok_or("no task")?;
        let run = t.run;
        aside(inner, t, 0);
        aside(inner, u, 0);
        engine.cancel(run)?;
        assert_eq!(inner.queue.aside_len(), 1);
        let got = inner.queue.try_pop().ok_or("dropped")?;
        assert_eq!(got.run, run);
        assert!(!got.alone);
        Ok(())
    }

    /// The window is a second at least, whatever the builder was given.
    #[test]
    fn test_the_window_is_one_second_at_least() -> R {
        let (_dir, engine) = inline("alone-window-floor", Duration::ZERO, 0)?;
        assert_eq!(engine.inner().alone.window_ms, 1_000);
        Ok(())
    }

    /// A suspect held aside whose step stopped running under its token by
    /// another way than a cancel (another step ended its run, say) goes to
    /// a worker at the monitor's next look, unmarked, and the other is
    /// marked.
    #[test]
    fn test_a_stale_suspect_goes_to_a_worker_at_the_next_look() -> R {
        let (_dir, engine) = inline("alone-pruned", Duration::from_secs(60), 2)?;
        let inner = engine.inner();
        let t = inner.queue.try_pop().ok_or("no task")?;
        let u = inner.queue.try_pop().ok_or("no task")?;
        let (run, other) = (t.run, u.run);
        aside(inner, t, 0);
        aside(inner, u, 0);
        inner.shard(&run).live.remove(&run);
        tick(inner);
        let mut got: Vec<(RunId, bool)> = Vec::new();
        while let Some(x) = inner.queue.try_pop() {
            got.push((x.run, x.alone));
        }
        got.sort();
        let mut want = vec![(run, false), (other, true)];
        want.sort();
        assert_eq!(got, want);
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
            start: 0,
        }
    }

    /// The suspect's handler returns while its window ends and a verdict
    /// fences it: exactly one of them ends the hold, and the slot the
    /// worker cleared is never written again, so a slot is never left
    /// marked `alone` after its handler returned.
    #[test]
    fn loom_the_hold_ends_once_and_a_cleared_slot_stays_clear() {
        loom::model(|| {
            let hold = Arc::new(Hold::new());
            let slot = Arc::new(AtomicU8::new(EMPTY));
            hold.begin(held(7));
            hold.starting(7, 5, |alone| {
                slot.store(if alone { MARKED } else { UNMARKED }, Ordering::Release);
            });
            assert_eq!(slot.load(Ordering::Acquire), MARKED);
            assert_eq!(hold.held(), (7, 5));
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

    /// A worker writes the slot of the marked suspect as its handler starts
    /// while the monitor cuts the hold: the slot ends unmarked either way,
    /// marked only if the start came first and the cut then rewrote it.
    #[test]
    fn loom_a_cut_while_the_handler_starts_leaves_the_slot_unmarked() {
        loom::model(|| {
            let hold = Arc::new(Hold::new());
            let slot = Arc::new(AtomicU8::new(EMPTY));
            hold.begin(held(7));
            let (h2, s2) = (Arc::clone(&hold), Arc::clone(&slot));
            let monitor =
                thread::spawn(move || h2.cut(7, |_| s2.store(UNMARKED, Ordering::Release)));
            hold.starting(7, 5, |alone| {
                slot.store(if alone { MARKED } else { UNMARKED }, Ordering::Release);
            });
            let cut = monitor.join().unwrap_or(false);
            assert!(cut);
            assert_eq!(slot.load(Ordering::Acquire), UNMARKED);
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
            hold.begin(held(1));
            let h2 = Arc::clone(&hold);
            let worker = thread::spawn(move || {
                let _ = h2.returned(1, || {});
                h2.begin(held(2));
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

    /// The monitor moves a suspect to the front while a worker takes tasks
    /// and the queue stops: the suspect is taken once or stays aside to be
    /// dropped with the queue, never lost while it runs.
    #[test]
    fn loom_a_suspect_moved_to_the_front_is_taken_once() {
        use super::super::queue::Queue;
        loom::model(|| {
            let q = Arc::new(Queue::new());
            q.push_aside(0, 9u8);
            q.push(1u8);
            let q2 = Arc::clone(&q);
            let monitor = thread::spawn(move || q2.promote(|t| *t == 9, |_| {}));
            let a = q.try_pop();
            let b = q.try_pop();
            let moved = monitor.join().unwrap_or(false);
            let c = q.try_pop();
            let got: Vec<u8> = [a, b, c].into_iter().flatten().collect();
            assert!(moved);
            assert_eq!(got.iter().filter(|t| **t == 9).count(), 1);
            assert_eq!(got.iter().filter(|t| **t == 1).count(), 1);
            assert_eq!(q.aside_len(), 0);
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
                    h2.begin(held(7));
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
