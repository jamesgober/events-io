//! Counting a step that kills the engine's own process (D-088).
//!
//! A local worker notes the step it runs in its slot of the slot file
//! ([`super::slots`]) before the handler starts, and clears it as soon as
//! the handler returns. The open after an unclean stop gives each step still
//! current in a slot a suspicion. A step with two suspicions or more is a
//! suspect: it is held aside until this process has lived, with no suspect
//! running alone, longer than the last process that died (the quiet wait,
//! 10 s to 10 minutes); then the workers stop taking other tasks, the ones
//! running return, and the suspect runs alone, its slot marked `alone` if
//! no abandoned handler still runs. Only a death while that mark is set is
//! counted, at the next open, as a `crashed` verdict through the fence path,
//! so the poison limit (`max_replacements`) applies as for any verdict.
//!
//! Other local handlers start again when the suspect's handler returns or
//! panics, when a verdict fences it, or when `alone_hold` passes: then the
//! monitor clears the mark, under the slot lock the suspect's worker also
//! takes for its clear, so a slot the worker cleared is never set again.
//!
//! The slot lock and the header lock are leaf locks, each held for one
//! positioned write. Under `--cfg events_io_loom` the hold and the clock it
//! stops run on loom's primitives, for the models at the end of this file.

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
    sync::{Arc, PoisonError},
};

use super::{
    Inner,
    ctx::Task,
    monitor::{self, ComponentHealth, Health, Stuck, Verdict, WorkerSlot},
    shard_of,
    slots::{self, NO_PLACE, Read, Record, SUSPECT, SlotFile, Suspect},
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

/// The most slots a file has: workers past it note nothing.
pub(crate) const MAX_PLACES: usize = 4096;

/// What the open found in the slot file and did about it.
pub(crate) struct Opened {
    pub(crate) file: Option<SlotFile>,
    pub(crate) note: Option<String>,
    pub(crate) table: Vec<(RunId, u16, Suspect)>,
    /// (quiet deaths, the last process's time lived)
    pub(crate) found: (u32, u64),
    /// The steps counted, for the snapshot's recent fences.
    pub(crate) stuck: Vec<Stuck>,
}

impl Opened {
    fn off(note: String) -> Self {
        Self {
            file: None,
            note: Some(note),
            table: Vec::new(),
            found: (0, 0),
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
        found: (judged.quiet_deaths, judged.last_lived_ms),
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

    /// Before the handler: `write(alone)` writes the slot under the lock,
    /// marked `alone` only while the hold lasts.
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

    /// The hold ran out, a verdict fenced the suspect, or it ended without
    /// running its handler: `rewrite` writes its slot without the mark,
    /// under the lock, if it still holds the others. True if this ended the
    /// hold.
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

struct LivedState {
    /// Time lived before `since`.
    base: u64,
    /// When the clock last started again; `None` while a suspect runs
    /// alone.
    since: Option<u64>,
}

/// How long this process has lived with no suspect running alone: it stops
/// while one holds the others, so a step that kills the process a minute
/// into its alone run does not make every later quiet wait a minute longer.
pub(crate) struct Lived(Mutex<LivedState>);

impl Lived {
    pub(crate) fn new(now: u64) -> Self {
        Self(Mutex::new(LivedState {
            base: 0,
            since: Some(now),
        }))
    }

    /// The time lived at `now`.
    pub(crate) fn at(&self, now: u64) -> u64 {
        let l = lock(&self.0);
        l.base
            .saturating_add(l.since.map_or(0, |s| now.saturating_sub(s)))
    }

    /// A suspect starts alone.
    pub(crate) fn pause(&self, now: u64) {
        let mut l = lock(&self.0);
        if let Some(s) = l.since.take() {
            l.base = l.base.saturating_add(now.saturating_sub(s));
        }
    }

    /// The hold ended.
    pub(crate) fn resume(&self, now: u64) {
        let mut l = lock(&self.0);
        if l.since.is_none() {
            l.since = Some(now);
        }
    }
}

/// What the suspect a worker took is doing, for health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Alone,
    /// The hold ran out; it runs on with the others.
    RanOut,
    /// Started without the mark: abandoned handlers still ran.
    Unmarked,
}

#[derive(Debug, Clone)]
struct Shown {
    token: u64,
    pipeline: Arc<str>,
    step: Box<str>,
    phase: Phase,
}

/// An engine's alone state: the slot file of a durable engine, the suspect
/// table, the hold and the quiet wait.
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
    pub(crate) lived: Lived,
    /// How long a suspect holds the others at most (`Builder::alone_hold`).
    hold_ms: u64,
    /// What `lived` must pass before a suspect starts alone.
    need_ms: u64,
    /// `lived` passed `need_ms`: later suspects do not wait.
    released: AtomicBool,
    /// When the header is next rewritten; 0 while no local work is in
    /// flight.
    tick_at: AtomicU64,
    /// When the last hold ended (0: never).
    reopened_at: AtomicU64,
    /// Which slots of the file workers hold. A leaf lock.
    places: Mutex<Vec<bool>>,
    shown: Mutex<Option<Shown>>,
    quiet_deaths: u32,
    last_lived_ms: u64,
}

impl Alone {
    /// An engine that counts nothing: `note` says why.
    pub(crate) fn off(note: &str, hold_ms: u64, now: u64) -> Self {
        Self::new(None, Some(note.to_owned()), &[], (0, 0), hold_ms, now)
    }

    /// An engine with `file`, the table as the open wrote it, and what the
    /// open found: `(quiet deaths, last process's time lived)`.
    pub(crate) fn new(
        file: Option<SlotFile>,
        note: Option<String>,
        table: &[(RunId, u16, Suspect)],
        found: (u32, u64),
        hold_ms: u64,
        now: u64,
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
            lived: Lived::new(now),
            hold_ms,
            need_ms: found.1.clamp(QUIET_MIN_MS, QUIET_MAX_MS),
            released: AtomicBool::new(false),
            tick_at: AtomicU64::new(0),
            reopened_at: AtomicU64::new(0),
            places: Mutex::new(vec![false; places]),
            shown: Mutex::new(None),
            quiet_deaths: found.0,
            last_lived_ms: found.1,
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

    /// The quiet wait is over, for the power cut tests: their recoveries
    /// run to idle, and a step that was in flight at two cuts waits for it.
    #[cfg(all(test, outage, not(events_io_loom)))]
    pub(crate) fn pass_quiet(&self) {
        self.alone.released.store(true, Ordering::Release);
    }

    /// Writes the worker's slot before `task`'s handler starts.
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

    /// Clears the worker's slot as soon as `task`'s handler returns. A
    /// suspect that returns while it ran alone ends the hold and loses its
    /// suspicions.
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

    /// A worker took `task`, a suspect, from the queue: it runs alone, its
    /// slot marked so, unless an abandoned handler still runs (which may be
    /// what ends the process) or the worker has no slot. Then it starts
    /// unmarked and stays a suspect, and the others start again at once.
    pub(crate) fn alone_start(&self, task: &mut Task, worker: &WorkerSlot) {
        let raw = self.raw();
        let marked = self
            .alone
            .file
            .as_ref()
            .is_some_and(|f| worker.place < f.slots())
            && self.zombies() == 0;
        let step = task
            .spec
            .steps
            .get(usize::from(task.step))
            .map_or_else(Box::default, |s| Box::from(&*s.name));
        *lock(&self.alone.shown) = Some(Shown {
            token: task.token.get(),
            pipeline: Arc::clone(&task.spec.name),
            step,
            phase: if marked {
                Phase::Alone
            } else {
                Phase::Unmarked
            },
        });
        if marked {
            task.alone = true;
            self.alone.lived.pause(raw);
            self.alone.hold.begin(
                Held {
                    token: task.token.get(),
                    place: worker.place,
                    run: task.run,
                    step: task.step,
                },
                raw,
            );
            // The monitor plans the hold's end.
            self.mon.wake.poke();
        } else {
            self.alone.reopened_at.store(raw, Ordering::Release);
            self.queue.reopen();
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
    /// the others: its slot loses the `alone` mark. For the hold running out
    /// (`ran_out`) and for a verdict that fences it.
    pub(crate) fn alone_cut(&self, token: u64, ran_out: bool) {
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
                if ran_out {
                    s.phase = Phase::RanOut;
                } else {
                    *shown = None;
                }
            }
        }
        self.alone_ended();
    }

    /// The hold ended: the clock of the quiet wait runs again, and so do the
    /// other local handlers.
    fn alone_ended(&self) {
        let raw = self.raw();
        self.alone.lived.resume(raw);
        self.alone.reopened_at.store(raw, Ordering::Release);
        self.queue.reopen();
    }

    /// The monitor's part, at each wake-up: ends a hold that ran out,
    /// rewrites the header about once a second while local work is in
    /// flight (at once when it starts after an idle time), and once the
    /// quiet wait is over starts the next suspect, a second after the last
    /// hold ended. Returns when to look again, on the judging clock `now`.
    pub(crate) fn alone_tick(&self, now: u64) -> Option<u64> {
        let f = self.alone.file.as_ref()?;
        let raw = self.raw();
        let mut due = u64::MAX;
        let (held, since) = self.alone.hold.held();
        if held != 0 {
            let until = since.saturating_add(self.alone.hold_ms);
            if raw >= until {
                self.alone_cut(held, true);
            } else {
                due = until;
            }
        }
        if self.queue.busy() {
            let at = self.alone.tick_at.load(Ordering::Acquire);
            let at = if at == 0 || raw >= at {
                f.tick(self.alone.lived.at(raw));
                let next = raw.saturating_add(TICK_MS);
                self.alone.tick_at.store(next, Ordering::Release);
                next
            } else {
                at
            };
            due = due.min(at);
            if self.queue.aside_len() > 0 {
                if let Some(left) = self.quiet_left(raw) {
                    due = due.min(raw.saturating_add(left));
                } else if self.alone.hold.held().0 == 0 {
                    let reopened = self.alone.reopened_at.load(Ordering::Acquire);
                    let after = reopened.saturating_add(TICK_MS);
                    if reopened == 0 || raw >= after {
                        self.queue.drain();
                    } else {
                        due = due.min(after);
                    }
                }
            }
        } else {
            self.alone.tick_at.store(0, Ordering::Release);
        }
        (due != u64::MAX).then(|| now.saturating_add(due.saturating_sub(raw)))
    }

    /// How long the quiet wait has left at `raw`, or `None` once it is over
    /// (for good: later suspects in this process do not wait).
    fn quiet_left(&self, raw: u64) -> Option<u64> {
        if self.alone.released.load(Ordering::Acquire) {
            return None;
        }
        let lived = self.alone.lived.at(raw);
        if lived > self.alone.need_ms {
            self.alone.released.store(true, Ordering::Release);
            return None;
        }
        Some(self.alone.need_ms - lived + 1)
    }

    /// The inline runner's part, between steps (it has no monitor): the
    /// header about once a second, and the first suspect held aside once
    /// the quiet wait is over.
    pub(crate) fn alone_inline(&self) -> Option<Task> {
        let f = self.alone.file.as_ref()?;
        let raw = self.raw();
        let at = self.alone.tick_at.load(Ordering::Acquire);
        if at == 0 || raw >= at {
            f.tick(self.alone.lived.at(raw));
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
            f.stop(self.alone.lived.at(self.raw()));
        }
    }

    /// The `local alone` health part: `Ok` while no suspect waits or runs,
    /// `Slow` otherwise, naming the step and what it is doing.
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
        if let Some(s) = &shown {
            let name = format!("{}/{}", s.pipeline, s.step);
            parts.push(match s.phase {
                Phase::Alone => {
                    let (_, since) = self.alone.hold.held();
                    let left = since
                        .saturating_add(self.alone.hold_ms)
                        .saturating_sub(raw);
                    format!(
                        "{name} runs alone: {} s left of alone_hold",
                        left.div_ceil(1_000)
                    )
                }
                Phase::RanOut => {
                    format!("{name} runs on with the others: alone_hold ran out")
                }
                Phase::Unmarked => format!(
                    "{name} started without the alone mark: abandoned handlers still run (their count is in the workers part)"
                ),
            });
        }
        if waiting > 0 {
            let first = self
                .queue
                .peek_aside(|t| {
                    let step = t
                        .spec
                        .steps
                        .get(usize::from(t.step))
                        .map_or("", |s| &*s.name);
                    format!("{}/{step}", t.spec.name)
                })
                .unwrap_or_default();
            parts.push(match self.quiet_left(raw) {
                Some(left) => format!(
                    "{first} waits for the quiet time: {} s left",
                    left.div_ceil(1_000)
                ),
                None if shown.is_some() => format!("{first} waits for it to return"),
                None => format!("{first} waits for the other local handlers to return"),
            });
            if waiting > 1 {
                parts.push(format!("{} more suspects wait", waiting - 1));
            }
        }
        let slow = !parts.is_empty();
        if !slow {
            parts.push("no suspect waits or runs".to_owned());
        }
        if self.alone.quiet_deaths > 0 {
            parts.push(format!(
                "the process ended {} times in a row, after about {} s, with no suspect running alone, and nothing was counted",
                self.alone.quiet_deaths,
                self.alone.last_lived_ms.div_ceil(1_000)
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

    /// The monitor starts a suspect only once the time lived passes the
    /// quiet bound, read while another suspect's alone run stops the clock:
    /// a suspect never starts alone before the bound, and other tasks keep
    /// starting meanwhile. Past the bound with nothing in flight, the
    /// suspect may start first.
    #[test]
    fn loom_no_suspect_starts_alone_before_the_quiet_bound() {
        use super::super::queue::Queue;
        loom::model(|| {
            const NEED: u64 = 20;
            let lived = Arc::new(Lived::new(0));
            let q = Arc::new(Queue::new());
            q.push_aside(0, 9u8);
            q.push(1u8);
            // An earlier suspect ran alone from 10 to 25.
            let l2 = Arc::clone(&lived);
            let earlier = thread::spawn(move || {
                l2.pause(10);
                l2.resume(25);
            });
            let (q2, l3) = (Arc::clone(&q), Arc::clone(&lived));
            let monitor = thread::spawn(move || {
                let past = l3.at(30) > NEED;
                if past {
                    q2.drain();
                }
                past
            });
            match q.take_unless(|| false) {
                // The suspect first: the monitor drained with nothing in
                // flight, which it does only past the bound.
                Some((9, true)) => {
                    q.done();
                    q.reopen();
                    assert!(monitor.join().unwrap_or(false));
                    assert_eq!(q.take_unless(|| false), Some((1, false)));
                }
                // The other task first, whatever the monitor decides.
                first => {
                    assert_eq!(first, Some((1, false)));
                    q.done();
                    let past = monitor.join().unwrap_or(false);
                    if past {
                        assert_eq!(q.take_unless(|| false), Some((9, true)));
                    } else {
                        assert_eq!(q.aside_len(), 1);
                    }
                }
            }
            let _ = earlier.join();
        });
    }

    /// The quiet wait's clock stops while a suspect runs alone and starts
    /// again after: read at any moment it says the time lived with no
    /// suspect alone, never more.
    #[test]
    fn loom_the_quiet_wait_clock_stops_while_a_suspect_runs_alone() {
        loom::model(|| {
            let lived = Arc::new(Lived::new(0));
            let l2 = Arc::clone(&lived);
            let suspect = thread::spawn(move || {
                l2.pause(10);
                // A second pause, as from a suspect started again at once,
                // stops nothing more.
                l2.pause(15);
                l2.resume(20);
                l2.resume(25);
            });
            let seen = lived.at(30);
            assert!([30, 10, 20].contains(&seen), "{seen}");
            let _ = suspect.join();
            assert_eq!(lived.at(30), 20);
        });
    }
}
