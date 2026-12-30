//! A model of lives, suspects, marks and windows that drives the decisions
//! of counting (D-088) through the same pure functions the engine calls
//! ([`super::rules`], [`super::alone::quiet_need`]): what the next life
//! is, which suspect is marked next, whether a death counts, the poison
//! check. Ages and times are modelled, not measured: a life ends at an age
//! the scenario draws, or when a step that crashes reaches its age.
//!
//! The random numbers are those of Python's `random` module (the Mersenne
//! Twister, seeded the same way), so a scenario run here with seed `k`
//! draws what the same scenario draws in Python with `random.seed(k)`.
//! `print_the_lives_model_tables` prints, for each scenario, how often
//! each step finished or was dead-lettered and in which life and at which
//! death, for 0.7.1 (`old`, nothing counted) and these rules (`code`).

use std::sync::Arc;

use super::{
    SHARDS,
    alone::{self, quiet_need},
    rules::{self, Cand, Ended, Next},
    shard_of,
    slots::{LIVES, Record},
};
use crate::{
    Policy,
    core::{Event, Shard},
    id::{EventId, RunId, Token},
    ledger::entry::Entry,
    pipeline::{Pipeline, Step},
};

// ------------------------------------------------------------ random

/// The Mersenne Twister as Python's `random` module runs it.
struct Mt {
    s: [u32; 624],
    i: usize,
}

impl Mt {
    fn init(seed: u32) -> Self {
        let mut s = [0u32; 624];
        s[0] = seed;
        for i in 1..624 {
            s[i] = 1_812_433_253u32
                .wrapping_mul(s[i - 1] ^ (s[i - 1] >> 30))
                .wrapping_add(i as u32);
        }
        Self { s, i: 624 }
    }

    /// `random.seed(k)` for a whole number `k`.
    fn seeded(k: u64) -> Self {
        let mut key: Vec<u32> = Vec::new();
        let mut n = k;
        while n > 0 {
            key.push(n as u32);
            n >>= 32;
        }
        if key.is_empty() {
            key.push(0);
        }
        let mut m = Self::init(19_650_218);
        let (mut i, mut j) = (1usize, 0usize);
        for _ in 0..624.max(key.len()) {
            let p = m.s[i - 1] ^ (m.s[i - 1] >> 30);
            m.s[i] = (m.s[i] ^ p.wrapping_mul(1_664_525))
                .wrapping_add(key[j])
                .wrapping_add(j as u32);
            i += 1;
            j += 1;
            if i >= 624 {
                m.s[0] = m.s[623];
                i = 1;
            }
            if j >= key.len() {
                j = 0;
            }
        }
        for _ in 0..623 {
            let p = m.s[i - 1] ^ (m.s[i - 1] >> 30);
            m.s[i] = (m.s[i] ^ p.wrapping_mul(1_566_083_941)).wrapping_sub(i as u32);
            i += 1;
            if i >= 624 {
                m.s[0] = m.s[623];
                i = 1;
            }
        }
        m.s[0] = 0x8000_0000;
        m
    }

    fn next_u32(&mut self) -> u32 {
        if self.i >= 624 {
            for k in 0..624 {
                let y = (self.s[k] & 0x8000_0000) | (self.s[(k + 1) % 624] & 0x7fff_ffff);
                let mag = if y & 1 == 1 { 0x9908_b0df } else { 0 };
                self.s[k] = self.s[(k + 397) % 624] ^ (y >> 1) ^ mag;
            }
            self.i = 0;
        }
        let mut y = self.s[self.i];
        self.i += 1;
        y ^= y >> 11;
        y ^= (y << 7) & 0x9d2c_5680;
        y ^= (y << 15) & 0xefc6_0000;
        y ^ (y >> 18)
    }

    /// `random.random()`.
    fn random(&mut self) -> f64 {
        let a = f64::from(self.next_u32() >> 5);
        let b = f64::from(self.next_u32() >> 6);
        (a * 67_108_864.0 + b) * (1.0 / 9_007_199_254_740_992.0)
    }

    /// `random.uniform(a, b)`.
    fn uniform(&mut self, a: f64, b: f64) -> f64 {
        a + (b - a) * self.random()
    }

    /// `random.expovariate(1 / mean)`.
    fn expo(&mut self, mean: f64) -> f64 {
        -(1.0 - self.random()).ln() / (1.0 / mean)
    }
}

// ------------------------------------------------------------ the model

const INF: f64 = 1e12;
/// How long a check that opens the directory lives, in s.
const CHECK: f64 = 0.2;
/// The window, `crash_window`'s default.
const WINDOW_MS: u64 = 10_000;
/// `max_replacements`'s default.
const MAX: u32 = 3;

/// At which age a step ends the process in a life, drawn when the life
/// starts.
#[derive(Debug, Clone, Copy)]
enum Crash {
    Never,
    At(f64),
    /// Between the two ages.
    Uniform(f64, f64),
    /// At the age, with this chance.
    Maybe(f64, f64),
}

impl Crash {
    fn draw(self, rng: &mut Mt) -> Option<f64> {
        match self {
            Self::Never => None,
            Self::At(a) => Some(a),
            Self::Uniform(a, b) => Some(rng.uniform(a, b)),
            Self::Maybe(p, a) => (rng.random() < p).then_some(a),
        }
    }
}

/// How a life ends if no step ends it first: its age, and whether cleanly.
#[derive(Debug, Clone, Copy)]
enum End {
    Never,
    Clean(f64),
    /// 60 s and 5 s in turn, uncleanly.
    Alternate,
    /// Between 1 and 90 s, cleanly half the time.
    Deploys,
    /// Random kills with this mean gap.
    Kills(f64),
    /// A check that opens the directory and stops cleanly 0.2 s later
    /// before every start, then a life that dies at the first age, or with
    /// the chance at the second.
    Checked(f64, f64, f64),
    /// A check before every start, then random kills with this mean gap.
    CheckedKills(f64),
}

impl End {
    fn draw(self, i: usize, rng: &mut Mt) -> (f64, bool) {
        match self {
            Self::Never => (INF, false),
            Self::Clean(a) => (a, true),
            Self::Alternate => (if i % 2 == 0 { 60.0 } else { 5.0 }, false),
            Self::Deploys => {
                let age = rng.uniform(1.0, 90.0);
                (age, rng.random() < 0.5)
            }
            Self::Kills(mean) => (rng.expo(mean), false),
            Self::Checked(..) | Self::CheckedKills(_) if i % 2 == 0 => (CHECK, true),
            Self::Checked(die, p, long) => (if rng.random() < p { long } else { die }, false),
            Self::CheckedKills(mean) => (rng.expo(mean), false),
        }
    }

    /// Whether life `i` is a check.
    fn check(self, i: usize) -> bool {
        matches!(self, Self::Checked(..) | Self::CheckedKills(_)) && i % 2 == 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Live,
    Done,
    Dead,
}

#[derive(Debug, Clone)]
struct St {
    name: &'static str,
    /// The work it needs, in s.
    work: f64,
    crash: Crash,
    suspicions: u16,
    /// Its last death's age, in s.
    last: f64,
    /// Its counted deaths.
    counted: u32,
    state: State,
    /// The life it was last marked in (1 for the first); 0 if never.
    marked: u64,
    /// When it ended: the life and the deaths so far.
    at: Option<(usize, usize)>,
}

fn st(name: &'static str, work: f64, crash: Crash) -> St {
    St {
        name,
        work,
        crash,
        suspicions: 2,
        last: 0.0,
        counted: 0,
        state: State::Live,
        marked: 0,
        at: None,
    }
}

fn late(mut s: St, last: f64) -> St {
    s.last = last;
    s
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    /// 0.7.1: nothing is marked or counted.
    Old,
    /// These rules, through the engine's functions.
    Code,
    /// These rules, but a death leaves a trace only if the dying step's
    /// `TaskStarted` reached the disk: the earlier draft of the open's
    /// check (PROCESS-CRASHES.md section 5.1).
    Draft,
}

/// Where the disk stopped before a death, drawn from a generator of its
/// own, so the draws of the scenario are those of the Python model
/// whatever these are. The records a life wrote land up to that point and
/// none after it.
#[derive(Debug, Clone, Copy)]
struct Land {
    /// The chance that the disk holds the start of every step in flight.
    /// Otherwise it stopped just before the latest of them, and holds
    /// nothing written after it.
    start: f64,
    /// When it holds them, the chance that it holds everything; otherwise
    /// it stopped [`Land::LATE`] before the death, and a step that returned
    /// after that runs again: its slot was cleared before its result was
    /// recorded, so the death leaves it no suspicion.
    result: f64,
}

impl Land {
    /// Everything lands, as the Python model assumes.
    const ALL: Self = Self {
        start: 1.0,
        result: 1.0,
    };
    /// How close to a death a result may be lost, in s.
    const LATE: f64 = 0.05;
}

/// The ledger as the disk holds it: one run of one step for each step of
/// the model, replayed into the engine's shards from the records each life
/// wrote, a `TaskStarted` under a token of the life's epoch for each start
/// and a `StepCompleted` for each return, cut where the disk stopped at
/// each death. The open's check ([`alone::ran_unended`], which calls
/// [`rules::ran_unended`]) reads it as at a real open. The fence an open
/// records for a death is left out: the step's next start supersedes it,
/// and the model counts the deaths itself.
struct Disk {
    shards: Vec<Shard>,
}

impl Disk {
    fn new(steps: usize) -> Self {
        let spec = Pipeline::new("m").on("m").step(Step::new("s")).resolve(
            &Policy::new(),
            &|_| true,
            &|_| true,
        );
        let Ok(spec) = spec else {
            unreachable!("a pipeline of one step resolves")
        };
        let spec = Arc::new(spec);
        let event = Arc::new(Event {
            id: EventId::from_bytes([1; 16]),
            at_ms: 0,
            topic: "m".into(),
            key: None,
            headers: Vec::new().into(),
            payload: Arc::from(&b""[..]),
        });
        let mut shards: Vec<Shard> = (0..SHARDS).map(|_| Shard::default()).collect();
        for s in 0..steps {
            let run = run_id(s);
            shards[shard_of(&run)].start(run, Arc::clone(&spec), 1, Arc::clone(&event), 0);
        }
        Self { shards }
    }

    fn write(&mut self, e: &Entry<'_>) {
        if let Entry::TaskStarted { run, .. } | Entry::StepCompleted { run, .. } = e {
            self.shards[shard_of(run)].apply(e);
        }
    }

    /// Whether the open of epoch `epoch` counts the slot of step `s`
    /// written under `token`.
    fn sees(&self, s: usize, token: u64, epoch: u32) -> bool {
        let r = Record {
            run: run_id(s),
            step: 0,
            token,
            alone: false,
            start: 0,
        };
        alone::ran_unended(&self.shards, &r, epoch)
    }
}

fn started(s: usize, token: u64) -> Entry<'static> {
    Entry::TaskStarted {
        run: run_id(s),
        step: 0,
        attempt: 1,
        token: Token::from_u64(token),
        worker: 0,
        at_ms: 0,
    }
}

fn completed(s: usize, token: u64) -> Entry<'static> {
    Entry::StepCompleted {
        run: run_id(s),
        step: 0,
        token: Token::from_u64(token),
        at_ms: 0,
        output: b"",
        outbox: Vec::new(),
        sealed: false,
    }
}

/// The quiet wait in s after the unclean `lives` (s), when the last life
/// lived `lived` s and stopped cleanly if `clean`, as the engine computes
/// it.
fn quiet(lives: &[f64], clean: bool, lived: f64) -> f64 {
    let mut ms = [0u64; LIVES];
    for (k, l) in lives.iter().rev().take(LIVES).enumerate() {
        ms[k] = (l * 1000.0).round() as u64;
    }
    let lived = (lived * 1000.0).round() as u64;
    quiet_need(&ms, rules::waives_wait(clean, lived, &ms)) as f64 / 1000.0
}

fn run_id(i: usize) -> RunId {
    let mut b = [0u8; 16];
    b[8..].copy_from_slice(&(i as u64 + 1).to_be_bytes());
    RunId::from_bytes(b)
}

/// One series of lives, as the Python model runs it, with the decisions
/// made by the engine's functions.
fn sim(steps: &mut [St], end: End, rule: Rule, n: usize, hist: &[f64], rng: &mut Mt) {
    sim_landing(steps, end, rule, n, hist, rng, Land::ALL, 0);
}

/// [`sim`], with what reaches the disk before each death drawn by `land`
/// from a generator seeded with `seed`.
#[allow(clippy::too_many_arguments)]
fn sim_landing(
    steps: &mut [St],
    end: End,
    rule: Rule,
    n: usize,
    hist: &[f64],
    rng: &mut Mt,
    land: Land,
    seed: u64,
) {
    let mut lr = Mt::seeded(seed);
    let mut disk = Disk::new(steps.len());
    let mut lives: Vec<f64> = hist.to_vec();
    let mut next = Next::default();
    let mut clean = false;
    let mut lived = 0.0;
    let mut deaths = 0usize;
    for i in 0..n {
        let live: Vec<usize> = (0..steps.len())
            .filter(|s| steps[*s].state == State::Live)
            .collect();
        if live.is_empty() {
            break;
        }
        let (e, ce) = end.draw(i, rng);
        // A check starts nothing: it registers no handler.
        let check = end.check(i);
        let sus: Vec<usize> = live
            .iter()
            .copied()
            .filter(|s| steps[*s].suspicions >= rules::SUSPECT)
            .collect();
        let mark = rule != Rule::Old && rules::marks(next, !sus.is_empty());
        let q = quiet(&lives, clean, lived);
        let mut start: Vec<(usize, f64)> = live
            .iter()
            .copied()
            .filter(|s| !check && (!mark || steps[*s].suspicions < rules::SUSPECT))
            .map(|s| (s, 0.0))
            .collect();
        let mut cr: Vec<Option<f64>> = vec![None; steps.len()];
        for s in &live {
            cr[*s] = steps[*s].crash.draw(rng);
        }
        let work: Vec<f64> = steps.iter().map(|s| s.work).collect();
        let kill = |start: &[(usize, f64)]| -> (f64, Option<usize>) {
            let mut b = (e, None);
            for (s, t0) in start {
                if let Some(c) = cr[*s]
                    && c <= work[*s]
                    && t0 + c < b.0
                {
                    b = (t0 + c, Some(*s));
                }
            }
            b
        };
        let mut marks: Vec<(usize, f64, f64)> = Vec::new();
        if mark && !check {
            let open = i as u64 + 1;
            // No quiet wait when no suspect could be marked in this life.
            let any = sus.iter().any(|s| {
                rules::eligible(
                    &Cand {
                        run: run_id(*s),
                        step: 0,
                        suspicions: steps[*s].suspicions,
                        since: 0,
                        age_ms: (steps[*s].last * 1000.0).ceil() as u64,
                        marked: steps[*s].marked,
                    },
                    WINDOW_MS,
                    open,
                )
            });
            let mut t = if any { q } else { 0.0 };
            loop {
                let waiting: Vec<usize> = sus
                    .iter()
                    .copied()
                    .filter(|s| !start.iter().any(|(x, _)| x == s))
                    .collect();
                let cands: Vec<Cand> = waiting
                    .iter()
                    .map(|s| Cand {
                        run: run_id(*s),
                        step: 0,
                        suspicions: steps[*s].suspicions,
                        since: 0,
                        age_ms: (steps[*s].last * 1000.0).ceil() as u64,
                        marked: steps[*s].marked,
                    })
                    .collect();
                let Some(k) = rules::next_marked(&cands, WINDOW_MS, open) else {
                    break;
                };
                if kill(&start).0 <= t {
                    break;
                }
                let s = waiting[k];
                start.push((s, t));
                steps[s].marked = open;
                let to = (t + WINDOW_MS as f64 / 1000.0).min(t + steps[s].work);
                marks.push((s, t, to));
                t = to;
            }
            for s in &sus {
                if !start.iter().any(|(x, _)| x == s) && kill(&start).0 > t {
                    start.push((*s, t));
                }
            }
        }
        let (x, who) = kill(&start);
        let cl = who.is_none() && ce;
        if !cl {
            deaths += 1;
        }
        // The records of this life, by the time each was written: a start
        // under a token of the life's epoch, and a return.
        let epoch = u32::try_from(i + 1).unwrap_or(u32::MAX);
        let token = |k: usize| (u64::from(epoch) << 32) | (k as u64 + 1);
        let mut recs: Vec<(f64, Entry<'static>)> = Vec::new();
        for (k, (s, t0)) in start.iter().enumerate() {
            if *t0 < x {
                recs.push((*t0, started(*s, token(k))));
                if Some(*s) != who && t0 + steps[*s].work <= x {
                    recs.push((t0 + steps[*s].work, completed(*s, token(k))));
                }
            }
        }
        recs.sort_by(|a, b| a.0.total_cmp(&b.0));
        // Where the disk stopped: everything lands at a clean stop.
        let stop = if cl {
            INF
        } else if lr.random() >= land.start {
            start
                .iter()
                .filter(|(s, t0)| *t0 < x && Some(*s) != who && t0 + steps[*s].work > x)
                .chain(start.iter().filter(|(s, _)| Some(*s) == who))
                .map(|(_, t0)| *t0)
                .fold(x, f64::min)
        } else if lr.random() >= land.result {
            x - Land::LATE
        } else {
            INF
        };
        for (_, e) in recs.iter().filter(|(t, _)| *t < stop) {
            disk.write(e);
        }
        // Steps that returned with their result lost: they run again, and
        // their slots were empty when the process died.
        let mut returned: Vec<usize> = Vec::new();
        for (s, t0) in &start {
            if Some(*s) != who && t0 + steps[*s].work <= x {
                if t0 + steps[*s].work >= stop {
                    returned.push(*s);
                    continue;
                }
                steps[*s].state = State::Done;
                steps[*s].at = Some((i + 1, deaths));
            }
        }
        let waiting = !check
            && sus.iter().any(|s| {
                start
                    .iter()
                    .find(|(x, _)| x == s)
                    .is_none_or(|(_, t0)| *t0 >= x)
            });
        if !cl {
            // Whether the open sees each step in flight: its slot names it,
            // and the rule says whether that is evidence.
            let mut seen = vec![false; steps.len()];
            for (k, (s, t0)) in start.iter().enumerate() {
                if steps[*s].state == State::Live && *t0 < x && !returned.contains(s) {
                    seen[*s] = match rule {
                        Rule::Draft => *t0 < stop,
                        _ => disk.sees(*s, token(k), epoch.saturating_add(1)),
                    };
                }
            }
            for (s, t0) in &start {
                if steps[*s].state == State::Live && *t0 < x && seen[*s] {
                    let r = rng.random();
                    // The header is up to a second older than the death.
                    let lived = ((x - r) * 1e6).max(0.0) as u64;
                    let age = rules::death_age(lived, (t0 * 1e6) as u64);
                    steps[*s].last = age as f64 / 1e6;
                    steps[*s].suspicions += 1;
                }
            }
            for (s, f, to) in &marks {
                let alone = *f < x && x <= *to;
                let had = steps[*s].suspicions.saturating_sub(1);
                if steps[*s].state == State::Live && seen[*s] && rules::counted(alone, had) {
                    let poisoned = rules::poisoned(steps[*s].counted, MAX);
                    steps[*s].counted += 1;
                    if poisoned {
                        steps[*s].state = State::Dead;
                        steps[*s].at = Some((i + 1, deaths));
                    }
                }
            }
            lives.push(x);
        }
        if rule != Rule::Old {
            let mut ms = [0u64; LIVES];
            for (k, l) in lives.iter().rev().take(LIVES).enumerate() {
                ms[k] = (l * 1000.0).round() as u64;
            }
            let waives = rules::waives_wait(cl, (x.min(INF) * 1000.0).round() as u64, &ms);
            next = rules::next_life(Ended {
                marking: mark,
                marked: !marks.is_empty(),
                waiting: mark && waiting,
                clean: cl,
                short: cl && !waives,
                owed: next.owed,
                waited: next.waited,
            });
        }
        clean = cl;
        lived = x.min(INF);
    }
}

struct Scenario {
    title: &'static str,
    steps: fn() -> Vec<St>,
    end: End,
    n: usize,
    reps: u64,
    hist: &'static [f64],
}

fn median(v: &mut [usize]) -> usize {
    v.sort_unstable();
    v[v.len() / 2]
}

fn summary(q: &[(usize, usize)]) -> String {
    if q.is_empty() {
        return "-".to_owned();
    }
    let mut lives: Vec<usize> = q.iter().map(|a| a.0).collect();
    let mut deaths: Vec<usize> = q.iter().map(|a| a.1).collect();
    let max = deaths.iter().copied().max().unwrap_or(0);
    format!(
        "life {}, death {}, max death {max}",
        median(&mut lives),
        median(&mut deaths)
    )
}

/// The lines of a scenario's table, as the Python model prints them.
fn table(sc: &Scenario, reps: u64) -> Vec<String> {
    let mut out = vec![format!("## {}", sc.title)];
    for (rule, name) in [(Rule::Old, "old"), (Rule::Code, "code")] {
        let mut by: Vec<(&'static str, Vec<St>)> = Vec::new();
        for k in 0..reps {
            let mut rng = Mt::seeded(k);
            let mut steps = (sc.steps)();
            sim(&mut steps, sc.end, rule, sc.n, sc.hist, &mut rng);
            for s in steps {
                match by.iter_mut().find(|(n, _)| *n == s.name) {
                    Some((_, v)) => v.push(s),
                    None => by.push((s.name, vec![s])),
                }
            }
        }
        for (n, v) in &by {
            if n.starts_with('_') {
                continue;
            }
            let g = |want: State| -> Vec<(usize, usize)> {
                v.iter()
                    .filter(|s| s.state == want)
                    .filter_map(|s| s.at)
                    .collect()
            };
            let (done, dead) = (g(State::Done), g(State::Dead));
            out.push(format!(
                "  {name:5}{n:6} done {:6.4} ({})  dead {:6.4} ({})",
                done.len() as f64 / reps as f64,
                summary(&done),
                dead.len() as f64 / reps as f64,
                summary(&dead)
            ));
        }
    }
    out
}

fn scenarios() -> Vec<Scenario> {
    use Crash::{At, Maybe, Never, Uniform};
    vec![
        Scenario {
            title: "A tool that stops cleanly at 5 s, a crasher at 1 s",
            steps: || vec![st("C", 99.0, At(1.0))],
            end: End::Clean(5.0),
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A tool that stops cleanly at 25 s: three long suspects, then a short one",
            steps: || {
                vec![
                    st("_a", 100.0, Never),
                    st("_b", 100.0, Never),
                    st("_c", 100.0, Never),
                    st("short", 5.0, Never),
                ]
            },
            end: End::Clean(25.0),
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "The same, the last one of 20 s and last died late",
            steps: || {
                vec![
                    st("_a", 100.0, Never),
                    st("_b", 100.0, Never),
                    st("_c", 100.0, Never),
                    late(st("late20", 20.0, Never), 15.0),
                ]
            },
            end: End::Clean(25.0),
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher at 1 s alone",
            steps: || vec![st("C", 99.0, At(1.0))],
            end: End::Never,
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher at 9 s alone",
            steps: || vec![st("C", 99.0, At(9.0))],
            end: End::Never,
            n: 2000,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher at 6 s alone",
            steps: || vec![st("C", 99.0, At(6.0))],
            end: End::Never,
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher at an age from 0 to 30 s, and a healthy step of 20 s",
            steps: || vec![st("C", 99.0, Uniform(0.0, 30.0)), st("S", 20.0, Never)],
            end: End::Never,
            n: 1000,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "Two crashers (1 s, 3 s) and a healthy step of 20 s",
            steps: || {
                vec![
                    st("C1", 99.0, At(1.0)),
                    st("C2", 99.0, At(3.0)),
                    st("S", 20.0, Never),
                ]
            },
            end: End::Never,
            n: 300,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher always at 15 s, and a healthy step of 20 s",
            steps: || vec![late(st("C", 99.0, At(15.0)), 15.0), st("S", 20.0, Never)],
            end: End::Never,
            n: 60,
            reps: 500,
            hist: &[],
        },
        Scenario {
            title: "A crasher at 15 s in 70% of its runs, and a healthy step of 20 s",
            steps: || {
                vec![
                    late(st("C", 99.0, Maybe(0.7, 15.0)), 15.0),
                    st("S", 20.0, Never),
                ]
            },
            end: End::Never,
            n: 300,
            reps: 20_000,
            hist: &[],
        },
        Scenario {
            title: "Lives of 60 s and 5 s in turn, a step of 20 s",
            steps: || vec![st("S", 20.0, Never)],
            end: End::Alternate,
            n: 300,
            reps: 1,
            hist: &[60.0, 5.0, 60.0, 5.0],
        },
        Scenario {
            title: "Deploys: clean and unclean stops, lives of 1 to 90 s, a step of 40 s",
            steps: || vec![st("S", 40.0, Never)],
            end: End::Deploys,
            n: 300,
            reps: 20_000,
            hist: &[],
        },
        Scenario {
            title: "Random kills 60 s apart on average, a step of 30 s",
            steps: || vec![st("S", 30.0, Never)],
            end: End::Kills(60.0),
            n: 3000,
            reps: 100_000,
            hist: &[],
        },
        Scenario {
            title: "Random kills 60 s apart on average, a step of 120 s",
            steps: || vec![st("S", 120.0, Never)],
            end: End::Kills(60.0),
            n: 3000,
            reps: 10_000,
            hist: &[],
        },
        Scenario {
            title: "Random kills 60 s apart on average, a step of 300 s",
            steps: || vec![st("S", 300.0, Never)],
            end: End::Kills(60.0),
            n: 6000,
            reps: 1000,
            hist: &[],
        },
    ]
}

/// A check that opens the directory and stops 0.2 s later before every
/// start of an application that dies at a steady age, or is killed at
/// random: whether the short clean lives, which keep the quiet wait but
/// use up a free life owed, starve a healthy step or get it counted. The
/// steps are suspects from two deaths at the life's age before the first
/// check.
fn checked_scenarios() -> Vec<Scenario> {
    let steady = |title: &'static str, die: f64, hist: &'static [f64]| Scenario {
        title,
        steps: || vec![st("S", 8.0, Crash::Never)],
        end: End::Checked(die, 0.2, 60.0),
        n: 400,
        reps: 2000,
        hist,
    };
    let kills = |title: &'static str, steps: fn() -> Vec<St>, reps: u64| Scenario {
        title,
        steps,
        end: End::CheckedKills(60.0),
        n: 12_000,
        reps,
        hist: &[60.0, 60.0],
    };
    vec![
        steady(
            "A check before every start, the app dies at 3 s (one life in five lasts 60 s), a step of 8 s",
            3.0,
            &[3.0, 3.0],
        ),
        steady("The same, the app dies at 5 s", 5.0, &[5.0, 5.0]),
        steady("The same, the app dies at 9 s", 9.0, &[9.0, 9.0]),
        steady("The same, the app dies at 14 s", 14.0, &[14.0, 14.0]),
        steady("The same, the app dies at 20 s", 20.0, &[20.0, 20.0]),
        steady("The same, the app dies at 30 s", 30.0, &[30.0, 30.0]),
        kills(
            "A check before every start, random kills 60 s apart on average, a step of 30 s",
            || vec![st("S", 30.0, Crash::Never)],
            10_000,
        ),
        kills(
            "The same, a step of 120 s",
            || vec![st("S", 120.0, Crash::Never)],
            10_000,
        ),
        // At 1,000 runs the share dead-lettered moved by a few in 1,000
        // with each change of the rules, more than the change itself.
        kills(
            "The same, a step of 300 s",
            || vec![st("S", 300.0, Crash::Never)],
            10_000,
        ),
    ]
}

/// A scenario's healthy steps: the share that finished, the share
/// dead-lettered, the share ever counted, the mean count, and the median
/// life they finished in (checks included).
fn counts_table(sc: &Scenario, reps: u64) -> Vec<String> {
    let mut out = vec![format!("## {}", sc.title)];
    for (rule, name) in [(Rule::Old, "old"), (Rule::Code, "code")] {
        let mut all: Vec<St> = Vec::new();
        for k in 0..reps {
            let mut rng = Mt::seeded(k);
            let mut steps = (sc.steps)();
            sim(&mut steps, sc.end, rule, sc.n, sc.hist, &mut rng);
            all.extend(steps);
        }
        let n = all.len() as f64;
        let share = |f: &dyn Fn(&St) -> bool| all.iter().filter(|s| f(s)).count() as f64 / n;
        let mut lives: Vec<usize> = all
            .iter()
            .filter(|s| s.state == State::Done)
            .filter_map(|s| s.at.map(|a| a.0))
            .collect();
        let life = if lives.is_empty() {
            "-".to_owned()
        } else {
            median(&mut lives).to_string()
        };
        out.push(format!(
            "  {name:5} done {:6.4}  dead {:6.4}  counted {:6.4}  mean count {:6.4}  median life {life}",
            share(&|s| s.state == State::Done),
            share(&|s| s.state == State::Dead),
            share(&|s| s.counted > 0),
            all.iter().map(|s| f64::from(s.counted)).sum::<f64>() / n,
        ));
    }
    out
}

/// Short checks before every start starve no healthy step and get none
/// counted: every one finishes, as on 0.7.1, and none is counted, with
/// few repetitions.
#[test]
fn test_short_checks_before_every_start_count_no_healthy_step() {
    for sc in checked_scenarios().into_iter().take(6) {
        let t = counts_table(&sc, 40);
        let code = t
            .iter()
            .find(|l| l.contains("code"))
            .cloned()
            .unwrap_or_default();
        assert!(
            code.contains("done 1.0000") && code.contains("counted 0.0000"),
            "{}: {code}",
            sc.title
        );
    }
}

/// Prints the tables of the checks before every start.
#[test]
#[ignore = "prints the model's tables: run with --nocapture"]
fn print_the_checked_lives_tables() {
    for sc in checked_scenarios() {
        for l in counts_table(&sc, sc.reps) {
            println!("{l}");
        }
    }
}

/// The numbers are Python's for the same seeds.
#[test]
fn test_the_random_numbers_are_pythons() {
    let mut m = Mt::seeded(0);
    assert_eq!(m.random(), 0.844_421_851_525_048_1);
    assert_eq!(m.random(), 0.757_954_402_940_302_5);
    let mut m = Mt::seeded(1);
    assert_eq!(m.random(), 0.134_364_244_112_401_22);
}

fn find(title: &str) -> Option<Scenario> {
    scenarios().into_iter().find(|s| s.title.starts_with(title))
}

/// What the rules promise, in the model, with few repetitions: a steady
/// crasher at 1 s, a suspect from two deaths before the first life, is
/// dead-lettered at the seventh death after them (2m + 3 in all), and in
/// a tool that stops cleanly too; the short step behind three long suspects in a tool
/// that stops cleanly, and the step in lives of 60 s and 5 s in turn,
/// always finish.
#[test]
fn test_the_model_keeps_the_promises_of_the_rules() {
    let line = |title: &str, reps: u64, row: &str| -> String {
        let sc = find(title).unwrap_or_else(|| panic!("no scenario {title}"));
        table(&sc, reps)
            .into_iter()
            .find(|l| l.contains(row))
            .unwrap_or_default()
    };
    let a = line("A crasher at 1 s", 50, "code C");
    assert!(
        a.contains("dead 1.0000 (life 7, death 7, max death 7)"),
        "{a}"
    );
    let f = line("A tool that stops cleanly at 5 s", 50, "code C");
    assert!(f.contains("dead 1.0000"), "{f}");
    let d = line("A tool that stops cleanly at 25 s", 50, "code short");
    assert!(d.contains("done 1.0000"), "{d}");
    let c4 = line("Lives of 60 s and 5 s", 1, "code S");
    assert!(c4.contains("done 1.0000"), "{c4}");
}

/// A crasher at 1 s beside a healthy step that returns 10 ms before each
/// death, neither a suspect at first, in lives that end only by a crash.
/// Where the disk stopped before each death, before the crasher's
/// `TaskStarted` or before the healthy step's result, changes nothing
/// under these rules, read from the records left as a real open reads
/// them ([`Disk`]): the crasher is dead-lettered at the ninth death (2m + 3, with
/// m = 3) in the same life as when everything lands, and the healthy step
/// is never charged. Under the earlier draft's rule, where a death counts
/// only once the start is on the disk, a crasher whose start never lands
/// is never dead-lettered.
#[test]
fn test_a_death_counts_whether_or_not_its_records_landed() {
    let steps = || {
        let fresh = |mut s: St| {
            s.suspicions = 0;
            s
        };
        vec![
            fresh(st("C", 99.0, Crash::At(1.0))),
            fresh(st("H", 0.99, Crash::Never)),
        ]
    };
    let run = |rule: Rule, land: Land, k: u64| -> Vec<St> {
        let mut rng = Mt::seeded(k);
        let mut s = steps();
        sim_landing(&mut s, End::Never, rule, 60, &[], &mut rng, land, 1_000 + k);
        s
    };
    for k in 0..20 {
        let all = run(Rule::Code, Land::ALL, k);
        assert_eq!(all[0].state, State::Dead, "seed {k}");
        assert_eq!(all[0].at.map(|a| a.1), Some(9), "seed {k}");
        for (start, result) in [(0.0, 1.0), (0.5, 1.0), (1.0, 0.0), (0.0, 0.5), (0.5, 0.5)] {
            let s = run(Rule::Code, Land { start, result }, k);
            let what = format!("seed {k}, start {start}, result {result}");
            assert_eq!(s[0].state, State::Dead, "{what}");
            assert_eq!(s[0].at, all[0].at, "{what}");
            assert_ne!(
                s[1].state,
                State::Dead,
                "{what}: the healthy step was charged"
            );
            assert_eq!(s[1].counted, 0, "{what}");
        }
        let draft = run(
            Rule::Draft,
            Land {
                start: 0.0,
                result: 1.0,
            },
            k,
        );
        assert_eq!(
            draft[0].state,
            State::Live,
            "seed {k}: the draft counted it"
        );
        assert_eq!(draft[0].counted, 0, "seed {k}");
    }
}

/// Prints every table, with the repetitions the Python model uses.
#[test]
#[ignore = "prints the model's tables: run with --nocapture"]
fn print_the_lives_model_tables() {
    for sc in scenarios() {
        for l in table(&sc, sc.reps) {
            println!("{l}");
        }
    }
}

// ------------------------------------------------------------ the sweep

// Every combination of a step, the application's lives, a check before
// each start and a job that stops cleanly, run against 0.7.1's rules and
// these. Unlike the scenarios above, the sweep sees what the code sees:
// a life's age is the one the header saved, once a second while local
// work runs, so a death 0.7 s in is a life of about 0 ms; a step's death
// age is that saved age less its slot's start; a clean stop saves its
// exact age. Everything is fixed, so one run of a case is enough.
//
// The lives of a case repeat for all its 120 lives, and no life at the
// end lasts: a step that 0.7.1 finishes only once the application lives
// long enough reads as one 0.7.1 never finishes. A healthy step counts as
// worse when 0.7.1 finishes it and it is dead-lettered, never finishes,
// or finishes more than SWEEP_LATER (3) lives of the application later.
// The random sweep below ends its cases with lives that last.

/// When the first local work of a life starts, in s: the header saves the
/// age then, and every [`rules::SAVE_MS`] after while work is in hand.
const SWEEP_START: f64 = 0.01;
/// The lives a case runs, checks and jobs included.
const SWEEP_LIVES: usize = 120;
/// The lives of the application that come first in every case, so the
/// step is a suspect when the order begins.
const SWEEP_FIRST: usize = 2;
/// How much later than 0.7.1, in lives that run the application, a
/// healthy step may finish before the sweep calls the case worse.
const SWEEP_LATER: usize = 3;
/// The steps of the sweep, in s.
const SWEEP_STEPS: [f64; 5] = [1.0, 5.0, 8.0, 30.0, 300.0];
/// How long the application lives before it dies, in s.
const SWEEP_APP: [f64; 6] = [0.2, 0.7, 2.0, 5.0, 12.0, 60.0];
/// How long a check before each start lives, in s.
const SWEEP_CHECKS: [Option<f64>; 5] = [None, Some(0.005), Some(0.3), Some(1.2), Some(6.0)];
/// How long a job that stops cleanly lives, in s.
const SWEEP_JOBS: [Option<f64>; 7] = [
    None,
    Some(3.0),
    Some(9.0),
    Some(12.0),
    Some(15.0),
    Some(35.0),
    Some(60.0),
];
/// How far into its run the crasher ends the process, in s.
const SWEEP_CRASHERS: [f64; 2] = [1.0, 6.0];

/// What a life of the sweep is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Opens the directory with no handler and stops cleanly.
    Check,
    /// The application: it dies at its age.
    App,
    /// The application, stopping cleanly at the job's length.
    Job,
}

/// The step a case follows.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Probe {
    /// A healthy step of this many s.
    Healthy(f64),
    /// A step that ends the process this many s into its run.
    Crasher(f64),
}

#[derive(Debug, Clone, PartialEq)]
struct Case {
    probe: Probe,
    app: f64,
    check: Option<f64>,
    job: Option<f64>,
    /// The lives in turn.
    order: Vec<Kind>,
    order_name: &'static str,
}

impl Case {
    fn title(&self) -> String {
        let probe = match self.probe {
            Probe::Healthy(w) => format!("a healthy step of {w} s"),
            Probe::Crasher(c) => format!("a crasher at {c} s"),
        };
        let opt = |v: Option<f64>| v.map_or("none".to_owned(), |v| format!("{v} s"));
        format!(
            "{probe}, the application dies at {} s, check {}, job {}, two lives of the application, then {}",
            self.app,
            opt(self.check),
            opt(self.job),
            self.order_name
        )
    }

    fn life(&self, kind: Kind) -> (f64, bool) {
        match kind {
            Kind::Check => (self.check.unwrap_or(0.0), true),
            Kind::App => (self.app, false),
            Kind::Job => (self.job.unwrap_or(0.0), true),
        }
    }
}

/// Every case of the sweep. Orders that come out the same once the lives
/// a case lacks are left out are run once.
fn sweep_cases() -> Vec<Case> {
    let mut out: Vec<Case> = Vec::new();
    let mut probes: Vec<Probe> = SWEEP_STEPS.iter().map(|w| Probe::Healthy(*w)).collect();
    probes.extend(SWEEP_CRASHERS.iter().map(|c| Probe::Crasher(*c)));
    let orders: [(&'static str, &[Kind]); 3] = [
        ("check, app", &[Kind::Check, Kind::App]),
        ("check, job", &[Kind::Check, Kind::Job]),
        (
            "check, app, check, job",
            &[Kind::Check, Kind::App, Kind::Check, Kind::Job],
        ),
    ];
    for probe in &probes {
        for app in SWEEP_APP {
            for check in SWEEP_CHECKS {
                for job in SWEEP_JOBS {
                    let mut seen: Vec<Vec<Kind>> = Vec::new();
                    for (name, kinds) in orders {
                        let order: Vec<Kind> = kinds
                            .iter()
                            .copied()
                            .filter(|k| match k {
                                Kind::Check => check.is_some(),
                                Kind::Job => job.is_some(),
                                Kind::App => true,
                            })
                            .collect();
                        if !order.iter().any(|k| *k != Kind::Check) || seen.contains(&order) {
                            continue;
                        }
                        seen.push(order.clone());
                        out.push(Case {
                            probe: *probe,
                            app,
                            check,
                            job,
                            order,
                            order_name: name,
                        });
                    }
                }
            }
        }
    }
    out
}

/// The age the header saved in ms, for a life that ended at `end` s with
/// local work in hand until `busy` s: the last save at or before both.
fn saved_ms(end: f64, busy: f64) -> u64 {
    let until = end.min(busy);
    if until < SWEEP_START {
        return 0;
    }
    let every = rules::SAVE_MS as f64 / 1000.0;
    let k = ((until - SWEEP_START) / every).floor();
    ((SWEEP_START + k * every) * 1000.0).round() as u64
}

fn ms(s: f64) -> u64 {
    (s * 1000.0).round() as u64
}

/// How a case went under one set of rules.
#[derive(Debug, Clone, Default, PartialEq)]
struct Outcome {
    /// The life it finished in, and the lives that ran the application
    /// up to it.
    done: Option<(usize, usize)>,
    /// The life it was dead-lettered in, likewise.
    dead: Option<(usize, usize)>,
    /// Its counted deaths.
    counted: u32,
    /// Whether it ever started.
    started: bool,
    /// The deaths of the process the crasher caused.
    crashes: usize,
    /// Whether every counted death came in a life whose quiet wait a clean
    /// life before it had waived, one that really outlived the last
    /// unclean lives, not only their saved ages.
    counted_after_waiver: bool,
    /// Lives of the application that marked with the step a suspect, and
    /// those of them in which it did not end the process, after its last
    /// count: the life ended before it started, or before its crash.
    marking_runs: usize,
    no_crash: usize,
    /// The kinds of the lives, with what each did, for a trace.
    trace: Vec<String>,
}

/// Runs `case` under 0.7.1's rules (`Rule::Old`) or these.
fn sweep_run(case: &Case, rule: Rule) -> Outcome {
    let mut o = Outcome {
        counted_after_waiver: true,
        ..Outcome::default()
    };
    let (work, crash) = match case.probe {
        Probe::Healthy(w) => (w, None),
        Probe::Crasher(c) => (INF, Some(c)),
    };
    let mut lives = [0u64; LIVES];
    // The real ages of the last unclean lives, in s.
    let mut real = [0f64; LIVES];
    let mut next = Next::default();
    let mut waived = false;
    // The last life waived the wait and really outlived the unclean ones.
    let mut outlived = false;
    let mut suspicions: u16 = 0;
    let mut age_ms: u64 = 0;
    let mut marked_in: u64 = 0;
    let mut counted: u32 = 0;
    let mut app_lives = 0usize;
    for i in 0..SWEEP_LIVES {
        let kind = match i.checked_sub(SWEEP_FIRST) {
            None => Kind::App,
            Some(k) => case.order[k % case.order.len()],
        };
        let (end, clean_end) = case.life(kind);
        let open = i as u64 + 1;
        if kind != Kind::Check {
            app_lives += 1;
        }
        let suspect = suspicions >= rules::SUSPECT;
        let mark = rule == Rule::Code && rules::marks(next, suspect);
        // When the step starts, and whether it holds the mark.
        let (t0, alone) = if kind == Kind::Check {
            (INF, false)
        } else if mark {
            let need = quiet_need(&lives, waived);
            // The monitor looks again a millisecond after the wait ends.
            let at = if need == 0 {
                SWEEP_START
            } else {
                (need + 1) as f64 / 1000.0
            };
            let c = Cand {
                run: run_id(0),
                step: 0,
                suspicions,
                since: 0,
                age_ms,
                marked: marked_in,
            };
            // A suspect that could not be marked in this life has no
            // quiet wait: it starts at once, unmarked.
            if rules::eligible(&c, WINDOW_MS, open) {
                (at.max(SWEEP_START), true)
            } else {
                (SWEEP_START, false)
            }
        } else {
            (SWEEP_START, false)
        };
        let started = t0 < end;
        let crash_at = crash.map(|c| t0 + c).filter(|t| started && *t < end);
        if mark && suspect && kind != Kind::Check {
            o.marking_runs += 1;
            if crash_at.is_none() {
                o.no_crash += 1;
            }
        }
        let x = crash_at.unwrap_or(end);
        let clean = clean_end && crash_at.is_none();
        let finished = started && t0 + work <= x;
        if started {
            o.started = true;
        }
        if crash_at.is_some() {
            o.crashes += 1;
        }
        let mut what = format!(
            "life {open} {kind:?}{} ends {x} s{}",
            if mark { " marking" } else { "" },
            if clean { " cleanly" } else { "" }
        );
        if started {
            what.push_str(&format!(
                ", step from {t0:.3} s{}",
                if alone { " marked" } else { "" }
            ));
        }
        if finished {
            o.done = Some((i + 1, app_lives));
            what.push_str(", finished");
            o.trace.push(what);
            break;
        }
        let busy = if kind == Kind::Check { 0.0 } else { INF };
        let lived = if clean { ms(x) } else { saved_ms(x, busy) };
        if !clean {
            if started {
                suspicions += 1;
                age_ms = rules::death_age(lived, ms(t0));
            }
            let window = WINDOW_MS as f64 / 1000.0;
            let in_window = started && x <= t0 + window;
            if alone && in_window && rules::counted(true, suspicions - 1) {
                if !(waived && outlived) {
                    o.counted_after_waiver = false;
                }
                let poisoned = rules::poisoned(counted, MAX);
                counted += 1;
                o.marking_runs = 0;
                o.no_crash = 0;
                what.push_str(&format!(", counted ({counted})"));
                if poisoned {
                    o.dead = Some((i + 1, app_lives));
                    o.trace.push(what);
                    break;
                }
            }
            lives.rotate_right(1);
            lives[0] = lived;
            real.rotate_right(1);
            real[0] = x;
        }
        if alone && started {
            marked_in = open;
        }
        let waives = rules::waives_wait(clean, lived, &lives);
        what.push_str(&format!(
            ", saved {lived} ms{}",
            if waives { ", waives" } else { "" }
        ));
        o.trace.push(what);
        if rule == Rule::Code {
            next = rules::next_life(Ended {
                marking: mark,
                marked: alone && started,
                waiting: mark && suspect && kind != Kind::Check && !started,
                clean,
                short: clean && !waives,
                owed: next.owed,
                waited: next.waited,
            });
        }
        waived = waives;
        outlived = clean && real.iter().all(|r| x > *r);
    }
    o.counted = counted;
    o
}

/// How a case of the sweep differs from 0.7.1, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Worse {
    /// A healthy step 0.7.1 finishes is dead-lettered.
    DeadLettered,
    /// A healthy step finishes more than [`SWEEP_LATER`] lives that run the
    /// application later than on 0.7.1, or not at all.
    Later,
    /// A healthy step 0.7.1 never finishes either is dead-lettered, and a
    /// clean life that waived the wait came before each counted death: a
    /// check, a migration or a job that outlasted the application's unclean
    /// lives by 2 s. A known limit.
    AfterLongCleanLife,
    /// A healthy step 0.7.1 never finishes either is dead-lettered some
    /// other way.
    DeadLetteredOther,
    /// Not worse than 0.7.1, which counts no crasher: a crasher that ends
    /// the process is never dead-lettered, because no life of the
    /// application that marked it outlived the quiet wait and its crash
    /// after its last count. The application died on its own, or stopped
    /// cleanly, while it waited or before its crash came. A known limit.
    CrasherWaits,
    /// A crasher is never dead-lettered some other way.
    CrasherOther,
    /// A healthy step finishes, or runs on as on 0.7.1, but was counted.
    CountedOnly,
}

impl Worse {
    /// Whether the cause is a known limit or no harm.
    fn known(self) -> bool {
        matches!(
            self,
            Self::AfterLongCleanLife | Self::CrasherWaits | Self::CountedOnly
        )
    }
}

/// The cases of the sweep that differ from 0.7.1, each with its cause and
/// how it went under both rules.
fn sweep() -> Vec<(Worse, Case, Outcome, Outcome)> {
    let mut out = Vec::new();
    for case in sweep_cases() {
        let old = sweep_run(&case, Rule::Old);
        let code = sweep_run(&case, Rule::Code);
        let worse = match case.probe {
            Probe::Healthy(_) => match (old.done, code.done, code.dead) {
                (Some(_), _, Some(_)) => Some(Worse::DeadLettered),
                (None, _, Some(_)) if code.counted_after_waiver => Some(Worse::AfterLongCleanLife),
                (None, _, Some(_)) => Some(Worse::DeadLetteredOther),
                (Some(_), None, None) => Some(Worse::Later),
                (Some((_, a)), Some((_, b)), None) if b > a + SWEEP_LATER => Some(Worse::Later),
                _ => (code.counted > 0).then_some(Worse::CountedOnly),
            },
            // A crasher that never ends the process is no crasher here.
            Probe::Crasher(_) if old.crashes > 0 && code.dead.is_none() => {
                Some(if code.no_crash == code.marking_runs {
                    Worse::CrasherWaits
                } else {
                    Worse::CrasherOther
                })
            }
            Probe::Crasher(_) => None,
        };
        if let Some(w) = worse {
            out.push((w, case, old, code));
        }
    }
    out.sort_by_key(|w| w.0);
    out
}

fn sweep_lines(worse: &[(Worse, Case, Outcome, Outcome)], traces: bool) -> Vec<String> {
    let mut lines = vec![format!(
        "{} cases, {} differ from 0.7.1",
        sweep_cases().len(),
        worse.len()
    )];
    let mut last = None;
    for (w, case, old, code) in worse {
        if last != Some(*w) {
            let n = worse.iter().filter(|x| x.0 == *w).count();
            let known = if w.known() { "known" } else { "NOT KNOWN" };
            lines.push(format!("## {w:?}: {n} cases, {known}"));
            last = Some(*w);
        }
        let show = |o: &Outcome| match (o.done, o.dead) {
            (Some((l, a)), _) => format!("finishes in life {l} (application life {a})"),
            (_, Some((l, a))) => format!("dead-lettered in life {l} (application life {a})"),
            _ if o.started => format!("runs on, never finishes ({} crashes)", o.crashes),
            _ => "never starts".to_owned(),
        };
        lines.push(format!(
            "- {}: 0.7.1 {}; now {}, counted {}{}",
            case.title(),
            show(old),
            show(code),
            code.counted,
            if code.counted > 0 && code.counted_after_waiver {
                ", every count after a clean life that outlived the unclean ones and waived the wait"
            } else {
                ""
            }
        ));
        if traces {
            for t in code.trace.iter().take(24) {
                lines.push(format!("    {t}"));
            }
        }
    }
    lines
}

#[test]
#[ignore = "prints the sweep's worse cases: run with --nocapture"]
fn print_the_sweep() {
    let traces = std::env::var("SWEEP_TRACES").is_ok();
    let only = std::env::var("SWEEP_ONLY").unwrap_or_default();
    let worse: Vec<_> = sweep()
        .into_iter()
        .filter(|w| w.1.title().contains(&only))
        .collect();
    for l in sweep_lines(&worse, traces) {
        println!("{l}");
    }
}

/// The whole sweep, every case against 0.7.1: no healthy step 0.7.1
/// finishes is dead-lettered, never finishes, or finishes more than 3
/// lives of the application later, and every case that differs has a
/// known cause: a clean life that outlasted the application's unclean
/// ones waived the wait, or a crasher never outlived the quiet wait and
/// its crash in a marking life, as on 0.7.1. Its lives repeat with no
/// life at the end that lasts.
#[test]
fn test_the_sweep_finds_no_case_worse_than_0_7_1_but_the_known_limits() {
    let worse = sweep();
    let unknown: Vec<String> = sweep_lines(
        &worse
            .into_iter()
            .filter(|w| !w.0.known())
            .collect::<Vec<_>>(),
        true,
    );
    assert_eq!(unknown.len(), 1, "{}", unknown.join("\n"));
}

// ------------------------------------------------------------ random sweep
//
// The sweep above varies one thing at a time over fixed lengths. The
// random sweep draws its cases: lengths that vary from life to life, one
// to three healthy steps, sometimes a crasher beside them, one to four
// workers, steps that come due up to 15 s after the open, and lives in
// turn or in a random order. After the lives of the pattern come lives
// that last, so a step that 0.7.1 finishes only once the application is
// repaired is seen to finish. It runs the same rules functions, and the
// header saves its age as the code does.

/// The cases of the random sweep, each drawn from its own seed.
const RANDOM_CASES: u64 = 30_000;
/// The lives of each case's pattern; after them come lives that last.
const RANDOM_PATTERN: usize = 120;
/// The lives that last, after the pattern.
const RANDOM_LASTING: usize = 60;
/// How much later than 0.7.1, in lives, a healthy step may finish inside
/// the pattern before the random sweep calls it later.
const RANDOM_LATER: usize = 20;
/// A life that lasts, in s.
const RANDOM_FOREVER: f64 = 1e7;
/// How long the application lives in a case, in s.
const RANDOM_APP: [f64; 6] = [0.2, 0.7, 2.0, 5.0, 12.0, 60.0];
/// How long a job lives, in s.
const RANDOM_JOBS: [Option<f64>; 7] = [
    None,
    Some(3.0),
    Some(9.0),
    Some(12.0),
    Some(15.0),
    Some(35.0),
    Some(60.0),
];
/// How much each life's length varies, as a share of it.
const RANDOM_JITTER: [f64; 3] = [0.0, 0.05, 0.3];

#[derive(Debug, Clone)]
struct RandomStep {
    work: f64,
    /// How far into its run it ends the process, for the crasher.
    crash: Option<f64>,
    /// When it comes due after the open, in s.
    at: f64,
    /// How much later than `at` it may come due, drawn in each life.
    late: f64,
}

#[derive(Debug, Clone, Copy)]
struct RandomLife {
    end: f64,
    clean: bool,
    check: bool,
}

#[derive(Debug, Clone)]
struct RandomCase {
    seed: u64,
    jitter: f64,
    app: f64,
    check: Option<f64>,
    job: Option<f64>,
    order: Vec<Kind>,
    in_turn: bool,
    workers: usize,
    /// The healthy steps first, then the crasher if there is one.
    steps: Vec<RandomStep>,
    healthy: usize,
    lives: Vec<RandomLife>,
    /// For each life and step, where in `late` it comes due.
    due: Vec<Vec<f64>>,
}

/// How a step went in a case.
#[derive(Debug, Clone, Default)]
struct RandomOutcome {
    /// The life it finished in, counted from 1, checks included.
    done: Option<usize>,
    dead: Option<usize>,
    counted: u32,
    /// Its counted deaths that came right after a clean life that waived
    /// the wait and outlived the unclean lives.
    after_waiver: u32,
    /// Lives in which it waited or was cut off while another suspect was
    /// held aside or marked in the same life.
    beside: u32,
    /// Lives in which it could start but waited more than a second for a
    /// worker, every one busy, whether it then started or not.
    queued: u32,
    /// Its counted deaths in a life that a crasher ended, or that began
    /// with another suspect.
    shared: u32,
    /// The shortest quiet wait it was held aside for, in ms; 0 if it was
    /// never held for one.
    wait_ms: u64,
    /// What each life did, for a trace: kept in the first step's outcome.
    trace: Vec<String>,
}

/// What a step carries from life to life.
#[derive(Debug, Clone, Default)]
struct Carried {
    over: bool,
    suspicions: u16,
    age_ms: u64,
    marked: u64,
    counted: u32,
}

/// A case drawn from `seed`, or none when its lives would all be checks.
fn random_case(seed: u64) -> Option<RandomCase> {
    let mut r = Mt::seeded(seed);
    let pick = |r: &mut Mt, n: usize| ((r.random() * n as f64) as usize).min(n - 1);
    let jitter = RANDOM_JITTER[pick(&mut r, RANDOM_JITTER.len())];
    let app = RANDOM_APP[pick(&mut r, RANDOM_APP.len())];
    let check = SWEEP_CHECKS[pick(&mut r, SWEEP_CHECKS.len())];
    let job = RANDOM_JOBS[pick(&mut r, RANDOM_JOBS.len())];
    let orders: [&[Kind]; 3] = [
        &[Kind::Check, Kind::App],
        &[Kind::Check, Kind::Job],
        &[Kind::Check, Kind::App, Kind::Check, Kind::Job],
    ];
    let order: Vec<Kind> = orders[pick(&mut r, orders.len())]
        .iter()
        .copied()
        .filter(|k| match k {
            Kind::Check => check.is_some(),
            Kind::Job => job.is_some(),
            Kind::App => true,
        })
        .collect();
    if order.iter().all(|k| *k == Kind::Check) {
        return None;
    }
    let in_turn = r.random() >= 0.3;
    let healthy = 1 + pick(&mut r, 3);
    let mut steps: Vec<RandomStep> = Vec::new();
    for _ in 0..healthy {
        let work = SWEEP_STEPS[pick(&mut r, SWEEP_STEPS.len())] * (0.8 + 0.4 * r.random());
        let at = if r.random() < 0.7 {
            SWEEP_START
        } else {
            15.0 * r.random()
        };
        let late = if jitter > 0.0 { 2.0 * r.random() } else { 0.0 };
        steps.push(RandomStep {
            work,
            crash: None,
            at,
            late,
        });
    }
    if r.random() < 0.25 {
        let crash = SWEEP_CRASHERS[pick(&mut r, SWEEP_CRASHERS.len())];
        let at = if r.random() < 0.7 {
            SWEEP_START
        } else {
            15.0 * r.random()
        };
        steps.push(RandomStep {
            work: INF,
            crash: Some(crash),
            at,
            late: 0.0,
        });
    }
    let workers = 1 + pick(&mut r, 4);
    let mut lives: Vec<RandomLife> = Vec::new();
    for i in 0..RANDOM_PATTERN {
        let kind = match i.checked_sub(SWEEP_FIRST) {
            None => Kind::App,
            Some(_) if !in_turn => order[pick(&mut r, order.len())],
            Some(k) => order[k % order.len()],
        };
        let (base, clean) = match kind {
            Kind::Check => (check.unwrap_or(0.0), true),
            Kind::App => (app, false),
            Kind::Job => (job.unwrap_or(0.0), true),
        };
        lives.push(RandomLife {
            end: base * (1.0 + jitter * (2.0 * r.random() - 1.0)),
            clean,
            check: kind == Kind::Check,
        });
    }
    lives.extend((0..RANDOM_LASTING).map(|_| RandomLife {
        end: RANDOM_FOREVER,
        clean: true,
        check: false,
    }));
    let due = (0..lives.len())
        .map(|_| (0..steps.len()).map(|_| r.random()).collect())
        .collect();
    Some(RandomCase {
        seed,
        jitter,
        app,
        check,
        job,
        order,
        in_turn,
        workers,
        steps,
        healthy,
        lives,
        due,
    })
}

/// The age the header saved for local work from `from` to `to` s: at
/// once when it began, then every [`rules::SAVE_MS`].
fn busy_saved(from: f64, to: f64) -> u64 {
    let every = rules::SAVE_MS as f64 / 1000.0;
    ms(from + ((to - from) / every).floor() * every)
}

/// Runs `case` under `rule`: how each of its steps went.
#[allow(clippy::too_many_lines)]
fn random_run(case: &RandomCase, rule: Rule) -> Vec<RandomOutcome> {
    let steps = &case.steps;
    let n = steps.len();
    let window = WINDOW_MS as f64 / 1000.0;
    let mut out = vec![RandomOutcome::default(); n];
    let mut carried = vec![Carried::default(); n];
    let mut lives = [0u64; LIVES];
    let mut real = [0f64; LIVES];
    let mut next = Next::default();
    let (mut waived, mut outlived) = (false, false);
    // Everything lands here: the records each death leaves are read as a
    // real open reads them.
    let mut disk = Disk::new(n);
    for (i, life) in case.lives.iter().enumerate() {
        if carried.iter().all(|c| c.over) {
            break;
        }
        let open = i as u64 + 1;
        let suspect: Vec<bool> = carried
            .iter()
            .map(|c| !c.over && c.suspicions >= rules::SUSPECT)
            .collect();
        let mark = rule == Rule::Code && rules::marks(next, suspect.contains(&true));
        // Whether any suspect could be marked in this life: if none, no
        // quiet wait, and the marks are over at once.
        let hold = mark
            && (0..n).any(|s| {
                suspect[s]
                    && rules::eligible(
                        &Cand {
                            run: run_id(s),
                            step: 0,
                            suspicions: carried[s].suspicions,
                            since: 0,
                            age_ms: carried[s].age_ms,
                            marked: carried[s].marked,
                        },
                        WINDOW_MS,
                        open,
                    )
            });
        let (mut clean, mut end) = (life.clean, life.end);
        let (mut marked, mut waiting) = (false, false);
        let mut crasher_ended = false;
        let mut saved = 0u64;
        let mut running: Vec<(usize, f64)> = Vec::new();
        let mut held: Option<(usize, f64)> = None;
        if !life.check {
            let need = quiet_need(&lives, waived);
            let release = if need == 0 {
                0.0
            } else {
                (need + 1) as f64 / 1000.0
            };
            let mut due: Vec<(f64, usize)> = (0..n)
                .filter(|s| !carried[*s].over)
                .map(|s| {
                    let at = steps[s].at + steps[s].late * case.due[i][s];
                    (at.max(SWEEP_START), s)
                })
                .collect();
            due.sort_by(|a, b| a.0.total_cmp(&b.0));
            let mut came = vec![0.0f64; n];
            let mut queue: Vec<usize> = Vec::new();
            let mut aside: Vec<usize> = Vec::new();
            let mut reserved: Option<usize> = None;
            let mut over = !hold;
            let mut busy_from: Option<f64> = None;
            let mut t = 0.0f64;
            loop {
                while let Some(&(at, s)) = due.first() {
                    if at > t {
                        break;
                    }
                    due.remove(0);
                    if !over && suspect[s] {
                        aside.push(s);
                        if need > 0 && (out[s].wait_ms == 0 || need < out[s].wait_ms) {
                            out[s].wait_ms = need;
                        }
                        came[s] = release.max(at);
                    } else {
                        queue.push(s);
                        came[s] = at;
                    }
                }
                loop {
                    let mut changed = false;
                    while running.len() < case.workers && !queue.is_empty() {
                        let s = queue.remove(0);
                        if t - came[s] > 1.0 {
                            out[s].queued += 1;
                        }
                        running.push((s, t));
                        out[0]
                            .trace
                            .push(format!("    step {s} starts at {t:.2} s"));
                        changed = true;
                        if reserved == Some(s) {
                            reserved = None;
                            held = Some((s, t));
                            marked = true;
                            carried[s].marked = open;
                        }
                    }
                    if !over
                        && !aside.is_empty()
                        && t >= release
                        && held.is_none()
                        && reserved.is_none()
                    {
                        let cands: Vec<Cand> = aside
                            .iter()
                            .map(|s| Cand {
                                run: run_id(*s),
                                step: 0,
                                suspicions: carried[*s].suspicions,
                                since: 0,
                                age_ms: carried[*s].age_ms,
                                marked: carried[*s].marked,
                            })
                            .collect();
                        match rules::next_marked(&cands, WINDOW_MS, open) {
                            Some(k) => {
                                let s = aside.remove(k);
                                queue.insert(0, s);
                                reserved = Some(s);
                            }
                            None => {
                                over = true;
                                queue.append(&mut aside);
                            }
                        }
                        changed = true;
                    }
                    if !changed {
                        break;
                    }
                }
                let busy = !(queue.is_empty() && aside.is_empty() && running.is_empty());
                match (busy, busy_from) {
                    (true, None) => busy_from = Some(t),
                    (false, Some(from)) => {
                        saved = saved.max(busy_saved(from, t));
                        busy_from = None;
                    }
                    _ => {}
                }
                if due.is_empty() && !busy && life.end >= RANDOM_FOREVER {
                    break;
                }
                let mut at = end;
                if let Some(&(d, _)) = due.first() {
                    at = at.min(d);
                }
                if !over && !aside.is_empty() && release > t {
                    at = at.min(release);
                }
                if let Some((_, from)) = held {
                    at = at.min(from + window);
                }
                for (s, from) in &running {
                    at = at.min(from + steps[*s].work);
                    if let Some(c) = steps[*s].crash {
                        at = at.min(from + c);
                    }
                }
                t = at;
                let crashed = running
                    .iter()
                    .any(|(s, from)| steps[*s].crash.is_some_and(|c| (from + c - t).abs() < 1e-9));
                if crashed {
                    crasher_ended = true;
                    clean = false;
                    end = t;
                }
                let mut k = 0;
                while k < running.len() {
                    let (s, from) = running[k];
                    if !crashed && from + steps[s].work <= t + 1e-9 {
                        running.remove(k);
                        carried[s].over = true;
                        out[s].done = Some(i + 1);
                        if held.is_some_and(|h| h.0 == s) {
                            held = None;
                        }
                    } else {
                        k += 1;
                    }
                }
                if t >= end - 1e-9 {
                    if let Some(from) = busy_from {
                        saved = saved.max(busy_saved(from, t));
                    }
                    for s in &queue {
                        if t - came[*s] > 1.0 {
                            out[*s].queued += 1;
                        }
                    }
                    break;
                }
                if held.is_some_and(|h| t >= h.1 + window - 1e-9) {
                    held = None;
                }
            }
            waiting = !aside.is_empty() || reserved.is_some();
            let others = suspect.iter().filter(|x| **x).count() > 1;
            for (s, o) in out.iter_mut().enumerate().take(case.healthy) {
                let cut = clean && held.is_some_and(|h| h.0 == s);
                if others && (aside.contains(&s) || reserved == Some(s) || cut) {
                    o.beside += 1;
                }
            }
        }
        if !clean {
            let epoch = u32::try_from(i + 1).unwrap_or(u32::MAX);
            for (k, (s, _)) in running.iter().enumerate() {
                let token = (u64::from(epoch) << 32) | (k as u64 + 1);
                disk.write(&started(*s, token));
                assert!(
                    disk.sees(*s, token, epoch.saturating_add(1)),
                    "the open does not see step {s} of life {}",
                    i + 1
                );
            }
            for (s, from) in &running {
                let had = carried[*s].suspicions;
                carried[*s].suspicions += 1;
                carried[*s].age_ms = rules::death_age(saved, ms(*from));
                if rule == Rule::Code && rules::counted(held.is_some_and(|h| h.0 == *s), had) {
                    out[*s].counted += 1;
                    if crasher_ended || suspect.iter().filter(|x| **x).count() > 1 {
                        out[*s].shared += 1;
                    }
                    if waived && outlived {
                        out[*s].after_waiver += 1;
                    }
                    let poisoned = rules::poisoned(carried[*s].counted, MAX);
                    carried[*s].counted += 1;
                    if poisoned {
                        carried[*s].over = true;
                        out[*s].dead = Some(i + 1);
                    }
                }
            }
        }
        out[0].trace.push(format!(
            "  life {} {}: ends {end:.2} s, {}, marks {mark}, waits {hold}, marked {marked}, left waiting {waiting}, saved {saved} ms, after {next:?}",
            i + 1,
            if life.check { "check" } else { "runs" },
            if clean { "clean" } else { "unclean" },
        ));
        let lived = if clean { ms(end) } else { saved };
        if !clean {
            lives.rotate_right(1);
            lives[0] = lived;
            real.rotate_right(1);
            real[0] = end;
        }
        let waives = rules::waives_wait(clean, lived, &lives);
        if rule == Rule::Code {
            next = rules::next_life(Ended {
                marking: mark,
                marked,
                waiting,
                clean,
                short: clean && !waives,
                owed: next.owed,
                waited: next.waited,
            });
        }
        waived = waives;
        outlived = clean && real.iter().all(|r| end > *r);
    }
    out
}

/// How a healthy step of the random sweep did worse than on 0.7.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RandomWorse {
    /// Dead-lettered, every count right after a clean life that waived
    /// the wait: the documented limit.
    DeadAfterLongCleanLife,
    /// Dead-lettered, every count right after such a life, or in a life
    /// that a crasher ended or that began with another suspect: the
    /// documented limit mixed with several suspects. A crasher not yet a
    /// suspect starts beside the mark and its death lands there (12.8), or
    /// a crasher's early deaths fill the four unclean lives remembered, so
    /// the wait falls to its floor and the application's own death lands
    /// in the mark. Seeds 0 to 4 million, 30,000 cases each, give 109: 108
    /// beside a crasher, one beside long healthy suspects; 0.7.1 finishes
    /// one of them in the 120 lives (seed 2020685, in life 115) and none of
    /// the others.
    DeadShared,
    /// Dead-lettered where lives vary in length: the application now and
    /// then outlived the wait and died in the mark.
    DeadRandomDeaths,
    /// Dead-lettered some other way.
    DeadOther,
    /// 0.7.1 finishes it in the pattern; here it finishes only in a life
    /// that lasts, or never, beside another suspect.
    NeverSeveral,
    /// The same, with every worker busy when it could start.
    NeverBusy,
    /// The same, a step that barely fits: no life of the pattern lasts the
    /// shortest quiet wait it was held for and the step, so it can finish
    /// only in a free life; and the shortest life of the pattern that runs the
    /// application ends before the step would finish, coming due as late
    /// as it can, so a free life that falls there is lost. See
    /// [`random_worse`].
    NeverBarelyFits,
    NeverOther,
    /// Both finish in the pattern, here more than [`RANDOM_LATER`] lives
    /// later, beside another suspect.
    LaterSeveral,
    LaterBusy,
    LaterBarelyFits,
    /// Of no kind above. Seeds 0 to 4 million, 30,000 cases each, leave four
    /// healthy steps here, none from seeds 0 or 1 million. Each is close to
    /// a step that barely fits, and was held at least once for only the
    /// floor of 10 s, the wait the test then takes:
    /// - seed 2017866: a step of 35.22 s in jobs of 35 s that vary by 30%,
    ///   beside an application that dies at 2 s. Marked at 10 s it needs a
    ///   job of 45.2 s, of at most 45.5 s, so the test misses it by 0.27 s.
    /// - seeds 3007495 and 3026208: steps that come due 13.4 s and 11.1 s
    ///   after the open, with an application that dies at 12 s. Most
    ///   marking lives hold them 14 to 18 s, but a few hold them 10 s, after
    ///   lives in which the application died idle and saved no age.
    /// - seed 4012755: a step of 4.49 s that fits every job of 12 s varying
    ///   by 30%. Its free lives went to application lives of 0.7 s, and the
    ///   two jobs before life 30 were marking lives, where the wait of 10 s
    ///   and the step outlast most jobs.
    LaterOther,
}

impl RandomWorse {
    /// Whether it is a kind left for this release: a documented limit, or
    /// several suspects, a busy worker, or a step that barely fits.
    fn known(self) -> bool {
        !matches!(self, Self::DeadOther | Self::NeverOther | Self::LaterOther)
    }
}

/// How healthy step `s` of `case` did worse than on 0.7.1, if it did.
fn random_worse(
    case: &RandomCase,
    s: usize,
    old: &RandomOutcome,
    code: &RandomOutcome,
) -> Option<RandomWorse> {
    if code.dead.is_some() {
        return Some(if code.after_waiver == code.counted {
            RandomWorse::DeadAfterLongCleanLife
        } else if code.after_waiver + code.shared >= code.counted {
            RandomWorse::DeadShared
        } else if case.jitter > 0.0 {
            RandomWorse::DeadRandomDeaths
        } else {
            RandomWorse::DeadOther
        });
    }
    let old_done = old.done.filter(|l| *l <= RANDOM_PATTERN)?;
    let never = code.done.is_none_or(|l| l > RANDOM_PATTERN);
    let later = code.done.is_some_and(|l| l > old_done + RANDOM_LATER);
    if !never && !later {
        return None;
    }
    // A step barely fits when both hold:
    // - no life of the pattern lasts the shortest quiet wait and the step:
    //   the shortest wait it was actually held aside for, or the floor of
    //   10 s if it never was; the application's own deaths, saved in full
    //   while a late step runs, often make it 14 to 18 s. The step's
    //   start, at the end of that wait or when it comes due if
    //   later, plus its work, is past the longest life that runs the
    //   application, at the most its jitter allows;
    // - a free life can be lost to it: the step, coming due as late as it
    //   can, plus its work, is past the shortest life that runs the
    //   application, at the least its jitter allows.
    // A step that fits every life that runs the application, once it may
    // start at once, is not one: a free life finishes it, as for 12 s jobs
    // and a step of 5 s whose marked run a clean stop cut off.
    let lives = case.order.iter().filter_map(|k| match k {
        Kind::Check => None,
        Kind::App => Some(case.app),
        Kind::Job => case.job,
    });
    let longest = lives.clone().fold(0.0, f64::max) * (1.0 + case.jitter);
    let shortest = lives.fold(INF, f64::min) * (1.0 - case.jitter);
    let step = &case.steps[s];
    let quiet = match code.wait_ms {
        0 => quiet_need(&[0; LIVES], false),
        w => w,
    } as f64
        / 1000.0;
    let barely =
        quiet.max(step.at) + step.work > longest && step.at + step.late + step.work > shortest;
    Some(match (never, code.beside > 0, code.queued > 0, barely) {
        (true, true, _, _) => RandomWorse::NeverSeveral,
        (true, _, true, _) => RandomWorse::NeverBusy,
        (true, _, _, true) => RandomWorse::NeverBarelyFits,
        (true, ..) => RandomWorse::NeverOther,
        (false, true, _, _) => RandomWorse::LaterSeveral,
        (false, _, true, _) => RandomWorse::LaterBusy,
        (false, _, _, true) => RandomWorse::LaterBarelyFits,
        (false, ..) => RandomWorse::LaterOther,
    })
}

impl RandomCase {
    fn title(&self) -> String {
        let opt = |v: Option<f64>| v.map_or("none".to_owned(), |v| format!("{v} s"));
        let steps: Vec<String> = self
            .steps
            .iter()
            .map(|s| match s.crash {
                Some(c) => format!("a crasher at {c} s from {:.2} s", s.at),
                None => format!("{:.2} s from {:.2} s (+{:.2})", s.work, s.at, s.late),
            })
            .collect();
        format!(
            "seed {}: jitter {}, the application dies at {} s, check {}, job {}, {:?} {}, {} workers, steps {}",
            self.seed,
            self.jitter,
            self.app,
            opt(self.check),
            opt(self.job),
            self.order,
            if self.in_turn { "in turn" } else { "at random" },
            self.workers,
            steps.join(", ")
        )
    }
}

/// The random sweep: how many healthy steps it ran, and every one that
/// did worse than on 0.7.1, with its kind.
fn random_sweep(first: u64, cases: u64) -> (usize, Vec<(RandomWorse, String)>) {
    let mut steps = 0;
    let mut worse = Vec::new();
    for seed in first..first + cases {
        let Some(case) = random_case(seed) else {
            continue;
        };
        let old = random_run(&case, Rule::Old);
        let code = random_run(&case, Rule::Code);
        for s in 0..case.healthy {
            steps += 1;
            if let Some(w) = random_worse(&case, s, &old[s], &code[s]) {
                worse.push((
                    w,
                    format!(
                        "{}; step {s}: 0.7.1 {:?}, now {:?}, dead {:?}, counted {}",
                        case.title(),
                        old[s].done,
                        code[s].done,
                        code[s].dead,
                        code[s].counted
                    ),
                ));
            }
        }
    }
    worse.sort_by_key(|w| w.0);
    (steps, worse)
}

/// Prints the random sweep's healthy steps that did worse than on 0.7.1,
/// by kind. `RANDOM_CASES` sets how many cases (30,000 by default), and
/// `RANDOM_FIRST` the seed of the first (0 by default, the run the docs
/// quote); `RANDOM_SEED` prints the lives of one case instead, and
/// `RANDOM_ALL` prints the documented limit's steps too.
#[test]
#[ignore = "prints the random sweep: run with --nocapture"]
fn print_the_random_sweep() {
    if let Some(seed) = std::env::var("RANDOM_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        let Some(case) = random_case(seed) else {
            return;
        };
        println!("{}", case.title());
        for rule in [Rule::Old, Rule::Code] {
            let out = random_run(&case, rule);
            println!("{rule:?}:");
            for l in &out[0].trace {
                println!("{l}");
            }
        }
        return;
    }
    let cases = std::env::var("RANDOM_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(RANDOM_CASES);
    let first = std::env::var("RANDOM_FIRST")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let (steps, worse) = random_sweep(first, cases);
    println!(
        "{cases} cases from seed {first}, {steps} healthy steps, {} worse than 0.7.1",
        worse.len()
    );
    let mut kinds: Vec<(RandomWorse, usize)> = Vec::new();
    for (w, _) in &worse {
        match kinds.last_mut() {
            Some((k, n)) if k == w => *n += 1,
            _ => kinds.push((*w, 1)),
        }
    }
    for (k, n) in &kinds {
        println!("{n:8} {k:?}{}", if k.known() { "" } else { ", NOT KNOWN" });
    }
    let all = std::env::var_os("RANDOM_ALL").is_some();
    for (w, line) in &worse {
        if all || *w != RandomWorse::DeadAfterLongCleanLife {
            println!("{w:?}: {line}");
        }
    }
}
