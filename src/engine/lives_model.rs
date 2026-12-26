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

use super::{
    alone::quiet_need,
    rules::{self, Cand, Ended, Next},
    slots::LIVES,
};
use crate::id::RunId;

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
        let mark = rule == Rule::Code && rules::marks(next, !sus.is_empty());
        let q = quiet(&lives, clean, lived);
        let mut start: Vec<(usize, f64)> = live
            .iter()
            .copied()
            .filter(|s| !check && !(mark && steps[*s].suspicions >= rules::SUSPECT))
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
            let mut t = q;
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
        for (s, t0) in &start {
            if Some(*s) != who && t0 + steps[*s].work <= x {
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
            for (s, t0) in &start {
                if steps[*s].state == State::Live && *t0 < x {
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
                let had = steps[*s].suspicions - 1;
                if steps[*s].state == State::Live && rules::counted(alone, had) {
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
        if rule == Rule::Code {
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
        kills(
            "The same, a step of 300 s",
            || vec![st("S", 300.0, Crash::Never)],
            1000,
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
