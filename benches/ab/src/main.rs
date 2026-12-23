//! Reads the logs `ab.sh` writes and reports what changed between two builds
//! (dev/PLAN-0.7.md section 3, D-079).
//!
//! A log holds rounds. Each round runs the old build and the new one, in
//! turn, each printing lines such as
//!
//! ```text
//! == old round 1
//! B-3 emit, memory, no pipeline, 1 emitter(s):      1033616 events/s
//! B-4 one-step run, memory, inline: emit + dispatch 1.836µs/run, completion 1.4µs/step, 307241 runs/s
//! == new round 1
//! ...
//! ```
//!
//! Every number with a unit on a bench line is a metric. A rate (a unit
//! ending in `/s`) is better higher; a duration (`ns`, `us`, `µs`, `ms`, `s`),
//! a size in `bytes` and a count of `allocs` are better lower. Each round gives one ratio, new over old, per metric; the
//! report is the median of those ratios over every round of every log given,
//! with their quartiles and how many rounds the new build lost.
//!
//! ```text
//! ab report [--budget PCT] LOG...
//! ab baseline --metric TEXT [--quiet VALUE] [--spread PCT] [--drift PCT] LOG...
//! ab flush --metric TEXT [--ratio X] [--quiet US] LOG...
//! ```
//!
//! `baseline` ends with a line `void: ` and the positions (from 1) of the
//! void logs among those given.
//!
//! `flush` judges each run by a device flush it printed (the first metric
//! whose name contains TEXT, such as B-8's `device flush p50`): a run whose
//! flush is more than `--ratio` (1.5) times the reference ran on a slowed
//! disk, and its round is void. The reference is `--quiet`, a quiet disk's
//! flush in microseconds, or without it the median over every run of every
//! log given, which a disk slowed for the whole job moves with it. It prints a
//! line `slow: LOG ROUND` per void round, LOG the position among the logs
//! given, and exits 3 if there is one. `ab.sh` runs such a round again and
//! appends it to its log, where it replaces the first: a slow run is never
//! averaged in.
//!
//! `report` exits 1 when `--budget` is given and some metric got worse by
//! more than that. `baseline` takes the old build's median of the first
//! metric whose name contains TEXT, per log (one log per repeat), and
//! exits 3 when a repeat is void: more than `--spread` (5%) from the median
//! of every repeat's baseline (which one stray repeat cannot move), or more
//! than `--drift` (8%) from `--quiet`, a quiet machine's figure. Usage and
//! file errors exit 2.

use std::{collections::BTreeMap, fmt::Write as _, process::ExitCode};

/// What a metric measures, which decides which way is better.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Per second: better higher.
    Rate,
    /// Nanoseconds: better lower.
    Time,
    /// Bytes: better lower.
    Bytes,
    /// Allocations: better lower.
    Allocs,
}

impl Kind {
    fn higher_is_better(self) -> bool {
        self == Kind::Rate
    }
}

/// One number read from a bench line.
#[derive(Clone, Debug, PartialEq)]
struct Metric {
    name: String,
    /// As printed, but durations in nanoseconds.
    value: f64,
    kind: Kind,
}

/// The metrics on one bench line, or none when it is not one. A bench line
/// starts with an id such as `B-3` or `R-1`; the text before its first
/// colon names it, and each comma-separated part after the colon holds at
/// most one number with its unit, named by the words in front of it.
fn parse_line(line: &str) -> Vec<Metric> {
    let line = line.trim();
    if !is_bench_id(line) {
        return Vec::new();
    }
    let Some((head, tail)) = line.split_once(':') else {
        return Vec::new();
    };
    let head = head.trim();
    tail.split(", ")
        .filter_map(parse_part)
        .map(|(label, value, kind)| Metric {
            name: if label.is_empty() {
                head.to_owned()
            } else {
                format!("{head} | {label}")
            },
            value,
            kind,
        })
        .collect()
}

/// `B-3 ...`, `R-12 ...`: a capital letter, a hyphen, digits, a space.
fn is_bench_id(line: &str) -> bool {
    let b = line.as_bytes();
    if b.len() < 4 || !b[0].is_ascii_uppercase() || b[1] != b'-' {
        return false;
    }
    let digits = b[2..].iter().take_while(|c| c.is_ascii_digit()).count();
    digits > 0 && b.get(2 + digits) == Some(&b' ')
}

/// The label, value and direction of the first number with a known unit in
/// `part`.
fn parse_part(part: &str) -> Option<(String, f64, Kind)> {
    let tokens: Vec<&str> = part.split_whitespace().collect();
    let at = tokens
        .iter()
        .position(|t| t.starts_with(|c: char| c.is_ascii_digit()))?;
    let token = tokens[at];
    let end = token
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(token.len());
    let number: f64 = token[..end].parse().ok()?;
    let unit = if end < token.len() {
        &token[end..]
    } else {
        tokens.get(at + 1).copied().unwrap_or("")
    };
    let base = unit.split('/').next().unwrap_or("");
    let (value, kind) = match base {
        "ns" => (number, Kind::Time),
        "us" | "µs" => (number * 1e3, Kind::Time),
        "ms" => (number * 1e6, Kind::Time),
        "s" => (number * 1e9, Kind::Time),
        "bytes" => (number, Kind::Bytes),
        "allocs" => (number, Kind::Allocs),
        _ if unit.ends_with("/s") => (number, Kind::Rate),
        _ => return None,
    };
    Some((tokens[..at].join(" "), value, kind))
}

/// One build's metrics in one round.
type Side = BTreeMap<String, (f64, Kind)>;

/// One log: its rounds (old, new) and the metric names in the order first
/// seen.
#[derive(Debug, Default)]
struct Log {
    rounds: BTreeMap<u32, (Side, Side)>,
    order: Vec<String>,
    /// The runs ab.sh saw exit with an error (its `== crash` lines).
    crashes: Vec<String>,
}

/// Reads a log's text.
fn parse_log(text: &str) -> Log {
    let mut log = Log::default();
    let mut at: Option<(u32, bool)> = None;
    for line in text.lines() {
        if let Some(rest) = line.trim().strip_prefix("== ") {
            if rest.starts_with("crash ") {
                log.crashes.push(rest.to_owned());
            }
            let words: Vec<&str> = rest.split_whitespace().collect();
            at = match words.as_slice() {
                [side @ ("old" | "new"), "round", n, ..] => {
                    n.parse().ok().map(|n| (n, *side == "new"))
                }
                _ => None,
            };
            continue;
        }
        let Some((round, new)) = at else { continue };
        for m in parse_line(line) {
            if !log.order.contains(&m.name) {
                log.order.push(m.name.clone());
            }
            let sides = log.rounds.entry(round).or_default();
            let side = if new { &mut sides.1 } else { &mut sides.0 };
            side.insert(m.name, (m.value, m.kind));
        }
    }
    log
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    match n {
        0 => f64::NAN,
        _ if n % 2 == 1 => v[n / 2],
        _ => (v[n / 2 - 1] + v[n / 2]) / 2.0,
    }
}

/// The value at quantile `q` of sorted `v`, the nearest rank below.
fn quantile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let i = ((sorted.len() as f64) * q) as usize;
    sorted[i.min(sorted.len() - 1)]
}

/// What a report says about one metric.
#[derive(Debug)]
struct Change {
    name: String,
    kind: Kind,
    old: f64,
    new: f64,
    /// Median of the per-round ratio new / old, as a change in percent.
    change: f64,
    q1: f64,
    q3: f64,
    worse: usize,
    rounds: usize,
    /// Rounds where one build printed the metric and the other did not: a
    /// run that stopped early. Any makes the result not count.
    missing: usize,
    /// The same median, per log.
    per_log: Vec<f64>,
}

impl Change {
    /// The change in percent, positive when the new build is better.
    fn gain(&self) -> f64 {
        if self.kind.higher_is_better() {
            self.change
        } else {
            -self.change
        }
    }
}

fn pct(ratio: f64) -> f64 {
    (ratio - 1.0) * 100.0
}

/// Compares new against old over every round of every log.
fn compare(logs: &[Log]) -> Vec<Change> {
    let mut order: Vec<String> = Vec::new();
    for log in logs {
        for name in &log.order {
            if !order.contains(name) {
                order.push(name.clone());
            }
        }
    }
    let mut out = Vec::new();
    for name in order {
        let (mut ratios, mut olds, mut news, mut per_log) = (vec![], vec![], vec![], vec![]);
        let mut kind = Kind::Rate;
        let mut missing = 0;
        for log in logs {
            let mut mine = Vec::new();
            for (old, new) in log.rounds.values() {
                match (old.get(&name), new.get(&name)) {
                    (Some(&(o, k)), Some(&(n, _))) if o > 0.0 => {
                        kind = k;
                        mine.push(n / o);
                        olds.push(o);
                        news.push(n);
                    }
                    (Some(_), None) | (None, Some(_)) => missing += 1,
                    _ => {}
                }
            }
            if !mine.is_empty() {
                ratios.extend_from_slice(&mine);
                per_log.push(pct(median(&mut mine)));
            }
        }
        if ratios.is_empty() {
            if missing > 0 {
                // Printed by one build only, in every round: kept, so the
                // report says so.
                out.push(Change {
                    kind,
                    old: f64::NAN,
                    new: f64::NAN,
                    change: f64::NAN,
                    q1: f64::NAN,
                    q3: f64::NAN,
                    worse: 0,
                    rounds: 0,
                    missing,
                    per_log,
                    name,
                });
            }
            continue;
        }
        ratios.sort_by(f64::total_cmp);
        let worse = ratios
            .iter()
            .filter(|&&r| {
                if kind.higher_is_better() {
                    r < 1.0
                } else {
                    r > 1.0
                }
            })
            .count();
        out.push(Change {
            kind,
            old: median(&mut olds),
            new: median(&mut news),
            change: pct(median(&mut ratios.clone())),
            q1: pct(quantile(&ratios, 0.25)),
            q3: pct(quantile(&ratios, 0.75)),
            worse,
            rounds: ratios.len(),
            missing,
            per_log,
            name,
        });
    }
    out
}

fn show(value: f64, kind: Kind) -> String {
    match kind {
        Kind::Rate => format!("{value:.0}/s"),
        Kind::Time if value >= 1e6 => format!("{:.3} ms", value / 1e6),
        Kind::Time => format!("{:.3} us", value / 1e3),
        Kind::Bytes => format!("{value:.0} bytes"),
        Kind::Allocs => format!("{value:.3} allocs"),
    }
}

fn render(changes: &[Change]) -> String {
    let mut s = String::new();
    for c in changes.iter().filter(|c| c.rounds > 0) {
        let word = if c.gain() >= 0.0 { "better" } else { "worse" };
        let reps: Vec<String> = c.per_log.iter().map(|p| format!("{p:+.1}")).collect();
        let _ = writeln!(
            s,
            "{}\n  old {}  new {}  change {:+.2}% ({word})  IQR [{:+.1}, {:+.1}]  new worse in {}/{}  per repeat {}",
            c.name,
            show(c.old, c.kind),
            show(c.new, c.kind),
            c.change,
            c.q1,
            c.q3,
            c.worse,
            c.rounds,
            reps.join(" ")
        );
    }
    s
}

/// One repeat's baseline and why it is void, if it is.
#[derive(Debug, PartialEq)]
struct Baseline {
    value: f64,
    void: Vec<String>,
}

/// The old build's median of the first metric containing `metric`, per
/// log, judged against the median of them all and against `quiet`.
fn baselines(
    logs: &[Log],
    metric: &str,
    quiet: Option<f64>,
    spread: f64,
    drift: f64,
) -> Result<Vec<Baseline>, String> {
    let mut values = Vec::new();
    for (i, log) in logs.iter().enumerate() {
        let name = log
            .order
            .iter()
            .find(|n| n.contains(metric))
            .ok_or_else(|| format!("log {}: no metric containing {metric:?}", i + 1))?;
        let mut v: Vec<f64> = log
            .rounds
            .values()
            .filter_map(|(old, _)| old.get(name).map(|&(x, _)| x))
            .collect();
        values.push(median(&mut v));
    }
    let middle = median(&mut values.clone());
    Ok(values
        .iter()
        .map(|&value| {
            let mut void = Vec::new();
            if values.len() > 1 {
                let d = pct(value / middle);
                if d.abs() > spread {
                    void.push(format!("{d:+.1}% from the repeats' median"));
                }
            }
            if let Some(q) = quiet {
                let d = pct(value / q);
                if d.abs() > drift {
                    void.push(format!("{d:+.1}% from a quiet machine's {q}"));
                }
            }
            Baseline { value, void }
        })
        .collect())
}

/// A round with a run on a slowed disk: the log's position from 1, the
/// round, and the run's flush.
type Slow = (usize, u32, f64);

/// The rounds with a run whose `metric` exceeds `ratio` times the median
/// of that metric over every run, both builds, of every log; and the
/// median.
fn slow_flushes(
    logs: &[Log],
    metric: &str,
    ratio: f64,
    quiet: Option<f64>,
) -> Result<(Vec<Slow>, f64), String> {
    let mut names = Vec::new();
    let mut all = Vec::new();
    for (i, log) in logs.iter().enumerate() {
        let name = log
            .order
            .iter()
            .find(|n| n.contains(metric))
            .ok_or_else(|| format!("log {}: no metric containing {metric:?}", i + 1))?;
        for (old, new) in log.rounds.values() {
            all.extend(old.get(name).map(|&(x, _)| x));
            all.extend(new.get(name).map(|&(x, _)| x));
        }
        names.push(name.clone());
    }
    let middle = quiet.unwrap_or_else(|| median(&mut all));
    let mut slow = Vec::new();
    for (i, (log, name)) in logs.iter().zip(&names).enumerate() {
        for (&round, (old, new)) in &log.rounds {
            let worst = [old.get(name), new.get(name)]
                .into_iter()
                .flatten()
                .map(|&(x, _)| x)
                .fold(f64::NAN, f64::max);
            if worst > ratio * middle {
                slow.push((i + 1, round, worst));
            }
        }
    }
    Ok((slow, middle))
}

/// Splits `--flag value` options from the file arguments.
fn options(args: &[String]) -> Result<(BTreeMap<String, String>, Vec<String>), String> {
    let mut opts = BTreeMap::new();
    let mut files = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if let Some(flag) = a.strip_prefix("--") {
            let v = it.next().ok_or_else(|| format!("--{flag} needs a value"))?;
            opts.insert(flag.to_owned(), v.clone());
        } else {
            files.push(a.clone());
        }
    }
    if files.is_empty() {
        return Err("no log given".into());
    }
    Ok((opts, files))
}

fn number(opts: &BTreeMap<String, String>, key: &str) -> Result<Option<f64>, String> {
    opts.get(key)
        .map(|v| v.parse().map_err(|_| format!("--{key}: not a number: {v}")))
        .transpose()
}

fn run(args: &[String]) -> Result<u8, String> {
    let (cmd, rest) = args.split_first().ok_or(USAGE)?;
    let (opts, files) = options(rest)?;
    let logs = files
        .iter()
        .map(|f| {
            std::fs::read(f)
                .map(|b| parse_log(&String::from_utf8_lossy(&b)))
                .map_err(|e| format!("{f}: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    match cmd.as_str() {
        "report" => {
            let changes = compare(&logs);
            print!("{}", render(&changes));
            // A run that crashed, or stopped before printing a figure, is
            // never dropped quietly: the result does not count.
            let mut incomplete = false;
            for (f, log) in files.iter().zip(&logs) {
                for c in &log.crashes {
                    println!("INCOMPLETE: {f}: {c}");
                    incomplete = true;
                }
            }
            for c in changes.iter().filter(|c| c.missing > 0) {
                println!(
                    "INCOMPLETE: {}: printed by one build only in {} round(s)",
                    c.name, c.missing
                );
                incomplete = true;
            }
            if incomplete {
                return Ok(4);
            }
            let Some(budget) = number(&opts, "budget")? else {
                return Ok(0);
            };
            let over: Vec<&Change> = changes.iter().filter(|c| c.gain() < -budget).collect();
            for c in &over {
                println!("OVER BUDGET ({budget}%): {}", c.name);
            }
            Ok(u8::from(!over.is_empty()))
        }
        "baseline" => {
            let metric = opts.get("metric").ok_or("baseline needs --metric")?;
            let quiet = number(&opts, "quiet")?;
            let spread = number(&opts, "spread")?.unwrap_or(5.0);
            let drift = number(&opts, "drift")?.unwrap_or(8.0);
            let found = baselines(&logs, metric, quiet, spread, drift)?;
            let mut void = Vec::new();
            for (i, (f, b)) in files.iter().zip(&found).enumerate() {
                if b.void.is_empty() {
                    println!("{f}: baseline {:.0}", b.value);
                } else {
                    println!("{f}: baseline {:.0}; VOID: {}", b.value, b.void.join(", "));
                    void.push((i + 1).to_string());
                }
            }
            // By position among the logs given: a shell may have rewritten
            // the paths on the way in.
            println!("void: {}", void.join(" "));
            Ok(if void.is_empty() { 0 } else { 3 })
        }
        "flush" => {
            let metric = opts.get("metric").ok_or("flush needs --metric")?;
            let ratio = number(&opts, "ratio")?.unwrap_or(1.5);
            let quiet = number(&opts, "quiet")?.map(|us| us * 1_000.0);
            let (slow, middle) = slow_flushes(&logs, metric, ratio, quiet)?;
            let from = if quiet.is_some() {
                "quiet disk"
            } else {
                "median over every run"
            };
            println!("flush reference ({from}): {}", show(middle, Kind::Time));
            for (log, round, v) in &slow {
                println!(
                    "{}: round {round}: flush {} is more than {ratio} times the reference; VOID",
                    files[log - 1],
                    show(*v, Kind::Time)
                );
            }
            for (log, round, _) in &slow {
                println!("slow: {log} {round}");
            }
            Ok(if slow.is_empty() { 0 } else { 3 })
        }
        _ => Err(USAGE.into()),
    }
}

const USAGE: &str = "usage: ab report [--budget PCT] LOG... | ab baseline --metric TEXT [--quiet VALUE] [--spread PCT] [--drift PCT] LOG... | ab flush --metric TEXT [--ratio X] [--quiet US] LOG...";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("ab: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-6 * b.abs().max(1.0)
    }

    #[test]
    fn test_a_rate_line_is_one_metric_better_higher() {
        let m = parse_line("B-3 emit, memory, no pipeline, 8 emitter(s):       157592 events/s");
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].name, "B-3 emit, memory, no pipeline, 8 emitter(s)");
        assert!(close(m[0].value, 157_592.0));
        assert_eq!(m[0].kind, Kind::Rate);
    }

    #[test]
    fn test_durations_are_read_in_nanoseconds_and_better_lower() {
        let m = parse_line(
            "B-4 one-step run, memory, inline: emit + dispatch 1.836µs/run, completion 1.4µs/step, 307241 runs/s",
        );
        let names: Vec<&str> = m.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "B-4 one-step run, memory, inline | emit + dispatch",
                "B-4 one-step run, memory, inline | completion",
                "B-4 one-step run, memory, inline",
            ]
        );
        assert!(close(m[0].value, 1836.0));
        assert_eq!(m[0].kind, Kind::Time);
        assert!(close(m[1].value, 1400.0));
        assert_eq!(m[2].kind, Kind::Rate);

        let m = parse_line("B-1 emit to durable ack, 1 emitter: p50 1.04ms, p99 850ns, max 2.5s");
        assert!(close(m[0].value, 1_040_000.0));
        assert!(close(m[1].value, 850.0));
        assert!(close(m[2].value, 2.5e9));
        assert_eq!(m[2].name, "B-1 emit to durable ack, 1 emitter | max");
        let m = parse_line("B-6 heartbeat in a running handler: 12.5 ns each (1000 calls)");
        assert!(close(m[0].value, 12.5));
        let m = parse_line("M-1 per run, 8-byte payload: 412 bytes/run, heartbeat 0.0000 allocs");
        assert_eq!(
            (m.len(), m[0].kind, m[1].kind),
            (2, Kind::Bytes, Kind::Allocs)
        );
    }

    #[test]
    fn test_other_lines_and_numbers_without_a_unit_are_not_metrics() {
        assert!(parse_line("events-io 0.6.0 on windows x86_64 (32 threads)").is_empty());
        assert!(parse_line("Benchmarking: 12 events/s").is_empty());
        assert!(parse_line("B-3 no colon 12 events/s").is_empty());
        assert!(parse_line("R-3 sub-tasks run again after a replacement: 0").is_empty());
    }

    const LOG: &str = "old=a new=b
== old round 1
B-3 emit, 1 emitter(s): 1000 events/s
B-4 run: emit 2µs/run
== new round 1
B-3 emit, 1 emitter(s): 1100 events/s
B-4 run: emit 1µs/run
== new round 2
B-3 emit, 1 emitter(s): 900 events/s
B-4 run: emit 3µs/run
== old round 2
B-3 emit, 1 emitter(s): 1000 events/s
B-4 run: emit 2µs/run
== done
";

    #[test]
    fn test_a_crash_or_a_figure_printed_by_one_build_only_is_counted() {
        let log = parse_log(
            "== old round 1
B-3 emit, 1 emitter(s): 1000 events/s
B-4 run: emit 2µs/run
== new round 1
B-3 emit, 1 emitter(s): 1100 events/s
== crash new round 1: exit 3
",
        );
        assert_eq!(log.crashes, ["crash new round 1: exit 3"]);
        let changes = compare(&[log]);
        let b4 = changes.iter().find(|c| c.name == "B-4 run | emit");
        assert_eq!(b4.map(|c| (c.rounds, c.missing)), Some((0, 1)));
        let b3 = changes.iter().find(|c| c.name == "B-3 emit, 1 emitter(s)");
        assert_eq!(b3.map(|c| c.missing), Some(0));
        let log = parse_log(LOG.replace("B-4 run: emit 1µs/run\n", "").as_str());
        let b4 = compare(&[log])
            .into_iter()
            .find(|c| c.name == "B-4 run | emit");
        assert_eq!(b4.map(|c| c.missing), Some(1));
    }

    #[test]
    fn test_rounds_pair_each_side_whatever_order_they_ran_in() {
        let log = parse_log(LOG);
        assert_eq!(log.rounds.len(), 2);
        assert_eq!(log.order, ["B-3 emit, 1 emitter(s)", "B-4 run | emit"]);
        let (old, new) = &log.rounds[&2];
        assert!(close(old["B-3 emit, 1 emitter(s)"].0, 1000.0));
        assert!(close(new["B-3 emit, 1 emitter(s)"].0, 900.0));
    }

    #[test]
    fn test_the_change_is_the_median_ratio_and_worse_follows_the_direction() {
        let changes = compare(&[parse_log(LOG), parse_log(LOG)]);
        let rate = &changes[0];
        // Ratios 1.1 and 0.9 twice: median 1.0, two of four rounds worse.
        assert!(close(rate.change, 0.0));
        assert_eq!((rate.worse, rate.rounds), (2, 4));
        assert_eq!(rate.per_log.len(), 2);
        let time = &changes[1];
        // Ratios 0.5 and 1.5: the 1.5 rounds (slower) are the worse ones.
        assert_eq!(time.worse, 2);
        assert_eq!(time.kind, Kind::Time);
        let rendered = render(&changes);
        assert!(rendered.contains("new worse in 2/4"), "{rendered}");
    }

    #[test]
    fn test_a_gain_is_positive_when_the_new_build_is_better() {
        let faster = "== old round 1\nB-1 x: 100 events/s\n== new round 1\nB-1 x: 110 events/s\n";
        let slower = "== old round 1\nB-1 x: 1µs\n== new round 1\nB-1 x: 1.1µs\n";
        let gain = |t: &str| compare(&[parse_log(t)])[0].gain();
        assert!(close(gain(faster), 10.0));
        assert!(close(gain(slower), -10.0));
    }

    fn log_with_baseline(old: &[f64]) -> Log {
        let mut t = String::new();
        for (i, v) in old.iter().enumerate() {
            let _ = writeln!(
                t,
                "== old round {}\nB-3 emit, 1 emitter(s): {v} events/s",
                i + 1
            );
            let _ = writeln!(
                t,
                "== new round {}\nB-3 emit, 1 emitter(s): {v} events/s",
                i + 1
            );
        }
        parse_log(&t)
    }

    #[test]
    fn test_a_run_on_a_slowed_disk_voids_its_round_and_its_rerun_replaces_it() {
        let run = |side: &str, n: u32, rate: u32, flush: u32| {
            format!(
                "== {side} round {n}\nB-8 pipeline, durable: {rate} runs/s, device flush p50 {flush}µs, device flush p99 900µs\n"
            )
        };
        let mut a = String::new();
        for n in 1..=4 {
            a += &run("old", n, 20_000, 330);
            a += &run("new", n, 30_000, if n == 3 { 2_200 } else { 335 });
        }
        let b = run("old", 1, 20_000, 340) + &run("new", 1, 30_000, 320);
        let logs = [parse_log(&a), parse_log(&b)];
        let (slow, middle) = slow_flushes(&logs, "device flush p50", 1.5, None).unwrap_or_default();
        assert!(close(middle, 332_500.0), "{middle}");
        assert_eq!(slow.len(), 1, "{slow:?}");
        assert_eq!((slow[0].0, slow[0].1), (1, 3));
        // The round runs again and is appended: the rerun's figures stand,
        // the slow run's are gone, and nothing is void any more.
        a += "== rerun of round 3\n";
        a += &run("old", 3, 20_000, 330);
        a += &run("new", 3, 31_000, 333);
        let logs = [parse_log(&a), parse_log(&b)];
        let (slow, _) = slow_flushes(&logs, "device flush p50", 1.5, None).unwrap_or_default();
        assert!(slow.is_empty(), "{slow:?}");
        let rate = &compare(&logs)[0];
        assert_eq!(rate.rounds, 5);
        assert!(slow_flushes(&logs, "B-9", 1.5, None).is_err());
    }

    #[test]
    fn test_a_disk_slowed_for_the_whole_job_voids_every_round_against_a_quiet_disk() {
        let run = |side: &str, n: u32, flush: u32| {
            format!(
                "== {side} round {n}\nB-8 pipeline, durable: 6000 runs/s, device flush p50 {flush}µs\n"
            )
        };
        let mut a = String::new();
        for n in 1..=4 {
            a += &run("old", n, 2_040);
            a += &run("new", n, 2_060);
        }
        let logs = [parse_log(&a)];
        // Against its own median every run looks normal.
        let (slow, _) = slow_flushes(&logs, "device flush p50", 1.5, None).unwrap_or_default();
        assert!(slow.is_empty(), "{slow:?}");
        // Against a quiet disk's 330 us every round is void.
        let (slow, reference) =
            slow_flushes(&logs, "device flush p50", 1.5, Some(330_000.0)).unwrap_or_default();
        assert!(close(reference, 330_000.0), "{reference}");
        assert_eq!(slow.len(), 4, "{slow:?}");
    }

    #[test]
    fn test_a_repeat_whose_baseline_drifts_is_void() {
        let logs = [
            log_with_baseline(&[1_030_000.0, 1_040_000.0, 1_035_000.0]),
            log_with_baseline(&[1_015_000.0]),
            log_with_baseline(&[815_000.0]),
        ];
        let b = baselines(&logs, "B-3 emit", Some(1_020_000.0), 5.0, 8.0).unwrap_or_default();
        assert!(close(b[0].value, 1_035_000.0));
        assert!(b[0].void.is_empty() && b[1].void.is_empty(), "{b:?}");
        // 815k: -20% from the median (1.015M) and from the quiet figure;
        // it moves neither of the others.
        assert_eq!(b[2].void.len(), 2, "{b:?}");
        assert!(baselines(&logs, "B-9", None, 5.0, 8.0).is_err());
    }
}
