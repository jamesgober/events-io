//! Cron expressions: five fields (minute, hour, day of month, month, day of
//! week), in UTC, to the minute.
//!
//! A field is `*`, a number, a range `a-b`, any of those with a step
//! (`*/15`, `10-50/10`), or a comma list of them. Months and days of the
//! week also take their three-letter English names (`jan`, `mon`), in any
//! case; day of week 0 and 7 are both Sunday. When both the day of month and
//! the day of week are restricted (neither starts with `*`), a day matches
//! if either does, as in Vixie cron.
//!
//! The text is hostile input (pipeline files): its length is capped, every
//! number is range-checked, and an expression that never fires is refused.
//! The next-tick search jumps a whole month, day or hour at a time where a
//! field does not match, and gives up after eight years, which is enough to
//! find the 29th of February across 2100 (PLAN T-12, D-052).

use std::sync::Arc;

/// The longest expression accepted, in bytes.
pub(crate) const CRON_MAX: usize = 256;

const MINUTE_MS: u64 = 60_000;
const HOUR_MS: u64 = 60 * MINUTE_MS;
const DAY_MS: u64 = 24 * HOUR_MS;
/// How far the next-tick search looks.
const SEARCH_MS: u64 = 8 * 366 * DAY_MS;

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const DAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/// A parsed cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cron {
    text: Arc<str>,
    minutes: u64,
    hours: u32,
    /// Bits 1 to 31.
    doms: u32,
    /// Bits 1 to 12.
    months: u16,
    /// Bits 0 to 6, Sunday first.
    dows: u8,
    dom_any: bool,
    dow_any: bool,
}

/// One field's bounds and names.
struct Field {
    what: &'static str,
    min: u32,
    max: u32,
    names: &'static [&'static str],
    /// The first name's number.
    base: u32,
}

const FIELDS: [Field; 5] = [
    Field {
        what: "minute",
        min: 0,
        max: 59,
        names: &[],
        base: 0,
    },
    Field {
        what: "hour",
        min: 0,
        max: 23,
        names: &[],
        base: 0,
    },
    Field {
        what: "day of month",
        min: 1,
        max: 31,
        names: &[],
        base: 0,
    },
    Field {
        what: "month",
        min: 1,
        max: 12,
        names: &MONTHS,
        base: 1,
    },
    Field {
        what: "day of week",
        min: 0,
        max: 7,
        names: &DAYS,
        base: 0,
    },
];

impl Field {
    fn value(&self, s: &str) -> Result<u32, String> {
        if let Some(i) = self.names.iter().position(|n| n.eq_ignore_ascii_case(s)) {
            return Ok(self.base + u32::try_from(i).unwrap_or(0));
        }
        if s.is_empty() || s.len() > 2 || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("{s:?} is not a {}", self.what));
        }
        let v: u32 = s.parse().map_err(|_| format!("{s:?} is not a number"))?;
        if v < self.min || v > self.max {
            return Err(format!(
                "{} {v} is out of range ({} to {})",
                self.what, self.min, self.max
            ));
        }
        Ok(v)
    }

    /// The bits a field sets, and whether it starts with `*`.
    fn parse(&self, text: &str) -> Result<(u64, bool), String> {
        let mut bits = 0u64;
        let any = text.starts_with('*');
        for part in text.split(',') {
            let (range, step) = match part.split_once('/') {
                Some((r, s)) => {
                    let step: u32 =
                        if !s.is_empty() && s.len() <= 2 && s.bytes().all(|b| b.is_ascii_digit()) {
                            s.parse().unwrap_or(0)
                        } else {
                            return Err(format!("step {s:?} is not a number"));
                        };
                    if step == 0 || step > self.max {
                        return Err(format!("step {step} is out of range for the {}", self.what));
                    }
                    (r, Some(step))
                }
                None => (part, None),
            };
            let (lo, hi) = if range == "*" {
                (self.min, self.max)
            } else if let Some((a, b)) = range.split_once('-') {
                let (a, b) = (self.value(a)?, self.value(b)?);
                if a > b {
                    return Err(format!("range {range:?} runs backwards"));
                }
                (a, b)
            } else {
                let v = self.value(range)?;
                // `5/15` means from 5 to the end, every 15.
                (v, if step.is_some() { self.max } else { v })
            };
            let step = step.unwrap_or(1);
            let mut v = lo;
            while v <= hi {
                bits |= 1u64 << v;
                v += step;
            }
        }
        Ok((bits, any))
    }
}

impl Cron {
    /// Parses an expression, or says what is wrong with it.
    pub(crate) fn parse(text: &str) -> Result<Self, String> {
        if text.len() > CRON_MAX {
            return Err(format!("it is over {CRON_MAX} bytes"));
        }
        let fields: Vec<&str> = text.split_ascii_whitespace().collect();
        if fields.len() != 5 {
            return Err(
                "it needs five fields: minute, hour, day of month, month, day of week".into(),
            );
        }
        let mut out = [(0u64, false); 5];
        for (i, (f, t)) in FIELDS.iter().zip(&fields).enumerate() {
            out[i] = f.parse(t).map_err(|e| format!("{}: {e}", f.what))?;
        }
        let (dows, dow_any) = out[4];
        // Day 7 is Sunday too.
        let dows = (dows | (dows >> 7)) & 0x7f;
        let cron = Self {
            text: text.into(),
            minutes: out[0].0,
            hours: u32::try_from(out[1].0).unwrap_or(0),
            doms: u32::try_from(out[2].0).unwrap_or(0),
            months: u16::try_from(out[3].0).unwrap_or(0),
            dows: u8::try_from(dows).unwrap_or(0),
            dom_any: out[2].1,
            dow_any,
        };
        // A day of month no chosen month has (the 30th of February) never
        // fires; the search from a leap year's start finds every other.
        if cron
            .next_after(days_from_civil(2096, 1, 1) * DAY_MS)
            .is_none()
        {
            return Err("it never fires".into());
        }
        Ok(cron)
    }

    /// The expression as written.
    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }

    fn day_matches(&self, day: u64) -> bool {
        let (_, _, d) = civil_from_days(day);
        let dom = self.doms & (1 << d) != 0;
        let dow = self.dows & (1 << ((day + 4) % 7)) != 0;
        // A field starting with `*` holds every day it allows, so both must
        // match; with both restricted, either may (Vixie cron).
        if self.dom_any || self.dow_any {
            dom && dow
        } else {
            dom || dow
        }
    }

    /// The first tick strictly after `ms` (milliseconds since the Unix
    /// epoch, UTC), if there is one within eight years.
    pub(crate) fn next_after(&self, ms: u64) -> Option<u64> {
        let limit = ms.saturating_add(SEARCH_MS);
        let mut t = (ms / MINUTE_MS).checked_add(1)?.checked_mul(MINUTE_MS)?;
        while t <= limit {
            let day = t / DAY_MS;
            let (y, m, _) = civil_from_days(day);
            if self.months & (1 << m) == 0 {
                // The first day of the next month.
                let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
                t = days_from_civil(ny, nm, 1).checked_mul(DAY_MS)?;
                continue;
            }
            if !self.day_matches(day) {
                t = (day + 1).checked_mul(DAY_MS)?;
                continue;
            }
            let in_day = t % DAY_MS;
            let h = in_day / HOUR_MS;
            if self.hours & (1 << h) == 0 {
                t = t - in_day % HOUR_MS + HOUR_MS;
                continue;
            }
            let min = (in_day % HOUR_MS) / MINUTE_MS;
            if self.minutes & (1 << min) == 0 {
                t += MINUTE_MS;
                continue;
            }
            return Some(t);
        }
        None
    }

    /// The last tick in `(after, now]`, if there is one. Looks back in
    /// growing windows (an hour, a day, a month, a year, eight years) and
    /// walks forward through the first window that holds a tick, so a dense
    /// expression is walked over a short window only.
    pub(crate) fn last_in(&self, after: u64, now: u64) -> Option<u64> {
        if now <= after {
            return None;
        }
        for back in [HOUR_MS, DAY_MS, 31 * DAY_MS, 366 * DAY_MS, SEARCH_MS] {
            let from = now.saturating_sub(back).max(after);
            let Some(mut t) = self.next_after(from).filter(|t| *t <= now) else {
                if from == after {
                    return None;
                }
                continue;
            };
            while let Some(n) = self.next_after(t).filter(|n| *n <= now) {
                t = n;
            }
            return Some(t);
        }
        None
    }
}

/// Days since 1970-01-01 of a civil date (proleptic Gregorian), for
/// `y >= 1970`.
fn days_from_civil(y: u64, m: u64, d: u64) -> u64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date (year, month, day) of a day since 1970-01-01.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// The fuzz check: parsing never panics, and a parsed expression's next
/// tick is after the time asked, on a minute, and a tick itself.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    let Ok(text) = std::str::from_utf8(data) else {
        return Ok(());
    };
    let Ok(cron) = Cron::parse(text) else {
        return Ok(());
    };
    let mut at = days_from_civil(2026, 12, 17) * DAY_MS + 12_345;
    for _ in 0..4 {
        let Some(next) = cron.next_after(at) else {
            return Err(format!("{text:?} parsed but found no tick after {at}"));
        };
        if next <= at || next % MINUTE_MS != 0 {
            return Err(format!("{text:?}: tick {next} after {at}"));
        }
        if cron.last_in(at, next) != Some(next) {
            return Err(format!(
                "{text:?}: {next} is not the last tick up to itself"
            ));
        }
        at = next;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(y: u64, mo: u64, d: u64, h: u64, mi: u64) -> u64 {
        days_from_civil(y, mo, d) * DAY_MS + h * HOUR_MS + mi * MINUTE_MS
    }

    fn next(expr: &str, from: u64) -> Option<u64> {
        Cron::parse(expr).ok()?.next_after(from)
    }

    #[test]
    fn test_civil_dates_round_trip() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        for day in (0..200_000).step_by(37) {
            let (y, m, d) = civil_from_days(day);
            assert_eq!(days_from_civil(y, m, d), day);
        }
        // 2026-12-17 is a Thursday: (day + 4) % 7 == 4.
        assert_eq!((days_from_civil(2026, 12, 17) + 4) % 7, 4);
    }

    #[test]
    fn test_next_ticks() {
        let now = at(2026, 12, 17, 10, 30) + 5_000;
        assert_eq!(next("* * * * *", now), Some(at(2026, 12, 17, 10, 31)));
        assert_eq!(next("0 3 * * *", now), Some(at(2026, 12, 18, 3, 0)));
        assert_eq!(next("*/15 * * * *", now), Some(at(2026, 12, 17, 10, 45)));
        assert_eq!(
            next("10-50/20 * * * *", now),
            Some(at(2026, 12, 17, 10, 50))
        );
        assert_eq!(next("5/30 * * * *", now), Some(at(2026, 12, 17, 10, 35)));
        assert_eq!(next("0 9 * * mon", now), Some(at(2026, 12, 21, 9, 0)));
        assert_eq!(next("0 9 * * 7", now), Some(at(2026, 12, 20, 9, 0)));
        assert_eq!(next("0 7 * * mon-fri", now), Some(at(2026, 12, 18, 7, 0)));
        assert_eq!(next("0 0 1 JAN *", now), Some(at(2027, 1, 1, 0, 0)));
        assert_eq!(next("0 0 1,15 * *", now), Some(at(2027, 1, 1, 0, 0)));
        // Both days restricted: either matches (the 1st, or a Friday).
        assert_eq!(next("0 0 1 * fri", now), Some(at(2026, 12, 18, 0, 0)));
        // A day field starting with `*` makes both fields hold: Fridays on
        // odd days, so not the 18th but the 25th.
        assert_eq!(next("0 0 */2 * fri", now), Some(at(2026, 12, 25, 0, 0)));
        assert_eq!(next("0 0 * * fri", now), Some(at(2026, 12, 18, 0, 0)));
        // Strictly after: a tick at exactly `now` is not the next one.
        let on = at(2026, 12, 17, 11, 0);
        assert_eq!(next("0 * * * *", on), Some(at(2026, 12, 17, 12, 0)));
        // The 29th of February, across 2100 (not a leap year).
        assert_eq!(
            next("0 0 29 2 *", at(2097, 1, 1, 0, 0)),
            Some(at(2104, 2, 29, 0, 0))
        );
        assert_eq!(
            next("0 0 31 * *", at(2027, 2, 1, 0, 0)),
            Some(at(2027, 3, 31, 0, 0))
        );
    }

    #[test]
    fn test_last_in_finds_the_latest_missed_tick() -> Result<(), String> {
        let c = Cron::parse("0 3 * * *")?;
        let down = at(2026, 12, 1, 0, 0);
        let up = at(2026, 12, 17, 10, 0);
        assert_eq!(c.last_in(down, up), Some(at(2026, 12, 17, 3, 0)));
        assert_eq!(c.last_in(at(2026, 12, 17, 3, 0), up), None);
        assert_eq!(c.last_in(up, up), None);
        let every = Cron::parse("* * * * *")?;
        assert_eq!(every.last_in(0, up + 30_000), Some(up));
        let yearly = Cron::parse("0 0 1 1 *")?;
        assert_eq!(yearly.last_in(0, up), Some(at(2026, 1, 1, 0, 0)));
        Ok(())
    }

    #[test]
    fn test_bad_expressions_are_refused_with_a_reason() {
        for (text, reason) in [
            ("", "five fields"),
            ("* * * *", "five fields"),
            ("* * * * * *", "five fields"),
            ("60 * * * *", "out of range"),
            ("* 24 * * *", "out of range"),
            ("* * 0 * *", "out of range"),
            ("* * 32 * *", "out of range"),
            ("* * * 13 *", "out of range"),
            ("* * * * 8", "out of range"),
            ("*/0 * * * *", "step 0"),
            ("*/x * * * *", "not a number"),
            ("5-1 * * * *", "backwards"),
            ("0 7 * * Sat-SUN", "backwards"),
            ("1,,2 * * * *", "not a minute"),
            ("-1 * * * *", "not a minute"),
            ("+1 * * * *", "not a minute"),
            ("007 * * * *", "not a minute"),
            ("* * * foo *", "not a month"),
            ("0 0 30 2 *", "never fires"),
            ("0 0 31 4,6,9,11 *", "never fires"),
        ] {
            match Cron::parse(text) {
                Ok(c) => panic!("{text:?} parsed as {c:?}"),
                Err(e) => assert!(e.contains(reason), "{text:?} gave {e:?}, not {reason:?}"),
            }
        }
        assert!(Cron::parse(&"* ".repeat(200)).is_err());
        assert!(Cron::parse("0 0 29 2 *").is_ok());
        assert_eq!(
            Cron::parse(" 0  3 * * * ").map(|c| c.as_str().len()),
            Ok(12)
        );
    }

    #[test]
    fn test_the_fuzz_check_accepts_its_seeds() {
        for seed in [
            "* * * * *",
            "0 3 * * *",
            "*/7 1-5 */3 jan-jun 1-5",
            "0 0 29 2 *",
            "59 23 31 12 sat",
            "0 0 1 * 0,7",
        ] {
            assert_eq!(fuzz_check(seed.as_bytes()), Ok(()), "{seed}");
        }
        assert_eq!(fuzz_check(&[0xff, 0xfe]), Ok(()));
    }
}
