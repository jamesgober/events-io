//! The decisions of counting a step that ends its own process (D-088), as
//! pure functions: no I/O, no clock, no lock. The slot file, the open and
//! the monitor call them; the model of lives in the tests drives the same
//! functions.
//!
//! - Two unclean deaths without a return or progress make a suspect.
//! - A life is a marking life or a free one, decided at the open from what
//!   the last life left ([`next_life`]). In a free life suspects run at once
//!   and nothing is counted.
//! - In a marking life suspects wait for the quiet time, then those whose
//!   last death came early enough in their run are marked one at a time,
//!   the least recently marked first ([`eligible`], [`mark_order`]), each
//!   for a flat window. The rest then start together, unmarked.
//! - A death counts only against the step marked when it came
//!   ([`counted`]).
//! - The app crashes counted since the step's last progress are what the
//!   poison check adds up, with every other verdict ([`app_crash`],
//!   [`counted_fences`]).

use std::cmp::Ordering;

use crate::{id::RunId, ledger::entry::Verdict};

/// The suspicions that make a step a suspect.
pub(crate) const SUSPECT: u16 = 2;

/// How often the header saves the age of the life while local work is in
/// hand, in ms. The age a death leaves behind is the last one saved, so it
/// is up to this much short of the death.
pub(crate) const SAVE_MS: u64 = 1_000;

/// How far short of the real end of an unclean life its saved age may be,
/// with room to spare: one [`SAVE_MS`], since the age is saved that
/// often, and as much again for a save that comes late on a busy machine.
/// A clean stop saves its exact age. So a clean life shows it outlived
/// the unclean ones only if it lived this much longer than their saved
/// ages ([`waives_wait`]), and the quiet wait adds it to them.
pub(crate) const SAVED_SHORT_MS: u64 = 2 * SAVE_MS;

/// A suspect is marked only if its last death came at most this long
/// before the end of a window: 8 s into its run for a window of 10 s. A
/// death's age is a saved age less the step's start, so it may be short by
/// as much as a life's saved age is.
pub(crate) const MARGIN_MS: u64 = SAVED_SHORT_MS;

/// The token a compaction restates an app crash's fence with: epoch 0,
/// which no token handed out ever has, and not 0, which is any other
/// restated fence.
pub(crate) const RESTATED_APP_CRASH: u64 = 1;

/// What the header says of the life that just ended, and of the lives
/// before it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Ended {
    /// It was a marking life.
    pub(crate) marking: bool,
    /// A suspect got the mark in it.
    pub(crate) marked: bool,
    /// A suspect still waited when it ended: held aside, or given the mark
    /// and not yet started.
    pub(crate) waiting: bool,
    /// It ended with `shutdown` or a drop.
    pub(crate) clean: bool,
    /// It ended cleanly before it outlived the last unclean lives by
    /// [`SAVED_SHORT_MS`], so it does not waive the next quiet wait
    /// ([`waives_wait`]).
    pub(crate) short: bool,
    /// Free lives still owed when it began.
    pub(crate) owed: u8,
    /// Marking lives in a row before it that each left a suspect waiting,
    /// or stopped cleanly after marking one.
    pub(crate) waited: u8,
}

/// What the next life starts with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Next {
    /// Free lives owed: the next life marks only if none is.
    pub(crate) owed: u8,
    /// Marking lives in a row that each left a suspect waiting.
    pub(crate) waited: u8,
}

/// The lives after `e`. A marking life is followed by one free life if it
/// ended uncleanly, by two if nobody got the mark in it; two marking lives
/// in a row that each left a suspect waiting are followed by one free
/// life, however they ended. A clean stop that came while a suspect held
/// the mark, or after it had, counts as leaving it waiting: a job that
/// always stops before the suspect returns would otherwise mark it in
/// every life and never let it finish. A life that does not mark, free or with no
/// suspect, uses up one free life owed. A short clean life that marked
/// nobody and left nobody waiting changes nothing, free or marking: a
/// check or a migration that opens the directory and shuts down runs no
/// suspect, and must neither take the free life of the application's next
/// start nor restart the row of lives that left a suspect waiting.
pub(crate) fn next_life(e: Ended) -> Next {
    if e.short && (!e.marking || (!e.marked && !e.waiting)) {
        return Next {
            owed: e.owed,
            waited: e.waited,
        };
    }
    if !e.marking {
        return Next {
            owed: e.owed.saturating_sub(1),
            waited: e.waited,
        };
    }
    // A clean stop that cut off a marked suspect left it waiting as surely
    // as one that came before its turn.
    let waited = if e.waiting || (e.clean && e.marked) {
        e.waited.saturating_add(1)
    } else {
        0
    };
    let owed = match (e.clean, e.marked) {
        (true, _) => u8::from(waited >= 2),
        (false, true) => 1,
        (false, false) => 2,
    };
    Next {
        owed,
        waited: if owed > 0 { 0 } else { waited },
    }
}

/// Whether the life that just ended waives the next life's quiet wait: it
/// stopped cleanly after `lived_ms`, at least [`SAVED_SHORT_MS`] longer
/// than the longest of the saved ages of the last unclean `lives`. A
/// shorter clean life, a check or a migration that opens the directory
/// and shuts down, shows nothing about what ends the process.
pub(crate) fn waives_wait(clean: bool, lived_ms: u64, lives: &[u64]) -> bool {
    let longest = lives.iter().copied().max().unwrap_or(0);
    clean && lived_ms >= longest.saturating_add(SAVED_SHORT_MS)
}

/// Whether the life that starts with `next` marks: a life with no suspect
/// is free.
pub(crate) fn marks(next: Next, suspects: bool) -> bool {
    suspects && next.owed == 0
}

/// A suspect as the mark's order sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cand {
    pub(crate) run: RunId,
    pub(crate) step: u16,
    pub(crate) suspicions: u16,
    /// The open it first became a suspect at.
    pub(crate) since: u64,
    /// How far into its run its last death came, in ms.
    pub(crate) age_ms: u64,
    /// The open it was last marked in; 0 if never.
    pub(crate) marked: u64,
}

/// Whether `c` may be marked in the life of open `open`, with windows of
/// `window_ms`: a suspect not yet marked in this life whose last death
/// came inside the window, with [`MARGIN_MS`] to spare. A step that died
/// later is not caught by the window, and marking it would only expose
/// the others.
pub(crate) fn eligible(c: &Cand, window_ms: u64, open: u64) -> bool {
    c.suspicions >= SUSPECT && c.marked != open && in_window(c.age_ms, window_ms)
}

/// Whether a death `age_ms` into a run is early enough for windows of
/// `window_ms`, with [`MARGIN_MS`] to spare.
pub(crate) fn in_window(age_ms: u64, window_ms: u64) -> bool {
    age_ms <= window_ms.saturating_sub(MARGIN_MS)
}

/// The order of the mark: the least recently marked first, then the order
/// they became suspects.
pub(crate) fn mark_order(a: &Cand, b: &Cand) -> Ordering {
    a.marked
        .cmp(&b.marked)
        .then(a.since.cmp(&b.since))
        .then(a.run.cmp(&b.run))
        .then(a.step.cmp(&b.step))
}

/// The suspect marked next among `cands`, if any is eligible.
pub(crate) fn next_marked(cands: &[Cand], window_ms: u64, open: u64) -> Option<usize> {
    cands
        .iter()
        .enumerate()
        .filter(|(_, c)| eligible(c, window_ms, open))
        .min_by(|(_, a), (_, b)| mark_order(a, b))
        .map(|(i, _)| i)
}

/// How far into its run a step was when the process died: the time the
/// process had lived at its last header write, less the time its handler
/// started, at least 0. Only for a slot written in the same boot.
pub(crate) fn death_age(lived_ms: u64, start_ms: u64) -> u64 {
    lived_ms.saturating_sub(start_ms)
}

/// What the replayed ledger holds for the step a slot names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seen {
    /// Its run is live: not finished, not in the dead letters.
    pub(crate) live: bool,
    /// The step can run again: its run is not ending (cancelled, or
    /// another step failed for good), or it is a compensation. A step that
    /// cannot is never counted: a count would put its run in the dead
    /// letters, and its compensations would wait for a replay.
    pub(crate) again: bool,
    /// The step is done, skipped or failed for good.
    pub(crate) settled: bool,
    /// The token the ledger has it running under, if any.
    pub(crate) running: Option<u64>,
    /// The newest token of any entry for the step; 0 if none.
    pub(crate) newest: u64,
}

/// Whether a slot written under `token` shows an attempt that ran and has
/// no recorded end, at an open of epoch `epoch` (PROCESS-CRASHES.md section
/// 5.1). The slot is the evidence that the attempt ran: its `TaskStarted`
/// need not have reached the disk, since `dispatch` does not wait for it
/// and a handler can end the process first. The ledger says only whether
/// the attempt ended: a result, a failure or a fence under its token, or a
/// newer attempt. A token whose epoch is not older than the open's comes
/// from a ledger since rolled back, or from another one.
///
/// "Newer than every token" holds only for the life just before this
/// open: a snapshot forgets the tokens of starts, fences, checkpoints and
/// sub-tasks, so an older slot could pass it after the step moved on (a
/// life on 0.7.1, which keeps no slot file, then a snapshot). For a slot of
/// an older epoch the ledger must have the step running under its token,
/// as in the first draft of 0.7.2.
pub(crate) fn ran_unended(token: u64, epoch: u32, s: &Seen) -> bool {
    let of = u32::try_from(token >> 32).unwrap_or(u32::MAX);
    s.live
        && s.again
        && !s.settled
        && of != 0
        && of < epoch
        && (s.running == Some(token) || (token > s.newest && last_life(of, epoch)))
}

/// Whether epoch `of` is the life just before an open of epoch `epoch`:
/// the only life whose slots are evidence without the step running under
/// their token ([`ran_unended`]).
fn last_life(of: u32, epoch: u32) -> bool {
    of.saturating_add(1) == epoch
}

/// Whether a death is counted against a step: its slot was marked `alone`
/// when the process died, and it was a suspect then.
pub(crate) fn counted(alone: bool, had: u16) -> bool {
    alone && had >= SUSPECT
}

/// Whether a fence is an app crash, counted from the slot file at an open:
/// a `crashed` verdict whose token is from an epoch older than the one of
/// the open that wrote it. `epoch` is the newest epoch replayed so far, and
/// `fresh` says that nothing but app crashes was recorded since it began,
/// as an open records them before anything else; a worker crash after the
/// token counter ran out in the middle of a life is not fresh. A fence a
/// compaction restated is an app crash only with [`RESTATED_APP_CRASH`].
pub(crate) fn app_crash(verdict: Verdict, token: u64, epoch: u32, fresh: bool) -> bool {
    if verdict != Verdict::Crashed {
        return false;
    }
    if token == RESTATED_APP_CRASH {
        return true;
    }
    let of = u32::try_from(token >> 32).unwrap_or(u32::MAX);
    fresh && of != 0 && of < epoch
}

/// The fences the poison check counts: those of the current series
/// (`fences[series..]`), less the app crashes before the step's last
/// progress (`progress_at`, an index into the fences). `app` says which
/// fences are app crashes.
pub(crate) fn counted_fences(app: &[bool], series: usize, progress_at: usize) -> u32 {
    let n = app
        .iter()
        .enumerate()
        .skip(series)
        .filter(|(i, a)| !(**a && *i < progress_at))
        .count();
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// Whether one more fence makes a step a poison task, with `counted`
/// fences before it and `max` replacements allowed.
pub(crate) fn poisoned(counted: u32, max: u32) -> bool {
    counted.saturating_add(1) > max
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ended(marking: bool, marked: bool, waiting: bool, clean: bool) -> Ended {
        Ended {
            marking,
            marked,
            waiting,
            clean,
            short: false,
            owed: 0,
            waited: 0,
        }
    }

    #[test]
    fn test_free_lives_follow_a_marking_life() {
        // Unclean with a mark: one free life; with none: two.
        assert_eq!(next_life(ended(true, true, false, false)).owed, 1);
        assert_eq!(next_life(ended(true, false, false, false)).owed, 2);
        // Clean: none, unless two in a row left a suspect waiting.
        assert_eq!(next_life(ended(true, true, true, true)).owed, 0);
        let mut e = ended(true, true, true, true);
        e.waited = 1;
        assert_eq!(next_life(e), Next { owed: 1, waited: 0 });
        // Unclean also restarts the row.
        e.clean = false;
        assert_eq!(next_life(e), Next { owed: 1, waited: 0 });
        // A life that does not mark uses up one owed, and keeps the row.
        let free = Ended {
            owed: 2,
            waited: 1,
            ..Ended::default()
        };
        assert_eq!(next_life(free), Next { owed: 1, waited: 1 });
        assert_eq!(next_life(Ended::default()), Next { owed: 0, waited: 0 });
        // A clean marking life that marked a suspect counts in the row as
        // one that left a suspect waiting: its clean stop cut the suspect
        // off, and a job that always stops before the suspect returns
        // would otherwise never let it run.
        let mut e = ended(true, true, false, true);
        e.waited = 1;
        assert_eq!(next_life(e), Next { owed: 1, waited: 0 });
        e.waited = 0;
        assert_eq!(next_life(e), Next { owed: 0, waited: 1 });
        // A marking life that marked nobody and left nobody waiting
        // restarts the row.
        let mut e = ended(true, false, false, true);
        e.waited = 1;
        assert_eq!(next_life(e), Next { owed: 0, waited: 0 });
        // A free life that stopped cleanly before it outlived the last
        // unclean ones uses up nothing; a marking one that left a suspect
        // waiting counts as any.
        let short = Ended {
            clean: true,
            short: true,
            ..free
        };
        assert_eq!(next_life(short), Next { owed: 2, waited: 1 });
        let short = Ended {
            marking: true,
            waiting: true,
            ..short
        };
        assert_eq!(next_life(short), Next { owed: 1, waited: 0 });
        // A short clean marking life that marked nobody and left nobody
        // waiting, a check, changes nothing either: the row of lives that
        // left a suspect waiting stays, and its free life comes.
        let check = Ended {
            marking: true,
            clean: true,
            short: true,
            waited: 1,
            ..Ended::default()
        };
        assert_eq!(next_life(check), Next { owed: 0, waited: 1 });
        let job = Ended {
            marking: true,
            waiting: true,
            clean: true,
            short: true,
            waited: 1,
            ..Ended::default()
        };
        assert_eq!(next_life(job), Next { owed: 1, waited: 0 });
        // A short clean life that marked a suspect cut it off: it counts.
        assert_eq!(
            next_life(Ended {
                marked: true,
                ..check
            }),
            Next { owed: 1, waited: 0 }
        );
        assert!(marks(Next::default(), true));
        assert!(!marks(Next::default(), false));
        assert!(!marks(Next { owed: 1, waited: 0 }, true));
    }

    fn cand(n: u8, age_ms: u64, marked: u64, since: u64) -> Cand {
        Cand {
            run: RunId::from_bytes([n; 16]),
            step: 0,
            suspicions: 2,
            since,
            age_ms,
            marked,
        }
    }

    #[test]
    fn test_only_early_deaths_are_marked_least_recently_marked_first() {
        let w = 10_000;
        assert!(eligible(&cand(1, 8_000, 0, 1), w, 5));
        assert!(!eligible(&cand(1, 8_001, 0, 1), w, 5));
        // Marked in this life already.
        assert!(!eligible(&cand(1, 0, 5, 1), w, 5));
        let mut one = cand(1, 0, 0, 1);
        one.suspicions = 1;
        assert!(!eligible(&one, w, 5));
        let c = [
            cand(1, 0, 4, 1),
            cand(2, 15_000, 0, 1),
            cand(3, 3_000, 3, 2),
            cand(4, 3_000, 3, 1),
        ];
        assert_eq!(next_marked(&c, w, 5), Some(3));
        assert_eq!(next_marked(&c[..2], w, 5), Some(0));
        assert_eq!(next_marked(&c[1..2], w, 5), None);
    }

    /// A clean life waives the next quiet wait only if it lived 2 s longer
    /// than the longest saved age of the last unclean lives.
    #[test]
    fn test_only_a_clean_life_that_outlasts_the_unclean_ones_waives_the_wait() {
        let lives = [5_000, 2_000, 0, 0];
        assert!(waives_wait(true, 7_000, &lives));
        assert!(!waives_wait(true, 6_999, &lives));
        assert!(!waives_wait(true, 5_000, &lives));
        assert!(!waives_wait(false, 60_000, &lives));
        // An application that dies 0.7 s in saves an age of a few ms, from
        // when its work started: a check of 0.3 s, or of 1.2 s, keeps the
        // wait.
        let early = [10, 10, 0, 0];
        assert!(!waives_wait(true, 300, &early));
        assert!(!waives_wait(true, 1_200, &early));
        assert!(waives_wait(true, 2_010, &early));
        // No unclean life yet: a clean one of 2 s.
        assert!(waives_wait(true, 2_000, &[0; 4]));
        assert!(!waives_wait(true, 1_999, &[0; 4]));
    }

    #[test]
    fn test_a_death_counts_only_against_a_marked_suspect() {
        assert!(counted(true, 2));
        assert!(!counted(true, 1));
        assert!(!counted(false, 5));
        assert_eq!(death_age(10_000, 4_000), 6_000);
        assert_eq!(death_age(1_000, 4_000), 0);
    }

    /// Every field of what the ledger holds, and the token against it.
    #[test]
    fn test_a_slot_shows_an_attempt_that_ran_and_has_no_recorded_end() {
        let t = |epoch: u64, n: u64| (epoch << 32) | n;
        let seen = |running: Option<u64>, newest: u64| Seen {
            live: true,
            again: true,
            settled: false,
            running,
            newest,
        };
        let token = t(2, 7);
        // (token, open's epoch, what the ledger holds, counts)
        let cases = [
            // Its start on the disk, nothing after it: as before.
            (token, 3, seen(Some(token), token), true),
            // Its start never landed: the step is ready, or retrying,
            // with an older token, or has no token at all.
            (token, 3, seen(None, t(2, 6)), true),
            (token, 3, seen(None, 0), true),
            // A step restated by a snapshot: not running, older tokens.
            (token, 3, seen(None, t(1, 9)), true),
            // The fence of an earlier attempt never landed; this attempt
            // replaced it.
            (token, 3, seen(Some(t(2, 6)), t(2, 6)), true),
            // The attempt ended: a failure or a fence under its token.
            (token, 3, seen(None, token), false),
            // A newer attempt: this one was fenced.
            (token, 3, seen(Some(t(2, 8)), t(2, 8)), false),
            (token, 3, seen(None, t(2, 8)), false),
            // The run finished, or is in the dead letters; the step is
            // settled.
            (
                token,
                3,
                Seen {
                    live: false,
                    ..seen(Some(token), token)
                },
                false,
            ),
            (
                token,
                3,
                Seen {
                    settled: true,
                    ..seen(None, 0)
                },
                false,
            ),
            // The token's epoch: older than the open's, never the open's or
            // newer (a ledger restored from an earlier life), never 0.
            (token, 2, seen(None, 0), false),
            (token, 1, seen(Some(token), token), false),
            (t(0, 7), 3, seen(None, 0), false),
            // A slot of an older life than the one just before the open:
            // counted only if the ledger has the step running under its
            // token. Its later tokens may be gone with a snapshot.
            (t(1, 1), 3, seen(None, 0), false),
            (t(1, 1), 3, seen(None, t(1, 0)), false),
            (t(1, 1), 3, seen(Some(t(1, 1)), t(1, 1)), true),
            // A step that cannot run again: its run is ending, and it is
            // not a compensation. Running under the token or not.
            (
                token,
                3,
                Seen {
                    again: false,
                    ..seen(Some(token), token)
                },
                false,
            ),
            (
                token,
                3,
                Seen {
                    again: false,
                    ..seen(None, 0)
                },
                false,
            ),
        ];
        for (i, (token, epoch, s, want)) in cases.iter().enumerate() {
            assert_eq!(ran_unended(*token, *epoch, s), *want, "case {i}: {s:?}");
        }
    }

    #[test]
    fn test_an_app_crash_is_a_crashed_fence_of_an_older_epoch_while_fresh() {
        let t = |epoch: u64| (epoch << 32) | 5;
        assert!(app_crash(Verdict::Crashed, t(2), 3, true));
        assert!(!app_crash(Verdict::Crashed, t(2), 3, false));
        assert!(!app_crash(Verdict::Crashed, t(3), 3, true));
        assert!(!app_crash(Verdict::Frozen, t(2), 3, true));
        // Restated: 1 is an app crash, 0 is not.
        assert!(app_crash(Verdict::Crashed, RESTATED_APP_CRASH, 3, false));
        assert!(!app_crash(Verdict::Crashed, 0, 3, true));
    }

    #[test]
    fn test_progress_forgives_only_the_app_crashes_before_it() {
        // app, worker, app | progress | app
        let app = [true, false, true, true];
        assert_eq!(counted_fences(&app, 0, 0), 4);
        assert_eq!(counted_fences(&app, 0, 3), 2);
        assert_eq!(counted_fences(&app, 0, 4), 1);
        // An earlier series is not counted.
        assert_eq!(counted_fences(&app, 2, 0), 2);
        assert!(poisoned(3, 3));
        assert!(!poisoned(2, 3));
    }
}
