//! The tests' check that a compaction anywhere in a log changes nothing.
//!
//! The log is cut after each of its records in turn. The state a replay of
//! the records up to the cut builds is snapshotted, as a compaction there
//! would, and the snapshot replayed on its own: both states must be the
//! same, run by run and step by step (the walk of an ending run, its
//! compensations, the marks of at-most-once steps, the letters to come).
//! The records after the cut are then applied to both, and the runs each
//! touches must stay the same. Applying an entry reads nothing but the
//! state, so two states found equal stay so whatever follows, unless they
//! differ in something the picture leaves out; the records after the cut
//! are there to show that.
//!
//! Who runs it, on every log they leave: the random lives and the kill
//! tests (each case, every cut, followed for 24 records); the model (each
//! case and each death, every cut, followed to the end); the crash suite
//! (a sample of the crash states chosen by their number: the last cuts of
//! some, every cut of fewer, see [`crash_cuts`]; `EVENTS_IO_CRASH_CUTS=all`
//! checks every cut of every state, `none` none).
//!
//! # What the picture reads as equal
//!
//! Four things differ between the two replays without a difference in
//! what the engine does next, and the picture ([`run_picture`]) reads each
//! pair as one. A planted fault beside each, in the same field, is still
//! caught.
//!
//! 1. A mark of a clean failure, [`core::Mark::Failed`], reads as no mark.
//!    Its only reader is an `EffectStarted` of the same token, which turns
//!    it into a mark of token 0 (the outcome is unknown). The engine writes
//!    that entry only in the same unit as the failure, and a unit is one
//!    record, so no cut falls between them; the snapshot does not restate
//!    the failed mark, and nothing after the cut can read it.
//! 2. The fences are compared by what the poison check counts
//!    ([`core::Step::counted`]), not by the index of the last progress.
//!    That index is read nowhere else but by the snapshot itself, which
//!    restates the fences before it ahead of the progress and those after
//!    it behind, so a snapshot of either state counts the same again.
//! 3. A step waiting for a retry, with a fence since its last failure or
//!    progress, reads as ready. The fence took away the attempt the retry
//!    started, whose start a snapshot restates only while it runs: the
//!    replay of the snapshot finds the step still waiting for the retry,
//!    the full replay finds it ready. The retry's time is before that
//!    attempt began, so before the snapshot, and the step is due at once
//!    at the next open, as a ready one is. Only a wall clock set back past
//!    that time would hold it, until the clock reaches the time again.
//! 4. A step running under token 0 reads as ready. A snapshot restates so
//!    a compensation that was chosen and not yet started, to keep the next
//!    in the walk behind it. Token 0 is no attempt's: no result, failure or
//!    fence matches it, a start of a real attempt replaces it as it
//!    replaces ready, and an open makes every running step ready before
//!    anything is dispatched.
//!
//! Beside these, what lives in memory only is left out (tickets, the newest
//! token seen, the workers that failed a step, the attempt behind a mark of
//! token 0), and no cut is made right after an open's epoch, since an open
//! records its counts before anything else.

use std::collections::BTreeMap;

use super::*;
use crate::ledger::{codec, entry::Entry};

/// A state rebuilt by replay, as an open rebuilds it.
struct Replayed {
    shards: Vec<Shard>,
    registry: Registry,
    dedupe: Dedupe,
    last: Option<Arc<Event>>,
    fences: ReplayFences,
}

impl Replayed {
    /// An empty state that knows every pipeline version the log defines.
    fn new(log: &[Vec<Entry<'_>>]) -> Result<Self, String> {
        let keep = Keep {
            runs: usize::MAX,
            retention_ms: u64::MAX,
        };
        let mut s = Self {
            shards: (0..SHARDS).map(|_| Shard::new(keep)).collect(),
            registry: Registry::default(),
            dedupe: Dedupe::new(u64::MAX, DEDUPE_LIMIT),
            last: None,
            fences: ReplayFences::default(),
        };
        for e in log.iter().flatten() {
            if matches!(
                e,
                Entry::PipelineDefined { .. } | Entry::PipelineDefinedBy { .. }
            ) {
                s.apply(e)?;
            }
        }
        Ok(s)
    }

    fn apply(&mut self, e: &Entry<'_>) -> Result<(), String> {
        let ctx = self.fences.see(e);
        if matches!(e, Entry::CronTick { .. }) {
            return Ok(());
        }
        replay_entry(
            e,
            &mut self.shards,
            &mut self.registry,
            &mut self.dedupe,
            &mut self.last,
            ctx,
        )
        .map_err(|e| e.to_string())
    }

    /// Moves each run ended by intent whose effects are all settled to the
    /// history, as the engine does once a record is applied, and as an open
    /// does once its replay is over.
    fn settle(&mut self) {
        for sh in &mut self.shards {
            let ids: Vec<RunId> = sh.unsettled.keys().copied().collect();
            for id in ids {
                sh.settle_late(id);
            }
        }
    }

    /// What a compaction now would write for the runs, replayed on its own.
    fn compacted(&self, log: &[Vec<Entry<'_>>]) -> Result<Self, String> {
        let mut b = Self::new(log)?;
        b.apply(&Entry::SnapshotBegin {
            epoch: self.fences.ctx.epoch,
        })?;
        for sh in &self.shards {
            for r in sh
                .history
                .iter()
                .chain(sh.live.values())
                .chain(sh.dead.values())
                .chain(sh.unsettled.values())
            {
                for e in r.restate(false) {
                    b.apply(&e)?;
                }
            }
        }
        b.settle();
        Ok(b)
    }

    fn picture(&self, only: Option<RunId>) -> BTreeMap<RunId, String> {
        let mut out = BTreeMap::new();
        for sh in &self.shards {
            let all = [
                ("history", sh.history.iter().collect::<Vec<_>>()),
                ("live", sh.live.values().collect()),
                ("dead", sh.dead.values().collect()),
                ("unsettled", sh.unsettled.values().collect()),
            ];
            for (place, runs) in all {
                for r in runs {
                    if only.is_none_or(|o| o == r.id) {
                        let p = out.entry(r.id).or_insert_with(String::new);
                        p.push_str(&format!("{place}: {}\n", run_picture(r)));
                    }
                }
            }
        }
        out
    }
}

/// Everything about run `r` that a replay rebuilds and the engine reads,
/// but what lives in memory only, with the four pairs the module docs list
/// read as one.
fn run_picture(r: &core::Run) -> String {
    let order = r.done_order();
    let mut p = format!(
        "version {} started {} remaining {} outbox {} ending {:?} end {:?}\n",
        r.version,
        r.started_ms,
        r.remaining,
        r.outbox_pending,
        r.ending.as_ref().map(|e| (e.at_ms, e.end, &e.reason)),
        r.end.as_ref().map(|e| (e.kind, e.at_ms, &e.reason)),
    );
    for (i, s) in r.steps.iter().enumerate() {
        let done = matches!(s.state, StepState::Done { .. });
        p.push_str(&format!(
            "  {} {:?} attempt {} failures {:?} last {:?} series {} output {:?} done {:?} \
             outbox {:?} checkpoint {:?} subtasks {:?} fences {:?}/{} app {:?} counted {} \
             mark {:?}\n",
            r.spec.steps[i].name,
            match s.state {
                StepState::Retry { .. } if s.fences.len() > s.progress_at => StepState::Ready,
                StepState::Running { token } if token.get() == 0 => StepState::Ready,
                other => other,
            },
            s.attempt(),
            s.failures
                .iter()
                .map(|f| (f.token, f.at_ms, f.retry_at_ms))
                .collect::<Vec<_>>(),
            s.failures.last().map(|f| &f.reason),
            s.series,
            s.output,
            done.then(|| {
                (
                    s.done_at_ms,
                    order.iter().position(|&x| usize::from(x) == i),
                )
            }),
            s.outbox
                .iter()
                .map(|o| (
                    o.kind,
                    &o.target,
                    &o.key,
                    (!o.done).then_some(&o.body),
                    o.done
                ))
                .collect::<Vec<_>>(),
            s.checkpoint,
            s.subtasks,
            s.fences,
            s.fence_series,
            s.fence_app,
            s.counted(),
            match s.mark {
                core::Mark::Failed(_) => core::Mark::None,
                m => m,
            },
        ));
    }
    p
}

/// What was found: the first cut whose compacted replay differs, and how.
fn differs(
    at: usize,
    after: Option<usize>,
    a: &BTreeMap<RunId, String>,
    b: &BTreeMap<RunId, String>,
) -> Option<String> {
    if a == b {
        return None;
    }
    let mut why = match after {
        None => format!("cut after record {at}: the compacted replay differs\n"),
        Some(j) => {
            format!(
                "cut after record {at}: the compacted replay differs once record {j} is applied\n"
            )
        }
    };
    for (run, x) in a {
        match b.get(run) {
            Some(y) if y == x => {}
            Some(y) => {
                why.push_str(&format!("run {run:?}, replayed then compacted:\n"));
                for (l, m) in x.lines().zip(y.lines()) {
                    if l != m {
                        why.push_str(&format!("  {l}\n  {m}\n"));
                    }
                }
                why.push_str(&format!(" the run as replayed:\n{x}"));
            }
            None => why.push_str(&format!("run {run:?} only in the replay:\n{x}\n")),
        }
    }
    for (run, y) in b {
        if !a.contains_key(run) {
            why.push_str(&format!("run {run:?} only in the compacted replay:\n{y}\n"));
        }
    }
    Some(why)
}

/// Checks the log `records` (each as written, from
/// [`crate::ledger::records_of`]) cut after each record, following each cut
/// for `window` records. Returns the number of cuts checked.
pub(crate) fn same_compacted(records: &[Vec<u8>], window: usize) -> Result<usize, String> {
    same_compacted_at(records, window, |_, _| true)
}

/// [`same_compacted`] at the cuts `cut` takes: `cut(at, records)` for the
/// cut after the first `at` records.
///
/// One replay of the whole log goes on record by record. At each cut taken
/// the state it has built is compacted, and the compacted state replayed on
/// its own then follows it for `window` records, each compared with it on
/// the runs the record touches; so the log is replayed once, and each
/// record once more for each cut whose window holds it.
pub(crate) fn same_compacted_at(
    records: &[Vec<u8>],
    window: usize,
    cut: impl Fn(usize, usize) -> bool,
) -> Result<usize, String> {
    if records.is_empty() {
        return Err("no records: nothing to check".into());
    }
    let log = records
        .iter()
        .map(|r| codec::decode_all(r).map_err(|e| e.describe()))
        .collect::<Result<Vec<_>, _>>()?;
    if log.iter().flatten().any(codec::is_sealed) {
        return Err("a sealed log: the check reads plaintext only".into());
    }
    let mut checked = 0;
    let mut a = Replayed::new(&log)?;
    // The compacted states still following the replay, with their cuts.
    let mut following: Vec<(usize, Replayed)> = Vec::new();
    for at in 0..=log.len() {
        // An open records its counts right after its epoch, before anything
        // else: no compaction comes between.
        if cut(at, log.len()) && !a.fences.ctx.fresh {
            let b = a.compacted(&log)?;
            if let Some(why) = differs(at, None, &a.picture(None), &b.picture(None)) {
                return Err(why);
            }
            checked += 1;
            if window > 0 {
                following.push((at, b));
            }
        }
        let Some(record) = log.get(at) else { break };
        for e in record {
            a.apply(e)?;
        }
        a.settle();
        let mut runs: Vec<RunId> = record.iter().filter_map(core::run_of).collect();
        runs.dedup();
        let pictures: Vec<_> = runs
            .iter()
            .map(|&run| (run, a.picture(Some(run))))
            .collect();
        for (from, b) in &mut following {
            for e in record {
                b.apply(e)?;
            }
            b.settle();
            for (run, x) in &pictures {
                if let Some(why) = differs(*from, Some(at), x, &b.picture(Some(*run))) {
                    return Err(why);
                }
            }
        }
        following.retain(|(from, _)| at + 1 - from < window);
    }
    Ok(checked)
}

/// `records` with their sealed entries opened with `sealer`, the keys of
/// the engine that wrote them.
pub(crate) fn opened(
    records: Vec<Vec<u8>>,
    sealer: Option<&crate::seal::Sealer>,
) -> Result<Vec<Vec<u8>>, String> {
    records
        .iter()
        .map(|r| {
            codec::open_record(r, sealer)
                .map(std::borrow::Cow::into_owned)
                .map_err(|e| e.describe())
        })
        .collect()
}

/// The cuts the crash suite checks in a crash state, chosen by `seed`, the
/// number of the state; `None` for a state it does not check. One state in
/// [`CRASH_ONE_IN`] has every cut checked; one in [`CRASH_TAIL_ONE_IN`] of
/// the others has the last [`CRASH_TAIL`] cuts checked, where the crash
/// and the recovery after it are. The states of a workload share most of
/// their logs, so the sample covers each cut of the workload many times
/// over. Each state checked costs a replay of its whole log: the last two
/// cuts of every state took the engine's crash test from about 130 s to
/// over 300 s, and every cut of every state to well over half an hour;
/// this sample takes it to about 170 s.
#[cfg(outage)]
pub(crate) fn crash_cuts(seed: u64) -> Option<impl Fn(usize, usize) -> bool> {
    // SplitMix64 of the seed.
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    let z = z ^ (z >> 31);
    let every = z.is_multiple_of(CRASH_ONE_IN);
    (every || (z >> 32).is_multiple_of(CRASH_TAIL_ONE_IN))
        .then_some(move |at: usize, n: usize| every || at + CRASH_TAIL >= n)
}

/// The cuts at the end of a crash state's log that are checked.
#[cfg(outage)]
pub(crate) const CRASH_TAIL: usize = 2;

/// One crash state in this many has its last cuts checked.
#[cfg(outage)]
pub(crate) const CRASH_TAIL_ONE_IN: u64 = 8;

/// One crash state in this many has every cut checked.
#[cfg(outage)]
pub(crate) const CRASH_ONE_IN: u64 = 256;
