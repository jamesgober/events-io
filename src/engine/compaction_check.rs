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
/// but what lives in memory only (tickets, the newest token seen, the
/// workers that failed it, the attempt behind a mark of token 0). A mark
/// of a clean failure reads as none: it only tells an `EffectStarted` of
/// the same attempt in the same record what it means. The last progress
/// is read as what it decides, the fences the poison check counts
/// ([`rules::counted_fences`]): fences recorded later all count. A step waiting for a
/// retry with a fence since its last failure or progress reads as ready:
/// the fence took away an attempt that retry started, which a snapshot
/// does not restate, and the replay of the fence finds the step waiting
/// for a retry whose time has passed. A step running under token 0 reads
/// as ready: a snapshot restates so a compensation chosen and not started,
/// and recovery makes it ready before anything is dispatched.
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
    for at in 0..=log.len() {
        let mut a = Replayed::new(&log)?;
        for record in &log[..at] {
            for e in record {
                a.apply(e)?;
            }
            a.settle();
        }
        // An open records its counts right after its epoch, before anything
        // else: no compaction comes between.
        if a.fences.ctx.fresh {
            continue;
        }
        let mut b = a.compacted(&log)?;
        if let Some(why) = differs(at, None, &a.picture(None), &b.picture(None)) {
            return Err(why);
        }
        checked += 1;
        for (j, record) in log.iter().enumerate().skip(at).take(window) {
            for e in record {
                a.apply(e)?;
                b.apply(e)?;
            }
            a.settle();
            b.settle();
            let mut runs: Vec<RunId> = record.iter().filter_map(core::run_of).collect();
            runs.dedup();
            for run in runs {
                if let Some(why) =
                    differs(at, Some(j), &a.picture(Some(run)), &b.picture(Some(run)))
                {
                    return Err(why);
                }
            }
        }
    }
    Ok(checked)
}
