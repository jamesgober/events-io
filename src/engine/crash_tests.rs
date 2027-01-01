//! The engine's crash suite: a power cut at every operation of a workload
//! that crosses every step boundary the engine has (emit, dispatch,
//! completion, retry, dead letter, replay, discard, follow-up through the
//! outbox, dedupe, sub-tasks, checkpoints, a monitor fence, a condition that
//! skips a step, a failure that compensates, a cancel that compensates,
//! compaction with a run compensating, shutdown), with the outage kit's
//! in-process
//! disk, and a second cut during the recovery the check does. Run with
//! `RUSTFLAGS="--cfg outage" cargo test --lib crash`.
//!
//! Each handler's effect goes to a target that honours its idempotency key:
//! a file named after the key, synced before the handler returns, on the same
//! simulated disk. What is checked on every crash state:
//! - every step of every acknowledged emit has its effect, made before the
//!   crash or by the recovery that runs the engine to idle;
//! - a step whose completion was acknowledged never runs again;
//! - a follow-up event starts its pipeline once: no order ever has two ship
//!   runs, and every acknowledged reservation has one;
//! - an acknowledged discard stays discarded, and an acknowledged dedupe key
//!   still answers with its first runs;
//! - an acknowledged sub-task never runs again, and a step that runs again
//!   resumes from its last acknowledged checkpoint or a later one;
//! - a step with a condition runs exactly when its condition holds, and a
//!   skipped one never runs;
//! - a run that fails for good has every completed step compensated, and
//!   an acknowledged compensation never runs again;
//! - after an acknowledged cancel no step of the run runs forward, and its
//!   completed steps are compensated;
//! - an at-most-once step either completed with its effect made or is
//!   dead-lettered as an unknown effect; a recovery never runs one whose
//!   effect is on disk, and one whose start was acknowledged never runs
//!   again;
//! - a database write is applied under one idempotency key per run, and
//!   every acknowledged one is applied (C-2, with a key-honouring target);
//! - a notification sent to a topic is delivered once for every
//!   acknowledged notify run, and never twice;
//! - recovery leaves no run stuck;
//! - in a sample of the crash states chosen by their number, a compaction
//!   at each of a sample of the cuts of the log the crash and the recovery
//!   left replays as the whole log does, run by run (`compaction_check`),
//!   in this suite and in each one below.

use crate::locks::Mutex;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

use outage::{
    Acks, Budget, Model, Outage,
    failpoint::{self, Action, When},
    fs,
};

use super::{DeadLetterKind, Engine, Policy, StepError};
use crate::{
    RunId,
    ledger::crash_tests::{model, serial, sync_points},
    pipeline::{Condition, Effect, Pipeline, Retry, Step},
};

const SEGMENT: u64 = 4096;

/// A step that ran to completion: (step, run, payload).
type Exec = (&'static str, RunId, Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ack {
    /// An emit returned `Ok`: its run must do these steps.
    Run(RunId, &'static [&'static str]),
    /// This step of this run completed, durably.
    Done(&'static str, RunId),
    /// The ship step for this order run completed, durably.
    Shipped(RunId),
    /// An emit with this key returned these runs.
    Key(&'static [u8], Vec<RunId>),
    /// A dead-lettered run was discarded.
    Discarded(RunId),
    /// This sub-task of this run's migrate step was recorded, durably.
    Subtask(&'static str, RunId),
    /// The migrate step of this run checkpointed this far, durably.
    Checkpoint(RunId, u8),
    /// This order run was accepted; its gift step must run exactly when
    /// this says (its condition holds), and never otherwise.
    Gift(RunId, bool),
    /// This pay run was cancelled after its hold step.
    Cancelled(RunId),
    /// The cron tick at `TICK` started this run, durably.
    Ticked(RunId),
    /// This run's delay step recorded this deadline, durably.
    Deadline(RunId, u64),
    /// An emit started this mail run, whose one step runs at most once.
    Mail(RunId),
    /// The effect of this mail run's step was recorded as started, durably.
    Marked(RunId),
    /// An emit started this store run, whose second step writes a row.
    Stored(RunId),
    /// An emit started this notify run, whose notification goes to a topic.
    Told(RunId),
}

const ORDER: &[&str] = &["reserve", "charge"];
const FLAKY: &[&str] = &["run"];
const MIGRATE: &[&str] = &["copya", "copyb", "migrate"];
/// A pay run: its last step always fails, so both completed steps are
/// compensated.
const PAY: &[&str] = &["hold", "debit", "release", "refund"];
const TALLY: &[&str] = &["tally"];
const AFTER: &[&str] = &["after"];
/// The tick the workload starts "nightly" for: 2100-01-01T00:00:00Z.
const TICK: u64 = 4_102_444_800_000;

/// What a handler acknowledged itself: its sub-tasks and checkpoints, each
/// returned only once durable.
type HandlerAcks = Arc<Mutex<Vec<Ack>>>;

/// Makes an effect durable under its key, as an idempotent target would.
/// When a sync fails, what it covered may be lost (outage drops it, as
/// Linux may), so the target removes the file and reports the failure: the
/// engine's retry writes it again from nothing. The removal is made durable
/// too: without that, a power cut can bring back the name of an effect the
/// target reported as never made, and a run cancelled while the step was
/// failing would be left holding an effect no compensation covers.
fn effect(dir: &Path, step: &str, run: RunId, payload: &[u8]) -> std::io::Result<()> {
    let effects = dir.join("effects");
    let path = effects.join(format!("{step}-{run}"));
    let made = fs::write(&path, payload)
        .and_then(|()| fs::File::open(&path)?.sync_all())
        .and_then(|()| fs::File::open(&effects)?.sync_all());
    if made.is_err() {
        let _ = fs::remove_file(&path).and_then(|()| fs::File::open(&effects)?.sync_all());
    }
    made
}

/// A database on the simulated disk that honours keys, as C-2 asks of
/// one: a row is a file named after its idempotency key, synced before
/// `apply` returns; a key whose file exists is `Already`.
struct FileDatabase(std::path::PathBuf);

impl crate::Database for FileDatabase {
    fn apply(
        &self,
        write: &crate::Write,
        key: &crate::IdempotencyKey,
    ) -> Result<crate::Applied, crate::DbError> {
        let path = self.0.join("effects").join(format!("db-{key}"));
        if fs::exists(&path).map_err(|e| crate::DbError::Temporary(e.to_string()))? {
            return Ok(crate::Applied::Already);
        }
        let run = key.run();
        effect(&self.0, "db", run, write.bytes())
            .and_then(|()| fs::rename(self.0.join("effects").join(format!("db-{run}")), &path))
            .and_then(|()| fs::File::open(self.0.join("effects"))?.sync_all())
            .map_err(|e| crate::DbError::Temporary(e.to_string()))?;
        Ok(crate::Applied::New)
    }
}

/// Every durable effect: (step, run) to payload.
fn effects(dir: &Path) -> Result<BTreeMap<(String, String), Vec<u8>>, String> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir.join("effects")).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some((step, run)) = name.split_once('-') else {
            continue;
        };
        let bytes = fs::read(entry.path()).map_err(|e| e.to_string())?;
        out.insert((step.to_owned(), run.to_owned()), bytes);
    }
    Ok(out)
}

fn open(dir: &Path, log: &Arc<Mutex<Vec<Exec>>>, hacks: &HandlerAcks) -> Result<Engine, String> {
    let effects = dir.join("effects");
    let created = !fs::exists(&effects).map_err(|e| e.to_string())?;
    fs::create_dir_all(&effects).map_err(|e| e.to_string())?;
    if created {
        fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| e.to_string())?;
    }
    let engine = Engine::builder()
        .inline()
        .dir(dir)
        .segment_size(SEGMENT)
        .database(FileDatabase(dir.to_path_buf()))
        .notify_topic("note.out")
        // Three attempts: `job.flaky` fails its first by design, and the
        // failed-sync test may fail one more in the effect target, which
        // the engine must retry like any other handler failure.
        .policy(Policy::new().retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)))
        .build()
        .map_err(|e| format!("open: {e}"))?;
    let record = |name: &'static str, log: &Arc<Mutex<Vec<Exec>>>| {
        let log = Arc::clone(log);
        let dir = dir.to_path_buf();
        move |ctx: &mut super::Ctx<'_>| -> Result<(), StepError> {
            if name == "reserve" {
                let me = ctx.run_id().to_bytes();
                ctx.emit("order.reserved", &me)?;
            }
            if name == "flaky" && ctx.attempt() == 1 {
                return Err(StepError::retry("first attempt fails"));
            }
            if name == "bad" || name == "decline" {
                return Err(StepError::permanent("always fails"));
            }
            let step = match name {
                "flaky" | "bad" => "run",
                other => other,
            };
            effect(&dir, step, ctx.run_id(), ctx.input())?;
            log.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push((step, ctx.run_id(), ctx.input().to_vec()));
            Ok(())
        }
    };
    let err = |e: crate::DefineError| e.to_string();
    for name in [
        "reserve", "charge", "ship", "gift", "hold", "debit", "release", "refund", "decline",
        "tally", "after",
    ] {
        engine.handler(name, record(name, log)).map_err(err)?;
    }
    engine
        .pipeline(
            Pipeline::new("pay")
                .on("pay.placed")
                .compensate_on_cancel(true)
                .step(Step::new("hold").run("hold").compensate("release"))
                .step(Step::new("debit").run("debit").compensate("refund"))
                .step(Step::new("confirm").run("decline")),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("nightly")
                .cron("0 0 1 1 *")
                .step(Step::new("tally").run("tally")),
        )
        .map_err(err)?;
    for (name, topic, wait) in [
        ("later", "job.later", Duration::ZERO),
        ("wait", "job.wait", Duration::from_secs(3600)),
    ] {
        engine
            .pipeline(
                Pipeline::new(name)
                    .on(topic)
                    .step(Step::delay("wait", wait))
                    .step(Step::new("after").run("after").after(["wait"])),
            )
            .map_err(err)?;
    }
    engine
        .condition("first_order", |c| c.payload() == [1])
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("order")
                .on("order.placed")
                .step(Step::new("reserve").run("reserve"))
                .step(Step::new("charge").run("charge").after(["reserve"]))
                .step(
                    Step::new("gift")
                        .run("gift")
                        .after(["reserve"])
                        .when(Condition::named("first_order")),
                ),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("ship")
                .on("order.reserved")
                .step(Step::new("ship").run("ship")),
        )
        .map_err(err)?;
    // At most once: a target that cannot say whether it made the effect
    // reports the outcome unknown.
    let (l, d) = (Arc::clone(log), dir.to_path_buf());
    engine
        .handler("send", move |ctx| {
            effect(&d, "send", ctx.run_id(), ctx.input())
                .map_err(|e| StepError::unknown(e.to_string()))?;
            l.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .push(("send", ctx.run_id(), ctx.input().to_vec()));
            Ok(())
        })
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("mail")
                .on("mail.send")
                .step(Step::new("send").effect(Effect::AtMostOnce)),
        )
        .map_err(err)?;
    engine
        .handler("row", |ctx| {
            let w = crate::Write::upsert("rows", ctx.input(), ctx.input());
            ctx.set_output(&w.encode())?;
            Ok(())
        })
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("store")
                .on("row.put")
                .step(Step::new("row"))
                .step(Step::db_write("save").input("row")),
        )
        .map_err(err)?;
    engine
        .handler("compose", |ctx| {
            let n = crate::Notification::new("push", "u", "t").with_data(&ctx.run_id().to_bytes());
            ctx.set_output(&n.encode())?;
            Ok(())
        })
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("tell")
                .on("note.send")
                .step(Step::new("compose"))
                .step(Step::notify("tell").input("compose")),
        )
        .map_err(err)?;
    let d = dir.to_path_buf();
    engine
        .on("note.out", move |ctx| {
            let n = crate::Notification::decode(ctx.input())
                .map_err(|e| StepError::permanent(e.to_string()))?;
            effect(&d, "deliver", ctx.run_id(), n.data())?;
            Ok(())
        })
        .map_err(err)?;
    engine.on("job.flaky", record("flaky", log)).map_err(err)?;
    engine.on("job.bad", record("bad", log)).map_err(err)?;
    // Two sub-tasks with a checkpoint after each, then a failed first
    // attempt: the second attempt (or the step after a crash) must skip
    // what was recorded and resume from the last checkpoint.
    let (l, h, d) = (Arc::clone(log), Arc::clone(hacks), dir.to_path_buf());
    engine
        .on("job.migrate", move |ctx| {
            let run = ctx.run_id();
            fn poisoned<T>(_: T) -> StepError {
                StepError::permanent("poisoned")
            }
            l.lock().map_err(poisoned)?.push((
                "resume",
                run,
                ctx.resume().map(<[u8]>::to_vec).unwrap_or_default(),
            ));
            for (i, name) in [(1u8, "copya"), (2u8, "copyb")] {
                let (l2, d2) = (Arc::clone(&l), d.clone());
                ctx.subtask(name, move |_| {
                    effect(&d2, name, run, &[i])?;
                    l2.lock().map_err(poisoned)?.push((name, run, vec![i]));
                    Ok(vec![i])
                })?;
                h.lock().map_err(poisoned)?.push(Ack::Subtask(name, run));
                ctx.checkpoint(&[i])?;
                h.lock().map_err(poisoned)?.push(Ack::Checkpoint(run, i));
            }
            if ctx.attempt() == 1 {
                return Err(StepError::retry("first attempt fails after both"));
            }
            effect(&d, "migrate", run, ctx.input())?;
            l.lock()
                .map_err(poisoned)?
                .push(("migrate", run, ctx.input().to_vec()));
            Ok(())
        })
        .map_err(err)?;
    Ok(engine)
}

/// Acknowledges every completion recorded since `from`, and what the
/// handlers acknowledged.
fn ack_done(
    log: &Arc<Mutex<Vec<Exec>>>,
    hacks: &HandlerAcks,
    from: &mut usize,
    acks: &mut Acks<Ack>,
) {
    for a in hacks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .drain(..)
    {
        acks.push(a);
    }
    let log = log
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (step, run, payload) in &log[*from..] {
        // Sub-task runs and resumes are acknowledged by the handler.
        if matches!(*step, "resume" | "copya" | "copyb") {
            continue;
        }
        if *step == "ship" {
            let bytes: [u8; 16] = payload.as_slice().try_into().unwrap_or([0; 16]);
            acks.push(Ack::Shipped(RunId::from_bytes(bytes)));
        } else {
            acks.push(Ack::Done(step, *run));
        }
    }
    *from = log.len();
}

fn workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
    let log: Arc<Mutex<Vec<Exec>>> = Arc::default();
    let hacks: HandlerAcks = Arc::default();
    let mut seen = 0usize;
    let engine = open(dir, &log, &hacks)?;
    let e = |x: crate::EmitError| x.to_string();
    for i in 0..2u8 {
        let em = engine.emit("job.migrate", &[i]).map_err(e)?;
        acks.push(Ack::Run(em.runs[0], MIGRATE));
    }
    for i in 0..3u8 {
        let em = engine.emit("order.placed", &[i]).map_err(e)?;
        acks.push(Ack::Run(em.runs[0], ORDER));
        acks.push(Ack::Gift(em.runs[0], i == 1));
    }
    let keyed = engine
        .emit_with("order.placed", b"k")
        .key(b"key-1")
        .send()
        .map_err(e)?;
    acks.push(Ack::Run(keyed.runs[0], ORDER));
    acks.push(Ack::Gift(keyed.runs[0], false));
    acks.push(Ack::Key(b"key-1", keyed.runs.clone()));
    for _ in 0..2 {
        let em = engine.emit("job.flaky", b"").map_err(e)?;
        acks.push(Ack::Run(em.runs[0], FLAKY));
    }
    let bad: Vec<RunId> = (0..2)
        .map(|_| engine.emit("job.bad", b"").map(|em| em.runs[0]))
        .collect::<Result<_, _>>()
        .map_err(e)?;
    let em = engine.emit("pay.placed", &[1]).map_err(e)?;
    acks.push(Ack::Run(em.runs[0], PAY));
    for i in 0..2u8 {
        let em = engine.emit("mail.send", &[i]).map_err(e)?;
        acks.push(Ack::Mail(em.runs[0]));
        let em = engine.emit("row.put", &[b'r', i]).map_err(e)?;
        acks.push(Ack::Stored(em.runs[0]));
        let em = engine.emit("note.send", &[i]).map_err(e)?;
        acks.push(Ack::Told(em.runs[0]));
    }
    engine.run_until_idle().map_err(|x| x.to_string())?;
    ack_done(&log, &hacks, &mut seen, acks);

    // A cancel after the first step: its compensation is pending through a
    // compaction.
    let pay = engine.emit("pay.placed", &[2]).map_err(e)?.runs[0];
    if let Some(task) = engine.inner().queue.try_pop() {
        engine.inner().run_inline(&task);
    }
    if engine.inner().ledger.failure().is_some() {
        return Err("the ledger failed".into());
    }
    ack_done(&log, &hacks, &mut seen, acks);
    engine.cancel(pay).map_err(|x| x.to_string())?;
    acks.push(Ack::Cancelled(pay));
    engine.inner().compact().map_err(|x| x.to_string())?;
    engine.run_until_idle().map_err(|x| x.to_string())?;
    ack_done(&log, &hacks, &mut seen, acks);

    // A cron tick, as the timer thread would start it, then a zero delay
    // and an hour's delay, which the compaction must keep.
    let ticked = engine.inner().cron_due(TICK + 1);
    match ticked.as_slice() {
        [run] => {
            acks.push(Ack::Run(*run, TALLY));
            acks.push(Ack::Ticked(*run));
        }
        _ if engine.inner().ledger.failure().is_some() => {
            return Err("the ledger failed".into());
        }
        other => return Err(format!("the tick started {other:?}")),
    }
    let em = engine.emit("job.later", b"").map_err(e)?;
    acks.push(Ack::Run(em.runs[0], AFTER));
    let waiting = engine.emit("job.wait", b"").map_err(e)?.runs[0];
    acks.push(Ack::Run(waiting, AFTER));
    engine.run_until_idle().map_err(|x| x.to_string())?;
    ack_done(&log, &hacks, &mut seen, acks);

    // Compaction with live, dead, keyed and waiting state.
    engine.inner().compact().map_err(|x| x.to_string())?;
    if let Some(at) = deadline(&engine, waiting) {
        acks.push(Ack::Deadline(waiting, at));
    }

    // A replayed run fails again; a discarded one is gone for good.
    engine
        .dead_letters()
        .replay(bad[0])
        .map_err(|x| x.to_string())?;
    engine
        .dead_letters()
        .discard(bad[1])
        .map_err(|x| x.to_string())?;
    acks.push(Ack::Discarded(bad[1]));
    engine.run_until_idle().map_err(|x| x.to_string())?;

    // The monitor fences a task (as for a frozen worker): its stale copy
    // runs anyway and records nothing; the step is dispatched again at once,
    // without waiting for the fence to be durable (PLAN D-044).
    let em = engine.emit("order.placed", &[9]).map_err(e)?;
    acks.push(Ack::Run(em.runs[0], ORDER));
    acks.push(Ack::Gift(em.runs[0], false));
    if let Some(stale) = engine.inner().queue.try_pop() {
        let lease = engine.inner().lease_of(&stale);
        let _ = engine
            .inner()
            .fence(&lease, crate::engine::Verdict::Frozen, None);
        engine.inner().run_inline(&stale);
    }
    engine.run_until_idle().map_err(|x| x.to_string())?;
    ack_done(&log, &hacks, &mut seen, acks);

    // A mail step's effect starts, and the engine stops before its result.
    let mail = engine.emit("mail.send", &[7]).map_err(e)?.runs[0];
    acks.push(Ack::Mail(mail));
    if let Some(task) = engine.inner().queue.try_pop()
        && engine.inner().marks_effect(&task)
    {
        acks.push(Ack::Marked(mail));
    }

    // Two more orders; stop with work in flight.
    for i in 3..5u8 {
        let em = engine.emit("order.placed", &[i]).map_err(e)?;
        acks.push(Ack::Run(em.runs[0], ORDER));
        acks.push(Ack::Gift(em.runs[0], false));
    }
    if let Some(task) = engine.inner().queue.try_pop() {
        engine.inner().run_inline(&task);
    }
    // `execute` reports nothing, unlike `run_until_idle`: a completion is
    // durable only if the ledger has not failed since. The handler logged
    // its step before the completion was written, so acknowledging it after
    // a failed flush would claim a completion that may be lost.
    if engine.inner().ledger.failure().is_some() {
        return Err("the ledger failed".into());
    }
    ack_done(&log, &hacks, &mut seen, acks);
    engine
        .shutdown(Duration::from_secs(1))
        .map_err(|x| x.to_string())?;
    Ok(())
}

/// The deadline the delay step of `run` recorded, if it is waiting.
fn deadline(engine: &Engine, run: RunId) -> Option<u64> {
    let sh = engine.inner().shard(&run);
    sh.live.get(&run).and_then(|r| r.deadline(0))
}

/// Whether the delay step of `run` has not completed yet.
fn still_waiting(engine: &Engine, run: RunId) -> bool {
    let sh = engine.inner().shard(&run);
    sh.live
        .get(&run)
        .and_then(|r| r.steps.first())
        .is_some_and(|s| !s.state.settled())
}

fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
    let log: Arc<Mutex<Vec<Exec>>> = Arc::default();
    let engine = open(dir, &log, &Arc::default())?;
    // The tick again: started already if it was acknowledged.
    let again = engine.inner().cron_due(TICK + 1);
    if let Some(run) = acked.iter().find_map(|a| match a {
        Ack::Ticked(run) => Some(run),
        _ => None,
    }) && !again.is_empty()
    {
        return Err(format!(
            "the tick that started run {run} started {again:?} too"
        ));
    }
    // Every acknowledged deadline was kept by a step still waiting (an
    // earlier recovery, cut short by a crash, may have ended the wait);
    // then the waits end, as at their deadlines.
    for a in acked {
        if let Ack::Deadline(run, at) = a
            && still_waiting(&engine, *run)
            && deadline(&engine, *run) != Some(*at)
        {
            return Err(format!(
                "run {run} waits until {:?}, not its acknowledged {at}",
                deadline(&engine, *run)
            ));
        }
    }
    let waiting: Vec<(RunId, u64)> = engine
        .inner()
        .shards
        .iter()
        .flat_map(|sh| {
            let sh = sh.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            sh.live
                .values()
                .filter_map(|r| r.deadline(0).map(|at| (r.id, at)))
                .collect::<Vec<_>>()
        })
        .collect();
    for (run, at) in waiting {
        engine.inner().wake(run, 0, at);
    }
    // What the earlier runs made: an at-most-once step whose effect is here
    // started durably before it ran, so this recovery must not run it.
    let before = effects(dir)?;
    // A step in flight at two cuts is a suspect: it runs alone after the
    // quiet wait, which this recovery does not sit out (D-088).
    engine.inner().pass_quiet();
    let mut rounds = 0;
    while engine.run_until_idle().map_err(|x| x.to_string())? > 0 {
        rounds += 1;
        if rounds > 100 {
            return Err("recovery never went idle".into());
        }
    }
    let ran = log.lock().map_err(|_| "poisoned".to_string())?.clone();
    let mut count: BTreeMap<(&str, RunId), usize> = BTreeMap::new();
    let mut shipped_now: BTreeMap<RunId, usize> = BTreeMap::new();
    for (step, run, payload) in &ran {
        if *step == "resume" {
            continue;
        }
        *count.entry((step, *run)).or_default() += 1;
        if *step == "ship" {
            let bytes: [u8; 16] = payload.as_slice().try_into().unwrap_or([0; 16]);
            *shipped_now.entry(RunId::from_bytes(bytes)).or_default() += 1;
        }
    }
    if let Some(((step, run), n)) = count.iter().find(|(_, n)| **n > 1) {
        return Err(format!(
            "step {step} of run {run} ran {n} times in one recovery"
        ));
    }
    let made = effects(dir)?;
    let has = |step: &str, run: RunId| made.contains_key(&(step.to_owned(), run.to_string()));
    // Ship runs per order, from the durable effects.
    let mut ships: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for ((step, _), payload) in &made {
        if step == "ship" {
            *ships.entry(payload.clone()).or_default() += 1;
        }
    }
    let mut tallies: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for ((step, _), payload) in &made {
        if step == "tally" {
            *tallies.entry(payload.clone()).or_default() += 1;
        }
    }
    if let Some((tick, n)) = tallies.iter().find(|(_, n)| **n > 1) {
        return Err(format!(
            "tick {} started {n} runs",
            String::from_utf8_lossy(tick)
        ));
    }
    let mut delivered: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for ((step, _), payload) in &made {
        if step == "deliver" {
            *delivered.entry(payload.clone()).or_default() += 1;
        }
    }
    if let Some((src, n)) = delivered.iter().find(|(_, n)| **n > 1) {
        return Err(format!(
            "the notification of run {src:?} was delivered {n} times"
        ));
    }
    if let Some((order, n)) = ships.iter().find(|(_, n)| **n > 1) {
        return Err(format!(
            "order {order:?} has {n} ship runs: a follow-up was sent twice"
        ));
    }
    for a in acked {
        match a {
            Ack::Run(run, steps) => {
                for step in *steps {
                    if !has(step, *run) {
                        return Err(format!("step {step} of acknowledged run {run} never ran"));
                    }
                }
            }
            Ack::Done(step, run) if count.contains_key(&(*step, *run)) => {
                return Err(format!(
                    "step {step} of run {run} ran again after its completion was acknowledged"
                ));
            }
            Ack::Shipped(src) if shipped_now.contains_key(src) => {
                return Err(format!(
                    "order {src} shipped again after its ship was acknowledged"
                ));
            }
            Ack::Subtask(name, run) if count.contains_key(&(*name, *run)) => {
                return Err(format!(
                    "sub-task {name} of run {run} ran again after it was acknowledged"
                ));
            }
            Ack::Cancelled(run) if has("debit", *run) || has("confirm", *run) => {
                return Err(format!("pay run {run} ran a step forward after its cancel"));
            }
            Ack::Cancelled(run) if has("hold", *run) && !has("release", *run) => {
                return Err(format!(
                    "pay run {run} was cancelled after its hold, which was never released"
                ));
            }
            Ack::Gift(run, want) if has("gift", *run) != *want => {
                return Err(format!(
                    "the gift step of order run {run} ran: {}, but its condition says {want}",
                    !want
                ));
            }
            Ack::Checkpoint(run, n) => {
                for (step, r, state) in &ran {
                    if *step == "resume" && r == run && state.first().is_none_or(|s| s < n) {
                        return Err(format!(
                            "run {run} resumed from {state:?}, before its acknowledged \
                             checkpoint {n}"
                        ));
                    }
                }
            }
            _ => {}
        }
        if let Ack::Done("reserve", run) = a
            && !ships.contains_key(run.to_bytes().as_slice())
        {
            return Err(format!(
                "the follow-up of run {run}'s acknowledged reservation was lost"
            ));
        }
        if let Ack::Key(key, runs) = a {
            let again = engine
                .emit_with("order.placed", b"k")
                .key(key)
                .send()
                .map_err(|x| x.to_string())?;
            if !again.duplicate || &again.runs != runs {
                return Err(format!(
                    "dedupe key {key:?} no longer answers with its first runs"
                ));
            }
        }
    }
    let letters = engine.dead_letters().list().map_err(|e| e.to_string())?;
    let dead: Vec<RunId> = letters.iter().map(|d| d.run).collect();
    let unknown = |run: &RunId| {
        letters
            .iter()
            .any(|d| d.run == *run && d.kind == DeadLetterKind::EffectUnknown)
    };
    for a in acked {
        if let Ack::Discarded(run) = a
            && dead.contains(run)
        {
            return Err(format!(
                "discarded run {run} is back in the dead-letter queue"
            ));
        }
        match a {
            Ack::Mail(run) => {
                if before.contains_key(&("send".to_owned(), run.to_string()))
                    && count.contains_key(&("send", *run))
                {
                    return Err(format!(
                        "the at-most-once step of run {run} ran again after its effect"
                    ));
                }
                if !unknown(run) && (dead.contains(run) || !has("send", *run)) {
                    return Err(format!(
                        "mail run {run} neither made its effect nor ended as an unknown effect"
                    ));
                }
            }
            Ack::Told(run) if !delivered.contains_key(run.to_bytes().as_slice()) => {
                return Err(format!(
                    "the notification of acknowledged run {run} was never delivered"
                ));
            }
            Ack::Stored(run) => {
                // The key's file, and no other, for this run (one key: C-2).
                let rows: Vec<&String> = made
                    .keys()
                    .filter(|(step, r)| step == "db" && r.starts_with(&run.to_string()))
                    .map(|(_, r)| r)
                    .collect();
                if rows != [&format!("{run}.1")] {
                    return Err(format!(
                        "store run {run} wrote rows {rows:?}, not one under its key"
                    ));
                }
            }
            Ack::Marked(run) => {
                if count.contains_key(&("send", *run)) {
                    return Err(format!(
                        "the at-most-once step of run {run} ran after its start was acknowledged"
                    ));
                }
                if !unknown(run) {
                    return Err(format!(
                        "run {run} started an at-most-once effect and is not an unknown effect"
                    ));
                }
            }
            _ => {}
        }
    }
    let (live, _) = engine.inner().counts();
    if live != 0 {
        return Err(format!("{live} runs are stuck after recovery"));
    }
    let sealer = engine.inner().sealer.clone();
    engine
        .shutdown(Duration::from_secs(1))
        .map_err(|x| x.to_string())?;
    compacted_alike(dir, sealer.as_deref())
}

/// The crash states checked so far, which seed the cuts each checks.
static STATES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Checks, in a sample of the crash states, that a compaction at a sample
/// of the cuts of the log the crash and the recovery left in `dir` replays as the whole log does
/// ([`super::compaction_check::crash_cuts`]). The engine is shut down: the
/// log is read through the simulated disk, as wal-db reads it under
/// `--cfg outage`, and its sealed entries opened with `sealer`.
fn compacted_alike(dir: &Path, sealer: Option<&crate::seal::Sealer>) -> Result<(), String> {
    use super::compaction_check::{crash_cuts, opened, same_compacted_at};
    let every = match std::env::var("EVENTS_IO_CRASH_CUTS").as_deref() {
        Ok("none") => return Ok(()),
        Ok("all") => true,
        _ => false,
    };
    let seed = STATES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let sample = crash_cuts(seed);
    if sample.is_none() && !every {
        return Ok(());
    }
    let records = crate::ledger::records_of_dir_sized(dir, SEGMENT).map_err(|e| e.to_string())?;
    let records = opened(records, sealer)?;
    same_compacted_at(&records, 24, |at, n| {
        every || sample.as_ref().is_some_and(|f| f(at, n))
    })
    .map(drop)
    .map_err(|why| {
        // The sample is chosen by a running count of the states, so a state
        // replayed alone may get another number and not be checked at all.
        format!(
            "a compaction would change the state (crash state {seed}): {why}; replay with \
             EVENTS_IO_CRASH_CUTS=all to check every cut of every state"
        )
    })
}

#[test]
fn test_crash_engine_every_state_keeps_every_acknowledged_step() {
    let _serial = serial();
    match Outage::new().model(model()).run(workload, check) {
        Ok(r) => {
            println!("{r}");
            assert!(r.states_checked > 100, "{r}");
        }
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn test_crash_engine_ordered_names_model() {
    let _serial = serial();
    if let Err(e) = Outage::new()
        .model(Model::ordered())
        .seed(7)
        .run(workload, check)
    {
        panic!("{e}");
    }
}

#[test]
fn test_crash_engine_recovery_crashes_too() {
    let _serial = serial();
    match Outage::new()
        .model(model())
        .seed(11)
        .budget(Budget::new(4, 400))
        .recovery(Budget::new(8, 4_000))
        .run(workload, check)
    {
        Ok(r) => println!("{r}"),
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn test_crash_engine_failed_sync_is_never_acknowledged() {
    let _serial = serial();
    // The workload's syncs, counted on a run with none failing. How many
    // there are, and how many belong to the open before the first
    // acknowledgement, depends on the platform's code path in wal-db.
    let count = std::cell::Cell::new(0u64);
    let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
        |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
            let mut scope = failpoint::global_scope();
            scope.arm(
                "outage.fs.sync",
                When::Nth(u64::MAX),
                Action::Error(std::io::ErrorKind::Other),
            );
            let r = workload(dir, acks);
            count.set(scope.hits("outage.fs.sync"));
            r
        },
        |_dir, _acks: &[Ack]| Ok::<(), String>(()),
    );
    let total = count.get();
    assert!(total > 0, "the workload made no sync");
    // Which syncs a run makes, and how many, varies a little with thread
    // timing: a recorded dispatch is not waited for (D-009), so the
    // committer flushes it alone or with the completion after it. A sync
    // point past the end of this run's syncs is skipped.
    let mut checked = 0u64;
    let mut tried = 0u64;
    for nth in sync_points(total, 10) {
        tried += 1;
        let fired = std::cell::Cell::new(false);
        let report = Outage::new().model(model()).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                // Armed for the workload only: the checks reopen the engine,
                // whose committer thread would otherwise count and fail
                // syncs of its own.
                let mut scope = failpoint::global_scope();
                scope.arm(
                    "outage.fs.sync",
                    When::Nth(nth),
                    Action::Error(std::io::ErrorKind::Other),
                );
                // The workload stops at the first error, as an application does
                // when the engine reports its ledger failed.
                let _ = workload(dir, acks);
                fired.set(scope.hits("outage.fs.sync") >= nth);
                Ok(())
            },
            check,
        );
        if !fired.get() {
            continue;
        }
        match report {
            Ok(_) => checked += 1,
            // Nothing was acknowledged before the failed sync (a sync of the
            // open, or of the first writes), so there is nothing to check.
            // Which writes the first syncs carry depends on how the group
            // commits fall, so this can happen at any position, not only
            // before the first one checked; the count below keeps the test
            // from passing on nothing.
            Err(outage::Error::NoAcknowledgement) => {}
            Err(e) => panic!("sync {nth} of {total} failing: {e}"),
        }
    }
    assert!(
        checked * 2 >= tried,
        "only {checked} of {tried} failed syncs were reached and had anything to check"
    );
}

/// A definition whose sync failed is not reported as made when it is
/// defined again: the repeat waits on the first one's record (found by
/// the remote crash suite, where a client resends a define whose reply was
/// lost).
#[test]
fn test_crash_engine_a_repeated_define_after_a_failed_sync_fails_too() {
    let _serial = serial();
    let outcome = std::cell::RefCell::new(Vec::new());
    let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
        |dir, _acks: &mut Acks<Ack>| -> Result<(), String> {
            let engine = Engine::builder()
                .inline()
                .dir(dir)
                .segment_size(SEGMENT)
                .build()
                .map_err(|e| e.to_string())?;
            engine.handler("a", |_| Ok(())).map_err(|e| e.to_string())?;
            let p = || Pipeline::new("p").on("p.in").step(Step::new("a"));
            let mut scope = failpoint::global_scope();
            scope.arm(
                "outage.fs.sync",
                When::Nth(1),
                Action::Error(std::io::ErrorKind::Other),
            );
            let first = engine.pipeline(p()).map(|v| v.version);
            let again = engine.pipeline(p()).map(|v| v.version);
            outcome
                .borrow_mut()
                .extend([format!("{first:?}"), format!("{again:?}")]);
            Ok(())
        },
        |_dir, _acks: &[Ack]| Ok::<(), String>(()),
    );
    let got = outcome.borrow();
    assert!(got.len() >= 2, "{got:?}");
    assert!(got[0].starts_with("Err"), "{got:?}");
    assert!(
        got[1].starts_with("Err"),
        "the repeat reported success: {got:?}"
    );
}

/// A cancel repeated after the first one's sync failed fails too: the run
/// is ending in memory, but the ending is not durable (D-070; a link
/// resends a cancel whose reply was lost).
#[test]
fn test_crash_engine_a_repeated_cancel_after_a_failed_sync_fails_too() {
    let _serial = serial();
    let outcome = std::cell::RefCell::new(Vec::new());
    let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
        |dir, _acks: &mut Acks<Ack>| -> Result<(), String> {
            let engine = Engine::builder()
                .inline()
                .dir(dir)
                .segment_size(SEGMENT)
                .build()
                .map_err(|e| e.to_string())?;
            engine.handler("a", |_| Ok(())).map_err(|e| e.to_string())?;
            engine
                .handler("undo", |_| Ok(()))
                .map_err(|e| e.to_string())?;
            // A completed step with a compensation: the cancel compensates,
            // so the run is ending, not finished.
            engine
                .pipeline(
                    Pipeline::new("p")
                        .on("p.in")
                        .compensate_on_cancel(true)
                        .step(Step::new("one").run("a").compensate("undo"))
                        .step(Step::new("two").run("a")),
                )
                .map_err(|e| e.to_string())?;
            let e = engine.emit("p.in", b"").map_err(|e| e.to_string())?;
            let run = *e.runs.first().ok_or("no run")?;
            if let Some(task) = engine.inner().queue.try_pop() {
                engine.inner().run_inline(&task);
            }
            let mut scope = failpoint::global_scope();
            scope.arm(
                "outage.fs.sync",
                When::Nth(1),
                Action::Error(std::io::ErrorKind::Other),
            );
            let first = engine.cancel(run);
            let again = engine.cancel(run);
            outcome
                .borrow_mut()
                .extend([format!("{first:?}"), format!("{again:?}")]);
            Ok(())
        },
        |_dir, _acks: &[Ack]| Ok::<(), String>(()),
    );
    let got = outcome.borrow();
    assert!(got.len() >= 2, "{got:?}");
    assert!(got[0].starts_with("Err"), "{got:?}");
    assert!(
        got[1].starts_with("Err"),
        "the repeat reported success: {got:?}"
    );
}

/// The email step through a power cut at every operation (D-058).
///
/// The mail server is a small fake that stores each message as a synced
/// file on the simulated disk before it answers, so a crash state holds
/// exactly the messages delivered before the cut. The first time a
/// `Message-ID` arrives, the server stores the message and closes without
/// answering: the sender cannot know it was delivered. What is checked on
/// every crash state, after recovery runs the engine to idle:
/// - an acknowledged at-least-once run completed, and every copy the server
///   holds carries the one `Message-ID` derived from the run's key;
/// - an acknowledged at-most-once run sent its email at most once and ended
///   as an unknown effect;
/// - no message carries the raw idempotency key, and recovery leaves no run
///   stuck.
#[cfg(feature = "email")]
mod email {
    use crate::locks::Mutex;
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpStream,
        path::{Path, PathBuf},
        sync::{Arc, OnceLock, PoisonError},
        time::Duration,
    };

    use outage::{Acks, Budget, Outage, fs};

    use super::{SEGMENT, model, serial};
    use crate::{
        DeadLetterKind, Engine, IdempotencyKey, Policy, RunId, RunStatus, StepError,
        pipeline::{Effect, Pipeline, Retry, Step},
        steps::wire::WireKey,
    };

    const KEY: [u8; crate::WIRE_KEY_LEN] = [5; crate::WIRE_KEY_LEN];

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Sent(RunId, Effect);

    /// The fake mail server. One listener serves the whole suite; each
    /// connection stores into the mail folder of the crash state that was
    /// current when it was accepted, so a connection left from an earlier
    /// state never writes into a later one. (A listener per state cost two
    /// more sockets a state, which with the model test running alongside
    /// could use up the ephemeral ports on Windows.)
    struct FakeSmtp {
        port: u16,
    }

    /// The suite's listener and the folder new connections store into.
    type Listener = (u16, Arc<Mutex<PathBuf>>);

    fn listener() -> Result<&'static Listener, String> {
        static LISTENER: OnceLock<Result<Listener, String>> = OnceLock::new();
        LISTENER
            .get_or_init(|| {
                let listener = crate::test_net::bind_loopback().map_err(|e| e.to_string())?;
                let port = listener.local_addr().map_err(|e| e.to_string())?.port();
                let current = Arc::new(Mutex::new(PathBuf::new()));
                let at = Arc::clone(&current);
                std::thread::spawn(move || {
                    for conn in listener.incoming().flatten() {
                        let mail = at.lock().unwrap_or_else(PoisonError::into_inner).clone();
                        std::thread::spawn(move || {
                            let _ = serve(conn, &mail);
                        });
                    }
                });
                Ok((port, current))
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    impl FakeSmtp {
        /// Points the listener at `dir`'s mail folder.
        fn start(dir: &Path) -> Result<Self, String> {
            let mail = dir.join("mail");
            let created = !fs::exists(&mail).map_err(|e| e.to_string())?;
            fs::create_dir_all(&mail).map_err(|e| e.to_string())?;
            if created {
                fs::File::open(dir)
                    .and_then(|d| d.sync_all())
                    .map_err(|e| e.to_string())?;
            }
            let (port, current) = listener()?;
            *current.lock().unwrap_or_else(PoisonError::into_inner) = mail;
            Ok(Self { port: *port })
        }

        fn server(&self) -> Result<smtp_net::Server, String> {
            let mut t = smtp_net::Timeouts::local();
            t.total = Some(Duration::from_secs(10));
            smtp_net::Server::builder("127.0.0.1", smtp_net::Security::PlaintextLoopback)
                .port(self.port)
                .timeouts(t)
                .build()
                .map_err(|e| e.to_string())
        }
    }

    fn serve(conn: TcpStream, mail: &Path) -> std::io::Result<()> {
        conn.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut out = conn.try_clone()?;
        let mut lines = BufReader::new(conn);
        out.write_all(b"220 fake ESMTP\r\n")?;
        let mut line = String::new();
        loop {
            line.clear();
            if lines.read_line(&mut line)? == 0 {
                return Ok(());
            }
            let verb = line.get(..4).unwrap_or("").to_ascii_uppercase();
            match verb.as_str() {
                "EHLO" => out.write_all(b"250-fake\r\n250 8BITMIME\r\n")?,
                "MAIL" | "RCPT" | "RSET" | "NOOP" => out.write_all(b"250 2.0.0 ok\r\n")?,
                "QUIT" => return out.write_all(b"221 2.0.0 bye\r\n"),
                "DATA" => {
                    out.write_all(b"354 go\r\n")?;
                    let mut data = Vec::new();
                    loop {
                        line.clear();
                        if lines.read_line(&mut line)? == 0 {
                            return Ok(());
                        }
                        if line == ".\r\n" {
                            break;
                        }
                        data.extend_from_slice(line.as_bytes());
                    }
                    if !store(mail, &data)? {
                        // The first copy of this Message-ID: stored, and
                        // the reply lost.
                        return Ok(());
                    }
                    out.write_all(b"250 2.0.0 queued\r\n")?;
                }
                _ => out.write_all(b"502 5.5.1 no\r\n")?,
            }
        }
    }

    /// Stores a message durably and whole, as a mail server does before it
    /// accepts one: written under a temporary name, synced, then renamed.
    /// Whether a copy of its `Message-ID` was there before.
    fn store(mail: &Path, data: &[u8]) -> std::io::Result<bool> {
        let id = message_id(data).unwrap_or_default();
        let left: String = id.chars().take(16).collect();
        let mut k = 0;
        while fs::exists(mail.join(format!("{left}-{k}")))? {
            k += 1;
        }
        let tmp = mail.join(format!("tmp.{left}"));
        fs::write(&tmp, data)?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, mail.join(format!("{left}-{k}")))?;
        fs::File::open(mail)?.sync_all()?;
        Ok(k > 0)
    }

    fn message_id(data: &[u8]) -> Option<String> {
        String::from_utf8_lossy(data)
            .lines()
            .find_map(|l| l.strip_prefix("Message-ID: "))
            .map(|v| v.trim().trim_matches(['<', '>']).to_owned())
    }

    fn open(dir: &Path, smtp: &FakeSmtp) -> Result<Engine, String> {
        let engine = Engine::builder()
            .inline()
            .dir(dir)
            .segment_size(SEGMENT)
            .smtp(smtp.server()?, "example.com")
            .wire_key(&KEY)
            .policy(
                Policy::new().retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)),
            )
            .build()
            .map_err(|e| format!("open: {e}"))?;
        engine
            .handler("compose", |ctx| {
                let e = crate::Email::new("no-reply@example.com", "user@example.org", "Receipt")
                    .with_text("Thank you.");
                ctx.set_output(&e.encode())?;
                Ok::<(), StepError>(())
            })
            .map_err(|e| e.to_string())?;
        for (topic, effect) in [
            ("mail.least", Effect::AtLeastOnce),
            ("mail.most", Effect::AtMostOnce),
        ] {
            engine
                .pipeline(
                    Pipeline::new(topic)
                        .on(topic)
                        .step(Step::new("compose"))
                        .step(Step::email("send").input("compose").effect(effect)),
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(engine)
    }

    fn idle(engine: &Engine) -> Result<(), String> {
        // A step in flight at two cuts runs alone, with no quiet wait.
        engine.inner().pass_quiet();
        while engine.run_until_idle().map_err(|x| x.to_string())? > 0 {}
        Ok(())
    }

    fn workload(dir: &Path, acks: &mut Acks<Sent>) -> Result<(), String> {
        let smtp = FakeSmtp::start(dir)?;
        let engine = open(dir, &smtp)?;
        for (i, (topic, effect)) in [
            ("mail.least", Effect::AtLeastOnce),
            ("mail.most", Effect::AtMostOnce),
            ("mail.least", Effect::AtLeastOnce),
            ("mail.most", Effect::AtMostOnce),
        ]
        .into_iter()
        .enumerate()
        {
            let em = engine.emit(topic, &[i as u8]).map_err(|x| x.to_string())?;
            acks.push(Sent(em.runs[0], effect));
            if i % 2 == 1 {
                idle(&engine)?;
            }
        }
        idle(&engine)?;
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        Ok(())
    }

    fn mails(dir: &Path) -> Result<Vec<(String, Vec<u8>)>, String> {
        let mut out = Vec::new();
        for entry in fs::read_dir(dir.join("mail")).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("tmp.") {
                // Never renamed: the server did not store it.
                continue;
            }
            out.push((name, fs::read(entry.path()).map_err(|e| e.to_string())?));
        }
        Ok(out)
    }

    fn check(dir: &Path, acked: &[Sent]) -> Result<(), String> {
        let smtp = FakeSmtp::start(dir)?;
        let engine = open(dir, &smtp)?;
        idle(&engine)?;
        let all = mails(dir)?;
        let letters = engine.dead_letters().list().map_err(|e| e.to_string())?;
        let wire = WireKey::new(&KEY);
        for Sent(run, effect) in acked {
            let key = IdempotencyKey::new(*run, 1);
            let id = format!("{}@example.com", wire.id(&key, "example.com"));
            let copies: Vec<&Vec<u8>> = all
                .iter()
                .filter(|(name, _)| name.starts_with(&id[..16]))
                .map(|(_, d)| d)
                .collect();
            for c in &copies {
                if message_id(c).as_deref() != Some(id.as_str()) {
                    return Err(format!("a copy for run {run} has another Message-ID"));
                }
                if String::from_utf8_lossy(c).contains(&run.to_string()) {
                    return Err(format!("the run id {run} went out in an email"));
                }
            }
            let status = engine
                .monitor()
                .run(*run)
                .map_err(|e| e.to_string())?
                .map(|d| d.status);
            match effect {
                Effect::AtLeastOnce => {
                    if copies.is_empty() || status != Some(RunStatus::Completed) {
                        return Err(format!(
                            "at-least-once run {run}: {} copies, {status:?}",
                            copies.len()
                        ));
                    }
                }
                _ => {
                    let unknown = letters
                        .iter()
                        .any(|d| d.run == *run && d.kind == DeadLetterKind::EffectUnknown);
                    if copies.len() > 1 || !unknown {
                        return Err(format!(
                            "at-most-once run {run}: {} copies, unknown effect {unknown}",
                            copies.len()
                        ));
                    }
                }
            }
        }
        let (live, _) = engine.inner().counts();
        if live != 0 {
            return Err(format!("{live} runs are stuck after recovery"));
        }
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        super::compacted_alike(dir, sealer.as_deref())
    }

    #[test]
    fn test_crash_email_resends_one_message_id_or_ends_unknown() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_email_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(13)
            .budget(Budget::new(4, 200))
            .recovery(Budget::new(4, 1_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}

/// The HTTP step through a power cut at every operation (D-059).
#[cfg(feature = "http")]
mod http {
    use crate::locks::Mutex;
    use std::{
        io::{Read, Write},
        net::{IpAddr, Ipv4Addr, TcpStream},
        path::{Path, PathBuf},
        sync::{Arc, OnceLock, PoisonError},
        time::Duration,
    };

    use http_net::{Response, ServerConn, ServerEvent};
    use outage::{Acks, Budget, Outage, fs};

    use super::{SEGMENT, model, serial};
    use crate::{
        DeadLetterKind, Engine, Http, HttpConfig, IdempotencyKey, Policy, RunId, RunStatus,
        SecurityLog, StandardEgress,
        pipeline::{Effect, Pipeline, Retry, Step},
        steps::wire::WireKey,
    };

    const KEY: [u8; crate::WIRE_KEY_LEN] = [6; crate::WIRE_KEY_LEN];

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Sent(RunId, Effect);

    /// The suite's listener and the folder new connections store into, as
    /// the email module's fake server does and for the same reason.
    type Listener = (u16, Arc<Mutex<PathBuf>>);

    fn listener() -> Result<&'static Listener, String> {
        static LISTENER: OnceLock<Result<Listener, String>> = OnceLock::new();
        LISTENER
            .get_or_init(|| {
                let listener = crate::test_net::bind_loopback().map_err(|e| e.to_string())?;
                let port = listener.local_addr().map_err(|e| e.to_string())?.port();
                let current = Arc::new(Mutex::new(PathBuf::new()));
                let at = Arc::clone(&current);
                std::thread::spawn(move || {
                    for conn in listener.incoming().flatten() {
                        let folder = at.lock().unwrap_or_else(PoisonError::into_inner).clone();
                        std::thread::spawn(move || {
                            let _ = serve(conn, &folder);
                        });
                    }
                });
                Ok((port, current))
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    /// Points the listener at `dir`'s request folder; the port.
    fn target(dir: &Path) -> Result<u16, String> {
        let folder = dir.join("requests");
        let created = !fs::exists(&folder).map_err(|e| e.to_string())?;
        fs::create_dir_all(&folder).map_err(|e| e.to_string())?;
        if created {
            fs::File::open(dir)
                .and_then(|d| d.sync_all())
                .map_err(|e| e.to_string())?;
        }
        let (port, current) = listener()?;
        *current.lock().unwrap_or_else(PoisonError::into_inner) = folder;
        Ok(*port)
    }

    /// Reads one request, stores it, and answers 200, except to the first
    /// copy of a key, whose reply is lost.
    fn serve(mut conn: TcpStream, folder: &Path) -> std::io::Result<()> {
        conn.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut http = ServerConn::new();
        let mut raw = Vec::new();
        let mut key = Vec::new();
        loop {
            match http.poll().map_err(std::io::Error::other)? {
                ServerEvent::Request(req) => {
                    key = req.header("idempotency-key").unwrap_or_default().to_vec();
                }
                ServerEvent::RequestEnd => break,
                ServerEvent::NeedInput => {
                    let buf = http.read_buf();
                    let n = conn.read(buf)?;
                    if n == 0 {
                        return Ok(());
                    }
                    raw.extend_from_slice(&buf[..n]);
                    http.commit(n);
                }
                _ => {}
            }
        }
        if !store(folder, &key, &raw)? {
            return Ok(());
        }
        let mut out = Vec::new();
        http.respond(&Response::text(200, "applied"), &mut out)
            .map_err(std::io::Error::other)?;
        conn.write_all(&out)
    }

    /// Stores a request durably and whole under its key, as a target that
    /// honours keys records what it applied. Whether a copy was there
    /// before.
    fn store(folder: &Path, key: &[u8], raw: &[u8]) -> std::io::Result<bool> {
        let left: String = String::from_utf8_lossy(key).chars().take(16).collect();
        let mut k = 0;
        while fs::exists(folder.join(format!("{left}-{k}")))? {
            k += 1;
        }
        let tmp = folder.join(format!("tmp.{left}"));
        fs::write(&tmp, raw)?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, folder.join(format!("{left}-{k}")))?;
        fs::File::open(folder)?.sync_all()?;
        Ok(k > 0)
    }

    fn open(dir: &Path, port: u16) -> Result<Engine, String> {
        let egress = StandardEgress::new()
            .allow(IpAddr::V4(Ipv4Addr::LOCALHOST), 32)
            .with_ports(&[port]);
        let engine = Engine::builder()
            .inline()
            .dir(dir)
            .segment_size(SEGMENT)
            .http(
                HttpConfig::new()
                    .egress(egress)
                    .timeout(Duration::from_secs(10)),
            )
            .security_sink(Arc::new(SecurityLog::new()))
            .wire_key(&KEY)
            .policy(
                Policy::new().retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)),
            )
            .build()
            .map_err(|e| format!("open: {e}"))?;
        let url = format!("http://127.0.0.1:{port}/v1/orders");
        for (topic, effect) in [
            ("post.least", Effect::AtLeastOnce),
            ("post.most", Effect::AtMostOnce),
        ] {
            engine
                .pipeline(
                    Pipeline::new(topic)
                        .on(topic)
                        .step(Step::http("send", Http::post(&url)).effect(effect)),
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(engine)
    }

    fn idle(engine: &Engine) -> Result<(), String> {
        // A step in flight at two cuts runs alone, with no quiet wait.
        engine.inner().pass_quiet();
        while engine.run_until_idle().map_err(|x| x.to_string())? > 0 {}
        Ok(())
    }

    fn workload(dir: &Path, acks: &mut Acks<Sent>) -> Result<(), String> {
        let engine = open(dir, target(dir)?)?;
        for (i, (topic, effect)) in [
            ("post.least", Effect::AtLeastOnce),
            ("post.most", Effect::AtMostOnce),
            ("post.least", Effect::AtLeastOnce),
            ("post.most", Effect::AtMostOnce),
        ]
        .into_iter()
        .enumerate()
        {
            let em = engine.emit(topic, &[i as u8]).map_err(|x| x.to_string())?;
            acks.push(Sent(em.runs[0], effect));
            if i % 2 == 1 {
                idle(&engine)?;
            }
        }
        idle(&engine)?;
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        Ok(())
    }

    fn requests(dir: &Path) -> Result<Vec<(String, Vec<u8>)>, String> {
        let mut out = Vec::new();
        for entry in fs::read_dir(dir.join("requests")).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with("tmp.") {
                continue;
            }
            out.push((name, fs::read(entry.path()).map_err(|e| e.to_string())?));
        }
        Ok(out)
    }

    fn check(dir: &Path, acked: &[Sent]) -> Result<(), String> {
        let engine = open(dir, target(dir)?)?;
        idle(&engine)?;
        let all = requests(dir)?;
        let letters = engine.dead_letters().list().map_err(|e| e.to_string())?;
        let wire = WireKey::new(&KEY);
        for Sent(run, effect) in acked {
            // The send step is the pipeline's first: index 0.
            let key = wire.id(&IdempotencyKey::new(*run, 0), "127.0.0.1");
            let header = format!("idempotency-key: {key}\r\n");
            let copies: Vec<&Vec<u8>> = all
                .iter()
                .filter(|(name, _)| name.starts_with(&key[..16]))
                .map(|(_, d)| d)
                .collect();
            for c in &copies {
                let text = String::from_utf8_lossy(c).to_ascii_lowercase();
                if !text.contains(&header) {
                    return Err(format!("a copy for run {run} has another key"));
                }
                if text.contains(&run.to_string().to_ascii_lowercase()) {
                    return Err(format!("the run id {run} went out in a request"));
                }
            }
            let status = engine
                .monitor()
                .run(*run)
                .map_err(|e| e.to_string())?
                .map(|d| d.status);
            match effect {
                Effect::AtLeastOnce => {
                    if copies.is_empty() || status != Some(RunStatus::Completed) {
                        return Err(format!(
                            "at-least-once run {run}: {} copies, {status:?}",
                            copies.len()
                        ));
                    }
                }
                _ => {
                    let unknown = letters
                        .iter()
                        .any(|d| d.run == *run && d.kind == DeadLetterKind::EffectUnknown);
                    if copies.len() > 1 || !unknown {
                        return Err(format!(
                            "at-most-once run {run}: {} copies, unknown effect {unknown}",
                            copies.len()
                        ));
                    }
                }
            }
        }
        let (live, _) = engine.inner().counts();
        if live != 0 {
            return Err(format!("{live} runs are stuck after recovery"));
        }
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        super::compacted_alike(dir, sealer.as_deref())
    }

    #[test]
    fn test_crash_http_resends_one_key_or_ends_unknown() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_http_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(17)
            .budget(Budget::new(4, 200))
            .recovery(Budget::new(4, 1_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}

/// Sealed pipelines through power cuts (D-062): on every crash state no
/// sealed byte is in plaintext in any file of the ledger, and recovery with
/// the key opens everything and finishes every acknowledged run, its data
/// intact.
#[cfg(feature = "seal")]
mod seal {
    use std::{path::Path, time::Duration};

    use outage::{Acks, Budget, Outage, fs};

    use super::{SEGMENT, model, serial};
    use crate::{
        Engine, OpenError, Policy, RunId, RunStatus,
        pipeline::{Pipeline, Retry, Step},
    };

    const KEY: [u8; crate::SEAL_KEY_LEN] = [8; crate::SEAL_KEY_LEN];
    const PAYLOAD: &[u8] = b"MARK-PAYLOAD-c41e";
    const KEYED: &[u8] = b"MARK-KEY-c41e";
    const HEADER: &[u8] = b"MARK-HEADER-c41e";
    const OUTPUT: &[u8] = b"MARK-OUTPUT-c41e";
    const EMITTED: &[u8] = b"MARK-EMIT-c41e";
    const CHECKPOINT: &[u8] = b"MARK-CHECKPOINT-c41e";
    const SUBTASK: &[u8] = b"MARK-SUBTASK-c41e";
    const MARKS: [&[u8]; 7] = [PAYLOAD, KEYED, HEADER, OUTPUT, EMITTED, CHECKPOINT, SUBTASK];

    fn open(dir: &Path, key: bool) -> Result<Engine, OpenError> {
        let mut b = Engine::builder()
            .inline()
            .dir(dir)
            .segment_size(SEGMENT)
            .policy(
                Policy::new().retries(Retry::attempts(3).backoff(Duration::ZERO, Duration::ZERO)),
            );
        if key {
            b = b.seal_key(1, &KEY);
        }
        b.build()
    }

    fn define(engine: &Engine) -> Result<(), String> {
        let err = |e: crate::DefineError| e.to_string();
        engine
            .handler("a", |ctx| {
                ctx.checkpoint(CHECKPOINT)?;
                ctx.subtask("s", |_| Ok(SUBTASK.to_vec()))?;
                ctx.set_output(OUTPUT)?;
                ctx.emit("vault.next", EMITTED)?;
                Ok(())
            })
            .map_err(err)?;
        engine
            .handler("b", |ctx| {
                let input = ctx.input().to_vec();
                ctx.set_output(&input)?;
                Ok(())
            })
            .map_err(err)?;
        engine
            .pipeline(
                Pipeline::new("vault")
                    .on("vault.in")
                    .sealed(true)
                    .step(Step::new("a").run("a")),
            )
            .map_err(err)?;
        // The follow-up starts a pipeline that is not sealed: it is sealed
        // anyway, as a follow-up of a sealed run.
        engine
            .pipeline(
                Pipeline::new("next")
                    .on("vault.next")
                    .step(Step::new("b").run("b")),
            )
            .map_err(err)?;
        Ok(())
    }

    fn idle(engine: &Engine) -> Result<(), String> {
        // A step in flight at two cuts runs alone, with no quiet wait.
        engine.inner().pass_quiet();
        while engine.run_until_idle().map_err(|x| x.to_string())? > 0 {}
        Ok(())
    }

    /// The marks found in plaintext in the ledger's files.
    fn plaintext(dir: &Path) -> Result<Vec<String>, String> {
        let mut found = Vec::new();
        for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                continue;
            }
            let bytes = fs::read(entry.path()).map_err(|e| e.to_string())?;
            for m in MARKS {
                if bytes.windows(m.len()).any(|w| w == m) {
                    found.push(format!(
                        "{} in {}",
                        String::from_utf8_lossy(m),
                        entry.file_name().to_string_lossy()
                    ));
                }
            }
        }
        Ok(found)
    }

    fn workload(dir: &Path, acks: &mut Acks<RunId>) -> Result<(), String> {
        let engine = open(dir, true).map_err(|e| e.to_string())?;
        define(&engine)?;
        for i in 0..3u8 {
            let mut key = KEYED.to_vec();
            key.push(b'0' + i);
            let em = engine
                .emit_with("vault.in", PAYLOAD)
                .key(&key)
                .header("tenant", HEADER)
                .send()
                .map_err(|x| x.to_string())?;
            acks.push(em.runs[0]);
            idle(&engine)?;
            if i == 1 {
                engine.inner().compact().map_err(|x| x.to_string())?;
            }
        }
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        Ok(())
    }

    fn check(dir: &Path, acked: &[RunId]) -> Result<(), String> {
        let found = plaintext(dir)?;
        if !found.is_empty() {
            return Err(format!("sealed bytes in plaintext: {found:?}"));
        }
        if !acked.is_empty() {
            match open(dir, false) {
                Err(OpenError::UnknownSealKey { id: 1 }) => {}
                Err(e) => return Err(format!("open without the key: {e}")),
                Ok(_) => return Err("an acknowledged sealed run opened without the key".into()),
            }
        }
        let engine = open(dir, true).map_err(|e| e.to_string())?;
        define(&engine)?;
        idle(&engine)?;
        for (i, run) in acked.iter().enumerate() {
            let Some(detail) = engine.monitor().run(*run).map_err(|e| e.to_string())? else {
                return Err(format!("acknowledged run {run} is gone"));
            };
            if detail.status != RunStatus::Completed {
                return Err(format!("run {run} is {:?}", detail.status));
            }
            {
                let sh = engine.inner().shard(run);
                if let Some(r) = sh.run(run)
                    && (&*r.event.payload != PAYLOAD
                        || r.event.header("tenant") != Some(HEADER)
                        || r.steps[0].output.as_deref() != Some(OUTPUT))
                {
                    return Err(format!("run {run} did not open to what it held"));
                }
            }
            let mut key = KEYED.to_vec();
            key.push(b'0' + u8::try_from(i).unwrap_or(0));
            let again = engine
                .emit_with("vault.in", b"")
                .key(&key)
                .send()
                .map_err(|x| x.to_string())?;
            if !again.duplicate || again.runs != [*run] {
                return Err(format!("dedupe key {i} no longer answers with run {run}"));
            }
        }
        let (live, _) = engine.inner().counts();
        if live != 0 {
            return Err(format!("{live} runs are stuck after recovery"));
        }
        engine.inner().compact().map_err(|x| x.to_string())?;
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|x| x.to_string())?;
        let found = plaintext(dir)?;
        if !found.is_empty() {
            return Err(format!(
                "sealed bytes in plaintext after recovery: {found:?}"
            ));
        }
        super::compacted_alike(dir, sealer.as_deref())
    }

    #[test]
    fn test_crash_seal_never_writes_plaintext_and_recovery_opens_everything() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_seal_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(23)
            .budget(Budget::new(4, 200))
            .recovery(Budget::new(4, 1_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}

/// Remote emits and defines over the simulated network (D-069): the engine
/// on the outage kit's disk, a client per request on the simulated network,
/// each exchange cut at one of its frame boundaries (before the request
/// reaches the engine, after it does with the reply lost, or after the
/// reply), and a power cut at every operation. What is checked on every
/// crash state:
/// - every acknowledged emit is recorded exactly once, and its key (the
///   application's or a generated one) still answers with its run;
/// - an emit that was not acknowledged is recorded at most once;
/// - an acknowledged define is there, with the key that made it.
#[cfg(feature = "remote")]
mod remote {
    use std::{path::Path, sync::Arc, time::Duration};

    use crypt_io::Zeroizing;
    use outage::{
        Acks, Budget, Outage,
        failpoint::{self, Action, When},
    };

    use super::{SEGMENT, model, serial};
    use crate::{
        Engine, Pipeline, RunId, SecurityLog, Step,
        remote::{
            client::{Client, ClientConfig, Reply},
            door::DoorConfig,
            host::Host,
            keys::{PeerKey, Rights},
            listen::{Config, Hosted},
            sim::{Fault, Script, Sim},
            wire::Operation,
        },
    };

    const SECRET: [u8; 32] = [5; 32];
    const EMITS: u8 = 6;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Ack {
        /// An emit with this payload and key returned this run.
        Emit(Vec<u8>, Vec<u8>, RunId),
        /// The define returned this version.
        Define(u32),
        /// A cancel, replay or discard of this run was answered done.
        Cancelled(RunId),
        Replayed(RunId),
        Discarded(RunId),
    }

    fn open(dir: &Path) -> Result<Engine, String> {
        let engine = Engine::builder()
            .inline()
            .dir(dir)
            .segment_size(SEGMENT)
            .build()
            .map_err(|e| format!("open: {e}"))?;
        engine
            .handler("pack", |_| Ok(()))
            .map_err(|e| e.to_string())?;
        engine
            .handler("fail", |_| Err(crate::StepError::permanent("no stock")))
            .map_err(|e| e.to_string())?;
        engine
            .pipeline(
                Pipeline::new("orders")
                    .on("order.placed")
                    .step(Step::new("pack")),
            )
            .map_err(|e| e.to_string())?;
        engine
            .pipeline(Pipeline::new("jobs").on("job.bad").step(Step::new("fail")))
            .map_err(|e| e.to_string())?;
        Ok(engine)
    }

    fn host(engine: &Engine) -> Arc<dyn Host> {
        let config = Config {
            addr: String::new(),
            keys: vec![Arc::new(
                PeerKey::new("web", 1, &SECRET).rights(Rights::ALL),
            )],
            define: true,
            heartbeat: Duration::from_millis(50),
            door: DoorConfig::default(),
            jobs: 1,
            hello_timeout: Duration::from_secs(1),
            resend: Duration::from_secs(60),
        };
        Arc::new(Hosted::new(
            Arc::downgrade(engine.inner()),
            &config,
            Arc::new(SecurityLog::new()),
        ))
    }

    /// A client whose first connection has `fault`.
    fn client(host: &Arc<dyn Host>, fault: Fault) -> Result<Client, String> {
        Client::start(
            ClientConfig {
                addrs: vec!["engine".to_owned()],
                key_id: 1,
                secret: Zeroizing::new(SECRET),
                timeout: Duration::from_secs(5),
                connect_timeout: Duration::from_secs(1),
            },
            Arc::new(Sim::new(Arc::clone(host), Script::new([fault]))),
        )
        .map_err(|e| e.to_string())
    }

    /// A connected engine whose first connection has `fault`.
    fn connected(host: &Arc<dyn Host>, fault: Fault) -> Result<Engine, String> {
        Engine::connected_over(
            Arc::new(Sim::new(Arc::clone(host), Script::new([fault]))),
            &crate::RemoteKey::new(1, &SECRET),
            Duration::from_secs(5),
        )
        .map_err(|e| e.to_string())
    }

    /// The cut of emit `i`. Client frames: hello, proving ping, request;
    /// engine frames: hello reply, welcome, pong, reply.
    fn fault(i: u8) -> Fault {
        match i % 3 {
            0 => Fault::CutUp(2),
            1 => Fault::CutUp(3),
            _ => Fault::CutDown(4),
        }
    }

    fn payload(i: u8) -> Vec<u8> {
        format!("remote-{i}").into_bytes()
    }

    fn workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let engine = open(dir)?;
        let host = host(&engine);
        // Two dead letters for the operations at the end, made first: the
        // runs the emits start must stay live for the check.
        let mut dead = Vec::new();
        for i in 0..2u8 {
            let e = engine.emit("job.bad", &[i]).map_err(|e| e.to_string())?;
            dead.extend(e.runs);
        }
        engine.run_until_idle().map_err(|e| e.to_string())?;
        for i in 0..EMITS {
            let c = client(&host, fault(i))?;
            let key = if i % 2 == 0 {
                c.generate_key()
            } else {
                format!("order-{i}").into_bytes()
            };
            let reply = c.emit("order.placed", &payload(i), &key, &[], true);
            c.close();
            match reply {
                Ok(Reply::Emitted { runs, .. }) if runs.len() == 1 => {
                    acks.push(Ack::Emit(payload(i), key, runs[0]));
                }
                other => return Err(format!("emit {i}: {other:?}")),
            }
        }
        // A define from a connected engine whose reply is lost: the
        // resend finds it made.
        let c = connected(&host, Fault::CutUp(3))?;
        let v = c
            .pipeline(
                Pipeline::new("remote")
                    .on("remote.in")
                    .step(Step::new("pack")),
            )
            .map_err(|e| format!("define: {e}"))?;
        let _ = c.shutdown(Duration::from_secs(1));
        acks.push(Ack::Define(v.version));
        // Operations over cut links (D-070): one done with its reply lost,
        // one cut before it arrived, one cut on the way back.
        let live = engine
            .emit("order.placed", b"live")
            .map_err(|e| e.to_string())?
            .runs[0];
        let ops = [
            (Operation::Cancel, live, Fault::CutUp(3)),
            (Operation::Replay, dead[0], Fault::CutUp(2)),
            (Operation::Discard, dead[1], Fault::CutDown(4)),
        ];
        // Each through a connected engine (D-071).
        for (op, run, fault) in ops {
            let c = connected(&host, fault)?;
            let done = match op {
                Operation::Cancel => c
                    .cancel(run)
                    .map(|()| Ack::Cancelled(run))
                    .map_err(|e| e.to_string()),
                Operation::Replay => c
                    .dead_letters()
                    .replay(run)
                    .map(|()| Ack::Replayed(run))
                    .map_err(|e| e.to_string()),
                Operation::Discard => c
                    .dead_letters()
                    .discard(run)
                    .map(|()| Ack::Discarded(run))
                    .map_err(|e| e.to_string()),
            };
            let _ = c.shutdown(Duration::from_secs(1));
            acks.push(done.map_err(|e| format!("{op:?}: {e}"))?);
        }
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
        let engine = open(dir)?;
        for i in 0..EMITS {
            let n = engine.inner().runs_with_payload(&payload(i));
            if n > 1 {
                return Err(format!("emit {i} was recorded {n} times"));
            }
        }
        for a in acked {
            match a {
                Ack::Emit(p, key, run) => {
                    let n = engine.inner().runs_with_payload(p);
                    if n != 1 {
                        return Err(format!(
                            "acknowledged emit {} recorded {n} times",
                            String::from_utf8_lossy(p)
                        ));
                    }
                    let again = engine
                        .emit_with("order.placed", b"")
                        .key(key)
                        .send()
                        .map_err(|e| e.to_string())?;
                    if !again.duplicate || again.runs != [*run] {
                        return Err(format!(
                            "the key of {} no longer answers with its run",
                            String::from_utf8_lossy(p)
                        ));
                    }
                }
                Ack::Define(version) => {
                    let by = engine.inner().defined_by("remote", *version);
                    if by.as_ref().map(|(id, n)| (*id, &**n)) != Some((1, "web")) {
                        return Err(format!("the acknowledged define is {by:?}"));
                    }
                }
                Ack::Cancelled(run) => {
                    let status = engine
                        .monitor()
                        .run(*run)
                        .map_err(|e| e.to_string())?
                        .map(|d| d.status);
                    if status != Some(crate::RunStatus::Cancelled) {
                        return Err(format!("the acknowledged cancel left {status:?}"));
                    }
                }
                Ack::Replayed(run) => {
                    let status = engine
                        .monitor()
                        .run(*run)
                        .map_err(|e| e.to_string())?
                        .map(|d| d.status);
                    let dead = engine
                        .dead_letters()
                        .list()
                        .map_err(|e| e.to_string())?
                        .iter()
                        .any(|d| d.run == *run);
                    if dead || status != Some(crate::RunStatus::Running) {
                        return Err(format!("the acknowledged replay left {status:?}"));
                    }
                }
                Ack::Discarded(run) => {
                    let found = engine
                        .monitor()
                        .run(*run)
                        .map_err(|e| e.to_string())?
                        .is_some();
                    let dead = engine
                        .dead_letters()
                        .list()
                        .map_err(|e| e.to_string())?
                        .iter()
                        .any(|d| d.run == *run);
                    if dead || found {
                        return Err("the acknowledged discard left the run".into());
                    }
                }
            }
        }
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        super::compacted_alike(dir, sealer.as_deref())
    }

    #[test]
    fn test_crash_remote_every_acknowledged_emit_is_recorded_once_per_key() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    /// A sync that fails is never acknowledged over the link: no emit is
    /// answered before its record is durable.
    #[test]
    fn test_crash_remote_failed_sync_is_never_acknowledged() {
        let _serial = serial();
        let count = std::cell::Cell::new(0u64);
        let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                let mut scope = failpoint::global_scope();
                scope.arm(
                    "outage.fs.sync",
                    When::Nth(u64::MAX),
                    Action::Error(std::io::ErrorKind::Other),
                );
                let r = workload(dir, acks);
                count.set(scope.hits("outage.fs.sync"));
                r
            },
            |_dir, _acks: &[Ack]| Ok::<(), String>(()),
        );
        let total = count.get();
        assert!(total > 0, "the workload made no sync");
        let (mut checked, mut tried) = (0u64, 0u64);
        for nth in 1..=total {
            tried += 1;
            let fired = std::cell::Cell::new(false);
            let report = Outage::new().model(model()).run(
                |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                    let mut scope = failpoint::global_scope();
                    scope.arm(
                        "outage.fs.sync",
                        When::Nth(nth),
                        Action::Error(std::io::ErrorKind::Other),
                    );
                    let _ = workload(dir, acks);
                    fired.set(scope.hits("outage.fs.sync") >= nth);
                    Ok(())
                },
                check,
            );
            if !fired.get() {
                continue;
            }
            match report {
                Ok(_) => checked += 1,
                // Nothing acknowledged before the failed sync: see
                // `test_crash_engine_failed_sync_is_never_acknowledged`.
                Err(outage::Error::NoAcknowledgement) => {}
                Err(e) => panic!("sync {nth} of {total} failing: {e}"),
            }
        }
        assert!(
            checked * 2 >= tried,
            "only {checked} of {tried} failed syncs were reached and had anything to check"
        );
    }

    #[test]
    fn test_crash_remote_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(29)
            .budget(Budget::new(4, 200))
            .recovery(Budget::new(4, 1_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}

/// Remote workers in the crash suite (D-072): the engine on the simulated
/// disk, the workload acting as a worker over the simulated network (so
/// every answer it gets is an acknowledgement it can name), each worker's
/// first connection cut at a different frame. Checked in every state:
/// - an acknowledged emit's run exists;
/// - an acknowledged completion is recorded with the token it carried;
/// - an acknowledged checkpoint or sub-task is kept, or its step is done;
/// - an at-most-once step whose start was acknowledged ends completed or
///   dead-lettered, and is never ready to run again;
/// - a fenced attempt's refused result is never let in, and a live step
///   carries the result of the attempt that completed it.
#[cfg(feature = "remote")]
mod remote_workers {
    use crate::locks::Mutex;
    use std::{
        path::Path,
        sync::Arc,
        time::{Duration, Instant},
    };

    use crypt_io::Zeroizing;
    use outage::{
        Acks, Budget, Outage,
        failpoint::{self, Action, When},
    };

    use super::{SEGMENT, model, serial};
    use crate::{
        Engine, Pipeline, RunId, SecurityLog, Step,
        pipeline::Effect,
        remote::{
            client::{Client, ClientConfig, ClientError, Reply, Served},
            door::DoorConfig,
            host::Host,
            keys::{PeerKey, Rights},
            listen::{Config, Hosted},
            sim::{Fault, Script, Sim},
            wire::{Msg, Status, TaskRef},
        },
    };

    const SECRET: [u8; 32] = [6; 32];
    const TASKS: u8 = 6;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Ack {
        Emit(RunId),
        Effect(RunId),
        Checkpoint(RunId, u64),
        Subtask(RunId),
        /// The completion carrying this token was answered recorded (or
        /// already recorded).
        Completed(RunId, u64),
        /// The completion carrying this token, from a fenced attempt, was
        /// refused.
        Refused(RunId, u64),
        /// The step was taken away with this verdict, then completed by its
        /// next attempt, which was acknowledged.
        Judged(RunId, crate::Verdict),
    }

    fn key() -> PeerKey {
        PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL)
    }

    /// The engine; `serving` listens (so it may define steps for remote
    /// handlers) and defines the pipelines. The check opens it without:
    /// recovery restores the pipelines, and their steps wait.
    fn open(dir: &Path, serving: bool) -> Result<Engine, String> {
        let engine = crate::test_net::listening(|| {
            let mut b = Engine::builder()
                .dir(dir)
                .segment_size(SEGMENT)
                .workers(1)
                .health_every(Duration::from_millis(20))
                .probe_timeout(Duration::from_millis(100));
            if serving {
                b = b
                    .listen("127.0.0.1:0")
                    .peer_key(key())
                    .security_sink(Arc::new(SecurityLog::new()));
            }
            b.build()
        })
        .map_err(|e| format!("open: {e}"))?;
        if serving {
            let watch = |s: Step| s.heartbeat_timeout(Duration::from_millis(150));
            engine
                .pipeline(
                    Pipeline::new("work")
                        .on("work.in")
                        .step(watch(Step::new("work"))),
                )
                .map_err(|e| e.to_string())?;
            engine
                .pipeline(
                    Pipeline::new("charge")
                        .on("charge.in")
                        .step(watch(Step::new("charge").effect(Effect::AtMostOnce))),
                )
                .map_err(|e| e.to_string())?;
        }
        Ok(engine)
    }

    fn host(engine: &Engine) -> Arc<dyn Host> {
        let config = Config {
            addr: String::new(),
            keys: vec![Arc::new(key())],
            define: true,
            heartbeat: Duration::from_millis(50),
            door: DoorConfig::default(),
            jobs: 1,
            hello_timeout: Duration::from_secs(1),
            resend: Duration::from_secs(60),
        };
        Arc::new(Hosted::new(
            Arc::downgrade(engine.inner()),
            &config,
            Arc::new(SecurityLog::new()),
        ))
    }

    /// The tasks a worker was pushed, and the probes it was sent.
    #[derive(Default)]
    struct Catch(Mutex<Vec<TaskRef>>, Mutex<Vec<u64>>);

    impl Served for Catch {
        fn task(&self, msg: &Msg<'_>) {
            if let Msg::Task { task, .. } = msg {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(*task);
            }
        }
        fn pong(&self, _: u64) {}
        fn probe(&self, nonce: u64) {
            self.1
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(nonce);
        }
        fn cancel(&self, _: &TaskRef) {}
    }

    impl Catch {
        /// How many probes have been sent so far.
        fn probes(&self) -> usize {
            self.1
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len()
        }

        /// The `nth` probe sent (from 0), waiting up to 5 s.
        fn probe_at(&self, nth: usize) -> Result<u64, String> {
            let start = Instant::now();
            loop {
                if let Some(n) = self
                    .1
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .get(nth)
                {
                    return Ok(*n);
                }
                if start.elapsed() > Duration::from_secs(5) {
                    return Err(format!("probe {nth} never came"));
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }

        /// The `nth` task (from 0) pushed for `run`, waiting up to 5 s.
        fn wait(&self, run: RunId, nth: usize) -> Result<TaskRef, String> {
            let start = Instant::now();
            loop {
                let got: Vec<TaskRef> = self
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .filter(|t| t.run == run)
                    .copied()
                    .collect();
                if let Some(t) = got.get(nth) {
                    return Ok(*t);
                }
                if start.elapsed() > Duration::from_secs(5) {
                    return Err(format!("task {nth} of {run} never came"));
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    }

    /// A worker serving both handlers, its first connection with `fault`.
    fn worker(host: &Arc<dyn Host>, fault: Fault) -> Result<(Client, Arc<Catch>), String> {
        let c = Client::start(
            ClientConfig {
                addrs: vec!["engine".to_owned()],
                key_id: 1,
                secret: Zeroizing::new(SECRET),
                timeout: Duration::from_secs(5),
                connect_timeout: Duration::from_secs(1),
            },
            Arc::new(Sim::new(Arc::clone(host), Script::new([fault]))),
        )
        .map_err(|e| e.to_string())?;
        let catch = Arc::new(Catch::default());
        c.serve(
            2,
            vec!["charge".to_owned(), "work".to_owned()],
            catch.clone(),
        );
        Ok((c, catch))
    }

    /// The cut of task `i`'s worker. Worker frames: hello, proving ping,
    /// serve, then its requests; engine frames: hello reply, welcome, pong,
    /// the task, then the answers.
    fn fault(i: u8) -> Fault {
        match i % 6 {
            0 => Fault::None,
            1 => Fault::CutUp(4),
            2 => Fault::CutUp(5),
            3 => Fault::CutDown(5),
            4 => Fault::CutUp(6),
            _ => Fault::CutDown(6),
        }
    }

    fn ask(
        c: &Client,
        encode: impl FnOnce(u64, &mut Vec<u8>) -> Result<(), crate::ledger::codec::EncodeError>,
    ) -> Result<Reply, String> {
        c.task_request(encode)
            .map_err(|e: ClientError| format!("{e:?}"))
    }

    fn complete(c: &Client, t: TaskRef) -> Result<Reply, String> {
        let out = t.token.get().to_le_bytes();
        ask(c, |req, o| {
            Msg::Complete {
                req,
                task: t,
                output: Some(&out),
                emits: Vec::new(),
                micros: 1,
            }
            .encode(o)
        })
    }

    fn recorded(r: &Reply) -> bool {
        matches!(
            r,
            Reply::Ack {
                status: Status::Recorded | Status::Already,
                ..
            }
        )
    }

    /// One task run by the workload as a worker: its records, then its
    /// completion.
    fn run_task(c: &Client, t: TaskRef, charge: bool, acks: &mut Acks<Ack>) -> Result<(), String> {
        let run = t.run;
        if charge {
            let r = ask(c, |req, o| Msg::EffectStarted { req, task: t }.encode(o))?;
            if !recorded(&r) {
                return Ok(());
            }
            acks.push(Ack::Effect(run));
        } else {
            let r = ask(c, |req, o| {
                Msg::Checkpoint {
                    req,
                    task: t,
                    state: b"cp",
                }
                .encode(o)
            })?;
            if let Reply::Ack {
                status: Status::Recorded,
                seq: Some(seq),
                ..
            } = r
            {
                acks.push(Ack::Checkpoint(run, seq));
            }
            let r = ask(c, |req, o| {
                Msg::SubtaskDone {
                    req,
                    task: t,
                    name: "label",
                    output: b"L",
                }
                .encode(o)
            })?;
            if recorded(&r) {
                acks.push(Ack::Subtask(run));
            }
        }
        if recorded(&complete(c, t)?) {
            acks.push(Ack::Completed(run, t.token.get()));
        }
        Ok(())
    }

    fn workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let engine = open(dir, true)?;
        let host = host(&engine);
        for i in 0..TASKS {
            let (c, catch) = worker(&host, fault(i))?;
            let charge = i % 3 == 2;
            let topic = if charge { "charge.in" } else { "work.in" };
            let run = engine.emit(topic, &[i]).map_err(|e| e.to_string())?.runs[0];
            acks.push(Ack::Emit(run));
            let t = catch.wait(run, 0)?;
            run_task(&c, t, charge, acks)?;
            c.close();
        }
        // Workers that ask to hold their task, as a worker does before its
        // handler runs, then go silent: the engine probes each. One answers
        // that it runs the task (frozen), one answers nothing (dead, and its
        // connection is closed). Either way the task is sent again, and the
        // first attempt's result is refused. (A task never asked for would
        // be taken back without a fence.)
        for (payload, verdict) in [
            (&b"frozen"[..], crate::Verdict::Frozen),
            (&b"dead"[..], crate::Verdict::Dead),
        ] {
            let (c, catch) = worker(&host, Fault::None)?;
            let run = engine
                .emit("work.in", payload)
                .map_err(|e| e.to_string())?
                .runs[0];
            acks.push(Ack::Emit(run));
            let old = catch.wait(run, 0)?;
            // Probes before this one were the connection's greeting.
            let asked = catch.probes();
            match ask(&c, |req, o| Msg::Hold { req, task: old }.encode(o))? {
                Reply::Held { holds: true, .. } => {}
                other => return Err(format!("a pushed task was not held: {other:?}")),
            }
            if verdict == crate::Verdict::Frozen {
                let nonce = catch.probe_at(asked)?;
                let _ = c.send_now(&Msg::ProbeReply {
                    nonce,
                    tokens: vec![old.token],
                });
            }
            let new = catch.wait(run, 1)?;
            match complete(&c, old)? {
                Reply::Ack {
                    status: Status::Refused,
                    ..
                } => acks.push(Ack::Refused(run, old.token.get())),
                other => return Err(format!("a fenced result was answered {other:?}")),
            }
            if recorded(&complete(&c, new)?) {
                acks.push(Ack::Completed(run, new.token.get()));
                acks.push(Ack::Judged(run, verdict));
            }
            c.close();
        }
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
        let engine = open(dir, false)?;
        let inner = engine.inner();
        let view = |run: RunId| inner.step_view(run, 0);
        let status = |run: RunId| -> Result<Option<crate::RunStatus>, String> {
            Ok(engine
                .monitor()
                .run(run)
                .map_err(|e| e.to_string())?
                .map(|d| d.status))
        };
        for a in acked {
            match a {
                Ack::Emit(run) => {
                    if view(*run).is_none() {
                        return Err(format!("the acknowledged emit of {run} is gone"));
                    }
                }
                Ack::Effect(run) => {
                    let s = status(*run)?;
                    if !matches!(
                        s,
                        Some(crate::RunStatus::Completed | crate::RunStatus::DeadLettered)
                    ) {
                        return Err(format!(
                            "an at-most-once step whose start was acknowledged is {s:?}"
                        ));
                    }
                }
                Ack::Checkpoint(run, seq) => {
                    let (by, _, cp, _) = view(*run).ok_or("no run")?;
                    if by.is_none() && cp.is_none_or(|c| c < *seq) {
                        return Err(format!("checkpoint {seq} of {run} was lost: {cp:?}"));
                    }
                }
                Ack::Subtask(run) => {
                    let (by, _, _, subtasks) = view(*run).ok_or("no run")?;
                    if by.is_none() && !subtasks.iter().any(|n| n == "label") {
                        return Err(format!("the sub-task of {run} was lost"));
                    }
                }
                Ack::Completed(run, token) => {
                    let (by, _, _, _) = view(*run).ok_or("no run")?;
                    if by != Some(*token) {
                        return Err(format!(
                            "the acknowledged completion of {run} by {token} is {by:?}"
                        ));
                    }
                }
                Ack::Refused(run, token) => {
                    let (by, _, _, _) = view(*run).ok_or("no run")?;
                    if by == Some(*token) {
                        return Err(format!("{run} was completed by its refused attempt"));
                    }
                }
                // The fence was written before the completion that was
                // acknowledged, so it is durable too.
                Ack::Judged(run, verdict) => {
                    let fences = {
                        let sh = inner.shard(run);
                        sh.find(run)
                            .and_then(|r| r.steps.first())
                            .map(|s| s.fences.clone())
                            .unwrap_or_default()
                    };
                    if !fences.contains(verdict) {
                        return Err(format!("{run} lost its {verdict} fence: {fences:?}"));
                    }
                }
            }
        }
        // Every completion carries its own token as its output: a step
        // completed by one attempt with another's result would show here
        // (while the run is live; a finished run's outputs are not kept).
        for a in acked {
            if let Ack::Emit(run) = a
                && let Some((Some(by), Some(output), _, _)) = view(*run)
                && output != by.to_le_bytes()
            {
                return Err(format!("{run} was completed by {by} with {output:?}"));
            }
        }
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        super::compacted_alike(dir, sealer.as_deref())
    }

    #[test]
    fn test_crash_remote_workers_keep_every_acknowledged_result() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    /// A sync that fails is never acknowledged to a worker: no answer is
    /// `Recorded` before its record is durable.
    #[test]
    fn test_crash_remote_workers_failed_sync_is_never_acknowledged() {
        let _serial = serial();
        let count = std::cell::Cell::new(0u64);
        let _ = Outage::new().model(model()).budget(Budget::new(1, 1)).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                let mut scope = failpoint::global_scope();
                scope.arm(
                    "outage.fs.sync",
                    When::Nth(u64::MAX),
                    Action::Error(std::io::ErrorKind::Other),
                );
                let r = workload(dir, acks);
                count.set(scope.hits("outage.fs.sync"));
                r
            },
            |_dir, _acks: &[Ack]| Ok::<(), String>(()),
        );
        let total = count.get();
        assert!(total > 0, "the workload made no sync");
        let (mut checked, mut tried) = (0u64, 0u64);
        for nth in 1..=total {
            tried += 1;
            let fired = std::cell::Cell::new(false);
            let report = Outage::new().model(model()).run(
                |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                    let mut scope = failpoint::global_scope();
                    scope.arm(
                        "outage.fs.sync",
                        When::Nth(nth),
                        Action::Error(std::io::ErrorKind::Other),
                    );
                    let _ = workload(dir, acks);
                    fired.set(scope.hits("outage.fs.sync") >= nth);
                    Ok(())
                },
                check,
            );
            if !fired.get() {
                continue;
            }
            match report {
                Ok(_) => checked += 1,
                // Nothing acknowledged before the failed sync: see
                // `test_crash_engine_failed_sync_is_never_acknowledged`.
                Err(outage::Error::NoAcknowledgement) => {}
                Err(e) => panic!("sync {nth} of {total} failing: {e}"),
            }
        }
        assert!(
            checked * 2 >= tried,
            "only {checked} of {tried} failed syncs were reached and had anything to check"
        );
    }

    #[test]
    fn test_crash_remote_workers_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(31)
            .budget(Budget::new(4, 200))
            .recovery(Budget::new(4, 1_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}

/// The slot file through power cuts (D-088): a step that kills its process
/// is noted in its slot, suspected, marked and counted; it then dies in a
/// free life, started beside an abandoned handler, in two free lives, and
/// after its window ended (a suspicion only each time); then runs in a
/// free life and returns, losing its suspicions; a healthy run completes
/// beside it, and the engine is shut down. On every crash state an open never
/// fails, a count is never invented (slot writes are not flushed, so a cut
/// may lose a count, never make one), a count acknowledged is kept, and a
/// healthy step is never counted.
mod alone {
    use std::{path::Path, time::Duration};

    use outage::{Acks, Budget, Outage};

    use super::{SEGMENT, model, serial};
    use crate::{
        Engine, RunId, RunStatus, Verdict,
        engine::monitor::WorkerSlot,
        pipeline::{Pipeline, Step},
    };

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Ack {
        /// An emit started this run: 1 kills its process, 2 is healthy.
        Run(RunId, u8),
        /// The open counted the killer's death while it was marked.
        Counted(RunId),
        /// The run completed, durably.
        Done(RunId),
    }

    fn open(dir: &Path) -> Result<Engine, String> {
        // The inline runner marks no one; these tests drive the marks by
        // hand through it.
        let engine = Engine::builder()
            .inline()
            .inline_marks()
            .dir(dir)
            .segment_size(SEGMENT)
            .build()
            .map_err(|e| format!("open: {e}"))?;
        engine.handler("h", |_| Ok(())).map_err(|e| e.to_string())?;
        engine
            .pipeline(Pipeline::new("p").on("go").step(Step::new("h")))
            .map_err(|e| e.to_string())?;
        Ok(engine)
    }

    /// How the step was started when its process died.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum How {
        /// From the queue, with the others.
        Queued,
        /// Marked, in its slot.
        Alone,
        /// As a suspect while an abandoned handler runs: no mark.
        Abandoned,
        /// Marked, until its window ended and the mark was cleared.
        RanOut,
    }

    /// The process dies inside `run`'s handler: its slot is written, then
    /// nothing more reaches the file, and the engine goes.
    fn die_in(engine: Engine, run: RunId, how: How) -> Result<(), String> {
        die_and_sync(engine, run, how, false)
    }

    /// As [`die_in`]; with `sync`, the slot file is flushed after the slot
    /// is written, so the death is on the disk.
    fn die_and_sync(engine: Engine, run: RunId, how: How, sync: bool) -> Result<(), String> {
        let inner = engine.inner();
        let slot = WorkerSlot::placed(0, 0);
        let task = if how == How::Queued {
            inner.queue.try_pop().ok_or("no task")?
        } else {
            inner.jump(700_000);
            if how == How::Abandoned {
                inner.pretend_abandoned();
            }
            let mut t = inner.alone_inline().ok_or("no suspect held aside")?;
            if t.alone {
                inner.alone_start(&mut t, &slot);
            }
            t
        };
        if task.run != run {
            return Err(format!("{} came, not {run}", task.run));
        }
        inner.slot_set(&task, &slot);
        if how == How::RanOut {
            inner.alone_cut(task.token.get(), crate::engine::alone::Cut::RanOut);
        }
        if sync {
            inner.sync_slots().map_err(|e| e.to_string())?;
        }
        inner.die();
        drop(task);
        drop(engine);
        Ok(())
    }

    fn crashed(engine: &Engine, run: RunId) -> Result<usize, String> {
        let d = engine
            .monitor()
            .run(run)
            .map_err(|e| e.to_string())?
            .ok_or("no such run")?;
        Ok(d.steps[0]
            .verdicts
            .iter()
            .filter(|v| **v == Verdict::Crashed)
            .count())
    }

    fn workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let engine = open(dir)?;
        let k = engine.emit("go", &[1]).map_err(|e| e.to_string())?.runs[0];
        acks.push(Ack::Run(k, 1));
        // Two deaths make it a suspect; the third, marked, is counted.
        die_in(engine, k, How::Queued)?;
        die_in(open(dir)?, k, How::Queued)?;
        die_in(open(dir)?, k, How::Alone)?;
        let engine = open(dir)?;
        if crashed(&engine, k)? == 1 {
            acks.push(Ack::Counted(k));
        }
        // In the free life after, it runs with the others; in the marking
        // life after that, beside an abandoned handler, no one is marked,
        // so two free lives follow; then marked until its window ended.
        // None of these deaths is counted.
        die_in(engine, k, How::Queued)?;
        die_in(open(dir)?, k, How::Abandoned)?;
        die_in(open(dir)?, k, How::Queued)?;
        die_in(open(dir)?, k, How::Queued)?;
        die_in(open(dir)?, k, How::RanOut)?;
        let engine = open(dir)?;
        if crashed(&engine, k)? != 1 {
            return Err("a death with no alone mark was counted".into());
        }
        // A free life: it runs and returns, no longer a suspect.
        engine.inner().jump(700_000);
        let h = engine.emit("go", &[2]).map_err(|e| e.to_string())?.runs[0];
        acks.push(Ack::Run(h, 2));
        while engine.run_until_idle().map_err(|e| e.to_string())? > 0 {}
        for run in [k, h] {
            let d = engine
                .monitor()
                .run(run)
                .map_err(|e| e.to_string())?
                .ok_or("no such run")?;
            if d.status == RunStatus::Completed {
                acks.push(Ack::Done(run));
            }
        }
        if engine.inner().suspicions(k, 0) != 0 {
            return Err("the suspect returned and kept its suspicions".into());
        }
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        // Stopped: the next open counts nothing.
        let engine = open(dir)?;
        while engine.run_until_idle().map_err(|e| e.to_string())? > 0 {}
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// The check marks nothing (the quiet wait never passes in it), so a cut
    /// during a recovery adds no count. The killer may hold two: its death
    /// while marked, and a cut while it was marked again. A healthy run in
    /// flight at two cuts (one may cut a recovery) is a suspect, and in a
    /// marking life waits for the quiet time instead of completing; it is
    /// never counted, since it is never marked.
    fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
        let engine = open(dir)?;
        while engine.run_until_idle().map_err(|e| e.to_string())? > 0 {}
        let suspect = |run: RunId| engine.inner().suspicions(run, 0) >= 2;
        let mut waiting = 0;
        for a in acked {
            let run = match a {
                Ack::Run(run, _) | Ack::Counted(run) | Ack::Done(run) => *run,
            };
            let d = engine
                .monitor()
                .run(run)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("acknowledged run {run} is gone"))?;
            let counted = crashed(&engine, run)?;
            match a {
                Ack::Run(_, tag) => {
                    if *tag == 1 && (counted > 2 || d.status == RunStatus::DeadLettered) {
                        return Err(format!("run {run} was counted {counted} times"));
                    }
                    if *tag != 1 && counted > 0 {
                        return Err(format!("healthy run {run} was counted"));
                    }
                    if d.status == RunStatus::Running && suspect(run) {
                        waiting += 1;
                    } else if *tag != 1 && d.status != RunStatus::Completed {
                        return Err(format!("healthy run {run} is {:?}", d.status));
                    }
                }
                Ack::Counted(_) => {
                    if counted == 0 {
                        return Err(format!("the count of {run} was lost"));
                    }
                }
                Ack::Done(_) => {
                    if d.status != RunStatus::Completed {
                        return Err(format!("completed run {run} is {:?}", d.status));
                    }
                }
            }
        }
        // Only suspects may wait, aside, for the quiet time.
        let (live, _) = engine.inner().counts();
        if live > waiting {
            return Err(format!("{live} runs are stuck after recovery"));
        }
        let sealer = engine.inner().sealer.clone();
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        super::compacted_alike(dir, sealer.as_deref())
    }

    /// A death while marked that is on the disk, then the open that counts
    /// it: a cut between the counts and the slot file's rewrite, or any
    /// other, leaves the death counted exactly once.
    fn once_workload(dir: &Path, acks: &mut Acks<Ack>) -> Result<(), String> {
        let engine = open(dir)?;
        let k = engine.emit("go", &[1]).map_err(|e| e.to_string())?.runs[0];
        acks.push(Ack::Run(k, 1));
        die_in(engine, k, How::Queued)?;
        die_in(open(dir)?, k, How::Queued)?;
        die_and_sync(open(dir)?, k, How::Alone, true)?;
        acks.push(Ack::Counted(k));
        let engine = open(dir)?;
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        let engine = open(dir)?;
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn once_check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
        let engine = open(dir)?;
        for a in acked {
            if let Ack::Counted(run) = a {
                let n = crashed(&engine, *run)?;
                if n != 1 {
                    return Err(format!("the death of {run} was counted {n} times"));
                }
            }
        }
        engine
            .shutdown(Duration::from_secs(1))
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    #[test]
    fn test_crash_alone_a_death_on_the_disk_is_counted_exactly_once() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .recovery(Budget::new(4, 400))
            .run(once_workload, once_check)
        {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 10, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_alone_never_invents_a_count_and_keeps_one_acknowledged() {
        let _serial = serial();
        match Outage::new().model(model()).run(workload, check) {
            Ok(r) => {
                println!("{r}");
                assert!(r.states_checked > 20, "{r}");
            }
            Err(e) => panic!("{e}"),
        }
    }

    #[test]
    fn test_crash_alone_recovery_crashes_too() {
        let _serial = serial();
        match Outage::new()
            .model(model())
            .seed(41)
            .budget(Budget::new(4, 400))
            .recovery(Budget::new(8, 2_000))
            .run(workload, check)
        {
            Ok(r) => println!("{r}"),
            Err(e) => panic!("{e}"),
        }
    }
}
