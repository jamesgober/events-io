//! The engine's crash suite: a power cut at every operation of a workload
//! that crosses every step boundary the engine has (emit, dispatch,
//! completion, retry, dead letter, replay, discard, follow-up through the
//! outbox, dedupe, compaction, shutdown), with the outage kit's in-process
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
//! - recovery leaves no run stuck.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use outage::{
    Acks, Budget, Model, Outage,
    failpoint::{self, Action, When},
    fs,
};

use super::{Engine, Policy, StepError};
use crate::{
    RunId,
    ledger::{crash_tests::serial, outage_store::OutageStore},
    pipeline::{Pipeline, Retry, Step},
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
}

const ORDER: &[&str] = &["reserve", "charge"];
const FLAKY: &[&str] = &["run"];

/// Makes an effect durable under its key, as an idempotent target would.
fn effect(dir: &Path, step: &str, run: RunId, payload: &[u8]) -> std::io::Result<()> {
    let effects = dir.join("effects");
    let path = effects.join(format!("{step}-{run}"));
    fs::write(&path, payload)?;
    fs::File::open(&path)?.sync_all()?;
    fs::File::open(&effects)?.sync_all()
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

fn open(dir: &Path, log: &Arc<Mutex<Vec<Exec>>>) -> Result<Engine, String> {
    let effects = dir.join("effects");
    let created = !fs::exists(&effects).map_err(|e| e.to_string())?;
    fs::create_dir_all(&effects).map_err(|e| e.to_string())?;
    if created {
        fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| e.to_string())?;
    }
    let store = OutageStore::open(&dir.join("log"), SEGMENT).map_err(|e| format!("store: {e}"))?;
    let engine = Engine::builder()
        .inline()
        .ledger_store(store)
        .policy(Policy::new().retries(Retry::attempts(2).backoff(Duration::ZERO, Duration::ZERO)))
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
            if name == "bad" {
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
    for name in ["reserve", "charge", "ship"] {
        engine.handler(name, record(name, log)).map_err(err)?;
    }
    engine
        .pipeline(
            Pipeline::new("order")
                .on("order.placed")
                .step(Step::new("reserve").run("reserve"))
                .step(Step::new("charge").run("charge").after(["reserve"])),
        )
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("ship")
                .on("order.reserved")
                .step(Step::new("ship").run("ship")),
        )
        .map_err(err)?;
    engine.on("job.flaky", record("flaky", log)).map_err(err)?;
    engine.on("job.bad", record("bad", log)).map_err(err)?;
    Ok(engine)
}

/// Acknowledges every completion recorded since `from`.
fn ack_done(log: &Arc<Mutex<Vec<Exec>>>, from: &mut usize, acks: &mut Acks<Ack>) {
    let log = log
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (step, run, payload) in &log[*from..] {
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
    let mut seen = 0usize;
    let engine = open(dir, &log)?;
    let e = |x: crate::EmitError| x.to_string();
    for i in 0..3u8 {
        let em = engine.emit("order.placed", &[i]).map_err(e)?;
        acks.push(Ack::Run(em.runs[0], ORDER));
    }
    let keyed = engine
        .emit_with("order.placed", b"k")
        .key(b"key-1")
        .send()
        .map_err(e)?;
    acks.push(Ack::Run(keyed.runs[0], ORDER));
    acks.push(Ack::Key(b"key-1", keyed.runs.clone()));
    for _ in 0..2 {
        let em = engine.emit("job.flaky", b"").map_err(e)?;
        acks.push(Ack::Run(em.runs[0], FLAKY));
    }
    let bad: Vec<RunId> = (0..2)
        .map(|_| engine.emit("job.bad", b"").map(|em| em.runs[0]))
        .collect::<Result<_, _>>()
        .map_err(e)?;
    engine.run_until_idle().map_err(|x| x.to_string())?;
    ack_done(&log, &mut seen, acks);

    // Compaction with live, dead and keyed state.
    engine.inner().compact().map_err(|x| x.to_string())?;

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

    // Two more orders; stop with work in flight.
    for i in 3..5u8 {
        let em = engine.emit("order.placed", &[i]).map_err(e)?;
        acks.push(Ack::Run(em.runs[0], ORDER));
    }
    if let Some(task) = engine.inner().queue.try_pop() {
        engine.inner().execute(&task);
    }
    ack_done(&log, &mut seen, acks);
    engine
        .shutdown(Duration::from_secs(1))
        .map_err(|x| x.to_string())?;
    Ok(())
}

fn check(dir: &Path, acked: &[Ack]) -> Result<(), String> {
    let log: Arc<Mutex<Vec<Exec>>> = Arc::default();
    let engine = open(dir, &log)?;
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
    let dead: Vec<RunId> = engine.dead_letters().list().iter().map(|d| d.run).collect();
    for a in acked {
        if let Ack::Discarded(run) = a
            && dead.contains(run)
        {
            return Err(format!(
                "discarded run {run} is back in the dead-letter queue"
            ));
        }
    }
    let (live, _) = engine.inner().counts();
    if live != 0 {
        return Err(format!("{live} runs are stuck after recovery"));
    }
    engine
        .shutdown(Duration::from_secs(1))
        .map_err(|x| x.to_string())?;
    Ok(())
}

#[test]
fn test_crash_engine_every_state_keeps_every_acknowledged_step() {
    let _serial = serial();
    match Outage::new().model(Model::strict()).run(workload, check) {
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
        .model(Model::strict())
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
    for nth in [10u64, 20, 35, 50, 70] {
        let mut scope = failpoint::global_scope();
        scope.arm(
            "outage.fs.sync",
            When::Nth(nth),
            Action::Error(std::io::ErrorKind::Other),
        );
        let report = Outage::new().model(Model::strict()).run(
            |dir, acks: &mut Acks<Ack>| -> Result<(), String> {
                // The workload stops at the first error, as an application
                // does when the engine reports its ledger failed.
                let _ = workload(dir, acks);
                Ok(())
            },
            check,
        );
        drop(scope);
        if let Err(e) = report {
            panic!("sync {nth} failing: {e}");
        }
    }
}
