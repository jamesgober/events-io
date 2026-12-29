//! Random lives of runs with at-most-once steps, looking for an effect made
//! twice. Two at-most-once steps, `pay` and `mail`, run beside steps that
//! fail, time out, panic and answer that they do not know; runs are
//! cancelled, dead-lettered, replayed and compacted, and the process dies
//! at a random write (or its directory is taken over), several lives on one
//! ledger. An effect may be made again only if its handler reported a
//! failure, or its run was replayed while the dead letter named it as an
//! unknown outcome.
//!
//! Runs are also cancelled while their steps run, some with a compaction
//! right after, half of them with a first step whose compensation takes a
//! while, and some `EffectUnsettled` letters are discarded. In three cases
//! in five the payment has a compensation, `refund`, which needs the
//! payment's output, and some lives die at a refund's start or result, or
//! at a payment's result. A payment done in a run that compensated must
//! have been refunded, and a payment refunded must be in no letter. Every
//! choice of a compensation is checked against the one made before 0.7.3
//! where no late payment was taken as done, and no run may have two
//! compensations in flight. The two lives
//! at the end do not die. At the end of each, every effect that may have
//! been made, in a run that did not count it done, must be named by its
//! run's letter (or by a letter discarded), no letter may say a step ran
//! that did not, and the last life must list the letters the one before
//! it listed.
//!
//! A handler that starts in a process that has died (its life ended, or
//! its remote worker was killed) makes no effect, as a real death ends its
//! threads. An attempt that outlives the engine that letters it is a limit
//! the docs give, and a test of its own shows it
//! (`test_a_remote_worker_cut_off_inside_an_effect_can_make_it_after_a_replay`).
//! The operator replays an `EffectUnknown` letter as settled only if the
//! engine takes the replay. A case with a fault prints its events in order
//! for the runs concerned, and keeps them all, with its directory or its
//! in-memory log, under `target/kill-kept`.
use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, Ordering::SeqCst as Sc},
};

use super::*;

#[derive(Default, Clone, Debug)]
struct Effect {
    made: u32,
    /// Made, and nobody has said it was not, nor settled it.
    open: bool,
    /// How often its handler said it was not made.
    denied: u32,
    /// What the last replay of its run was for.
    replayed: Option<(DeadLetterKind, String)>,
    /// A letter that named it was discarded.
    discarded: bool,
    /// Such a discard failed as the ledger ended, and its record is in the
    /// log all the same: the next open may take it.
    may_be_discarded: bool,
    /// For a payment: the refunds that ran in a live process.
    refunds: u32,
}

/// What a payment gives, which its refund needs.
const CHARGE: &[u8] = b"charge";

type Bad = Arc<Mutex<BTreeMap<String, (u32, u64)>>>;

/// One case: its effects, its events in order, and the runs whose effect
/// was made twice.
struct Case {
    seed: u64,
    world: Mutex<HashMap<(RunId, String), Effect>>,
    bad: Bad,
    t0: Instant,
    events: Mutex<Vec<String>>,
    twice: Mutex<Vec<RunId>>,
}

impl Case {
    fn new(seed: u64, bad: &Bad) -> Self {
        Self {
            seed,
            world: Mutex::default(),
            bad: Arc::clone(bad),
            t0: Instant::now(),
            events: Mutex::default(),
            twice: Mutex::default(),
        }
    }

    fn note(&self, what: impl AsRef<str>) {
        let ms = self.t0.elapsed().as_millis();
        lk(&self.events).push(format!("{ms:>6} ms  {}", what.as_ref()));
    }
}

/// The process a handler runs in, as the events name it, and whether it
/// is still alive.
#[derive(Clone)]
struct Process {
    name: Arc<str>,
    alive: Arc<AtomicBool>,
}

impl Process {
    fn new(name: String) -> Self {
        Self {
            name: name.into(),
            alive: Arc::new(AtomicBool::new(true)),
        }
    }

    fn dies(&self) {
        self.alive.store(false, Sc);
    }
}

fn effect(ctx: &mut Ctx<'_>, case: &Case, by: &Process, life: u64) -> Result<(), StepError> {
    let at = (ctx.run_id(), ctx.step().to_owned());
    if !by.alive.load(Sc) {
        case.note(format!(
            "{}: {} of {:?}, attempt {}, starts in a dead process: no effect",
            by.name,
            at.1,
            at.0,
            ctx.attempt()
        ));
        return Err(StepError::retry("the process is gone"));
    }
    let n = {
        let mut w = lk(&case.world);
        let e = w.entry(at.clone()).or_default();
        if e.open {
            let what = match &e.replayed {
                None => "made twice with no replay".to_owned(),
                Some((k, s)) if *s == at.1 => {
                    format!("made twice after a replay of a {k:?} letter of this step")
                }
                Some((k, _)) => {
                    format!("made twice after a replay of a {k:?} letter of another step")
                }
            };
            lk(&case.bad).entry(what).or_insert((0, case.seed)).0 += 1;
            lk(&case.twice).push(at.0);
        }
        e.open = true;
        e.made += 1;
        e.made
    };
    let r = mix(h_of(at.0, &at.1) ^ (u64::from(n) << 7) ^ life);
    let does = match r % 10 {
        0 => "answers unknown",
        1 => "fails, to retry",
        2 => "fails for good",
        3 | 4 => "sleeps up to 60 ms",
        5 => "panics",
        _ => "sleeps up to 8 ms",
    };
    case.note(format!(
        "{}: {} of {:?}, attempt {}, effect {n}, then {does}",
        by.name,
        at.1,
        at.0,
        ctx.attempt()
    ));
    let failed = |e: StepError| {
        if let Some(x) = lk(&case.world).get_mut(&at) {
            x.open = false;
            x.denied += 1;
        }
        Err(e)
    };
    // An answer that is not a success comes after a while too, so it can
    // meet a cancel, a compaction or a death.
    if matches!(r % 10, 0..=2 | 5) {
        std::thread::sleep(Duration::from_millis(mix(r ^ 0x41) % 20));
    }
    match r % 10 {
        0 => return Err(StepError::unknown("no answer")),
        1 => return failed(StepError::retry("busy")),
        2 => return failed(StepError::permanent("refused")),
        3 | 4 => std::thread::sleep(Duration::from_millis(mix(r) % 60)),
        5 => panic!("the handler panicked"),
        _ => std::thread::sleep(Duration::from_millis(mix(r) % 8)),
    }
    ctx.set_output(CHARGE).map_err(StepError::retry)?;
    Ok(())
}

/// Whether the payment of case `seed` has a compensation.
fn refunds(seed: u64) -> bool {
    seed % 5 >= 2
}

/// Whether the pipeline of case `seed` compensates on cancel.
fn on_cancel(seed: u64) -> bool {
    seed % 3 != 0
}

// Where a life dies, by the entry first written, for the two shapes of the
// pipeline: `pay` first, or after `base`, with the compensations after the
// five or four steps.
fn pay_done_0(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(
        e,
        crate::ledger::entry::Entry::StepCompleted { step: 0, .. }
    )
}
fn pay_done_1(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(
        e,
        crate::ledger::entry::Entry::StepCompleted { step: 1, .. }
    )
}
fn refund_starts_4(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::TaskStarted { step: 4, .. })
}
fn refund_starts_6(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(e, crate::ledger::entry::Entry::TaskStarted { step: 6, .. })
}
fn refund_done_4(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(
        e,
        crate::ledger::entry::Entry::CompensationDone { step: 4, .. }
    )
}
fn refund_done_6(e: &crate::ledger::entry::Entry<'_>) -> bool {
    matches!(
        e,
        crate::ledger::entry::Entry::CompensationDone { step: 6, .. }
    )
}

/// A death aimed at a payment's result, a refund's start or a refund's
/// result, by `r`, for case `seed`.
fn aimed(seed: u64, r: u64) -> (&'static str, fn(&crate::ledger::entry::Entry<'_>) -> bool) {
    let base = seed % 4 >= 2;
    match (r % 3, base) {
        (0, false) => ("a payment's result", pay_done_0),
        (0, true) => ("a payment's result", pay_done_1),
        (1, false) => ("a refund's start", refund_starts_4),
        (1, true) => ("a refund's start", refund_starts_6),
        (_, false) => ("a refund's result", refund_done_4),
        (_, true) => ("a refund's result", refund_done_6),
    }
}

fn amo_handlers(
    e: &Engine,
    case: &Arc<Case>,
    by: &Process,
    life: u64,
    local_mail: bool,
) -> Result<(), DefineError> {
    for name in ["pay", "mail"] {
        if name == "mail" && !local_mail {
            continue;
        }
        let (case, by) = (Arc::clone(case), by.clone());
        e.handler(name, move |ctx| effect(ctx, &case, &by, life))?;
    }
    e.handler("base", |_| Ok(()))?;
    {
        // The payment's compensation: slow, and failing now and then to be
        // tried again. A refund counts once it ran in a live process.
        let (case, by) = (Arc::clone(case), by.clone());
        e.handler("refund", move |ctx| {
            let run = ctx.run_id();
            if !by.alive.load(Sc) {
                return Err(StepError::retry("the process is gone"));
            }
            let r = mix(h_of(run, "refund") ^ (life << 9) ^ u64::from(ctx.attempt()));
            std::thread::sleep(Duration::from_millis(r % 30));
            if r % 5 == 0 {
                return Err(StepError::retry("busy"));
            }
            if ctx.input() != CHARGE {
                lk(&case.bad)
                    .entry("a refund without the payment's output".to_owned())
                    .or_insert((0, case.seed))
                    .0 += 1;
                lk(&case.twice).push(run);
            }
            let n = {
                let mut w = lk(&case.world);
                let e = w.entry((run, "pay".to_owned())).or_default();
                e.refunds += 1;
                e.refunds
            };
            case.note(format!("{}: refund {n} of {run:?}", by.name));
            Ok(())
        })?;
    }
    // The compensation of `base`, which keeps a cancelled run compensating
    // for up to 40 ms.
    e.handler("undo", move |ctx| {
        let r = mix(h_of(ctx.run_id(), "undo") ^ (life << 9));
        std::thread::sleep(Duration::from_millis(r % 40));
        Ok(())
    })?;
    e.handler("other", move |ctx| {
        let r = mix(h_of(ctx.run_id(), ctx.step()) ^ (life << 9) ^ u64::from(ctx.attempt()));
        std::thread::sleep(Duration::from_millis(mix(r) % 10));
        match r % 3 {
            0 => Err(StepError::permanent("no")),
            _ => Ok(()),
        }
    })?;
    Ok(())
}

/// Step timeouts of 25 ms and `extra` more.
fn amo_pipeline(seed: u64, extra: u64) -> Pipeline {
    let t = Duration::from_millis(25 + extra);
    let max = if seed % 2 == 0 { 0 } else { 100 };
    let once = |n: &str| {
        Step::new(n)
            .effect(crate::Effect::AtMostOnce)
            .timeout(t)
            .max_replacements(max)
    };
    let mut p = Pipeline::new("m").on("go");
    if seed % 4 >= 2 {
        p = p.step(Step::new("base").compensate("undo"));
    }
    let pay = if refunds(seed) {
        once("pay").after([]).compensate("refund")
    } else {
        once("pay").after([])
    };
    let p = p
        .step(pay)
        .step(
            once("mail")
                .after([])
                .heartbeat_timeout(Duration::from_millis(400 + extra)),
        )
        .step(Step::new("other").after([]))
        .step(Step::new("last").run("other").after(["pay", "other"]));
    // Off unless asked for: two cases in three ask.
    p.compensate_on_cancel(on_cancel(seed))
}

/// How many records after each cut the compaction check follows
/// ([`super::compaction_check`]).
const COMPACTED_WINDOW: usize = 24;

fn amo_one(kind: Kind, seed: u64, bad: &Bad) -> Result<(u64, u64, u64), String> {
    let case = Arc::new(Case::new(seed, bad));
    let mut store = Slow::default();
    let dir = TempDir::new(&format!("amo-kill-{seed}"));
    let mut runs: Vec<RunId> = Vec::new();
    let (mut died, mut replays) = (0, 0);
    #[cfg(feature = "remote")]
    let mut workers = 0u32;
    // The letters at the end of the first life that does not die.
    let mut listed: Option<Vec<(RunId, String)>> = None;
    // Discards the ledger ended on, with the steps their letters named.
    let mut cut_off: Vec<(RunId, &'static str)> = Vec::new();
    for life in 0..5u64 {
        if !cut_off.is_empty() {
            let records = if kind == Kind::Standby {
                crate::ledger::records_of_dir(dir.path())
            } else {
                crate::ledger::records_of(store.left())
            }
            .map_err(|e| format!("read the log a discard was cut off in: {e}"))?;
            for (run, n) in std::mem::take(&mut cut_off) {
                let landed = records.iter().any(|r| {
                    crate::ledger::codec::decode_all(r).is_ok_and(|es| {
                        es.iter().any(|e| {
                            matches!(e, crate::ledger::entry::Entry::DeadLetterDiscarded { run: r, .. } if *r == run)
                        })
                    })
                });
                case.note(format!(
                    "the discard of {run:?} that failed is in the log: {landed}"
                ));
                if landed {
                    lk(&case.world)
                        .entry((run, n.to_owned()))
                        .or_default()
                        .may_be_discarded = true;
                }
            }
        }
        let r = mix(seed.wrapping_mul(31) + life);
        case.note(format!("life {life} begins"));
        let here = Process::new(format!("life {life}"));
        let build = |b: Builder| {
            b.workers(6)
                .history(100_000)
                .health_every(Duration::from_millis(10))
                .zombie_cap(100_000)
                .policy(policy())
        };
        #[allow(unused_mut)]
        #[cfg(feature = "remote")]
        let remote = kind == Kind::Remote;
        #[cfg(not(feature = "remote"))]
        let remote = false;
        let engine = if kind == Kind::Standby {
            build(Engine::builder())
                .dir(dir.path())
                .standby(true)
                .build()
                .map_err(|e| format!("open: {e}"))?
        } else {
            store = Slow {
                kill: if life >= 3 { 0 } else { 6 + mix(r) % 120 },
                stall: 1 + mix(r ^ 9) % 25,
                ..store.left()
            };
            let s = store.clone();
            if remote {
                #[cfg(feature = "remote")]
                {
                    crate::test_net::listening(|| {
                        build(Engine::builder())
                            .ledger_store(s.clone())
                            .listen("127.0.0.1:0")
                            .peer_key(
                                crate::PeerKey::new("worker", 1, &SECRET)
                                    .rights(crate::Rights::ALL),
                            )
                            .security_sink(Arc::new(crate::SecurityLog::new()))
                            .build()
                    })
                    .map_err(|e| format!("open: {e}"))?
                }
                #[cfg(not(feature = "remote"))]
                unreachable!()
            } else {
                build(Engine::builder())
                    .ledger_store(s)
                    .build()
                    .map_err(|e| format!("open: {e}"))?
            }
        };
        let extra = extra_ms(&engine, kind)?;
        if refunds(seed) && life < 3 && mix(r ^ 0x51) % 2 == 0 {
            let (what, when) = aimed(seed, mix(r ^ 0x52));
            case.note(format!("life {life} is to die at {what}"));
            engine.inner().ledger.hold().die_at_entry(when);
        }
        let ready = amo_handlers(&engine, &case, &here, life, !remote)
            .and_then(|()| engine.pipeline(amo_pipeline(seed, extra)).map(drop));
        #[cfg(feature = "remote")]
        let mut connect = || -> Result<(Engine, Process), String> {
            let addr = engine
                .listening()
                .first()
                .map(ToString::to_string)
                .ok_or("not listening")?;
            let w = Engine::builder()
                .connect(&[&addr], crate::RemoteKey::new(1, &SECRET))
                .remote_timeout(Duration::from_secs(10))
                .workers(2)
                .build()
                .map_err(|e| format!("worker: {e}"))?;
            workers += 1;
            let by = Process::new(format!("remote worker {workers} of life {life}"));
            case.note(format!("{} connects", by.name));
            let (c, b) = (Arc::clone(&case), by.clone());
            w.handler("mail", move |ctx| effect(ctx, &c, &b, life))
                .map_err(|e| e.to_string())?;
            Ok((w, by))
        };
        #[cfg(feature = "remote")]
        let mut worker = if remote { Some(connect()?) } else { None };
        // The last life only opens and looks.
        if ready.is_ok() && life < 4 {
            for i in 0..40u64 {
                let r = mix(r ^ (i << 20));
                if kind == Kind::Standby && life < 3 && i == 10 + mix(r) % 25 {
                    case.note(format!("life {life}: its directory is taken over"));
                    let _ = crate::ledger::owner::take_over(
                        dir.path(),
                        crate::ledger::LedgerConfig::default().segment_size,
                    );
                }
                #[cfg(feature = "remote")]
                if remote && i == 12 + life * 3 {
                    if let Some((w, by)) = worker.take() {
                        // Its handlers are left running, as dead threads
                        // would be: none of them makes an effect from now.
                        by.dies();
                        case.note(format!("{} is killed", by.name));
                        let _ = w.shutdown(Duration::ZERO);
                    }
                    worker = Some(connect()?);
                }
                match r % 8 {
                    0..=2 => match engine.emit("go", b"x") {
                        Ok(e) => {
                            case.note(format!("life {life}: run {:?} starts", e.runs));
                            if let Some(&run) = e.runs.first()
                                && mix(r ^ 0x21) % 2 == 0
                            {
                                // Cancelled while its steps run, and
                                // compacted right after, half the time.
                                std::thread::sleep(Duration::from_millis(1 + mix(r ^ 0x22) % 6));
                                let c = engine.cancel(run);
                                case.note(format!(
                                    "life {life}: cancel {run:?} as it runs: {:?}",
                                    c.map(drop)
                                ));
                                if mix(r ^ 0x23) % 2 == 0 {
                                    let c = engine.inner().compact();
                                    case.note(format!("life {life}: compacted: {:?}", c.map(drop)));
                                }
                            }
                            runs.extend(e.runs);
                        }
                        Err(_) => break,
                    },
                    3 if !runs.is_empty() => {
                        // One of the last three runs half the time: their
                        // steps may still run.
                        let from = if mix(r ^ 5) % 2 == 0 {
                            0
                        } else {
                            runs.len().saturating_sub(3)
                        };
                        let k =
                            runs[from + usize::try_from(r >> 8).unwrap_or(0) % (runs.len() - from)];
                        if mix(r) % 4 != 0 {
                            let c = engine.cancel(k);
                            case.note(format!("life {life}: cancel {k:?}: {:?}", c.map(drop)));
                        }
                    }
                    4 => drop(engine.inner().compact()),
                    _ => {
                        let dead = engine.inner().dead_list();
                        if !dead.is_empty() {
                            let d = &dead[usize::try_from(r >> 9).unwrap_or(0) % dead.len()];
                            if d.kind == DeadLetterKind::EffectUnsettled && mix(r ^ 0x31) % 3 == 0 {
                                // The operator checks what the letter names
                                // and discards it.
                                let got = engine.dead_letters().discard(d.run);
                                // What the letter said as it went: a step
                                // that settled since it was listed goes
                                // with it, unread (see `discard`).
                                let said = crate::engine::last_discarded();
                                case.note(format!(
                                    "life {life}: discard of {:?}: {:?} (listed: {}; discarded: {said})",
                                    d.run,
                                    got.as_ref().map(|()| "taken").map_err(ToString::to_string),
                                    d.reason
                                ));
                                let failed = matches!(got, Err(crate::DeadLetterError::Ledger(_)));
                                for n in ["pay", "mail"] {
                                    if !said.contains(&format!("{n:?}")) {
                                        continue;
                                    }
                                    if got.is_ok() {
                                        lk(&case.world)
                                            .entry((d.run, n.to_owned()))
                                            .or_default()
                                            .discarded = true;
                                    } else if failed {
                                        cut_off.push((d.run, n));
                                    }
                                }
                                continue;
                            }
                            // The operator settles what the letter names,
                            // before the replay, so an attempt it starts
                            // is not taken for the old one. A replay the
                            // engine refuses settles nothing.
                            let mut was = Vec::new();
                            {
                                let mut w = lk(&case.world);
                                for n in ["pay", "mail"] {
                                    // Also a step not started yet: it can start late.
                                    let e = w.entry((d.run, n.to_owned())).or_default();
                                    was.push((n, e.clone()));
                                    e.replayed = Some((d.kind, d.step.clone()));
                                    if d.kind == DeadLetterKind::EffectUnknown && d.step == n {
                                        e.open = false;
                                    }
                                }
                            }
                            let got = engine.dead_letters().replay(d.run);
                            case.note(format!(
                                "life {life}: replay of {:?}, {:?} letter of {}: {:?} ({})",
                                d.run,
                                d.kind,
                                d.step,
                                got.as_ref().map(|()| "taken").map_err(ToString::to_string),
                                d.reason
                            ));
                            if got.is_ok() {
                                replays += 1;
                            } else if matches!(got, Err(crate::DeadLetterError::Ledger(_))) {
                                // The ledger ended or died while the replay
                                // was being written: it may be on the disk
                                // all the same, and the next life replays
                                // it. Taken as made, so the step may run
                                // again; the rest of the model holds.
                            } else {
                                let mut w = lk(&case.world);
                                for (n, before) in was {
                                    if let Some(e) = w.get_mut(&(d.run, n.to_owned())) {
                                        // Not if its handler said meanwhile
                                        // that it was not made.
                                        if e.denied == before.denied {
                                            e.open |= before.open;
                                        }
                                        e.replayed = before.replayed;
                                    }
                                }
                            }
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(mix(r ^ 3) % 12));
            }
        }
        if life >= 3
            && let Some(why) = settle(&engine, &Saws::default(), &runs).stuck
        {
            println!("at most once, {kind:?} {seed}: stuck\n{why}");
            lk(bad).entry("stuck".to_owned()).or_insert((0, seed)).0 += 1;
            lk(&case.twice).extend(runs.iter().copied());
        }
        if life >= 3 && ready.is_ok() {
            let now = said_checked(&engine, &case, &runs, life);
            match &listed {
                None => listed = Some(now),
                Some(before) => {
                    // A step still running in a run dead-lettered for
                    // another (its remote worker gone, say) may have run,
                    // the next life says.
                    let moving: Vec<RunId> = before
                        .iter()
                        .filter(|(_, s)| s.contains("is still running"))
                        .map(|(r, _)| *r)
                        .collect();
                    for (run, reason) in before {
                        if !moving.contains(run)
                            && !now.iter().any(|(r, s)| r == run && s == reason)
                        {
                            case.note(format!("{run:?}: its letter is gone or changed: {reason}"));
                            fault(&case, *run, "a letter gone or changed in the next life");
                        }
                    }
                    for (run, reason) in &now {
                        if !moving.contains(run) && !before.iter().any(|(r, _)| r == run) {
                            case.note(format!("{run:?}: a new letter: {reason}"));
                            fault(&case, *run, "a letter new in the next life");
                        }
                    }
                }
            }
        }
        if engine.inner().ledger.failure().is_some() {
            died += 1;
            case.note(format!("life {life}: its ledger died"));
        }
        // A sweep of the tasks out on links that named a time already
        // passed as the next due would have woken the monitor at once.
        let past = engine.inner().monitor_wakes().1;
        if past > 0 {
            case.note(format!(
                "life {life}: {past} sweeps named a time already passed"
            ));
            lk(bad)
                .entry("a sweep named a time already passed as the next due".to_owned())
                .or_insert((0, seed))
                .0 += 1;
        }
        // The process ends: what it still runs makes no effect.
        here.dies();
        let _ = std::mem::take(&mut *lock(&engine.inner().early));
        let shut = engine.shutdown(Duration::from_millis(200));
        case.note(format!(
            "life {life} ends: {:?}",
            shut.map(|s| s.busy_workers)
        ));
        #[cfg(feature = "remote")]
        if let Some((w, by)) = worker {
            by.dies();
            let _ = w.shutdown(Duration::from_millis(200));
            case.note(format!("{} ends with its life", by.name));
        }
    }
    for (run, why) in crate::core::walk_faults_of(&runs) {
        case.note(why);
        fault(
            &case,
            run,
            "a compensation chosen otherwise than before, or two in flight",
        );
    }
    // A compaction after any record of the lives changes nothing.
    let records = if kind == Kind::Standby {
        crate::ledger::records_of_dir(dir.path())
    } else {
        crate::ledger::records_of(store.left())
    };
    if let Err(why) = records
        .map_err(|e| e.to_string())
        .and_then(|r| super::compaction_check::same_compacted(&r, COMPACTED_WINDOW))
    {
        println!("at most once, {kind:?} {seed}: {why}");
        lk(&case.bad)
            .entry("a compaction there would change the state".to_owned())
            .or_insert((0, case.seed))
            .0 += 1;
        lk(&case.twice).push(runs.first().copied().unwrap_or(RunId::from_bytes([0; 16])));
    }
    let made = lk(&case.world).values().map(|e| u64::from(e.made)).sum();
    let twice = lk(&case.twice).clone();
    if !twice.is_empty() {
        let events = lk(&case.events).clone();
        let ids: Vec<String> = twice.iter().map(|r| format!("{r:?}")).collect();
        println!("at most once, {kind:?} {seed}: the events of {ids:?} in order:");
        for e in &events {
            if ids.iter().any(|id| e.contains(id.as_str()))
                || e.ends_with(" begins")
                || e.contains(" ends: ")
                || e.ends_with(" ends with its life")
                || e.ends_with(" is killed")
                || e.ends_with(" connects")
                || e.ends_with("its ledger died")
            {
                println!("  {e}");
            }
        }
        let name = format!("amo-{kind:?}-{seed}");
        if kind == Kind::Standby {
            keep_as(&name, Some(dir.path()), None, &events);
        } else {
            keep_as(&name, None, Some(&store), &events);
        }
    }
    Ok((made, died, replays))
}

/// Counts fault `what` for run `run` of `case`.
fn fault(case: &Case, run: RunId, what: &str) {
    lk(&case.bad)
        .entry(what.to_owned())
        .or_insert((0, case.seed))
        .0 += 1;
    lk(&case.twice).push(run);
}

/// Checks that the letters say what is known of each effect, once the
/// results still to come have come, and gives the letters.
fn said_checked(engine: &Engine, case: &Case, runs: &[RunId], life: u64) -> Vec<(RunId, String)> {
    use crate::core::Late;
    let in_flight = |dead: bool| {
        engine.inner().shards.iter().any(|sh| {
            let sh = lock(sh);
            let runs: Vec<&crate::core::Run> = if dead {
                sh.dead.values().collect()
            } else {
                sh.unsettled.values().collect()
            };
            runs.iter()
                .any(|r| r.marks().any(|(_, l)| matches!(l, Late::Running(_))))
        })
    };
    let until = Instant::now() + Duration::from_secs(5);
    while (in_flight(false) || in_flight(true)) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    if in_flight(false) {
        case.note(format!(
            "life {life}: a step of a run ended by intent is still in flight"
        ));
        fault(
            case,
            RunId::from_bytes([0; 16]),
            "a step left in flight never settled",
        );
    }
    let dead = engine.inner().dead_list();
    for run in runs {
        let Ok(Some(d)) = engine.monitor().run(*run) else {
            continue;
        };
        let letter = dead.iter().find(|l| l.run == *run);
        let ended = matches!(d.status, RunStatus::Cancelled | RunStatus::Compensated);
        let dead_lettered = d.status == RunStatus::DeadLettered;
        // A payment done in a run that compensated was in its walk.
        let walked = refunds(case.seed)
            && (d.status == RunStatus::Compensated
                || (d.status == RunStatus::Cancelled && on_cancel(case.seed)));
        for n in ["pay", "mail"] {
            let e = lk(&case.world)
                .get(&(*run, n.to_owned()))
                .cloned()
                .unwrap_or_default();
            let done = d
                .steps
                .iter()
                .any(|s| s.name == n && !s.compensation && s.state == crate::StepStatus::Done);
            let named = letter.is_some_and(|l| l.reason.contains(&format!("{n:?}")));
            let discarded = e.discarded || e.may_be_discarded;
            let what = if (ended || dead_lettered) && e.open && !done && !named && !discarded {
                Some(format!(
                    "an open effect of a {:?} run is in no letter",
                    d.status
                ))
            } else if e.made == 0
                && letter.is_some_and(|l| l.reason.contains(&format!("{n:?} ran")))
            {
                Some("a letter says a step ran that did not".to_owned())
            } else if ended && named && e.discarded {
                Some("a letter discarded came back".to_owned())
            } else if ended && done && named {
                Some("a step done is in a letter".to_owned())
            } else if n == "pay" && walked && done && e.refunds == 0 {
                Some(format!(
                    "a payment done in a {:?} run was not refunded",
                    d.status
                ))
            } else if e.refunds > 0 && e.made == 0 {
                Some("a refund of a payment never made".to_owned())
            } else if e.refunds > 0
                && letter.is_some_and(|l| l.reason.contains(&format!("{n:?} ran")))
            {
                Some("a payment refunded is in a letter".to_owned())
            } else {
                None
            };
            if let Some(w) = what {
                case.note(format!("life {life}: {run:?} {n}: {w}; {letter:?}; {d:?}"));
                fault(case, *run, &w);
            }
        }
    }
    let mut out: Vec<(RunId, String)> = dead.iter().map(|l| (l.run, l.reason.clone())).collect();
    out.sort();
    out
}

fn amo_search(kind: Kind, from: u64) {
    let n = n_cases();
    assert!(n > 0, "{kind:?}: EVENTS_IO_KILL_CASES=0 checks nothing");
    let bad: Bad = Arc::default();
    let next = AtomicU64::new(from);
    let sum = Mutex::new((0, 0, 0));
    std::thread::scope(|s| {
        for _ in 0..5 {
            s.spawn(|| {
                loop {
                    let k = next.fetch_add(1, SeqCst);
                    if k >= from + n {
                        return;
                    }
                    match amo_one(kind, k, &bad) {
                        Ok((a, b, c)) => {
                            let mut t = lk(&sum);
                            *t = (t.0 + a, t.1 + b, t.2 + c);
                        }
                        Err(e) => {
                            lk(&bad)
                                .entry(format!("could not run: {e}"))
                                .or_insert((0, k))
                                .0 += 1;
                        }
                    }
                }
            });
        }
    });
    let (made, died, replays) = *lk(&sum);
    println!(
        "at most once, {kind:?}: {n} cases, {made} effects, {died} lives died, {replays} replays"
    );
    for (w, (k, seed)) in lk(&bad).iter() {
        println!("at most once, {kind:?}: {w}: {k}, first seed {seed}");
    }
    assert!(made > 0 && died > 0 && replays > 0, "nothing was checked");
    assert!(lk(&bad).is_empty(), "{:#?}", lk(&bad));
}

#[test]
fn test_random_lives_never_repeat_an_at_most_once_effect_in_memory() {
    amo_search(Kind::Memory, 1);
}

#[test]
fn test_random_lives_never_repeat_an_at_most_once_effect_in_standby() {
    amo_search(Kind::Standby, 5_001);
}

#[cfg(feature = "remote")]
#[test]
fn test_random_lives_never_repeat_an_at_most_once_effect_with_a_remote_worker() {
    amo_search(Kind::Remote, 10_001);
}
