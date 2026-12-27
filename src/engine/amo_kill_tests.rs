//! Random lives of runs with at-most-once steps, looking for an effect made
//! twice. Two at-most-once steps, `pay` and `mail`, run beside steps that
//! fail, time out, panic and answer that they do not know; runs are
//! cancelled, dead-lettered, replayed and compacted, and the process dies
//! at a random write (or its directory is taken over), several lives on one
//! ledger. An effect may be made again only if its handler reported a
//! failure, or its run was replayed while the dead letter named it as an
//! unknown outcome.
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
    /// What the last replay of its run was for.
    replayed: Option<(DeadLetterKind, String)>,
}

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
        }
        Err(e)
    };
    match r % 10 {
        0 => return Err(StepError::unknown("no answer")),
        1 => return failed(StepError::retry("busy")),
        2 => return failed(StepError::permanent("refused")),
        3 | 4 => std::thread::sleep(Duration::from_millis(mix(r) % 60)),
        5 => panic!("the handler panicked"),
        _ => std::thread::sleep(Duration::from_millis(mix(r) % 8)),
    }
    Ok(())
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
    let p = Pipeline::new("m")
        .on("go")
        .step(once("pay"))
        .step(
            once("mail")
                .after([])
                .heartbeat_timeout(Duration::from_millis(400 + extra)),
        )
        .step(Step::new("other").after([]))
        .step(Step::new("last").run("other").after(["pay", "other"]));
    if seed % 3 == 0 {
        p.compensate_on_cancel(false)
    } else {
        p
    }
}

fn amo_one(kind: Kind, seed: u64, bad: &Bad) -> Result<(u64, u64, u64), String> {
    let case = Arc::new(Case::new(seed, bad));
    let mut store = Slow::default();
    let dir = TempDir::new(&format!("amo-kill-{seed}"));
    let mut runs: Vec<RunId> = Vec::new();
    let (mut died, mut replays) = (0, 0);
    #[cfg(feature = "remote")]
    let mut workers = 0u32;
    for life in 0..4u64 {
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
                kill: if life == 3 { 0 } else { 6 + mix(r) % 120 },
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
        if ready.is_ok() {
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
                            runs.extend(e.runs);
                        }
                        Err(_) => break,
                    },
                    3 if !runs.is_empty() => {
                        let k = runs[usize::try_from(r >> 8).unwrap_or(0) % runs.len()];
                        if mix(r) % 4 == 0 {
                            let c = engine.cancel(k);
                            case.note(format!("life {life}: cancel {k:?}: {:?}", c.map(drop)));
                        }
                    }
                    4 => drop(engine.inner().compact()),
                    _ => {
                        let dead = engine.inner().dead_list();
                        if !dead.is_empty() {
                            let d = &dead[usize::try_from(r >> 9).unwrap_or(0) % dead.len()];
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
                            } else {
                                let mut w = lk(&case.world);
                                for (n, before) in was {
                                    if let Some(e) = w.get_mut(&(d.run, n.to_owned())) {
                                        e.open |= before.open;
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
        if life == 3
            && let Some(why) = settle(&engine, &Saws::default(), &runs).stuck
        {
            println!("at most once, {kind:?} {seed}: stuck\n{why}");
            lk(bad).entry("stuck".to_owned()).or_insert((0, seed)).0 += 1;
            lk(&case.twice).extend(runs.iter().copied());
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
