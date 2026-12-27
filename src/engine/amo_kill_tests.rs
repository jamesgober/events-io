//! Random lives of runs with at-most-once steps, looking for an effect made
//! twice. Two at-most-once steps, `pay` and `mail`, run beside steps that
//! fail, time out, panic and answer that they do not know; runs are
//! cancelled, dead-lettered, replayed and compacted, and the process dies
//! at a random write (or its directory is taken over), several lives on one
//! ledger. An effect may be made again only if its handler reported a
//! failure, or its run was replayed while the dead letter named it as an
//! unknown outcome.
use std::collections::HashMap;

use super::*;

#[derive(Default, Clone, Debug)]
struct Effect {
    made: u32,
    /// Made, and nobody has said it was not, nor settled it.
    open: bool,
    /// What the last replay of its run was for.
    replayed: Option<(DeadLetterKind, String)>,
}

type World = Arc<Mutex<HashMap<(RunId, String), Effect>>>;
type Bad = Arc<Mutex<BTreeMap<String, (u32, u64)>>>;

fn effect(
    ctx: &mut Ctx<'_>,
    world: &World,
    bad: &Bad,
    seed: u64,
    life: u64,
) -> Result<(), StepError> {
    let at = (ctx.run_id(), ctx.step().to_owned());
    let n = {
        let mut w = lk(world);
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
            lk(bad).entry(what).or_insert((0, seed)).0 += 1;
        }
        e.open = true;
        e.made += 1;
        e.made
    };
    let r = mix(h_of(at.0, &at.1) ^ (u64::from(n) << 7) ^ life);
    let failed = |e: StepError| {
        if let Some(x) = lk(world).get_mut(&at) {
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
    world: &World,
    bad: &Bad,
    seed: u64,
    life: u64,
    local_mail: bool,
) -> Result<(), DefineError> {
    for name in ["pay", "mail"] {
        if name == "mail" && !local_mail {
            continue;
        }
        let (world, bad) = (Arc::clone(world), Arc::clone(bad));
        e.handler(name, move |ctx| effect(ctx, &world, &bad, seed, life))?;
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
    let world: World = Arc::default();
    let mut store = Slow::default();
    let dir = TempDir::new(&format!("amo-kill-{seed}"));
    let mut runs: Vec<RunId> = Vec::new();
    let (mut died, mut replays) = (0, 0);
    for life in 0..4u64 {
        let r = mix(seed.wrapping_mul(31) + life);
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
        let ready = amo_handlers(&engine, &world, bad, seed, life, !remote)
            .and_then(|()| engine.pipeline(amo_pipeline(seed, extra)).map(drop));
        #[cfg(feature = "remote")]
        let connect = || -> Result<Engine, String> {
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
            let (world, b) = (Arc::clone(&world), Arc::clone(bad));
            w.handler("mail", move |ctx| effect(ctx, &world, &b, seed, life))
                .map_err(|e| e.to_string())?;
            Ok(w)
        };
        #[cfg(feature = "remote")]
        let mut worker = if remote { Some(connect()?) } else { None };
        if ready.is_ok() {
            for i in 0..40u64 {
                let r = mix(r ^ (i << 20));
                if kind == Kind::Standby && life < 3 && i == 10 + mix(r) % 25 {
                    let _ = crate::ledger::owner::take_over(
                        dir.path(),
                        crate::ledger::LedgerConfig::default().segment_size,
                    );
                }
                #[cfg(feature = "remote")]
                if remote && i == 12 + life * 3 {
                    if let Some(w) = worker.take() {
                        let _ = w.shutdown(Duration::ZERO);
                    }
                    worker = Some(connect()?);
                }
                match r % 8 {
                    0..=2 => match engine.emit("go", b"x") {
                        Ok(e) => runs.extend(e.runs),
                        Err(_) => break,
                    },
                    3 if !runs.is_empty() => {
                        let k = runs[usize::try_from(r >> 8).unwrap_or(0) % runs.len()];
                        if mix(r) % 4 == 0 {
                            drop(engine.cancel(k));
                        }
                    }
                    4 => drop(engine.inner().compact()),
                    _ => {
                        let dead = engine.inner().dead_list();
                        if !dead.is_empty() {
                            let d = &dead[usize::try_from(r >> 9).unwrap_or(0) % dead.len()];
                            {
                                // The operator settles what the letter names.
                                let mut w = lk(&world);
                                for n in ["pay", "mail"] {
                                    {
                                        // Also a step not started yet: it can start late.
                                        let e = w.entry((d.run, n.to_owned())).or_default();
                                        e.replayed = Some((d.kind, d.step.clone()));
                                        if d.kind == DeadLetterKind::EffectUnknown && d.step == n {
                                            e.open = false;
                                        }
                                    }
                                }
                            }
                            if engine.dead_letters().replay(d.run).is_ok() {
                                replays += 1;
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
        }
        if engine.inner().ledger.failure().is_some() {
            died += 1;
        }
        let _ = std::mem::take(&mut *lock(&engine.inner().early));
        let _ = engine.shutdown(Duration::from_millis(200));
        #[cfg(feature = "remote")]
        if let Some(w) = worker {
            let _ = w.shutdown(Duration::from_millis(200));
        }
    }
    let made = lk(&world).values().map(|e| u64::from(e.made)).sum();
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
