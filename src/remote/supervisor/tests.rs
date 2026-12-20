//! The supervisor: its plan on its own, then real child processes. A
//! child is this test binary run again with `child` as its only test and
//! `EVENTS_IO_TEST_ROLE` choosing what it does.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use super::{INSTANCE_ENV, Plan, Supervising, Supervisor, WorkerProcess};
use crate::{
    Engine, PeerKey, Pipeline, RemoteKey, Retry, Rights, SecurityLog, Step, StepError,
    engine::serving::REMOTE_WORKER,
};

type R = Result<(), Box<dyn std::error::Error>>;

const SECRET: [u8; 32] = [9; 32];
const ROLE: &str = "EVENTS_IO_TEST_ROLE";
const ADDR: &str = "EVENTS_IO_TEST_ADDR";

fn plan(n: usize) -> Plan {
    Plan::new(
        "00aa".to_owned(),
        n,
        (Duration::from_millis(100), Duration::from_millis(800)),
        Duration::from_secs(60),
    )
}

#[test]
fn test_the_plan_kills_only_its_own_running_instances() {
    let mut p = plan(2);
    p.started(0, 1, 100, 0);
    p.started(1, 1, 101, 0);
    // Ours, current: killed on its verdict.
    p.joined(REMOTE_WORKER | 1, Some("00aa-0-1"));
    assert_eq!(p.retired(REMOTE_WORKER | 1), Some((0, 1)));
    // Another supervisor's, no instance, an index we do not have, an old
    // generation: never.
    p.joined(REMOTE_WORKER | 2, Some("00bb-1-1"));
    p.joined(REMOTE_WORKER | 3, None);
    p.joined(REMOTE_WORKER | 4, Some("00aa-7-1"));
    p.joined(REMOTE_WORKER | 5, Some("00aa-1-0"));
    p.joined(REMOTE_WORKER | 6, Some("00aa-1"));
    p.joined(REMOTE_WORKER | 7, Some("00aa-x-1"));
    for w in 2..=7 {
        assert_eq!(p.retired(REMOTE_WORKER | w), None, "worker {w}");
    }
    // A worker never seen joining is not ours either.
    assert_eq!(p.retired(REMOTE_WORKER | 9), None);
}

#[test]
fn test_a_verdict_on_a_restarted_instances_old_connection_kills_nothing() {
    let mut p = plan(1);
    p.started(0, 1, 100, 0);
    p.joined(REMOTE_WORKER | 1, Some("00aa-0-1"));
    p.exited(0, None, None, 10);
    assert_eq!(p.retired(REMOTE_WORKER | 1), None);
    let due = p.due(10 + 100);
    assert_eq!(due, vec![0]);
    p.started(0, p.next_generation(0), 200, 110);
    assert_eq!(p.report()[0].instance, "00aa-0-2");
    // The old connection is retired late: the new child stays.
    assert_eq!(p.retired(REMOTE_WORKER | 1), None);
    // Its own connection's verdict kills it.
    p.joined(REMOTE_WORKER | 2, Some("00aa-0-2"));
    assert_eq!(p.retired(REMOTE_WORKER | 2), Some((0, 2)));
}

#[test]
fn test_restart_pauses_double_while_an_instance_keeps_exiting_and_reset_once_it_stays_up() {
    let mut p = plan(1);
    let mut now = 0;
    p.started(0, 1, 1, now);
    let mut pauses = Vec::new();
    for _ in 0..6 {
        now += 5;
        p.exited(0, None, None, now);
        let at = p.next_restart().unwrap_or(0);
        pauses.push(at - now);
        now = at;
        assert_eq!(p.due(now), vec![0]);
        p.started(0, p.next_generation(0), 1, now);
    }
    assert_eq!(pauses, [100, 200, 400, 800, 800, 800]);
    // Up for a minute: the next restart is quick again.
    now += 60_000;
    p.exited(0, None, None, now);
    assert_eq!(p.next_restart(), Some(now + 100));
    // Nothing is due before its time.
    assert!(p.due(now + 99).is_empty());
    let r = &p.report()[0];
    assert_eq!((r.starts, r.exits), (7, 7));
}

#[test]
fn test_a_start_that_fails_is_tried_again_after_a_growing_pause() {
    let mut p = plan(1);
    p.exited(0, None, Some("no such program".into()), 0);
    assert_eq!(p.next_restart(), Some(100));
    p.due(100);
    p.exited(0, None, Some("no such program".into()), 100);
    assert_eq!(p.next_restart(), Some(300));
    let r = &p.report()[0];
    assert_eq!((r.starts, r.exits), (0, 0));
    assert_eq!(r.last_error.as_deref(), Some("no such program"));
}

/// One step of the plan's property test.
#[derive(Debug, Clone)]
enum Op {
    /// Time passes and due instances start.
    Tick(u64),
    /// Instance `i` exits.
    Exit(usize),
    /// A connection joins naming instance `i` of generation `current +
    /// shift - 1` (so one behind, current or one ahead), with our tag or
    /// another.
    Join { i: usize, shift: u64, ours: bool },
    /// The `n`th connection that joined is retired.
    Retire(usize),
}

fn op() -> impl proptest::strategy::Strategy<Value = Op> {
    use proptest::prelude::*;
    prop_oneof![
        (0u64..300).prop_map(Op::Tick),
        (0usize..3).prop_map(Op::Exit),
        (0usize..3, 0u64..3, any::<bool>()).prop_map(|(i, shift, ours)| Op::Join {
            i,
            shift,
            ours
        }),
        (0usize..16).prop_map(Op::Retire),
    ]
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig { cases: 2000, ..Default::default() })]

    /// Against a model kept by hand: a verdict kills a child only when the
    /// connection named our tag and the child's generation while it ran,
    /// and that child still runs; every instance that exits is started
    /// again; nothing runs twice.
    #[test]
    fn test_the_plan_matches_its_model(ops in proptest::collection::vec(op(), 1..80)) {
        let mut p = plan(3);
        let mut now = 0u64;
        // The model: each instance's generation and whether it runs; each
        // connection joined, with the (index, generation) it was ours for.
        let mut model: Vec<(u64, bool)> = vec![(0, false); 3];
        let mut joined: Vec<(u32, Option<(usize, u64)>)> = Vec::new();
        for (i, m) in model.iter_mut().enumerate() {
            let g = p.next_generation(i);
            p.started(i, g, 1, now);
            *m = (g, true);
        }
        for op in ops {
            match op {
                Op::Tick(d) => {
                    now += d;
                    for i in p.due(now) {
                        proptest::prop_assert!(!model[i].1, "started twice");
                        let g = p.next_generation(i);
                        proptest::prop_assert_eq!(g, model[i].0 + 1);
                        p.started(i, g, 1, now);
                        model[i] = (g, true);
                    }
                }
                Op::Exit(i) => {
                    if model[i].1 {
                        p.exited(i, None, None, now);
                        model[i].1 = false;
                        proptest::prop_assert!(p.next_restart().is_some());
                    }
                }
                Op::Join { i, shift, ours } => {
                    let g = (model[i].0 + shift).saturating_sub(1);
                    let tag = if ours { "00aa" } else { "00bb" };
                    let worker = REMOTE_WORKER | u32::try_from(joined.len() + 1).unwrap_or(0);
                    p.joined(worker, Some(&format!("{tag}-{i}-{g}")));
                    let owner = (ours && model[i].1 && g == model[i].0).then_some((i, g));
                    joined.push((worker, owner));
                }
                Op::Retire(n) => {
                    let Some((worker, owner)) = joined.get(n).copied() else {
                        continue;
                    };
                    let expected = owner.filter(|(i, g)| model[*i] == (*g, true));
                    proptest::prop_assert_eq!(p.retired(worker), expected);
                }
            }
            let report = p.report();
            for (i, (g, running)) in model.iter().enumerate() {
                proptest::prop_assert_eq!(report[i].pid.is_some(), *running);
                proptest::prop_assert_eq!(report[i].starts, *g);
            }
        }
    }
}

/// What a supervised child does, chosen by the test that starts it.
#[test]
#[ignore = "run as a child process by the supervisor tests"]
fn child() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    match role.as_str() {
        "exit" => std::process::exit(3),
        "park" => loop {
            std::thread::sleep(Duration::from_secs(60));
        },
        "worker" => {
            let _ = worker_child();
            std::process::exit(4);
        }
        _ => {}
    }
}

/// A worker serving "h": instance 0 fails every task, the others run it.
fn worker_child() -> R {
    let instance = std::env::var(INSTANCE_ENV)?;
    let index: usize = instance.split('-').nth(1).ok_or("no index")?.parse()?;
    let addr = std::env::var(ADDR)?;
    let engine = Engine::builder()
        .connect(&[&addr], RemoteKey::new(1, &SECRET))
        .workers(1)
        .remote_timeout(Duration::from_secs(10))
        .build()?;
    engine.handler("h", move |_| {
        if index == 0 {
            Err(StepError::retry("this instance is broken"))
        } else {
            Ok(())
        }
    })?;
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

/// This test binary as a supervised child with `role`.
fn children(role: &str) -> Result<Supervisor, Box<dyn std::error::Error>> {
    Ok(Supervisor::new(std::env::current_exe()?)
        .args([
            "--ignored",
            "--exact",
            "remote::supervisor::tests::child",
            "--test-threads=1",
            "-q",
        ])
        .env(ROLE, role)
        .discard_output()
        .restart_backoff(Duration::from_millis(20), Duration::from_millis(80)))
}

/// Waits up to `secs` for `f` to hold of the instances.
fn until(
    s: &Supervising,
    secs: u64,
    what: &str,
    f: impl Fn(&[WorkerProcess]) -> bool,
) -> Result<(), String> {
    let start = Instant::now();
    loop {
        let now = s.instances();
        if f(&now) {
            return Ok(());
        }
        if start.elapsed() > Duration::from_secs(secs) {
            return Err(format!("timed out waiting for {what}: {now:?}"));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn test_an_instance_that_exits_is_started_again() -> R {
    let engine = Engine::memory()?;
    let s = children("exit")?.instances(2).start(&engine)?;
    until(&s, 30, "three restarts of each", |i| {
        i.iter().all(|i| i.starts >= 4 && i.exits >= 3)
    })?;
    for i in s.instances() {
        assert_eq!(i.kills, 0);
        assert_eq!(i.last_exit.and_then(|e| e.code()), Some(3));
        assert!(i.instance.ends_with(&format!("-{}-{}", i.index, i.starts)) || i.pid.is_none());
    }
    s.stop();
    Ok(())
}

#[test]
fn test_stop_kills_every_instance() -> R {
    let engine = Engine::memory()?;
    let s = children("park")?.instances(3).start(&engine)?;
    let pids: Vec<Option<u32>> = s.instances().iter().map(|i| i.pid).collect();
    assert!(pids.iter().all(Option::is_some), "{pids:?}");
    let start = Instant::now();
    // stop waits for each child to exit; a child left running would keep
    // it waiting.
    s.stop();
    assert!(start.elapsed() < Duration::from_secs(10));
    Ok(())
}

#[test]
fn test_starting_a_missing_program_fails_and_leaves_nothing_running() -> R {
    let engine = Engine::memory()?;
    let r = Supervisor::new("events-io-no-such-program-anywhere")
        .instances(2)
        .start(&engine);
    assert!(r.is_err());
    Ok(())
}

#[test]
fn test_a_quarantined_instance_is_killed_and_started_again() -> R {
    let owner = Engine::builder()
        .memory()
        .workers(1)
        .health_every(Duration::from_millis(20))
        .listen("127.0.0.1:0")
        .peer_key(PeerKey::new("worker", 1, &SECRET).rights(Rights::ALL))
        .security_sink(Arc::new(SecurityLog::new()))
        .build()?;
    owner.pipeline(Pipeline::new("p").on("p.in").step(Step::new("h").retries(
        Retry::attempts(50).backoff(Duration::from_millis(1), Duration::from_millis(1)),
    )))?;
    let addr = owner.listening()[0].to_string();
    let s = children("worker")?
        .env(ADDR, &addr)
        .instances(2)
        .start(&owner)?;
    // Both connected, each with its instance.
    let start = Instant::now();
    loop {
        let w = owner.monitor().snapshot()?.remote_workers;
        if w.len() == 2 && w.iter().all(|w| w.instance.is_some()) {
            break;
        }
        if start.elapsed() > Duration::from_secs(30) {
            return Err(format!("the workers did not join: {w:?}").into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    // WorkerProcess 0 fails what instance 1 then runs: three times and it is
    // quarantined, so killed, and started again.
    let mut i = 0u32;
    let start = Instant::now();
    while s.instances()[0].kills == 0 {
        if start.elapsed() > Duration::from_secs(30) {
            return Err(format!("instance 0 was not killed: {:?}", s.instances()).into());
        }
        let _ = owner.emit("p.in", &i.to_le_bytes())?;
        i += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    until(&s, 30, "instance 0 started again", |i| i[0].starts >= 2)?;
    let now = s.instances();
    assert_eq!(now[1].kills, 0, "{now:?}");
    assert_eq!(now[1].starts, 1, "{now:?}");
    let retired = owner.monitor().snapshot()?.retired;
    assert!(
        retired
            .iter()
            .any(|r| r.verdict == crate::Verdict::Misbehaving),
        "{retired:?}"
    );
    s.stop();
    owner.shutdown(Duration::from_secs(1))?;
    Ok(())
}
