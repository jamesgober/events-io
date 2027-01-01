//! A payment that succeeds after its run was cancelled, while the run
//! still compensates: it is taken as done and refunded, after the
//! compensation in flight and never beside it, with the payment's output.
//! (A payment on a remote worker: `remote::worker_tests`.)
//! Every other case keeps its letter. A death at each point between the
//! payment's return and the refund's record leaves exactly one refund
//! recorded as done, or, before the payment's result reached the disk, a
//! letter that says it may have run.

use crate::locks::Mutex;
use std::{
    path::Path,
    sync::{
        Arc, PoisonError,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use super::{
    alone_tests::{Hang, R, Res, gone, wait_for},
    *,
};
use crate::{
    Retry,
    ledger::{entry::Entry, hold::Point::BeforeWrite, tests::TempDir},
    pipeline::Step,
};

/// What the payment's output is: the charge, which the refund needs.
const CHARGE: &[u8] = b"charge 42";

/// How a compensation's call ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    Ok,
    /// Waits until the shop's `go` for it, then succeeds.
    Hang,
    /// Waits until let go, then fails, to be tried again in 400 ms.
    HangThenRetry,
    /// Fails for good.
    Fail,
    /// Waits until let go, then fails for good.
    HangThenFail,
}

/// The handlers of a trip: `reserve`, then `pay` (at most once, held until
/// let go, its output the charge). `release` and `refund` follow a plan by
/// their call, and every start and end is logged in order.
#[derive(Clone)]
struct Shop {
    pay: Hang,
    release: Hang,
    refund: Hang,
    log: Arc<Mutex<Vec<String>>>,
    refunds_seen: Arc<Mutex<Vec<Vec<u8>>>>,
    calls: Arc<[AtomicU32; 3]>,
}

impl Shop {
    fn new(engine: &Engine, release: fn(u32) -> Plan, refund: fn(u32) -> Plan) -> Res<Self> {
        let shop = Self {
            pay: Hang::default(),
            release: Hang::default(),
            refund: Hang::default(),
            log: Arc::default(),
            refunds_seen: Arc::default(),
            calls: Arc::new([AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0)]),
        };
        engine.handler("reserve", |_| Ok(()))?;
        {
            let s = shop.clone();
            engine.handler("pay", move |ctx| {
                s.calls[0].fetch_add(1, SeqCst);
                s.note("pay starts");
                s.pay.wait();
                ctx.set_output(CHARGE).map_err(StepError::retry)?;
                s.note("pay ends");
                Ok(())
            })?;
        }
        for (name, i, plan) in [("release", 1, release), ("refund", 2, refund)] {
            let s = shop.clone();
            engine.handler(name, move |ctx| {
                let n = s.calls[i].fetch_add(1, SeqCst) + 1;
                s.note(format!("{name} {n} starts"));
                if name == "refund" {
                    lk(&s.refunds_seen).push(ctx.input().to_vec());
                }
                let hang = if name == "release" {
                    &s.release
                } else {
                    &s.refund
                };
                let out = match plan(n) {
                    Plan::Ok => Ok(()),
                    Plan::Hang => {
                        hang.wait();
                        Ok(())
                    }
                    Plan::HangThenRetry => {
                        hang.wait();
                        Err(StepError::retry_after(Duration::from_millis(400), "busy"))
                    }
                    Plan::Fail => Err(StepError::permanent("refused")),
                    Plan::HangThenFail => {
                        hang.wait();
                        Err(StepError::permanent("refused"))
                    }
                };
                s.note(format!("{name} {n} ends"));
                out
            })?;
        }
        Ok(shop)
    }

    fn note(&self, what: impl Into<String>) {
        lk(&self.log).push(what.into());
    }

    fn log(&self) -> Vec<String> {
        lk(&self.log).clone()
    }

    fn at(&self, what: &str) -> Option<usize> {
        self.log().iter().position(|l| l == what)
    }

    fn refunds(&self) -> u32 {
        self.calls[2].load(SeqCst)
    }

    /// Lets every held handler go, so a test that fails ends.
    fn free(&self) {
        self.pay.release();
        self.release.release();
        self.refund.release();
    }
}

fn lk<T>(m: &Mutex<T>) -> crate::locks::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How the trip is built.
#[derive(Clone, Copy)]
struct Trip {
    on_cancel: bool,
    refund: bool,
    /// The step timeout of `reserve`, which its compensation keeps.
    timeout: Duration,
}

impl Default for Trip {
    fn default() -> Self {
        Self {
            on_cancel: true,
            refund: true,
            timeout: Duration::from_secs(30),
        }
    }
}

fn trip(engine: &Engine, t: Trip) -> R {
    let wait = Duration::from_millis(300);
    let mut pay = Step::new("pay").effect(Effect::AtMostOnce);
    if t.refund {
        pay = pay.compensate("refund");
    }
    engine.pipeline(
        Pipeline::new("trip")
            .on("go")
            .compensate_on_cancel(t.on_cancel)
            .step(
                Step::new("reserve")
                    .compensate("release")
                    .timeout(t.timeout)
                    .retries(Retry::attempts(3).backoff(wait, wait)),
            )
            .step(pay),
    )?;
    Ok(())
}

fn durable(dir: &TempDir) -> Res<Engine> {
    Ok(crate::ledger::tests::reopened(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(4)
            .health_every(Duration::from_millis(50))
            .build()
    })?)
}

fn status(engine: &Engine, run: RunId) -> Res<RunStatus> {
    Ok(engine.monitor().run(run)?.ok_or("no such run")?.status)
}

fn letters(engine: &Engine) -> Res<Vec<(DeadLetterKind, String)>> {
    Ok(engine
        .dead_letters()
        .list()?
        .into_iter()
        .map(|l| (l.kind, l.reason))
        .collect())
}

fn cancelled(engine: &Engine, run: RunId) -> R {
    wait_for("the cancel", || {
        Ok(status(engine, run)? == RunStatus::Cancelled)
    })
}

/// Long enough for a result let go to be recorded, and for a compensation
/// to start if it were going to.
fn settle_a_little() {
    std::thread::sleep(Duration::from_millis(300));
}

/// Emits the trip, cancels it while it pays, and waits for the release.
fn cancel_while_paying(engine: &Engine, shop: &Shop) -> Res<RunId> {
    let run = engine.emit("go", b"")?.runs[0];
    wait_for("the payment", || Ok(shop.at("pay starts").is_some()))?;
    engine.cancel(run)?;
    wait_for("the release", || Ok(shop.at("release 1 starts").is_some()))?;
    Ok(run)
}

/// Whether the refund comes after every release's end, and never beside
/// one: each release that started has ended before the refund starts.
fn refund_after_release(shop: &Shop, release_calls: u32) {
    let log = shop.log();
    let refund = shop.at("refund 1 starts");
    let ends = shop.at(&format!("release {release_calls} ends"));
    assert!(
        refund.is_some() && ends.is_some() && refund > ends,
        "the refund came beside a release: {log:?}"
    );
}

// ------------------------------------------------------------ in one life

#[test]
fn test_a_late_payment_is_refunded_after_the_release_with_its_charge() -> R {
    let dir = TempDir::new("late-refund");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    settle_a_little();
    assert_eq!(shop.refunds(), 0, "the refund came beside the release");
    assert_eq!(status(&engine, run)?, RunStatus::Compensating);
    shop.release.release();
    cancelled(&engine, run)?;
    refund_after_release(&shop, 1);
    assert_eq!(shop.refunds(), 1);
    assert_eq!(*lk(&shop.refunds_seen), vec![CHARGE.to_vec()]);
    assert!(letters(&engine)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    // The next life finds the run ended and refunds nothing more.
    let engine = durable(&dir)?;
    let again = Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    settle_a_little();
    assert_eq!(status(&engine, run)?, RunStatus::Cancelled);
    assert_eq!(again.refunds(), 0);
    assert!(letters(&engine)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(refunds_recorded(&dir)?, 1);
    Ok(())
}

#[test]
fn test_a_late_payment_waits_for_a_release_that_times_out_and_runs_again() -> R {
    let engine = Engine::builder()
        .memory()
        .workers(4)
        .health_every(Duration::from_millis(20))
        .build()?;
    let shop = Shop::new(
        &engine,
        |n| if n == 1 { Plan::Hang } else { Plan::Ok },
        |_| Plan::Ok,
    )?;
    trip(
        &engine,
        Trip {
            timeout: Duration::from_millis(400),
            ..Trip::default()
        },
    )?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
    // The first release is taken away at its timeout and runs again.
    cancelled(&engine, run)?;
    refund_after_release(&shop, 2);
    assert_eq!(shop.refunds(), 1);
    assert!(letters(&engine)?.is_empty());
    shop.free();
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_late_payment_waits_for_a_release_that_waits_for_its_retry() -> R {
    let engine = Engine::builder().memory().workers(4).build()?;
    let shop = Shop::new(
        &engine,
        |n| {
            if n == 1 {
                Plan::HangThenRetry
            } else {
                Plan::Ok
            }
        },
        |_| Plan::Ok,
    )?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
    settle_a_little();
    // The release fails, to be tried again in 400 ms: the refund waits.
    shop.release.release();
    wait_for("the release's failure", || {
        Ok(shop.at("release 1 ends").is_some())
    })?;
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        shop.refunds(),
        0,
        "the refund came during the release's retry: {:?}",
        shop.log()
    );
    cancelled(&engine, run)?;
    refund_after_release(&shop, 2);
    assert_eq!(shop.refunds(), 1);
    assert!(letters(&engine)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The refund fails for good: the run's letter is for the refund, and its
/// replay, after a compaction and a restart, refunds with the charge.
#[test]
fn test_a_late_payment_whose_refund_fails_is_refunded_by_the_replay() -> R {
    let dir = TempDir::new("late-refund-fails");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Fail)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    settle_a_little();
    shop.release.release();
    wait_for("the letter", || Ok(!letters(&engine)?.is_empty()))?;
    let said = letters(&engine)?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert_eq!(said[0].0, DeadLetterKind::CompensationFailed, "{said:?}");
    assert!(
        said[0].1.contains("compensation of step \"pay\""),
        "{said:?}"
    );
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    assert_eq!(letters(&engine)?, said);
    engine.dead_letters().replay(run)?;
    cancelled(&engine, run)?;
    assert_eq!(shop.refunds(), 1);
    assert_eq!(*lk(&shop.refunds_seen), vec![CHARGE.to_vec()]);
    assert_eq!(shop.calls[1].load(SeqCst), 0, "the seat was released again");
    assert!(letters(&engine)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(refunds_recorded(&dir)?, 1);
    Ok(())
}

/// A payment the pipeline does not compensate, or a pipeline that does not
/// compensate on cancel: the payment keeps its letter, with nothing undone.
fn late_payment_kept(t: Trip) -> R {
    let engine = Engine::builder().memory().workers(4).build()?;
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Ok)?;
    trip(&engine, t)?;
    let run = engine.emit("go", b"")?.runs[0];
    wait_for("the payment", || Ok(shop.at("pay starts").is_some()))?;
    engine.cancel(run)?;
    shop.pay.release();
    settle_a_little();
    shop.release.release();
    cancelled(&engine, run)?;
    wait_for("the letter", || Ok(!letters(&engine)?.is_empty()))?;
    settle_a_little();
    assert_eq!(shop.refunds(), 0);
    let said = letters(&engine)?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert_eq!(said[0].0, DeadLetterKind::EffectUnsettled);
    assert!(
        said[0].1.contains("\"pay\" ran, and was not undone"),
        "{said:?}"
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_late_payment_with_no_compensation_keeps_its_letter() -> R {
    late_payment_kept(Trip {
        refund: false,
        ..Trip::default()
    })
}

#[test]
fn test_a_late_payment_of_a_pipeline_that_does_not_compensate_on_cancel_keeps_its_letter() -> R {
    late_payment_kept(Trip {
        on_cancel: false,
        ..Trip::default()
    })
}

// ------------------------------------------------------------ deaths

/// The refund records an open of a copy of `dir` replays.
fn refunds_recorded(dir: &TempDir) -> Res<usize> {
    fn copy(from: &Path, to: &Path) -> Res<()> {
        std::fs::create_dir_all(to)?;
        for e in std::fs::read_dir(from)? {
            let e = e?;
            let dest = to.join(e.file_name());
            if e.file_type()?.is_dir() {
                copy(&e.path(), &dest)?;
            } else {
                std::fs::copy(e.path(), dest)?;
            }
        }
        Ok(())
    }
    let to = TempDir::new("late-refund-copy");
    copy(dir.path(), &to.path().join("d"))?;
    let mut n = 0;
    let mut apply = |e: &Entry<'_>| {
        // The refund is the pipeline's fourth step: reserve, pay, then
        // their compensations.
        n += usize::from(matches!(e, Entry::CompensationDone { step: 3, .. }));
        Ok(())
    };
    let (ledger, _) = crate::ledger::Ledger::open_dir(
        &to.path().join("d"),
        crate::ledger::LedgerConfig::default(),
        &mut apply,
    )?;
    drop(ledger);
    Ok(n)
}

/// Where the first life dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Death {
    /// The payment returned, and its result never reached the disk.
    BeforeTheResult,
    /// The payment's result is recorded, the refund's start is not.
    BeforeTheRefund,
    /// The refund is running.
    InTheRefund,
    /// The refund returned, and its result never reached the disk.
    BeforeTheRefundsResult,
    /// The refund is recorded.
    AfterTheRefund,
}

fn pay_done(e: &Entry<'_>) -> bool {
    matches!(e, Entry::StepCompleted { step: 1, .. })
}

fn refund_started(e: &Entry<'_>) -> bool {
    matches!(e, Entry::TaskStarted { step: 3, .. })
}

fn refund_done(e: &Entry<'_>) -> bool {
    matches!(e, Entry::CompensationDone { step: 3, .. })
}

/// The first life dies at `death`, with a compaction after the payment's
/// result if `compact`; the next life ends the run. Exactly one refund is
/// recorded, or, if the payment's result never reached the disk, none, and
/// the letter says the payment may have run.
fn death_at(death: Death, compact: bool) -> R {
    let dir = TempDir::new("late-refund-death");
    let engine = durable(&dir)?;
    // In the first life a refund that is to die before its result holds.
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Hang)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    let inner = Arc::clone(engine.inner());
    let hold = inner.ledger.hold();
    let killer = match death {
        Death::BeforeTheResult => Some(hold.armed_to_kill_when(BeforeWrite, pay_done)),
        Death::BeforeTheRefund => Some(hold.armed_to_kill_when(BeforeWrite, refund_started)),
        Death::BeforeTheRefundsResult => Some(hold.armed_to_kill_when(BeforeWrite, refund_done)),
        Death::InTheRefund | Death::AfterTheRefund => None,
    };
    shop.pay.release();
    if death == Death::BeforeTheResult {
        hold.wait_held();
    } else {
        wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
        settle_a_little();
        if compact {
            engine.inner().compact()?;
        }
        shop.release.release();
        match death {
            Death::BeforeTheRefund => hold.wait_held(),
            Death::InTheRefund => {
                wait_for("the refund", || Ok(shop.refunds() == 1))?;
            }
            Death::BeforeTheRefundsResult => {
                shop.refund.release();
                hold.wait_held();
            }
            Death::AfterTheRefund => {
                shop.refund.release();
                cancelled(&engine, run)?;
            }
            Death::BeforeTheResult => {}
        }
    }
    // The process dies: nothing more reaches the disk.
    engine.inner().die();
    drop(killer);
    drop(inner);
    gone(engine, &[&shop.pay, &shop.release, &shop.refund])?;
    let first = shop.refunds();
    // The next life.
    let engine = durable(&dir)?;
    let next = Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    cancelled(&engine, run)?;
    settle_a_little();
    let said = letters(&engine)?;
    assert_eq!(next.calls[0].load(SeqCst), 0, "the payment ran again");
    let ran_again = match death {
        Death::BeforeTheResult => {
            assert_eq!(said.len(), 1, "{said:?}");
            assert!(
                said[0]
                    .1
                    .contains("\"pay\" runs at most once and may have run"),
                "{said:?}"
            );
            assert_eq!(first + next.refunds(), 0);
            None
        }
        Death::BeforeTheRefund | Death::InTheRefund | Death::BeforeTheRefundsResult => {
            assert!(said.is_empty(), "{death:?}: {said:?}");
            Some(1)
        }
        Death::AfterTheRefund => {
            assert!(said.is_empty(), "{said:?}");
            Some(0)
        }
    };
    if let Some(n) = ran_again {
        // A refund cut by the death runs again, as any compensation does.
        assert_eq!(next.refunds(), n, "{death:?}");
        assert_eq!(*lk(&next.refunds_seen), vec![CHARGE.to_vec(); n as usize]);
    }
    engine.shutdown(Duration::from_secs(5))?;
    let want = usize::from(death != Death::BeforeTheResult);
    assert_eq!(refunds_recorded(&dir)?, want, "{death:?}");
    Ok(())
}

#[test]
fn test_a_death_before_a_late_payments_result_is_recorded_leaves_a_letter() -> R {
    death_at(Death::BeforeTheResult, false)
}

#[test]
fn test_a_death_before_the_refund_starts_refunds_once_in_the_next_life() -> R {
    death_at(Death::BeforeTheRefund, false)?;
    death_at(Death::BeforeTheRefund, true)
}

#[test]
fn test_a_death_in_the_refund_refunds_once_in_the_next_life() -> R {
    death_at(Death::InTheRefund, false)?;
    death_at(Death::InTheRefund, true)
}

#[test]
fn test_a_death_before_the_refunds_result_is_recorded_refunds_once_in_the_next_life() -> R {
    death_at(Death::BeforeTheRefundsResult, false)?;
    death_at(Death::BeforeTheRefundsResult, true)
}

#[test]
fn test_a_death_after_the_refund_refunds_nothing_more() -> R {
    death_at(Death::AfterTheRefund, false)?;
    death_at(Death::AfterTheRefund, true)
}

// ------------------------------------------------------------ the walk

/// A seeded mix: the same seed gives the same case.
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn h_of(run: RunId, step: &str) -> u64 {
    run.to_bytes()
        .iter()
        .chain(step.as_bytes())
        .fold(7u64, |x, c| mix(x ^ u64::from(*c)))
}

/// Many walks with no late payment, each step's compensation slow, failing
/// to be tried again, or timing out at random, and runs failing or
/// cancelled at random: the engine's check of each choice of the walk
/// finds nothing. It compares each choice with the one made before 0.7.3,
/// so the compensations run in the same order and as many times, and
/// counts a run with more than one compensation in flight.
#[test]
fn test_without_a_late_payment_the_walk_chooses_as_before() -> R {
    let engine = Engine::builder()
        .memory()
        .workers(6)
        .health_every(Duration::from_millis(20))
        .build()?;
    let done: Arc<Mutex<Vec<(RunId, String)>>> = Arc::default();
    for i in 0..4 {
        let name = format!("s{i}");
        engine.handler(&name, move |ctx| {
            let r = mix(h_of(ctx.run_id(), ctx.step()) ^ u64::from(ctx.attempt()));
            std::thread::sleep(Duration::from_millis(r % 15));
            match r % 9 {
                0 => Err(StepError::permanent("no")),
                _ => Ok(()),
            }
        })?;
        let d = Arc::clone(&done);
        engine.handler(&format!("u{i}"), move |ctx| {
            let r = mix(h_of(ctx.run_id(), ctx.step()) ^ (u64::from(ctx.attempt()) << 9));
            std::thread::sleep(Duration::from_millis(r % 60));
            if r % 5 == 0 {
                return Err(StepError::retry("busy"));
            }
            lk(&d).push((ctx.run_id(), ctx.step().to_owned()));
            Ok(())
        })?;
    }
    let wait = Duration::from_millis(5);
    let mut p = Pipeline::new("w").on("w.go").compensate_on_cancel(true);
    for i in 0..4 {
        let mut s = Step::new(&format!("s{i}"))
            .compensate(&format!("u{i}"))
            .timeout(Duration::from_millis(50))
            .retries(Retry::attempts(100).backoff(wait, wait));
        if i % 2 == 1 {
            s = s.after([]);
        }
        p = p.step(s);
    }
    engine.pipeline(p)?;
    let mut runs = Vec::new();
    for k in 0..120u64 {
        let run = engine.emit("w.go", b"")?.runs[0];
        if mix(k) % 3 == 0 {
            std::thread::sleep(Duration::from_millis(mix(k ^ 7) % 20));
            let _ = engine.cancel(run);
        }
        runs.push(run);
    }
    wait_for("the runs to end", || {
        Ok(runs.iter().all(|r| {
            status(&engine, *r)
                .is_ok_and(|s| !matches!(s, RunStatus::Running | RunStatus::Compensating))
        }))
    })?;
    assert_eq!(crate::core::walk_faults_of(&runs), Vec::new());
    let compensated: std::collections::HashSet<RunId> = lk(&done).iter().map(|(r, _)| *r).collect();
    println!("{} of {} runs compensated", compensated.len(), runs.len());
    assert!(compensated.len() > 10, "too few walks to check");
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// ------------------------------------------------------------ compactions

/// How the release stands when the first life dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Release {
    Running,
    WaitingForItsRetry,
}

/// The payment succeeds while the release runs, a compaction comes (or
/// none), and the first life dies with the release running or waiting for
/// its retry. The next life runs the release, then the refund: never side
/// by side, never the refund first, and once.
fn late_payment_then_a_death(compact: bool, release: Release) -> R {
    let dir = TempDir::new("late-refund-compacted");
    let engine = durable(&dir)?;
    let retry = release == Release::WaitingForItsRetry;
    let first: fn(u32) -> Plan = if retry {
        |n| {
            if n == 1 {
                Plan::HangThenRetry
            } else {
                Plan::Hang
            }
        }
    } else {
        |_| Plan::Hang
    };
    let shop = Shop::new(&engine, first, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
    settle_a_little();
    if compact {
        engine.inner().compact()?;
    }
    if retry {
        shop.release.release();
        wait_for("the release's failure", || {
            Ok(shop.at("release 1 ends").is_some())
        })?;
        engine.inner().ledger.commit(&[])?;
    }
    assert_eq!(shop.refunds(), 0, "{:?}", shop.log());
    super::alone_tests::kill(engine, &[&shop.pay, &shop.release, &shop.refund])?;
    let engine = durable(&dir)?;
    let next = Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    cancelled(&engine, run)?;
    refund_after_release(&next, 1);
    assert_eq!(next.refunds(), 1);
    assert_eq!(*lk(&next.refunds_seen), vec![CHARGE.to_vec()]);
    assert!(letters(&engine)?.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(refunds_recorded(&dir)?, 1);
    super::snapshot_walk_tests::same_compacted_anywhere(&dir)
}

#[test]
fn test_a_late_payment_is_refunded_after_the_release_after_a_death_in_it() -> R {
    late_payment_then_a_death(false, Release::Running)
}

#[test]
fn test_a_late_payment_is_refunded_after_the_release_after_a_compaction_and_a_death_in_it() -> R {
    late_payment_then_a_death(true, Release::Running)
}

#[test]
fn test_a_late_payment_is_refunded_after_the_release_after_a_death_in_its_retry() -> R {
    late_payment_then_a_death(false, Release::WaitingForItsRetry)
}

#[test]
fn test_a_late_payment_is_refunded_after_the_release_after_a_compaction_and_a_death_in_its_retry()
-> R {
    late_payment_then_a_death(true, Release::WaitingForItsRetry)
}

/// A release chosen and not yet started when the payment succeeds, then a
/// compaction and a restart: the snapshot must say the release was chosen
/// first, as the whole log does. Else it holds the payment's completion
/// ahead of the cancel, and the next life refunds first.
///
/// The engine starts a chosen compensation at once (a cancel lets the
/// worker in the payment go), so the moment is made in the records: the log
/// of a real run, with the release's start moved to just after the
/// payment's success, as a log reads when no worker was free until then.
/// Then a compaction at every record of that log replays as the whole log
/// does (`compaction_check`).
#[test]
fn test_a_release_chosen_before_a_late_payment_stays_first_through_a_compaction() -> R {
    let dir = TempDir::new("late-refund-chosen");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.pay.release();
    wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
    settle_a_little();
    shop.release.release();
    cancelled(&engine, run)?;
    refund_after_release(&shop, 1);
    engine.shutdown(Duration::from_secs(5))?;
    let records = crate::ledger::records_of_dir(dir.path())?;
    super::compaction_check::same_compacted(&records, records.len())?;
    let log = records
        .iter()
        .map(|r| crate::ledger::codec::decode_all(r).map_err(|e| e.describe()))
        .collect::<Result<Vec<_>, _>>()?;
    let encoded =
        |es: &[Entry<'_>]| crate::ledger::codec::encode_record(es).map_err(|e| format!("{e:?}"));
    let release_start = |e: &Entry<'_>| matches!(e, Entry::TaskStarted { step: 2, .. });
    let at = |f: &dyn Fn(&Entry<'_>) -> bool| log.iter().position(|r| r.iter().any(f));
    let (start, paid) = (
        at(&release_start).ok_or("no start of the release")?,
        at(&pay_done).ok_or("no success of the payment")?,
    );
    assert!(
        start < paid,
        "the release started after the payment's success"
    );
    let mut moved = Vec::new();
    for (i, r) in log.iter().enumerate() {
        let kept: Vec<Entry<'_>> = r
            .iter()
            .filter(|e| !(i == start && release_start(e)))
            .cloned()
            .collect();
        if !kept.is_empty() {
            moved.push(encoded(&kept)?);
        }
        if i == paid {
            let starts: Vec<Entry<'_>> = log[start]
                .iter()
                .filter(|e| release_start(e))
                .cloned()
                .collect();
            moved.push(encoded(&starts)?);
        }
    }
    super::compaction_check::same_compacted(&moved, moved.len())?;
    Ok(())
}

/// The release fails for good, then the payment succeeds: the letter says
/// it ran and was not undone. The letter is replayed (the payment refunded
/// by hand, say); a compaction comes while the release runs again (or
/// none), and the process dies. No later life refunds the payment, and its
/// letter stays.
fn given_up_then_replayed(compact: bool) -> R {
    let dir = TempDir::new("late-refund-given-up");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::HangThenFail, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.release.release();
    wait_for("the letter", || Ok(!letters(&engine)?.is_empty()))?;
    shop.pay.release();
    wait_for("the letter to say so", || {
        Ok(letters(&engine)?
            .iter()
            .any(|l| l.1.contains("\"pay\" ran, and was not undone")))
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::Hang, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    engine.dead_letters().replay(run)?;
    wait_for("the release", || Ok(shop.at("release 1 starts").is_some()))?;
    if compact {
        engine.inner().compact()?;
    }
    super::alone_tests::kill(engine, &[&shop.release])?;
    let engine = durable(&dir)?;
    let next = Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    cancelled(&engine, run)?;
    settle_a_little();
    assert_eq!(
        shop.refunds() + next.refunds(),
        0,
        "refunded what the letter gave up"
    );
    let said = letters(&engine)?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].1.contains("\"pay\" ran, and was not undone"),
        "{said:?}"
    );
    engine.shutdown(Duration::from_secs(5))?;
    assert_eq!(refunds_recorded(&dir)?, 0);
    super::snapshot_walk_tests::same_compacted_anywhere(&dir)
}

#[test]
fn test_a_payment_given_up_is_not_refunded_after_its_letter_is_replayed() -> R {
    given_up_then_replayed(false)
}

#[test]
fn test_a_payment_given_up_is_not_refunded_after_its_letter_is_replayed_and_compacted() -> R {
    given_up_then_replayed(true)
}

/// A letter says the payment ran and was not undone, and an older version
/// replays it: there the payment counts as done, so it records the refund,
/// then the release, then the end. Back on this version the payment is
/// undone, and no letter says otherwise.
#[test]
fn test_a_payment_an_older_version_refunded_is_in_no_letter() -> R {
    use crate::id::Token;
    let dir = TempDir::new("late-refund-older");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::HangThenFail, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    shop.release.release();
    wait_for("the letter", || Ok(!letters(&engine)?.is_empty()))?;
    shop.pay.release();
    wait_for("the letter to say so", || {
        Ok(letters(&engine)?
            .iter()
            .any(|l| l.1.contains("\"pay\" ran, and was not undone")))
    })?;
    // What 0.7.2 records as it replays the letter (refund and release are
    // steps 3 and 2).
    let done = |step| Entry::CompensationDone {
        run,
        step,
        token: Token::from_u64((9 << 32) | 1),
        at_ms: now_ms(),
    };
    let t = engine.inner().ledger.submit(&[
        Entry::DeadLetterReplayed { run, new_run: run },
        done(3),
        done(2),
        Entry::RunFinished {
            run,
            at_ms: now_ms(),
            end: RunEnd::Cancelled,
            reason: "cancelled",
        },
    ])?;
    engine.inner().ledger.wait(t)?;
    super::alone_tests::kill(engine, &[])?;
    let engine = durable(&dir)?;
    Shop::new(&engine, |_| Plan::Ok, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    cancelled(&engine, run)?;
    let said = letters(&engine)?;
    assert!(said.is_empty(), "a letter for a payment refunded: {said:?}");
    engine.shutdown(Duration::from_secs(5))?;
    super::snapshot_walk_tests::same_compacted_anywhere(&dir)
}

/// The wall clock goes back a minute after the cancel; the payment then
/// succeeds and the release fails for good. The letter names the refund
/// still to come: which steps succeeded late is read from the order they
/// completed in, not from the clock.
#[test]
fn test_the_letter_names_the_refund_to_come_after_the_clock_went_back() -> R {
    let dir = TempDir::new("late-refund-clock");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, |_| Plan::HangThenFail, |_| Plan::Ok)?;
    trip(&engine, Trip::default())?;
    let run = cancel_while_paying(&engine, &shop)?;
    engine.inner().jump_wall(-60_000);
    shop.pay.release();
    wait_for("the payment's end", || Ok(shop.at("pay ends").is_some()))?;
    settle_a_little();
    shop.release.release();
    wait_for("the letter", || Ok(!letters(&engine)?.is_empty()))?;
    let said = letters(&engine)?;
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].1.contains(
            "step \"pay\" succeeded after its run was cancelled, and its compensation has not run"
        ),
        "{said:?}"
    );
    assert_eq!(shop.refunds(), 0);
    let _ = run;
    engine.shutdown(Duration::from_secs(5))?;
    super::snapshot_walk_tests::same_compacted_anywhere(&dir)
}
