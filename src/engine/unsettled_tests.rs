//! An at-most-once step whose effect record is written and whose result is
//! not, when its run ends by intent: cancelled, or compensated for another
//! step's failure. The run keeps its end, and a letter of kind
//! `EffectUnsettled` says what may have happened, once the step settles.
//! The run is kept until then, and holds nothing up.

use crate::locks::Mutex;
use std::{
    sync::{
        Arc, PoisonError,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use super::{
    alone_tests::{Hang, R, Res, kill, wait_for},
    *,
};
use crate::{ledger::tests::TempDir, pipeline::Step};

/// How the payment ends once it is let go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ends {
    Pays,
    Refuses,
}

/// The handlers of a shop: `pay` blocks until let go, then ends as told;
/// `refund`, `reserve` and `release` count their calls; `check` fails for
/// good once a payment is inside its handler.
#[derive(Clone)]
struct Shop {
    hang: Hang,
    ends: Arc<Mutex<Ends>>,
    paid: Arc<AtomicU32>,
    refunds: Arc<AtomicU32>,
    releases: Arc<AtomicU32>,
}

impl Shop {
    fn new(engine: &Engine, ends: Ends) -> Res<Self> {
        let shop = Self {
            hang: Hang::default(),
            ends: Arc::new(Mutex::new(ends)),
            paid: Arc::new(AtomicU32::new(0)),
            refunds: Arc::new(AtomicU32::new(0)),
            releases: Arc::new(AtomicU32::new(0)),
        };
        {
            let s = shop.clone();
            engine.handler("pay", move |_| {
                s.paid.fetch_add(1, SeqCst);
                s.hang.wait();
                match *s.ends.lock().unwrap_or_else(PoisonError::into_inner) {
                    Ends::Pays => Ok(()),
                    Ends::Refuses => Err(StepError::permanent("card declined")),
                }
            })?;
        }
        let r = Arc::clone(&shop.refunds);
        engine.handler("refund", move |_| {
            r.fetch_add(1, SeqCst);
            Ok(())
        })?;
        let r = Arc::clone(&shop.releases);
        engine.handler("release", move |_| {
            r.fetch_add(1, SeqCst);
            Ok(())
        })?;
        engine.handler("reserve", |_| Ok(()))?;
        let p = Arc::clone(&shop.paid);
        engine.handler("check", move |_| {
            let until = Instant::now() + Duration::from_secs(20);
            while p.load(SeqCst) == 0 && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(StepError::permanent("out of stock"))
        })?;
        Ok(shop)
    }

    /// A pipeline `buy` of one at-most-once payment.
    fn buy(engine: &Engine, timeout: Option<Duration>) -> R {
        let mut pay = Step::new("pay")
            .effect(Effect::AtMostOnce)
            .compensate("refund");
        if let Some(t) = timeout {
            pay = pay.timeout(t);
        }
        engine.pipeline(Pipeline::new("buy").on("buy.go").step(pay))?;
        Ok(())
    }

    /// A pipeline `order`: a reservation, then a payment and a stock check
    /// side by side; the check fails while the payment runs.
    fn order(engine: &Engine, timeout: Option<Duration>) -> R {
        let mut pay = Step::new("pay")
            .effect(Effect::AtMostOnce)
            .compensate("refund")
            .after(["reserve"]);
        if let Some(t) = timeout {
            pay = pay.timeout(t);
        }
        engine.pipeline(
            Pipeline::new("order")
                .on("order.go")
                .step(Step::new("reserve").compensate("release"))
                .step(pay)
                .step(Step::new("check").after(["reserve"])),
        )?;
        Ok(())
    }

    /// Emits `topic` and waits until the payment is inside its handler.
    fn start(&self, engine: &Engine, topic: &str) -> Res<RunId> {
        let before = self.paid.load(SeqCst);
        let run = engine.emit(topic, b"")?.runs[0];
        wait_for("the payment to start", || {
            Ok(self.paid.load(SeqCst) > before)
        })?;
        Ok(run)
    }

    fn let_go(&self, ends: Ends) {
        *self.ends.lock().unwrap_or_else(PoisonError::into_inner) = ends;
        self.hang.release();
    }
}

fn memory() -> Res<Engine> {
    Ok(Engine::builder()
        .memory()
        .workers(3)
        .health_every(Duration::from_millis(30))
        .build()?)
}

fn durable(dir: &TempDir) -> Res<Engine> {
    Ok(crate::ledger::tests::reopened(|| {
        Engine::builder()
            .dir(dir.path())
            .workers(3)
            .health_every(Duration::from_secs(1))
            .build()
    })?)
}

fn detail(engine: &Engine, run: RunId) -> Res<RunDetail> {
    engine
        .monitor()
        .run(run)?
        .ok_or_else(|| format!("run {run} not found").into())
}

fn letters(engine: &Engine) -> Res<Vec<DeadLetter>> {
    Ok(engine.dead_letters().list()?)
}

/// Waits until run `run` has a letter, and returns it.
fn letter_of(engine: &Engine, run: RunId) -> Res<DeadLetter> {
    let mut found = None;
    wait_for("the letter", || {
        found = letters(engine)?.into_iter().find(|l| l.run == run);
        Ok(found.is_some())
    })?;
    found.ok_or_else(|| "no letter".into())
}

/// Waits until run `run` lists no unsettled step.
fn settled(engine: &Engine, run: RunId) -> R {
    wait_for("the step to settle", || {
        Ok(detail(engine, run)?.unsettled.is_empty())
    })
}

fn unsettled_part(engine: &Engine) -> Res<ComponentHealth> {
    engine
        .monitor()
        .snapshot()?
        .health
        .into_iter()
        .find(|h| h.component == "unsettled effects")
        .ok_or_else(|| "no unsettled effects part".into())
}

#[test]
fn test_a_payment_that_times_out_while_its_run_compensates_leaves_an_unsettled_letter() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::order(&engine, Some(Duration::from_millis(300)))?;
    let run = shop.start(&engine, "order.go")?;
    wait_for("the run to end", || {
        Ok(detail(&engine, run)?.status == RunStatus::Compensated)
    })?;
    let l = letter_of(&engine, run)?;
    assert_eq!(l.kind, DeadLetterKind::EffectUnsettled);
    assert_eq!(l.step, "pay");
    assert!(
        l.reason
            .contains("may have run before its run was compensated"),
        "{}",
        l.reason
    );
    assert!(l.reason.contains("out of stock"), "{}", l.reason);
    assert!(
        l.reason.contains("its compensation did not run"),
        "{}",
        l.reason
    );
    assert_eq!(
        shop.releases.load(SeqCst),
        1,
        "the reservation was released"
    );
    assert_eq!(
        shop.refunds.load(SeqCst),
        0,
        "a payment not known to be made"
    );
    // Its success, after the timeout took it away, is refused: the letter
    // stays as it is.
    shop.let_go(Ends::Pays);
    std::thread::sleep(Duration::from_millis(100));
    let again = letter_of(&engine, run)?;
    assert_eq!(again.reason, l.reason);
    assert_eq!(detail(&engine, run)?.status, RunStatus::Compensated);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_payment_that_succeeds_while_its_run_compensates_is_undone() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::order(&engine, None)?;
    let run = shop.start(&engine, "order.go")?;
    wait_for("the run to compensate", || {
        Ok(detail(&engine, run)?.status == RunStatus::Compensating)
    })?;
    shop.let_go(Ends::Pays);
    wait_for("the run to end", || {
        Ok(detail(&engine, run)?.status == RunStatus::Compensated)
    })?;
    assert_eq!(shop.refunds.load(SeqCst), 1, "the payment was refunded");
    assert_eq!(shop.releases.load(SeqCst), 1);
    assert!(letters(&engine)?.is_empty());
    assert!(detail(&engine, run)?.unsettled.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_payment_still_running_at_a_cancel_that_then_succeeds_leaves_a_ran_letter() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let run = shop.start(&engine, "buy.go")?;
    engine.cancel(run)?;
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    assert!(letters(&engine)?.is_empty(), "no letter while it runs");
    shop.let_go(Ends::Pays);
    let l = letter_of(&engine, run)?;
    assert_eq!(l.kind, DeadLetterKind::EffectUnsettled);
    assert_eq!(l.step, "pay");
    assert!(
        l.reason
            .contains("step \"pay\" ran, and was not undone, after its run was cancelled"),
        "{}",
        l.reason
    );
    assert_eq!(shop.paid.load(SeqCst), 1);
    assert_eq!(shop.refunds.load(SeqCst), 0);
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_payment_still_running_at_a_cancel_that_compensates_then_succeeds_leaves_a_ran_letter() -> R
{
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    engine.pipeline(
        Pipeline::new("trip")
            .on("trip.go")
            .compensate_on_cancel(true)
            .step(Step::new("reserve").compensate("release"))
            .step(
                Step::new("pay")
                    .effect(Effect::AtMostOnce)
                    .compensate("refund"),
            ),
    )?;
    let run = shop.start(&engine, "trip.go")?;
    engine.cancel(run)?;
    wait_for("the run to end", || {
        Ok(detail(&engine, run)?.status == RunStatus::Cancelled)
    })?;
    assert_eq!(shop.releases.load(SeqCst), 1);
    assert_eq!(detail(&engine, run)?.unsettled, vec!["pay".to_owned()]);
    shop.let_go(Ends::Pays);
    let l = letter_of(&engine, run)?;
    assert!(
        l.reason
            .contains("step \"pay\" ran, and was not undone, after its run was cancelled"),
        "{}",
        l.reason
    );
    assert_eq!(shop.refunds.load(SeqCst), 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_payment_that_times_out_after_its_run_is_cancelled_leaves_an_unsettled_letter() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, Some(Duration::from_millis(300)))?;
    let run = shop.start(&engine, "buy.go")?;
    engine.cancel(run)?;
    let l = letter_of(&engine, run)?;
    assert!(
        l.reason.contains(
            "step \"pay\" runs at most once and may have run before its run was cancelled"
        ),
        "{}",
        l.reason
    );
    // Its success, after the timeout took it away, is refused.
    shop.let_go(Ends::Pays);
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(letter_of(&engine, run)?.reason, l.reason);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_payment_still_running_at_a_cancel_that_then_fails_cleanly_leaves_no_letter() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Refuses)?;
    Shop::buy(&engine, None)?;
    let run = shop.start(&engine, "buy.go")?;
    engine.cancel(run)?;
    assert_eq!(detail(&engine, run)?.unsettled, vec!["pay".to_owned()]);
    shop.let_go(Ends::Refuses);
    settled(&engine, run)?;
    assert!(letters(&engine)?.is_empty());
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    assert!(
        engine
            .inner()
            .shards
            .iter()
            .all(|sh| lock(sh).unsettled.is_empty()),
        "the run went to the history"
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A durable life in which `n` payments are cancelled while they run, and
/// which then dies with them still running. Returns the runs.
fn cancelled_then_dead(dir: &TempDir, n: usize) -> Res<Vec<RunId>> {
    let engine = durable(dir)?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let mut runs = Vec::new();
    for _ in 0..n {
        let run = shop.start(&engine, "buy.go")?;
        engine.cancel(run)?;
        runs.push(run);
    }
    assert!(letters(&engine)?.is_empty(), "no letter while they run");
    kill(engine, &[&shop.hang])?;
    Ok(runs)
}

#[test]
fn test_a_death_in_a_payment_of_a_cancelled_run_leaves_an_unsettled_letter_at_the_next_open() -> R {
    let dir = TempDir::new("unsettled-death");
    let runs = cancelled_then_dead(&dir, 1)?;
    let engine = durable(&dir)?;
    let l = letters(&engine)?;
    assert_eq!(l.len(), 1, "{l:?}");
    assert_eq!(l[0].run, runs[0]);
    assert_eq!(l[0].kind, DeadLetterKind::EffectUnsettled);
    assert!(
        l[0].reason.contains(
            "step \"pay\" runs at most once and may have run before its run was cancelled"
        ),
        "{}",
        l[0].reason
    );
    assert!(
        l[0].reason.contains("its compensation did not run"),
        "{}",
        l[0].reason
    );
    assert_eq!(detail(&engine, runs[0])?.status, RunStatus::Cancelled);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_an_unsettled_letter_cannot_be_replayed_and_is_cleared_by_discard() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let run = shop.start(&engine, "buy.go")?;
    engine.cancel(run)?;
    // No letter while it runs: nothing to discard yet.
    assert!(matches!(
        engine.dead_letters().discard(run),
        Err(DeadLetterError::UnknownRun { .. })
    ));
    shop.let_go(Ends::Pays);
    letter_of(&engine, run)?;
    let e = engine.dead_letters().replay(run);
    let Err(DeadLetterError::EndedByIntent { run: r, step }) = e else {
        return Err(format!("{e:?}").into());
    };
    assert_eq!((r, step.as_str()), (run, "pay"));
    assert_eq!(shop.paid.load(SeqCst), 1, "the payment was not made again");
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    engine.dead_letters().discard(run)?;
    assert!(letters(&engine)?.is_empty());
    assert!(detail(&engine, run)?.unsettled.is_empty());
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    assert!(matches!(
        engine.dead_letters().discard(run),
        Err(DeadLetterError::UnknownRun { .. })
    ));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_an_unsettled_letter_keeps_its_run_through_compaction_until_discarded() -> R {
    let dir = TempDir::new("unsettled-compact");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let ran = shop.start(&engine, "buy.go")?;
    engine.cancel(ran)?;
    shop.let_go(Ends::Pays);
    let before = letter_of(&engine, ran)?;
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(5))?;
    // Compacted, and compacted again by the next life, the letter says the
    // same: the step ran.
    let engine = durable(&dir)?;
    Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    assert_eq!(letters(&engine)?, vec![before.clone()]);
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(&dir)?;
    Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    assert_eq!(letters(&engine)?, vec![before]);
    assert_eq!(detail(&engine, ran)?.unsettled, vec!["pay".to_owned()]);
    engine.dead_letters().discard(ran)?;
    engine.inner().compact()?;
    engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(&dir)?;
    assert!(letters(&engine)?.is_empty());
    if let Some(d) = engine.monitor().run(ran)? {
        assert_eq!(d.status, RunStatus::Cancelled);
        assert!(d.unsettled.is_empty());
    }
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_run_info_lists_the_unsettled_steps() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let run = shop.start(&engine, "buy.go")?;
    assert!(
        detail(&engine, run)?.unsettled.is_empty(),
        "a live run lists none"
    );
    engine.cancel(run)?;
    assert_eq!(
        detail(&engine, run)?.unsettled,
        vec!["pay".to_owned()],
        "still running"
    );
    shop.let_go(Ends::Pays);
    letter_of(&engine, run)?;
    assert_eq!(
        detail(&engine, run)?.unsettled,
        vec!["pay".to_owned()],
        "lettered"
    );
    engine.dead_letters().discard(run)?;
    assert!(detail(&engine, run)?.unsettled.is_empty());
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_letters_found_at_the_first_open_come_as_one_list_with_no_event_each() -> R {
    let dir = TempDir::new("unsettled-first-open");
    // As a 0.7.2 directory holds them: cancelled runs with an effect record
    // and no result.
    let runs = cancelled_then_dead(&dir, 3)?;
    let engine = durable(&dir)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let mut found: Vec<RunId> = letters(&engine)?
        .iter()
        .inspect(|l| assert_eq!(l.kind, DeadLetterKind::EffectUnsettled))
        .map(|l| l.run)
        .collect();
    found.sort();
    let mut want = runs.clone();
    want.sort();
    assert_eq!(found, want, "every letter at once");
    let part = unsettled_part(&engine)?;
    assert_eq!(part.health, Health::Ok);
    assert!(
        part.detail.contains("3 runs ended by intent"),
        "{}",
        part.detail
    );
    assert!(
        part.detail.contains("3 found at the open"),
        "{}",
        part.detail
    );
    std::thread::sleep(Duration::from_millis(300));
    let about: Vec<MonitorEvent> = rx
        .try_iter()
        .filter(|e| format!("{e:?}").contains(&format!("{:?}", runs[0])))
        .collect();
    assert!(about.is_empty(), "{about:?}");
    // One discarded: the open's count stays, the listed count goes down.
    engine.dead_letters().discard(runs[0])?;
    let part = unsettled_part(&engine)?;
    assert!(
        part.detail.contains("2 runs ended by intent"),
        "{}",
        part.detail
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_cancel_returns_at_once_while_a_payment_still_runs() -> R {
    let engine = memory()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let _watch = engine.monitor().watch(tx);
    let run = shop.start(&engine, "buy.go")?;
    let t = Instant::now();
    engine.cancel(run)?;
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert_eq!(detail(&engine, run)?.status, RunStatus::Cancelled);
    let end = rx.recv_timeout(Duration::from_secs(5));
    let mut said = false;
    let mut next = end;
    while let Ok(e) = next {
        if let MonitorEvent::RunFinished { run: r, status, .. } = &e
            && *r == run
        {
            assert_eq!(*status, RunStatus::Cancelled);
            said = true;
            break;
        }
        next = rx.recv_timeout(Duration::from_secs(5));
    }
    assert!(said, "its end was told while the payment still ran");
    assert_eq!(shop.paid.load(SeqCst), 1);
    shop.let_go(Ends::Pays);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_an_idempotency_key_is_free_once_its_run_is_cancelled_while_a_payment_still_runs() -> R {
    let engine = Engine::builder()
        .memory()
        .workers(3)
        .dedupe_window(Duration::from_millis(200))
        .build()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let first = engine
        .emit_with("buy.go", b"")
        .key(b"order-17")
        .send()?
        .runs[0];
    wait_for("the payment to start", || Ok(shop.paid.load(SeqCst) == 1))?;
    engine.cancel(first)?;
    std::thread::sleep(Duration::from_millis(300));
    // The key's window passed: the same key starts a new run, while the
    // first run's payment still runs.
    let again = engine.emit_with("buy.go", b"").key(b"order-17").send()?;
    assert!(!again.duplicate);
    assert_ne!(again.runs, vec![first]);
    wait_for("the second payment", || Ok(shop.paid.load(SeqCst) == 2))?;
    assert_eq!(detail(&engine, first)?.unsettled, vec!["pay".to_owned()]);
    shop.let_go(Ends::Pays);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_concurrency_limit_frees_the_slot_of_a_cancelled_run_while_a_payment_still_runs() -> R {
    let engine = Engine::builder()
        .memory()
        .workers(3)
        .max_in_flight(1)
        .build()?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let first = shop.start(&engine, "buy.go")?;
    assert!(matches!(
        engine.emit("buy.go", b""),
        Err(EmitError::Busy { limit: 1 })
    ));
    engine.cancel(first)?;
    let second = shop.start(&engine, "buy.go")?;
    assert_ne!(second, first);
    assert_eq!(detail(&engine, first)?.unsettled, vec!["pay".to_owned()]);
    shop.let_go(Ends::Pays);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_shutdown_is_not_held_by_a_cancelled_run_whose_payment_still_runs() -> R {
    let dir = TempDir::new("unsettled-shutdown");
    let engine = durable(&dir)?;
    let shop = Shop::new(&engine, Ends::Pays)?;
    Shop::buy(&engine, None)?;
    let run = shop.start(&engine, "buy.go")?;
    engine.cancel(run)?;
    // It waits for the handler as for any running step, up to the deadline,
    // and no longer.
    let weak = Arc::downgrade(engine.inner());
    let t = Instant::now();
    let report = engine.shutdown(Duration::from_millis(200))?;
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    assert_eq!(report.busy_workers, 1);
    shop.hang.release();
    wait_for("the life to let go of its directory", || {
        Ok(weak.upgrade().is_none())
    })?;
    // Its result came into a closed ledger: at the next open, the effect
    // may have happened.
    let engine = durable(&dir)?;
    let l = letters(&engine)?;
    assert_eq!(l.len(), 1, "{l:?}");
    assert!(l[0].reason.contains("may have run"), "{}", l[0].reason);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}
