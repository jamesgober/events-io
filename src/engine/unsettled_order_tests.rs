//! The orders in which the result of an at-most-once step, a cancel of its
//! run, a compaction, a discard and a restart can come. In each, what the
//! letters say while the process lives must be true, and the next life
//! must say the same.

use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use super::{
    alone_tests::{Hang, R, Res, kill, wait_for},
    *,
};
use crate::{ledger::tests::TempDir, pipeline::Step};

/// How a held handler returns once it is let go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Paid,
    Declined,
    DoesNotKnow,
    Panics,
}

/// A handler that counts its calls and holds each until let go.
#[derive(Clone)]
struct Held {
    hang: Hang,
    answer: Arc<Mutex<Answer>>,
    calls: Arc<AtomicU32>,
}

impl Held {
    fn on(engine: &Engine, name: &str) -> Res<Self> {
        let held = Self {
            hang: Hang::default(),
            answer: Arc::new(Mutex::new(Answer::Paid)),
            calls: Arc::new(AtomicU32::new(0)),
        };
        let h = held.clone();
        engine.handler(name, move |_| {
            h.calls.fetch_add(1, SeqCst);
            h.hang.wait();
            match *h.answer.lock().unwrap_or_else(PoisonError::into_inner) {
                Answer::Paid => Ok(()),
                Answer::Declined => Err(StepError::permanent("declined")),
                Answer::DoesNotKnow => Err(StepError::unknown("the bank did not answer")),
                Answer::Panics => panic!("the handler fell over"),
            }
        })?;
        Ok(held)
    }

    fn answer(&self, a: Answer) {
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner) = a;
        self.hang.release();
    }

    fn inside(&self) -> R {
        wait_for("the handler", || Ok(self.calls.load(SeqCst) >= 1))
    }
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

fn once(name: &str) -> Step {
    Step::new(name).effect(Effect::AtMostOnce)
}

/// The letters, as kind and reason, in the order listed.
fn letters(engine: &Engine) -> Res<Vec<(DeadLetterKind, String)>> {
    Ok(engine
        .dead_letters()
        .list()?
        .into_iter()
        .map(|l| (l.kind, l.reason))
        .collect())
}

fn status(engine: &Engine, run: RunId) -> Res<RunStatus> {
    Ok(engine.monitor().run(run)?.ok_or("no such run")?.status)
}

/// Long enough for a result let go to be recorded.
fn settle_a_little() {
    std::thread::sleep(Duration::from_millis(250));
}

/// Shuts down, opens the directory again and gives its letters.
fn next_life(engine: Engine, dir: &TempDir) -> Res<Vec<(DeadLetterKind, String)>> {
    engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(dir)?;
    let l = letters(&engine)?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(l)
}

/// `n` letters now, the same in the next life.
fn same_in_the_next_life(
    engine: Engine,
    dir: &TempDir,
    n: usize,
) -> Res<Vec<(DeadLetterKind, String)>> {
    let now = letters(&engine)?;
    let then = next_life(engine, dir)?;
    assert_eq!(now.len(), n, "letters now: {now:?}");
    assert_eq!(then, now, "letters in the next life");
    Ok(now)
}

// ------------------------------------------------------------ one payment

/// A pipeline of one payment, cancelled while it runs; a compaction
/// between the cancel and the answer if `compact`.
fn cancel_during_one_payment(answer: Answer, compact: bool, n: usize) -> R {
    let dir = TempDir::new("order-one");
    let engine = durable(&dir)?;
    let pay = Held::on(&engine, "pay")?;
    engine.pipeline(Pipeline::new("buy").on("go").step(once("pay")))?;
    let run = engine.emit("go", b"")?.runs[0];
    pay.inside()?;
    engine.cancel(run)?;
    if compact {
        engine.inner().compact()?;
    }
    pay.answer(answer);
    settle_a_little();
    let said = same_in_the_next_life(engine, &dir, n)?;
    if let Some((kind, reason)) = said.first() {
        assert_eq!(*kind, DeadLetterKind::EffectUnsettled);
        let ran = answer == Answer::Paid;
        assert_eq!(reason.contains("\"pay\" ran"), ran, "{reason}");
        assert_eq!(reason.contains("may have run"), !ran, "{reason}");
    }
    Ok(())
}

#[test]
fn test_order_an_unknown_answer_after_a_cancel_gets_a_letter() -> R {
    cancel_during_one_payment(Answer::DoesNotKnow, false, 1)
}

#[test]
fn test_order_a_panic_after_a_cancel_gets_a_letter() -> R {
    cancel_during_one_payment(Answer::Panics, false, 1)
}

#[test]
fn test_order_a_refusal_after_a_cancel_leaves_no_letter() -> R {
    cancel_during_one_payment(Answer::Declined, false, 0)
}

#[test]
fn test_order_a_refusal_after_a_cancel_and_a_compaction_leaves_no_letter() -> R {
    cancel_during_one_payment(Answer::Declined, true, 0)
}

#[test]
fn test_order_a_payment_after_a_cancel_and_a_compaction_says_it_ran() -> R {
    cancel_during_one_payment(Answer::Paid, true, 1)
}

#[test]
fn test_order_an_unknown_answer_after_a_cancel_and_a_compaction_gets_a_letter() -> R {
    cancel_during_one_payment(Answer::DoesNotKnow, true, 1)
}

// ------------------------------------------------------------ a trip

/// A seat reserved, then paid for; a cancel during the payment releases
/// the seat, and `release` is held so the run compensates for as long as
/// a test needs.
struct Trip {
    dir: TempDir,
    engine: Engine,
    pay: Held,
    release: Held,
    refunds: Arc<AtomicU32>,
    run: RunId,
}

fn trip_pipeline(engine: &Engine) -> Res<(Held, Held, Arc<AtomicU32>)> {
    let pay = Held::on(engine, "pay")?;
    let release = Held::on(engine, "release")?;
    engine.handler("reserve", |_| Ok(()))?;
    let refunds = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&refunds);
    engine.handler("refund", move |_| {
        r.fetch_add(1, SeqCst);
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("trip")
            .on("go")
            .compensate_on_cancel(true)
            .step(Step::new("reserve").compensate("release"))
            .step(once("pay").compensate("refund")),
    )?;
    Ok((pay, release, refunds))
}

/// A trip cancelled during its payment, its seat being released.
fn cancelled_trip() -> Res<Trip> {
    let dir = TempDir::new("order-trip");
    let engine = durable(&dir)?;
    let (pay, release, refunds) = trip_pipeline(&engine)?;
    let run = engine.emit("go", b"")?.runs[0];
    pay.inside()?;
    engine.cancel(run)?;
    release.inside()?;
    Ok(Trip {
        dir,
        engine,
        pay,
        release,
        refunds,
        run,
    })
}

/// The payment answers while the seat is released; a compaction before
/// the answer, after it, or neither.
fn answer_while_compensating(answer: Answer, before: bool, after: bool, n: usize) -> R {
    let t = cancelled_trip()?;
    if before {
        t.engine.inner().compact()?;
    }
    t.pay.answer(answer);
    settle_a_little();
    if after {
        t.engine.inner().compact()?;
    }
    t.release.answer(Answer::Paid);
    wait_for("the cancel", || {
        Ok(status(&t.engine, t.run)? == RunStatus::Cancelled)
    })?;
    settle_a_little();
    // A payment that ran after the cancel is not undone.
    assert_eq!(t.refunds.load(SeqCst), 0);
    let said = same_in_the_next_life(t.engine, &t.dir, n)?;
    if answer == Answer::Paid {
        assert!(
            said[0].1.contains("\"pay\" ran, and was not undone"),
            "{said:?}"
        );
    }
    Ok(())
}

#[test]
fn test_order_a_payment_while_compensating_says_it_ran() -> R {
    answer_while_compensating(Answer::Paid, false, false, 1)
}

#[test]
fn test_order_a_compaction_then_a_payment_while_compensating_says_it_ran() -> R {
    answer_while_compensating(Answer::Paid, true, false, 1)
}

#[test]
fn test_order_a_payment_then_a_compaction_while_compensating_says_it_ran() -> R {
    answer_while_compensating(Answer::Paid, false, true, 1)
}

#[test]
fn test_order_an_unknown_answer_while_compensating_gets_a_letter() -> R {
    answer_while_compensating(Answer::DoesNotKnow, false, false, 1)
}

#[test]
fn test_order_a_compaction_then_an_unknown_answer_while_compensating_gets_a_letter() -> R {
    answer_while_compensating(Answer::DoesNotKnow, true, false, 1)
}

#[test]
fn test_order_a_compaction_then_a_refusal_while_compensating_leaves_no_letter() -> R {
    answer_while_compensating(Answer::Declined, true, false, 0)
}

#[test]
fn test_order_a_refusal_then_a_compaction_while_compensating_leaves_no_letter() -> R {
    answer_while_compensating(Answer::Declined, false, true, 0)
}

/// The process dies while the seat is released and the payment runs; the
/// next life releases the seat and ends the run.
fn death_while_compensating(compact: bool) -> R {
    let t = cancelled_trip()?;
    if compact {
        t.engine.inner().compact()?;
    }
    kill(t.engine, &[&t.pay.hang, &t.release.hang])?;
    let engine = durable(&t.dir)?;
    let (pay, release, _) = trip_pipeline(&engine)?;
    release.answer(Answer::Paid);
    wait_for("the cancel", || {
        Ok(status(&engine, t.run)? == RunStatus::Cancelled)
    })?;
    settle_a_little();
    assert_eq!(pay.calls.load(SeqCst), 0, "the payment ran again");
    let said = same_in_the_next_life(engine, &t.dir, 1)?;
    assert!(said[0].1.contains("may have run"), "{said:?}");
    Ok(())
}

#[test]
fn test_order_a_death_while_compensating_gets_a_letter_in_the_next_life() -> R {
    death_while_compensating(false)
}

#[test]
fn test_order_a_compaction_then_a_death_while_compensating_gets_a_letter_in_the_next_life() -> R {
    death_while_compensating(true)
}

/// The payment succeeds while the seat is released, and the release then
/// fails: the run's letter names the payment as made, and when the release
/// is fixed and the letter replayed, the run ends with the payment still
/// said to have run.
#[test]
fn test_order_a_payment_while_compensating_is_kept_through_a_failed_compensation() -> R {
    let t = cancelled_trip()?;
    t.pay.answer(Answer::Paid);
    settle_a_little();
    t.release.answer(Answer::Declined);
    wait_for("the letter", || Ok(!letters(&t.engine)?.is_empty()))?;
    let first = letters(&t.engine)?;
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].0, DeadLetterKind::CompensationFailed);
    assert!(first[0].1.contains("\"pay\" ran"), "{first:?}");
    // The same in the next life.
    t.engine.shutdown(Duration::from_secs(5))?;
    let engine = durable(&t.dir)?;
    let (_, release, refunds) = trip_pipeline(&engine)?;
    assert_eq!(letters(&engine)?, first);
    release.answer(Answer::Paid);
    engine.dead_letters().replay(t.run)?;
    wait_for("the cancel", || {
        Ok(status(&engine, t.run)? == RunStatus::Cancelled)
    })?;
    settle_a_little();
    assert_eq!(refunds.load(SeqCst), 0);
    let said = same_in_the_next_life(engine, &t.dir, 1)?;
    assert_eq!(said[0].0, DeadLetterKind::EffectUnsettled);
    assert!(
        said[0].1.contains("\"pay\" ran, and was not undone"),
        "{said:?}"
    );
    Ok(())
}

// ------------------------------------------------------------ two payments

/// Two payments in flight at a cancel. The first one's letter is
/// discarded; the second then pays, and gets a letter of its own.
#[test]
fn test_order_a_discard_leaves_a_payment_still_running_to_its_own_letter() -> R {
    let dir = TempDir::new("order-two");
    let engine = durable(&dir)?;
    let (a, b) = (Held::on(&engine, "a")?, Held::on(&engine, "b")?);
    engine.pipeline(
        Pipeline::new("two")
            .on("go")
            .step(once("a"))
            .step(once("b").after([]))
            .step(Step::new("then").run("a").after(["a", "b"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    a.inside()?;
    b.inside()?;
    engine.cancel(run)?;
    a.answer(Answer::Paid);
    wait_for("the first letter", || Ok(letters(&engine)?.len() == 1))?;
    let first = letters(&engine)?;
    assert!(first[0].1.contains("\"a\" ran") && !first[0].1.contains("\"b\""));
    engine.dead_letters().discard(run)?;
    assert!(letters(&engine)?.is_empty());
    b.answer(Answer::Paid);
    wait_for("the second letter", || Ok(letters(&engine)?.len() == 1))?;
    let said = same_in_the_next_life(engine, &dir, 1)?;
    assert!(
        said[0].1.contains("\"b\" ran") && !said[0].1.contains("\"a\""),
        "{said:?}"
    );
    Ok(())
}

// ------------------------------------------------------------ dead runs

/// A run dead-lettered for another step while a payment runs, which then
/// does not know whether it paid: the letter names the payment, running
/// and then unknown, so a discard is not blind.
#[test]
fn test_order_a_letter_for_another_step_names_a_payment_that_started() -> R {
    let dir = TempDir::new("order-dead");
    let engine = durable(&dir)?;
    let (pay, check) = (Held::on(&engine, "pay")?, Held::on(&engine, "check")?);
    engine.pipeline(
        Pipeline::new("d")
            .on("go")
            .step(once("pay"))
            .step(Step::new("check").after([]))
            .step(Step::new("last").run("check").after(["pay", "check"])),
    )?;
    engine.emit("go", b"")?;
    pay.inside()?;
    check.answer(Answer::Declined);
    wait_for("the letter", || Ok(letters(&engine)?.len() == 1))?;
    let running = letters(&engine)?;
    assert_eq!(running[0].0, DeadLetterKind::StepFailed);
    assert!(
        running[0].1.contains("\"pay\" runs at most once"),
        "{running:?}"
    );
    pay.answer(Answer::DoesNotKnow);
    wait_for("the answer", || {
        Ok(letters(&engine)?
            .first()
            .is_some_and(|l| l.1.contains("may have run")))
    })?;
    let said = same_in_the_next_life(engine, &dir, 1)?;
    assert!(said[0].1.contains("\"pay\" runs at most once"), "{said:?}");
    Ok(())
}

/// A run compensating for a failure, compacted while its payment runs;
/// the payment then does not know: the letter of the compensated run says
/// it may have run.
#[test]
fn test_order_an_unknown_answer_while_compensating_a_failure_gets_a_letter() -> R {
    let dir = TempDir::new("order-failure");
    let engine = durable(&dir)?;
    let (pay, check) = (Held::on(&engine, "pay")?, Held::on(&engine, "check")?);
    engine.handler("reserve", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("d")
            .on("go")
            .step(Step::new("reserve").compensate("reserve"))
            .step(once("pay").after(["reserve"]))
            .step(Step::new("check").after(["reserve"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    pay.inside()?;
    check.answer(Answer::Declined);
    wait_for("the compensating", || {
        Ok(status(&engine, run)? == RunStatus::Compensating)
    })?;
    engine.inner().compact()?;
    pay.answer(Answer::DoesNotKnow);
    wait_for("the end", || {
        Ok(status(&engine, run)? == RunStatus::Compensated)
    })?;
    settle_a_little();
    same_in_the_next_life(engine, &dir, 1)?;
    Ok(())
}

// ------------------------------------------------------------ workers

/// A payment that hangs past its timeout: the next run still gets the one
/// worker, whether or not the payment's run was cancelled first.
fn hung_payment(cancel: bool) -> R {
    let engine = Engine::builder()
        .memory()
        .workers(1)
        .health_every(Duration::from_millis(30))
        .build()?;
    let pay = Held::on(&engine, "pay")?;
    engine.handler("quick", |_| Ok(()))?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(once("pay").timeout(Duration::from_millis(200))),
    )?;
    engine.pipeline(Pipeline::new("q").on("quick").step(Step::new("quick")))?;
    let run = engine.emit("go", b"")?.runs[0];
    pay.inside()?;
    if cancel {
        engine.cancel(run)?;
    }
    wait_for("the letter", || Ok(letters(&engine)?.len() == 1))?;
    let quick = engine.emit("quick", b"")?.runs[0];
    let done = wait_for("the next run", || {
        Ok(status(&engine, quick)? == RunStatus::Completed)
    });
    pay.answer(Answer::Paid);
    done?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_order_a_hung_payment_gives_its_worker_back() -> R {
    hung_payment(false)
}

#[test]
fn test_order_a_hung_payment_of_a_cancelled_run_gives_its_worker_back() -> R {
    hung_payment(true)
}

/// A payment taken away after its run was cancelled: once its handler
/// returns, nothing of it runs, so the letter of a later payment that does
/// not know is replayed, not refused as still running.
#[test]
fn test_order_a_timeout_after_a_cancel_leaves_no_mark_for_a_later_letter() -> R {
    let engine = Engine::builder()
        .memory()
        .workers(1)
        .health_every(Duration::from_millis(30))
        .build()?;
    let (a, b) = (Held::on(&engine, "a")?, Held::on(&engine, "b")?);
    engine.pipeline(
        Pipeline::new("a")
            .on("a.go")
            .step(once("a").timeout(Duration::from_millis(200))),
    )?;
    engine.pipeline(Pipeline::new("b").on("b.go").step(once("b")))?;
    let first = engine.emit("a.go", b"")?.runs[0];
    a.inside()?;
    engine.cancel(first)?;
    wait_for("the first letter", || Ok(letters(&engine)?.len() == 1))?;
    a.answer(Answer::Paid);
    b.answer(Answer::DoesNotKnow);
    let second = engine.emit("b.go", b"")?.runs[0];
    wait_for("the second letter", || Ok(letters(&engine)?.len() == 2))?;
    settle_a_little();
    engine.dead_letters().replay(second)?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// ------------------------------------------------------------ the race

/// Many runs, each cancelled as close as can be to its payment's return,
/// a little before or after: every payment that returned is settled, with
/// a letter if it paid, none if it was declined; none is left in flight.
fn cancel_at_the_return(declines: bool) -> R {
    const RUNS: u32 = 6_000;
    let engine = Engine::builder().memory().workers(4).build()?;
    let (entered, go) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    {
        let (entered, go) = (Arc::clone(&entered), Arc::clone(&go));
        engine.handler("pay", move |_| {
            let n = entered.fetch_add(1, SeqCst) + 1;
            while go.load(SeqCst) < n {
                std::hint::spin_loop();
            }
            if declines {
                Err(StepError::permanent("declined"))
            } else {
                Ok(())
            }
        })?;
    }
    engine.pipeline(Pipeline::new("buy").on("go").step(once("pay")))?;
    for i in 1..=RUNS {
        let run = engine.emit("go", b"")?.runs[0];
        while entered.load(SeqCst) < i {
            std::hint::spin_loop();
        }
        go.store(i, SeqCst);
        for _ in 0..(i % 300) {
            std::hint::spin_loop();
        }
        let _ = engine.cancel(run);
    }
    std::thread::sleep(Duration::from_secs(1));
    let lettered: HashSet<RunId> = engine
        .dead_letters()
        .list()?
        .iter()
        .map(|l| l.run)
        .collect();
    let mut in_flight = 0;
    for sh in engine.inner().shards.iter() {
        let sh = lock(sh);
        for r in sh.unsettled.values() {
            in_flight += usize::from(!lettered.contains(&r.id));
        }
    }
    println!(
        "{} letters, {in_flight} runs left in flight",
        lettered.len()
    );
    assert_eq!(in_flight, 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_order_a_payment_returning_as_its_run_is_cancelled_is_settled() -> R {
    cancel_at_the_return(false)
}

#[test]
fn test_order_a_refusal_returning_as_its_run_is_cancelled_is_settled() -> R {
    cancel_at_the_return(true)
}
