//! Compensations an older version had begun side by side when it stopped.
//! 0.7.2 can start two after a restart, and the refund of a payment it took
//! as done when it replayed a letter; its log then holds a start of each.
//! This version goes on with one, and the others wait their turn, keeping
//! what they had: the same choice at every open, through a compaction, on
//! a standby that takes over.
//!
//! The older version's records are written into the log as it writes them,
//! with tokens of the life after this one, and the life then ends as a
//! dead process does.
use crate::locks::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use super::{
    alone_tests::{Hang, R, Res, kill, wait_for},
    *,
};
use crate::{
    Effect, Retry,
    id::Token,
    ledger::{
        entry::{Entry, Verdict},
        tests::TempDir,
    },
    pipeline::Step,
};

/// The handlers of a trip: `reserve`, then `pay`, at most once, each with
/// its undo, `release` and `refund`. Counts what ran, and the undos that
/// ran beside another.
#[derive(Clone, Default)]
struct Trip {
    pay: Hang,
    paying: Arc<AtomicU32>,
    /// Holds the release while it is let.
    release: Hang,
    releases: Arc<AtomicU32>,
    refunds: Arc<AtomicU32>,
    undoing: Arc<AtomicU32>,
    beside: Arc<AtomicU32>,
    /// The undos in the order they started.
    order: Arc<Mutex<Vec<&'static str>>>,
}

impl Trip {
    fn undo(&self, name: &'static str) {
        if self.undoing.fetch_add(1, SeqCst) > 0 {
            self.beside.fetch_add(1, SeqCst);
        }
        self.order
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(name);
    }

    fn undone(&self) {
        std::thread::sleep(Duration::from_millis(300));
        self.undoing.fetch_sub(1, SeqCst);
    }

    /// Registers the trip on `e`; the release fails for good with
    /// `release_fails`.
    fn on(e: &Engine, release_fails: bool) -> Res<Self> {
        let t = Self::default();
        e.handler("reserve", |_| Ok(()))?;
        let x = t.clone();
        e.handler("pay", move |_| {
            x.paying.fetch_add(1, SeqCst);
            x.pay.wait();
            Ok(())
        })?;
        let x = t.clone();
        e.handler("release", move |_| {
            x.undo("release");
            x.releases.fetch_add(1, SeqCst);
            x.release.wait();
            x.undone();
            if release_fails {
                return Err(StepError::permanent("the seat is gone"));
            }
            Ok(())
        })?;
        let x = t.clone();
        e.handler("refund", move |_| {
            x.undo("refund");
            x.refunds.fetch_add(1, SeqCst);
            x.undone();
            Ok(())
        })?;
        e.pipeline(
            Pipeline::new("trip")
                .on("go")
                .compensate_on_cancel(true)
                .step(
                    Step::new("reserve")
                        .compensate("release")
                        .retries(Retry::attempts(4)),
                )
                .step(
                    Step::new("pay")
                        .effect(Effect::AtMostOnce)
                        .compensate("refund"),
                ),
        )?;
        Ok(t)
    }

    fn order(&self) -> Vec<&'static str> {
        self.order
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

fn builder(dir: &TempDir, standby: bool) -> Builder {
    Engine::builder()
        .dir(dir.path())
        .workers(4)
        .standby(standby)
}

fn open(dir: &TempDir, standby: bool) -> Res<Engine> {
    Ok(crate::ledger::tests::reopened(|| {
        builder(dir, standby).build()
    })?)
}

/// The step of `run` whose handler is `name` (an undo step bears the name
/// of the step it undoes).
fn step_of(e: &Engine, run: RunId, name: &str) -> Res<u16> {
    let sh = e.inner().shard(&run);
    let r = sh.run(&run).ok_or("no such run")?;
    let i = r
        .spec
        .steps
        .iter()
        .position(|s| &*s.handler == name)
        .ok_or("no such step")?;
    Ok(u16::try_from(i)?)
}

/// A token of the life after `e`'s, as the older version that opens the
/// directory next gives its attempts.
fn older(e: &Engine, n: u64) -> Token {
    Token::from_u64((u64::from(e.inner().ledger.epoch()) + 1) << 32 | (1 << 31) | n)
}

fn started(run: RunId, step: u16, token: Token) -> Entry<'static> {
    Entry::TaskStarted {
        run,
        step,
        attempt: 1,
        token,
        worker: 0,
        at_ms: now_ms(),
    }
}

/// Writes `entries` into `e`'s log, as the older version writes them,
/// without applying them to `e`'s state.
fn written(e: &Engine, entries: &[Entry<'_>]) -> R {
    let t = e.inner().ledger.submit(entries)?;
    e.inner().ledger.wait(t)?;
    Ok(())
}

fn letters(e: &Engine) -> Res<Vec<String>> {
    Ok(e.dead_letters()
        .list()?
        .into_iter()
        .map(|l| format!("{:?}: {}", l.kind, l.reason))
        .collect())
}

/// A trip cancelled while it pays, whose payment succeeds while the seat is
/// released: the refund comes first in the order, the release is in flight.
fn late_payment(dir: &TempDir, standby: bool) -> Res<(Engine, Trip, RunId)> {
    let e = open(dir, standby)?;
    let t = Trip::on(&e, false)?;
    let run = e.emit("go", b"")?.runs[0];
    wait_for("the payment", || Ok(t.paying.load(SeqCst) == 1))?;
    e.cancel(run)?;
    wait_for("the release", || Ok(t.releases.load(SeqCst) == 1))?;
    t.pay.release();
    wait_for("the payment taken as done", || {
        Ok(e.monitor().run(run)?.is_some_and(|d| {
            d.steps
                .iter()
                .any(|s| s.name == "pay" && !s.compensation && s.state == crate::StepStatus::Done)
        }))
    })?;
    Ok((e, t, run))
}

/// What the last life did.
#[derive(Debug)]
struct Done {
    releases: u32,
    refunds: u32,
    beside: u32,
    order: Vec<&'static str>,
    status: Option<RunStatus>,
    letters: Vec<String>,
}

/// The last life: the release now ends at once; waits until the run has
/// nothing left to run.
fn finish_on(e: Engine, run: RunId, release_fails: bool) -> Res<Done> {
    let t = Trip::on(&e, release_fails)?;
    t.release.release();
    wait_for("the end", || {
        Ok(e.monitor()
            .run(run)?
            .is_some_and(|d| !matches!(d.status, RunStatus::Running | RunStatus::Compensating)))
    })?;
    // A late undo would show here.
    std::thread::sleep(Duration::from_millis(500));
    let done = Done {
        releases: t.releases.load(SeqCst),
        refunds: t.refunds.load(SeqCst),
        beside: t.beside.load(SeqCst),
        order: t.order(),
        status: e.monitor().run(run)?.map(|d| d.status),
        letters: letters(&e)?,
    };
    e.shutdown(Duration::from_secs(5))?;
    println!("{done:?}");
    Ok(done)
}

/// The release in flight and the refund of the late payment waiting: the
/// older version opens the directory, starts both, and stops. This version
/// runs the refund, first in the order, then the release, never both at
/// once.
#[test]
fn test_two_undos_an_older_version_started_after_a_late_payment_run_one_at_a_time() -> R {
    let dir = TempDir::new("begun-late");
    let (e, t, run) = late_payment(&dir, false)?;
    let (release, refund) = (step_of(&e, run, "release")?, step_of(&e, run, "refund")?);
    written(
        &e,
        &[
            started(run, release, older(&e, 1)),
            started(run, refund, older(&e, 2)),
        ],
    )?;
    kill(e, &[&t.release])?;
    let d = finish_on(open(&dir, false)?, run, false)?;
    assert_eq!(d.beside, 0, "two undos at once: {d:?}");
    assert_eq!(d.order, ["refund", "release"], "{d:?}");
    assert_eq!(d.status, Some(RunStatus::Cancelled), "{d:?}");
    assert!(d.letters.is_empty(), "{d:?}");
    Ok(())
}

/// The same directory taken over by a standby that waited for it.
#[test]
fn test_a_standby_taking_over_two_undos_an_older_version_started_runs_them_one_at_a_time() -> R {
    let dir = TempDir::new("begun-standby");
    let (e, t, run) = late_payment(&dir, true)?;
    let (release, refund) = (step_of(&e, run, "release")?, step_of(&e, run, "refund")?);
    written(
        &e,
        &[
            started(run, release, older(&e, 1)),
            started(run, refund, older(&e, 2)),
        ],
    )?;
    let path = dir.path().to_path_buf();
    let waiting = std::thread::spawn(move || {
        Engine::builder()
            .dir(&path)
            .workers(4)
            .standby(true)
            .build()
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !waiting.is_finished(),
        "the standby opened a held directory"
    );
    kill(e, &[&t.release])?;
    let standby = waiting.join().map_err(|_| "the standby panicked")??;
    let d = finish_on(standby, run, false)?;
    assert_eq!(d.beside, 0, "two undos at once: {d:?}");
    assert_eq!(d.order, ["refund", "release"], "{d:?}");
    assert_eq!(d.status, Some(RunStatus::Cancelled), "{d:?}");
    Ok(())
}

/// The case 0.7.2 has alone: its snapshot does not say which undo ran. It
/// stopped with both started, and the upgrade opens the directory: the log
/// 0.7.2 wrote (the fixture's), with the starts its next open records.
#[test]
fn test_an_upgrade_of_a_directory_0_7_2_left_with_two_undos_started_runs_them_one_at_a_time() -> R {
    let from =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/v072-walk/run/log");
    let dir = TempDir::new("begun-v072");
    let log = dir.path().join("log");
    std::fs::create_dir_all(&log)?;
    for f in std::fs::read_dir(&from)? {
        let f = f?;
        std::fs::copy(f.path(), log.join(f.file_name()))?;
    }
    let e = open(&dir, false)?;
    let (run, undos) = e
        .inner()
        .shards
        .iter()
        .find_map(|sh| {
            lock(sh)
                .live
                .values()
                .find(|r| &*r.spec.name == "p")
                .map(|r| {
                    let undos: Vec<u16> = (0..u16::try_from(r.steps.len()).unwrap_or(0))
                        .filter(|&c| r.is_compensation(c))
                        .collect();
                    (r.id, undos)
                })
        })
        .ok_or("no run of p")?;
    let &[first, second] = undos.as_slice() else {
        return Err(format!("undos {undos:?}").into());
    };
    written(
        &e,
        &[
            started(run, first, older(&e, 1)),
            started(run, second, older(&e, 2)),
        ],
    )?;
    kill(e, &[])?;
    let e = open(&dir, false)?;
    let undoing = Arc::new(AtomicU32::new(0));
    let beside = Arc::new(AtomicU32::new(0));
    let ran = Arc::new(AtomicU32::new(0));
    for h in ["junk", "a", "b", "c"] {
        e.handler(h, |_| Ok(()))?;
    }
    for h in ["ua", "ub"] {
        let (u, b, n) = (Arc::clone(&undoing), Arc::clone(&beside), Arc::clone(&ran));
        e.handler(h, move |_| {
            if u.fetch_add(1, SeqCst) > 0 {
                b.fetch_add(1, SeqCst);
            }
            n.fetch_add(1, SeqCst);
            std::thread::sleep(Duration::from_millis(300));
            u.fetch_sub(1, SeqCst);
            Ok(())
        })?;
    }
    let wait = Duration::from_millis(200);
    e.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(
                Step::new("b")
                    .compensate("ub")
                    .timeout(Duration::from_secs(60))
                    .retries(Retry::attempts(5).backoff(wait, wait)),
            )
            .step(
                Step::new("a")
                    .compensate("ua")
                    .retries(Retry::attempts(5).backoff(wait, wait)),
            )
            .step(Step::new("c").after(["a"])),
    )?;
    wait_for("the end", || {
        Ok(e.monitor()
            .run(run)?
            .is_some_and(|d| d.status == RunStatus::Compensated))
    })?;
    e.shutdown(Duration::from_secs(5))?;
    assert_eq!(beside.load(SeqCst), 0, "two undos at once");
    assert_eq!(ran.load(SeqCst), 2, "each undo once");
    Ok(())
}

/// The release fails for good, so a letter gives the late payment up: it
/// ran, and was not undone. 0.7.2 replays the letter, takes the payment as
/// done, starts its refund, and stops. This version runs what is left one
/// at a time: the release, not that refund, since it never counted the
/// payment done; the run ends cancelled, and the letter of the payment
/// stays, saying it was not undone, for its owner to settle with the
/// payment service.
#[test]
fn test_a_refund_0_7_2_began_of_a_payment_given_up_in_a_letter_is_not_run_and_the_letter_stays() -> R
{
    let dir = TempDir::new("begun-letter");
    let e = open(&dir, false)?;
    let t = Trip::on(&e, true)?;
    let run = e.emit("go", b"")?.runs[0];
    wait_for("the payment", || Ok(t.paying.load(SeqCst) == 1))?;
    e.cancel(run)?;
    wait_for("the release", || Ok(t.releases.load(SeqCst) == 1))?;
    t.release.release();
    wait_for("the letter", || Ok(!letters(&e)?.is_empty()))?;
    t.pay.release();
    wait_for("the letter to give the payment up", || {
        Ok(letters(&e)?[0].contains("\"pay\" ran, and was not undone"))
    })?;
    let refund = step_of(&e, run, "refund")?;
    written(
        &e,
        &[
            Entry::DeadLetterReplayed { run, new_run: run },
            started(run, refund, older(&e, 1)),
        ],
    )?;
    kill(e, &[])?;
    let d = finish_on(open(&dir, false)?, run, false)?;
    assert_eq!(d.beside, 0, "two undos at once: {d:?}");
    assert_eq!((d.releases, d.refunds), (1, 0), "{d:?}");
    assert_eq!(d.status, Some(RunStatus::Cancelled), "{d:?}");
    assert!(
        d.letters
            .iter()
            .any(|l| l.contains("\"pay\" ran, and was not undone")),
        "{d:?}"
    );
    Ok(())
}

/// The release fails for good while the refund the older version started
/// beside it is the first in the order: nothing runs beside the failed
/// undo, so nothing runs at all while the run is a letter. Replayed, the
/// undos go on one at a time, the refund first.
#[test]
fn test_nothing_runs_beside_an_undo_failed_for_good_and_a_replay_runs_them_one_at_a_time() -> R {
    let dir = TempDir::new("begun-failed");
    let e = open(&dir, false)?;
    let t = Trip::on(&e, true)?;
    let run = e.emit("go", b"")?.runs[0];
    wait_for("the payment", || Ok(t.paying.load(SeqCst) == 1))?;
    e.cancel(run)?;
    wait_for("the release", || Ok(t.releases.load(SeqCst) == 1))?;
    t.pay.release();
    wait_for("the payment taken as done", || {
        Ok(e.monitor().run(run)?.is_some_and(|d| {
            d.steps
                .iter()
                .any(|s| s.name == "pay" && !s.compensation && s.state == crate::StepStatus::Done)
        }))
    })?;
    let refund = step_of(&e, run, "refund")?;
    written(&e, &[started(run, refund, older(&e, 1))])?;
    // The release fails for good after the older version's start.
    t.release.release();
    wait_for("the letter", || Ok(!letters(&e)?.is_empty()))?;
    kill(e, &[])?;
    let e = open(&dir, false)?;
    let again = Trip::on(&e, false)?;
    again.release.release();
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        (again.releases.load(SeqCst), again.refunds.load(SeqCst)),
        (0, 0),
        "an undo ran while the run is a letter"
    );
    assert_eq!(letters(&e)?.len(), 1, "{:?}", letters(&e)?);
    e.dead_letters().replay(run)?;
    wait_for("the end", || {
        Ok(e.monitor()
            .run(run)?
            .is_some_and(|d| d.status == RunStatus::Cancelled))
    })?;
    std::thread::sleep(Duration::from_millis(500));
    let got = (
        again.releases.load(SeqCst),
        again.refunds.load(SeqCst),
        again.beside.load(SeqCst),
        again.order(),
    );
    e.shutdown(Duration::from_secs(5))?;
    assert_eq!(got, (1, 1, 0, vec!["refund", "release"]));
    Ok(())
}

/// Each undo's start: its name, the attempt, and the wall clock.
type Starts = Arc<Mutex<Vec<(&'static str, u32, u64)>>>;

/// The handlers of a run that fails while its undos have work: `a`, then
/// `b`, each with its undo, then `c`, which fails for good. `ub` holds in
/// the first life.
#[derive(Clone, Default)]
struct Walk {
    hold: Hang,
    starts: Starts,
    undoing: Arc<AtomicU32>,
    beside: Arc<AtomicU32>,
}

impl Walk {
    fn on(e: &Engine) -> Res<Self> {
        let w = Self::default();
        e.handler("a", |_| Ok(()))?;
        e.handler("b", |_| Ok(()))?;
        e.handler("c", |_| Err(StepError::permanent("no")))?;
        for name in ["ua", "ub"] {
            let x = w.clone();
            e.handler(name, move |ctx| {
                if x.undoing.fetch_add(1, SeqCst) > 0 {
                    x.beside.fetch_add(1, SeqCst);
                }
                x.starts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push((name, ctx.attempt(), now_ms()));
                if name == "ub" {
                    x.hold.wait();
                }
                std::thread::sleep(Duration::from_millis(200));
                x.undoing.fetch_sub(1, SeqCst);
                Ok(())
            })?;
        }
        let r = Retry::attempts(5).backoff(Duration::from_secs(1), Duration::from_secs(1));
        e.pipeline(
            Pipeline::new("walk")
                .on("walk.go")
                .step(Step::new("a").compensate("ua").retries(r))
                .step(Step::new("b").after(["a"]).compensate("ub").retries(r))
                .step(Step::new("c").after(["b"])),
        )?;
        Ok(w)
    }
}

/// `ub` runs, first in the order; the older version starts `ua` beside it,
/// that attempt is fenced, the next fails with a retry at `retry_at`. Then
/// the life ends.
fn begun_with_a_retry(dir: &TempDir) -> Res<(RunId, u64)> {
    let e = open(dir, false)?;
    let w = Walk::on(&e)?;
    let run = e.emit("walk.go", b"")?.runs[0];
    wait_for("ub", || {
        Ok(!w
            .starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty())
    })?;
    let ua = step_of(&e, run, "ua")?;
    let retry_at = now_ms() + 3000;
    written(
        &e,
        &[
            started(run, ua, older(&e, 1)),
            Entry::TaskFenced {
                run,
                step: ua,
                token: older(&e, 1),
                verdict: Verdict::Lost,
            },
            started(run, ua, older(&e, 2)),
            Entry::StepFailed {
                run,
                step: ua,
                token: older(&e, 2),
                at_ms: now_ms(),
                reason: "later",
                retry_at_ms: Some(retry_at),
            },
        ],
    )?;
    kill(e, &[&w.hold])?;
    Ok((run, retry_at))
}

/// Each undo by its handler: its state, failures, where its series of
/// failures begins, fences, and where its series of fences begins.
type Choice = Vec<(String, StepState, usize, usize, usize, usize)>;

/// The undos of `run` as an open left them.
fn choice(e: &Engine, run: RunId) -> Res<Choice> {
    let sh = e.inner().shard(&run);
    let r = sh.run(&run).ok_or("no such run")?;
    Ok((0..r.steps.len())
        .filter(|&i| i >= r.spec.forward)
        .map(|i| {
            let s = &r.steps[i];
            (
                r.spec.steps[i].handler.to_string(),
                s.state,
                s.failures.len(),
                s.series,
                s.fences.len(),
                s.fence_series,
            )
        })
        .collect())
}

fn inline(dir: &TempDir) -> Res<Engine> {
    Ok(crate::ledger::tests::reopened(|| {
        Engine::builder().dir(dir.path()).inline().build()
    })?)
}

/// An open chooses the undo that goes on; another open of the same records
/// makes the same choice, and so does one after a compaction by this
/// version, whose snapshot the compaction check finds replaying as the log
/// does. The undo put back keeps its failure and its fence in the same
/// series.
#[test]
fn test_the_undo_an_open_chooses_is_chosen_again_at_the_next_open_and_after_a_compaction() -> R {
    let dir = TempDir::new("begun-choice");
    let (run, _) = begun_with_a_retry(&dir)?;
    // Inline: nothing is dispatched, so nothing new is recorded.
    let e = inline(&dir)?;
    let first = choice(&e, run)?;
    kill(e, &[])?;
    let ub = first.iter().find(|c| c.0 == "ub").ok_or("no ub")?;
    let ua = first.iter().find(|c| c.0 == "ua").ok_or("no ua")?;
    assert_eq!(ub.1, StepState::Ready, "{first:?}");
    assert_eq!(
        (ua.1, ua.2, ua.3, ua.4, ua.5),
        (StepState::Waiting, 1, 0, 1, 0),
        "{first:?}"
    );
    let e = inline(&dir)?;
    assert_eq!(choice(&e, run)?, first, "the next open chose otherwise");
    e.inner().compact()?;
    kill(e, &[])?;
    let e = inline(&dir)?;
    assert_eq!(
        choice(&e, run)?,
        first,
        "the open after a compaction chose otherwise"
    );
    kill(e, &[])?;
    let records = crate::ledger::records_of_dir(dir.path())?;
    super::compaction_check::same_compacted(&records, 24)?;
    Ok(())
}

/// The undo put back from its retry goes on when its turn comes as the
/// second attempt of the same series, and not before its retry's time.
#[test]
fn test_an_undo_put_back_from_its_retry_keeps_its_attempts_and_its_retry_time() -> R {
    let dir = TempDir::new("begun-retry");
    let (run, retry_at) = begun_with_a_retry(&dir)?;
    let e = open(&dir, false)?;
    let w = Walk::on(&e)?;
    w.hold.release();
    wait_for("the end", || {
        Ok(e.monitor()
            .run(run)?
            .is_some_and(|d| d.status == RunStatus::Compensated))
    })?;
    let starts = w
        .starts
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    e.shutdown(Duration::from_secs(5))?;
    assert_eq!(w.beside.load(SeqCst), 0, "two undos at once: {starts:?}");
    let names: Vec<&str> = starts.iter().map(|s| s.0).collect();
    assert_eq!(names, ["ub", "ua"], "{starts:?}");
    let (_, attempt, at) = starts[1];
    assert_eq!(attempt, 2, "a fresh series: {starts:?}");
    assert!(
        at >= retry_at,
        "ua started {} ms before its retry",
        retry_at - at
    );
    Ok(())
}

/// The token `step` of `run` runs under in `e`.
fn running(e: &Engine, run: RunId, step: u16) -> Res<Token> {
    let sh = e.inner().shard(&run);
    let r = sh.run(&run).ok_or("no such run")?;
    match r.steps[usize::from(step)].state {
        StepState::Running { token } => Ok(token),
        s => Err(format!("{s:?}").into()),
    }
}

/// `ub`, first in the order, fails with a retry; the older version starts
/// it again, that attempt is fenced, so `ub` is ready again after a
/// failure, and it starts `ua` too. `ub` has begun, as `ua` has: it goes
/// on, first in the order, at every open, after a compaction too, whose
/// snapshot restates it waiting for its retry.
#[test]
fn test_an_undo_ready_again_after_a_failure_has_begun_and_goes_on_through_a_compaction() -> R {
    let dir = TempDir::new("begun-ready-again");
    let e = open(&dir, false)?;
    let w = Walk::on(&e)?;
    let run = e.emit("walk.go", b"")?.runs[0];
    wait_for("ub", || {
        Ok(!w
            .starts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty())
    })?;
    let (ua, ub) = (step_of(&e, run, "ua")?, step_of(&e, run, "ub")?);
    let first = running(&e, run, ub)?;
    written(
        &e,
        &[
            Entry::StepFailed {
                run,
                step: ub,
                token: first,
                at_ms: now_ms(),
                reason: "later",
                retry_at_ms: Some(now_ms()),
            },
            started(run, ub, older(&e, 1)),
            Entry::TaskFenced {
                run,
                step: ub,
                token: older(&e, 1),
                verdict: Verdict::Lost,
            },
            started(run, ua, older(&e, 2)),
        ],
    )?;
    kill(e, &[&w.hold])?;
    let e = inline(&dir)?;
    let chosen = choice(&e, run)?;
    let state = |name: &str| chosen.iter().find(|c| c.0 == name).map(|c| c.1);
    assert_eq!(
        (state("ub"), state("ua")),
        (Some(StepState::Ready), Some(StepState::Waiting)),
        "{chosen:?}"
    );
    e.inner().compact()?;
    kill(e, &[])?;
    let e = inline(&dir)?;
    assert_eq!(
        choice(&e, run)?,
        chosen,
        "the open after a compaction chose otherwise"
    );
    kill(e, &[])?;
    let records = crate::ledger::records_of_dir(dir.path())?;
    super::compaction_check::same_compacted(&records, 24)?;
    Ok(())
}
