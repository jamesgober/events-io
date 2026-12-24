//! A wall clock set back or forward an hour while the engine runs, with a
//! clock the test controls ([`Inner::jump_wall`]). Relative waits (delays
//! and retries) run on the wait clock and are not moved; waits anchored to
//! the wall clock (cron) follow it, and a clock set forward is seen within a
//! second; heartbeat judgments run on the monotonic clock. Then a suspend,
//! with [`Inner::suspend`], and a monotonic clock that runs on through a
//! sleep, as Windows' does, with [`Inner::jump`].

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

use super::*;
use crate::pipeline::Step;

type R = Result<(), Box<dyn std::error::Error>>;

const HOUR: i64 = 3_600_000;

fn threaded() -> Result<Engine, OpenError> {
    Engine::builder().workers(2).build()
}

fn status(engine: &Engine, run: RunId) -> Option<RunStatus> {
    engine.monitor().run(run).ok().flatten().map(|d| d.status)
}

fn wait_for(what: &str, limit: Duration, mut cond: impl FnMut() -> bool) -> R {
    let until = Instant::now() + limit;
    while !cond() {
        if Instant::now() > until {
            return Err(format!("timed out waiting for {what}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

/// A handler that counts its calls.
fn counter(engine: &Engine, name: &str) -> Result<Arc<AtomicU32>, DefineError> {
    let n = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&n);
    engine.handler(name, move |_| {
        c.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })?;
    Ok(n)
}

#[test]
fn test_a_delay_ends_on_time_when_the_wall_clock_is_set_back_an_hour() -> R {
    let engine = threaded()?;
    let done = counter(&engine, "a")?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::delay("d", Duration::from_millis(300)))
            .step(Step::new("a").after(["d"])),
    )?;
    let start = Instant::now();
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(50));
    engine.inner().jump_wall(-HOUR);
    wait_for("the delay to end", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert!(start.elapsed() >= Duration::from_millis(300));
    assert_eq!(done.load(Ordering::SeqCst), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_delay_does_not_end_early_when_the_wall_clock_is_set_forward_an_hour() -> R {
    // A short delay wakes the timer thread first; the long one must still
    // wait its time, not end at that wake-up.
    let engine = threaded()?;
    let _a = counter(&engine, "a")?;
    let b = counter(&engine, "b")?;
    engine.pipeline(
        Pipeline::new("short")
            .on("short")
            .step(Step::delay("d", Duration::from_millis(200)))
            .step(Step::new("a").after(["d"])),
    )?;
    engine.pipeline(
        Pipeline::new("long")
            .on("long")
            .step(Step::delay("d", Duration::from_millis(1_500)))
            .step(Step::new("b").after(["d"])),
    )?;
    let start = Instant::now();
    let short = engine.emit("short", b"")?.runs[0];
    let long = engine.emit("long", b"")?.runs[0];
    engine.inner().jump_wall(HOUR);
    wait_for("the short delay to end", Duration::from_secs(10), || {
        status(&engine, short) == Some(RunStatus::Completed)
    })?;
    std::thread::sleep(Duration::from_millis(500));
    if start.elapsed() < Duration::from_millis(1_400) {
        assert_eq!(b.load(Ordering::SeqCst), 0, "the long delay ended early");
    }
    wait_for("the long delay to end", Duration::from_secs(10), || {
        status(&engine, long) == Some(RunStatus::Completed)
    })?;
    assert!(start.elapsed() >= Duration::from_millis(1_500));
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_retry_runs_on_time_when_the_wall_clock_is_set_back_an_hour() -> R {
    let engine = threaded()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.handler("flaky", move |_| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StepError::retry_after(
                Duration::from_millis(300),
                "not yet",
            ));
        }
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("flaky")))?;
    let run = engine.emit("go", b"")?.runs[0];
    wait_for("the first attempt to fail", Duration::from_secs(10), || {
        calls.load(Ordering::SeqCst) == 1
    })?;
    engine.inner().jump_wall(-HOUR);
    wait_for("the retry", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_an_inline_delay_ends_on_time_when_the_wall_clock_is_set_back_an_hour() -> R {
    let engine = Engine::builder().inline().build()?;
    let done = counter(&engine, "a")?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::delay("d", Duration::from_millis(100)))
            .step(Step::new("a").after(["d"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    engine.run_until_idle()?;
    engine.inner().jump_wall(-HOUR);
    std::thread::sleep(Duration::from_millis(150));
    engine.run_until_idle()?;
    assert_eq!(status(&engine, run), Some(RunStatus::Completed));
    assert_eq!(done.load(Ordering::SeqCst), 1);
    Ok(())
}

/// Sets the engine's wall clock to one second past a minute, so the next
/// tick of `* * * * *` is 59 s away.
fn just_past_a_minute(engine: &Engine) {
    let wall = engine.inner().wall();
    let to = (60_000 - wall % 60_000) % 60_000 + 1_000;
    engine.inner().jump_wall(i64::try_from(to).unwrap_or(0));
}

#[test]
fn test_a_cron_trigger_fires_once_when_the_wall_clock_is_set_forward_past_its_tick() -> R {
    let engine = threaded()?;
    let ticks = counter(&engine, "tick")?;
    just_past_a_minute(&engine);
    engine.pipeline(
        Pipeline::new("minutely")
            .cron("* * * * *")
            .step(Step::new("tick")),
    )?;
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(ticks.load(Ordering::SeqCst), 0);
    // An hour forward: sixty ticks passed; the latest one runs (D-052),
    // seen within a second, not when the old wait of 59 s ends.
    let start = Instant::now();
    engine.inner().jump_wall(HOUR);
    wait_for("the cron run", Duration::from_secs(10), || {
        ticks.load(Ordering::SeqCst) == 1
    })?;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    // Back the hour: the ticks it passes again are not run twice.
    engine.inner().jump_wall(-HOUR);
    std::thread::sleep(Duration::from_millis(1_500));
    assert_eq!(ticks.load(Ordering::SeqCst), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_cron_wait_ends_when_the_wall_clock_is_set_forward_past_its_tick() -> R {
    let engine = threaded()?;
    let after = counter(&engine, "a")?;
    just_past_a_minute(&engine);
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::wait_cron("w", "* * * * *"))
            .step(Step::new("a").after(["w"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(after.load(Ordering::SeqCst), 0);
    let start = Instant::now();
    engine.inner().jump_wall(HOUR);
    wait_for("the cron wait to end", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_heartbeat_judgments_ignore_the_wall_clock_set_back_or_forward() -> R {
    let engine = threaded()?;
    engine.handler("beat", |ctx| {
        for _ in 0..40 {
            ctx.heartbeat()?;
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("beat")
                .heartbeat_timeout(Duration::from_secs(2))
                .stall_timeout(Duration::from_secs(30)),
        ),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(200));
    engine.inner().jump_wall(HOUR);
    std::thread::sleep(Duration::from_millis(200));
    engine.inner().jump_wall(-2 * HOUR);
    wait_for("the run", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    assert_eq!(d.steps[0].attempts, 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// -------------------------------------------------------------- suspend
//
// A suspend the wait clock counts (D-084), with a clock the test controls
// ([`Inner::suspend`]): delays and retries count the time the machine slept
// and end within a second of waking; heartbeat judgments do not.

const HOUR_MS: u64 = 3_600_000;

#[test]
fn test_a_delay_ends_on_waking_from_a_suspend_longer_than_it() -> R {
    let engine = threaded()?;
    let done = counter(&engine, "a")?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::delay("d", Duration::from_secs(3_600)))
            .step(Step::new("a").after(["d"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    let woke = Instant::now();
    engine.inner().suspend(HOUR_MS + 60_000);
    wait_for("the delay to end", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert!(
        woke.elapsed() < Duration::from_secs(5),
        "{:?}",
        woke.elapsed()
    );
    assert_eq!(done.load(Ordering::SeqCst), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_suspend_shorter_than_a_delay_leaves_the_rest_of_it() -> R {
    let engine = threaded()?;
    let _a = counter(&engine, "a")?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::delay("d", Duration::from_secs(3_600)))
            .step(Step::new("a").after(["d"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    // An hour less two seconds asleep: about two seconds are left.
    engine.inner().suspend(HOUR_MS - 2_000);
    std::thread::sleep(Duration::from_millis(1_000));
    assert_eq!(
        status(&engine, run),
        Some(RunStatus::Running),
        "ended early"
    );
    wait_for("the rest of the delay", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_a_retry_runs_on_waking_from_a_suspend_longer_than_its_backoff() -> R {
    let engine = threaded()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.handler("flaky", move |_| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StepError::retry_after(
                Duration::from_secs(3_600),
                "not yet",
            ));
        }
        Ok(())
    })?;
    engine.pipeline(Pipeline::new("p").on("go").step(Step::new("flaky")))?;
    let run = engine.emit("go", b"")?.runs[0];
    wait_for("the first attempt to fail", Duration::from_secs(10), || {
        calls.load(Ordering::SeqCst) == 1
    })?;
    std::thread::sleep(Duration::from_millis(100));
    engine.inner().suspend(HOUR_MS);
    wait_for("the retry", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn test_heartbeat_judgments_ignore_a_suspend_the_wait_clock_counts() -> R {
    let engine = threaded()?;
    engine.handler("beat", |ctx| {
        for _ in 0..40 {
            ctx.heartbeat()?;
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("beat")
                .heartbeat_timeout(Duration::from_secs(2))
                .stall_timeout(Duration::from_secs(30))
                .timeout(Duration::from_secs(60)),
        ),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(200));
    engine.inner().suspend(HOUR_MS);
    wait_for("the run", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    assert_eq!(d.steps[0].attempts, 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

// ---------------------------------------------- a sleep the monotonic clock counts

/// A task running when the machine sleeps an hour, on a system whose
/// monotonic clock runs on through the sleep (Windows), is not judged
/// silent or timed out when it wakes, and the watchdog does not take the
/// monitor for dead (D-085). The handler beats once, a second in, and
/// runs past the monitor's first planned look at it, two seconds in.
#[test]
fn test_heartbeat_judgments_ignore_a_sleep_the_monotonic_clock_counts() -> R {
    let engine = threaded()?;
    engine.handler("beat", |ctx| {
        std::thread::sleep(Duration::from_millis(1_000));
        ctx.heartbeat()?;
        std::thread::sleep(Duration::from_millis(1_500));
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("beat")
                .heartbeat_timeout(Duration::from_secs(2))
                .stall_timeout(Duration::from_secs(30))
                .timeout(Duration::from_secs(60)),
        ),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(200));
    engine.inner().jump(HOUR_MS);
    wait_for("the run", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert!(d.steps[0].verdicts.is_empty(), "{:?}", d.steps[0].verdicts);
    assert_eq!(d.steps[0].attempts, 1);
    assert_eq!(engine.monitor().snapshot()?.monitor_restarts, 0);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A task that goes silent after such a sleep is still judged, a
/// heartbeat window after it fell silent.
#[test]
fn test_a_task_silent_after_a_sleep_the_monotonic_clock_counts_is_still_judged() -> R {
    let engine = threaded()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.handler("quiet", move |ctx| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            // Beats through the sleep, then falls silent until fenced.
            for _ in 0..20 {
                ctx.heartbeat()?;
                std::thread::sleep(Duration::from_millis(20));
            }
            while !ctx.is_fenced() {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("quiet")
                .heartbeat_timeout(Duration::from_millis(300))
                .max_replacements(3),
        ),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    engine.inner().jump(HOUR_MS);
    let woke = Instant::now();
    wait_for("the run", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts, vec![Verdict::Frozen]);
    assert!(
        woke.elapsed() < Duration::from_secs(5),
        "{:?}",
        woke.elapsed()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// The engine's threads held up again and again, each time for less than
/// the gap the judging clock leaves out: every hold counts, so a silent task
/// is still judged within its heartbeat window. (Health checks every 30 ms
/// leave out gaps over 1,060 ms; each hold here is 700 ms.)
#[test]
fn test_holds_shorter_than_the_gap_all_count_and_a_silent_task_is_judged() -> R {
    let engine = Engine::builder()
        .workers(2)
        .health_every(Duration::from_millis(30))
        .build()?;
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    engine.handler("quiet", move |ctx| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            while !ctx.is_fenced() {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        Ok(())
    })?;
    engine.pipeline(
        Pipeline::new("p").on("go").step(
            Step::new("quiet")
                .heartbeat_timeout(Duration::from_secs(60))
                .stall_timeout(Duration::from_secs(3_600))
                .timeout(Duration::from_secs(7_200))
                .max_replacements(3),
        ),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    // Each hold is followed by a read of the clock, as by a thread of the
    // engine running between holds: 86 of them pass the 60 s window.
    let start = Instant::now();
    let mut holds = 0;
    while status(&engine, run) != Some(RunStatus::Completed) {
        if start.elapsed() > Duration::from_secs(60) {
            return Err(format!("the silent task was not judged after {holds} holds").into());
        }
        engine.inner().jump(700);
        let _ = engine.inner().mono();
        holds += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(holds < 200, "judged only after {holds} holds");
    let d = engine.monitor().run(run)?.ok_or("no run")?;
    assert_eq!(d.steps[0].verdicts, vec![Verdict::Frozen]);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}

/// A delay whose time passed while the machine slept, on such a system,
/// ends on waking: waits count the sleep where judgments do not.
#[test]
fn test_a_delay_ends_on_waking_from_a_sleep_the_monotonic_clock_counts() -> R {
    let engine = threaded()?;
    let done = counter(&engine, "a")?;
    engine.pipeline(
        Pipeline::new("p")
            .on("go")
            .step(Step::delay("d", Duration::from_secs(3_600)))
            .step(Step::new("a").after(["d"])),
    )?;
    let run = engine.emit("go", b"")?.runs[0];
    std::thread::sleep(Duration::from_millis(100));
    let woke = Instant::now();
    engine.inner().jump(HOUR_MS + 60_000);
    wait_for("the delay to end", Duration::from_secs(10), || {
        status(&engine, run) == Some(RunStatus::Completed)
    })?;
    assert!(
        woke.elapsed() < Duration::from_secs(5),
        "{:?}",
        woke.elapsed()
    );
    assert_eq!(done.load(Ordering::SeqCst), 1);
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}
