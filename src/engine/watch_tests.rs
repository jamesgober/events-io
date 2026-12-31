//! What a watch's callback may do: end its watch, start others, hold the
//! last handle on the engine, block, and panic. Each is tried on an engine
//! that owns its ledger and, with feature `remote`, on a connected one.

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use super::*;

type R = Result<(), Box<dyn std::error::Error>>;
type Kept<T> = Arc<Mutex<Option<T>>>;

/// Far longer than anything here takes, unless it hangs.
const HANG: Duration = Duration::from_secs(20);

fn kept<T>() -> Kept<T> {
    Arc::new(Mutex::new(None))
}

/// Runs `f` on a thread of its own; an error if it does not return.
fn returns<T: Send + 'static>(
    what: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let (tx, rx) = mpsc::channel();
    let _ = std::thread::spawn(move || tx.send(f()));
    rx.recv_timeout(HANG)
        .map_err(|_| format!("{what} did not return"))
}

/// An engine to watch, and the one its events come from.
struct Watched {
    engine: Engine,
    /// The engine it is connected to, if it does not own its ledger.
    owner: Option<Engine>,
}

impl Watched {
    /// Makes a run, and so events.
    fn happen(&self) -> R {
        let e = self.owner.as_ref().unwrap_or(&self.engine);
        e.emit("go", b"")?;
        e.run_until_idle()?;
        Ok(())
    }
}

fn owning(b: Builder) -> Result<Engine, Box<dyn std::error::Error>> {
    let e = b.inline().build()?;
    e.handler("one", |_| Ok(()))?;
    e.pipeline(Pipeline::new("p").on("go").step(Step::new("one")))?;
    Ok(e)
}

#[cfg(feature = "remote")]
fn connected() -> Result<Watched, Box<dyn std::error::Error>> {
    const SECRET: [u8; 32] = [9; 32];
    let owner = crate::test_net::listening(|| {
        Engine::builder()
            .inline()
            .listen("127.0.0.1:0")
            .peer_key(crate::PeerKey::new("web", 1, &SECRET).rights(crate::Rights::ALL))
            .security_sink(Arc::new(crate::SecurityLog::new()))
            .build()
    })?;
    owner.handler("one", |_| Ok(()))?;
    owner.pipeline(Pipeline::new("p").on("go").step(Step::new("one")))?;
    let addr = owner.listening()[0].to_string();
    Ok(Watched {
        engine: Engine::builder()
            .connect(&[&addr], crate::RemoteKey::new(1, &SECRET))
            .remote_timeout(Duration::from_secs(10))
            .build()?,
        owner: Some(owner),
    })
}

fn each(f: impl Fn(Watched) -> R) -> R {
    f(Watched {
        engine: owning(Engine::builder())?,
        owner: None,
    })?;
    #[cfg(feature = "remote")]
    f(connected()?)?;
    Ok(())
}

#[test]
fn test_a_callback_may_end_its_own_watch_and_start_another() -> R {
    each(|w| {
        let own = kept::<WatchHandle>();
        let next = kept::<WatchHandle>();
        let (first, firsts) = mpsc::channel();
        let (second, seconds) = mpsc::channel();
        let m = w.engine.monitor();
        let (o, n) = (Arc::clone(&own), Arc::clone(&next));
        let handle = w.engine.monitor().watch(move |_: &MonitorEvent| {
            let _ = first.send(());
            // The only watch there is: a connected engine ends the one on
            // its link with it, and starts a new one.
            let mine = lock(&o).take();
            drop(mine);
            let second = second.clone();
            let new = m.watch(move |_: &MonitorEvent| {
                let _ = second.send(());
            });
            *lock(&n) = Some(new);
        });
        *lock(&own) = Some(handle);
        w.happen()?;
        firsts.recv_timeout(HANG)?;
        let until = Instant::now() + HANG;
        while seconds.recv_timeout(Duration::from_millis(50)).is_err() {
            if Instant::now() > until {
                return Err("the new watch gets no events".into());
            }
            w.happen()?;
        }
        assert!(firsts.try_recv().is_err(), "called after its watch ended");
        let next = lock(&next).take();
        returns("ending the new watch", move || drop(next))?;
        let engine = w.engine;
        returns("shutdown", move || engine.shutdown(HANG))??;
        Ok(())
    })
}

#[test]
fn test_a_callback_may_drop_the_last_handle_on_the_engine() -> R {
    each(|w| {
        let last = kept::<Engine>();
        let (go, goes) = mpsc::channel::<()>();
        let (dropped, drops) = mpsc::channel();
        let l = Arc::clone(&last);
        let handle = w.engine.monitor().watch(move |_: &MonitorEvent| {
            let _ = goes.recv();
            let engine = lock(&l).take();
            if engine.is_some() {
                let start = Instant::now();
                drop(engine);
                let _ = dropped.send(start.elapsed());
            }
        });
        w.happen()?;
        *lock(&last) = Some(w.engine);
        drop(go);
        let took = drops
            .recv_timeout(HANG)
            .map_err(|_| "the engine was not dropped")?;
        assert!(took < DROP_WATCH_WAIT, "it waited for itself: {took:?}");
        returns("ending the watch", move || drop(handle))?;
        Ok(())
    })
}

#[test]
fn test_ending_a_watch_whose_callback_holds_the_last_handle_returns() -> R {
    each(|w| {
        let last = kept::<Engine>();
        let l = Arc::clone(&last);
        let handle = w.engine.monitor().watch(move |_: &MonitorEvent| {
            let _ = &l;
        });
        w.happen()?;
        let Watched { engine, owner } = w;
        *lock(&last) = Some(engine);
        drop(last);
        returns("ending the watch", move || drop(handle))?;
        drop(owner);
        Ok(())
    })
}

/// A callback that blocks costs a shutdown its deadline and a drop a
/// second, not more.
#[test]
fn test_a_callback_that_blocks_is_waited_for_up_to_a_limit() -> R {
    const DEADLINE: Duration = Duration::from_millis(300);
    for shutdown in [true, false] {
        each(|w| {
            let (began, begins) = mpsc::channel();
            let (go, goes) = mpsc::channel::<()>();
            let _handle = w.engine.monitor().watch(move |_: &MonitorEvent| {
                let _ = began.send(());
                let _ = goes.recv();
            });
            w.happen()?;
            begins.recv_timeout(HANG)?;
            let engine = w.engine;
            let (took, undelivered) = returns("the end of the engine", move || {
                let start = Instant::now();
                let undelivered = if shutdown {
                    let report = engine.shutdown(DEADLINE);
                    report.map_or(0, |r| r.undelivered_events)
                } else {
                    drop(engine);
                    1
                };
                (start.elapsed(), undelivered)
            })?;
            assert!(undelivered > 0, "the event the callback has is not done");
            let limit = if shutdown { DEADLINE } else { DROP_WATCH_WAIT };
            assert!(took >= limit, "{took:?} of {limit:?}");
            // Less than a second more: a connected engine waited for the
            // callback again when the handle went, and once more after it.
            let most = limit + Duration::from_millis(700);
            assert!(took < most, "{took:?} of {limit:?}");
            drop(go);
            Ok(())
        })?;
    }
    Ok(())
}

/// An engine dropped without a shutdown still tells its watchers what
/// happened just before.
#[test]
fn test_a_dropped_engine_delivers_its_last_events() -> R {
    let w = Watched {
        engine: owning(Engine::builder())?,
        owner: None,
    };
    let (tx, rx) = mpsc::channel();
    let _handle = w.engine.monitor().watch(move |e: &MonitorEvent| {
        std::thread::sleep(Duration::from_millis(20));
        let _ = tx.send(matches!(e, MonitorEvent::RunFinished { .. }));
    });
    w.happen()?;
    drop(w);
    assert!(rx.try_iter().any(|finished| finished));
    Ok(())
}

/// Two callbacks under way at once, each ending the other's watch: neither
/// waits for the other. With feature `remote` the two engines are one that
/// is connected and the one it is connected to.
#[test]
fn test_two_callbacks_may_end_each_others_watch() -> R {
    each(|w| {
        let b = match w.owner {
            Some(owner) => owner,
            None => owning(Engine::builder())?,
        };
        let a = w.engine;
        let both = Arc::new(std::sync::Barrier::new(2));
        let (done, dones) = mpsc::channel();
        let mut handles = Vec::new();
        let ends = [kept::<WatchHandle>(), kept::<WatchHandle>()];
        for (i, e) in [&a, &b].into_iter().enumerate() {
            let other = Arc::clone(&ends[1 - i]);
            let (both, done) = (Arc::clone(&both), done.clone());
            let mut first = true;
            handles.push(e.monitor().watch(move |_: &MonitorEvent| {
                if std::mem::take(&mut first) {
                    both.wait();
                    let watch = lock(&other).take();
                    drop(watch);
                    let _ = done.send(());
                }
            }));
        }
        for (end, handle) in ends.iter().zip(handles) {
            *lock(end) = Some(handle);
        }
        for e in [&a, &b] {
            // The connected engine hears of the other's run.
            if e.emit("go", b"").is_ok() {
                let _ = e.run_until_idle();
            }
        }
        for _ in 0..2 {
            dones
                .recv_timeout(HANG)
                .map_err(|_| "a callback did not return")?;
        }
        returns("both shutdowns", move || {
            let _ = a.shutdown(HANG);
            let _ = b.shutdown(HANG);
        })?;
        Ok(())
    })
}

#[test]
fn test_a_callback_that_ends_its_watch_and_panics_leaves_the_others() -> R {
    each(|w| {
        let own = kept::<WatchHandle>();
        let o = Arc::clone(&own);
        let handle = w.engine.monitor().watch(move |_: &MonitorEvent| {
            let mine = lock(&o).take();
            drop(mine);
            std::panic::resume_unwind(Box::new("said by the test"));
        });
        *lock(&own) = Some(handle);
        let (tx, rx) = mpsc::channel();
        let _other = w.engine.monitor().watch(tx);
        w.happen()?;
        loop {
            if let MonitorEvent::RunFinished { .. } = rx.recv_timeout(HANG)? {
                break;
            }
        }
        let engine = w.engine;
        returns("shutdown", move || engine.shutdown(HANG))??;
        Ok(())
    })
}
