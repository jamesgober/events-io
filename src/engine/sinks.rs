//! The callbacks of an engine's watches, and the thread that calls them.
//!
//! A callback may do what any other code may: start a watch, end one, its
//! own included, read the engine, or hold its last handle. So it is called
//! with no lock of the engine's held but its own, which nothing else is
//! taken under.
//!
//! Ending a watch waits for a call of its callback under way, so that no
//! call comes after. A thread that delivers events never waits so: the call
//! could be the one that ends the watch, or another engine's, which waits
//! for this one in the same way. There the callback goes once its call
//! returns.
//!
//! Under `--cfg events_io_loom` the locks are loom's, for the models at the
//! end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Condvar, Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::sync::{Condvar, Mutex, MutexGuard};
use std::{
    cell::Cell,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, PoisonError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

thread_local! {
    /// Whether this thread delivers events, of any engine.
    static DELIVERS: Cell<bool> = const { Cell::new(false) };
}

/// One watch's callback.
pub(crate) struct Watch<S> {
    id: u64,
    /// Held over each call; `None` once the watch ended.
    sink: Mutex<Option<S>>,
}

impl<S> Watch<S> {
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// Calls `f` with the callback, unless the watch ended; `false` if it
    /// panicked, and its watch is to be removed.
    pub(crate) fn call(&self, f: impl FnOnce(&mut S)) -> bool {
        let mut sink = lock(&self.sink);
        sink.as_mut()
            .is_none_or(|s| catch_unwind(AssertUnwindSafe(|| f(s))).is_ok())
    }

    /// Ends the watch: see the module. The callback is dropped with no lock
    /// held, here or by the delivery that still has the watch.
    fn end(&self) {
        let gone = if DELIVERS.with(Cell::get) {
            match self.sink.try_lock() {
                Ok(mut s) => s.take(),
                Err(_) => None,
            }
        } else {
            lock(&self.sink).take()
        };
        drop(gone);
    }
}

/// An engine's watches.
pub(crate) struct Sinks<S> {
    list: Mutex<Vec<Arc<Watch<S>>>>,
    count: AtomicUsize,
    next: AtomicU64,
    /// Counts the changes of `list`.
    changes: AtomicU64,
}

impl<S> Sinks<S> {
    pub(crate) fn new() -> Self {
        Self {
            list: Mutex::new(Vec::new()),
            count: AtomicUsize::new(0),
            next: AtomicU64::new(1),
            changes: AtomicU64::new(1),
        }
    }

    /// How many watches there are.
    pub(crate) fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    fn change<T>(&self, f: impl FnOnce(&mut Vec<Arc<Watch<S>>>) -> T) -> T {
        let mut list = lock(&self.list);
        let out = f(&mut list);
        self.count.store(list.len(), Ordering::Release);
        self.changes.fetch_add(1, Ordering::Release);
        out
    }

    pub(crate) fn add(&self, sink: S) -> Arc<Watch<S>> {
        let watch = Arc::new(Watch {
            id: self.next.fetch_add(1, Ordering::Relaxed),
            sink: Mutex::new(Some(sink)),
        });
        self.change(|l| l.push(Arc::clone(&watch)));
        watch
    }

    /// Takes watch `id` off the list, so that no later event reaches it; the
    /// watch ends when what is returned drops.
    pub(crate) fn take(&self, id: u64) -> Option<Taken<S>> {
        self.change(|l| {
            let at = l.iter().position(|w| w.id == id)?;
            Some(Taken(l.remove(at)))
        })
    }

    /// Calls `f` with every callback for each of `events`, in the order the
    /// watches were added. A watch added meanwhile gets the events after
    /// the one it was added at. `done` is called after each event.
    pub(crate) fn deliver<E>(&self, events: &[E], f: impl Fn(&mut S, &E), done: impl Fn()) {
        let mut watches = Vec::new();
        let mut seen = 0;
        for e in events {
            let changes = self.changes.load(Ordering::Acquire);
            if changes != seen {
                // The old ones are dropped after the lock: with them goes a
                // callback that ended its own watch.
                let now = lock(&self.list).clone();
                watches = now;
                seen = changes;
            }
            for w in &watches {
                if !w.call(|s| f(s, e)) {
                    drop(self.take(w.id));
                }
            }
            done();
        }
    }
}

/// A watch off its list, ended when dropped.
pub(crate) struct Taken<S>(Arc<Watch<S>>);

impl<S> Drop for Taken<S> {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// Whether a delivery thread has ended, to wait for with a limit.
#[derive(Default)]
pub(crate) struct Delivery {
    ended: Mutex<bool>,
    change: Condvar,
    waiting: Waiting,
}

/// How many events are on their way to the callbacks, the one being
/// delivered included.
#[derive(Clone, Default)]
pub(crate) struct Waiting(Arc<AtomicUsize>);

impl Waiting {
    /// An event is on its way: called before the delivery can have it.
    pub(crate) fn queued(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// One was delivered, or could not be queued after all.
    pub(crate) fn done(&self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Delivery {
    pub(crate) fn waiting(&self) -> &Waiting {
        &self.waiting
    }

    /// This thread delivers events from now on, until the guard drops.
    pub(crate) fn begin(self: &Arc<Self>) -> Delivers {
        DELIVERS.with(|d| d.set(true));
        Delivers(Arc::clone(self))
    }

    /// Waits up to `limit` for the delivery to end; how many events were
    /// not delivered by then.
    pub(crate) fn wait(&self, limit: Duration) -> usize {
        let start = Instant::now();
        let mut ended = lock(&self.ended);
        while !*ended {
            let left = limit.saturating_sub(start.elapsed());
            if left.is_zero() {
                return self.waiting.count();
            }
            ended = self
                .change
                .wait_timeout(ended, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        0
    }
}

pub(crate) struct Delivers(Arc<Delivery>);

impl Drop for Delivers {
    fn drop(&mut self) {
        *lock(&self.0.ended) = true;
        self.0.change.notify_all();
        DELIVERS.with(|d| d.set(false));
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::sync::mpsc;

    use super::*;

    #[test]
    fn test_callbacks_are_called_in_order_and_a_panicking_one_goes() {
        let sinks = Sinks::new();
        let a = sinks.add('a');
        let b = sinks.add('b');
        let seen = Mutex::new(String::new());
        sinks.deliver(
            &[1, 2],
            |s, e| {
                lock(&seen).push(*s);
                assert!((*s, *e) != ('a', 1), "said by the test");
            },
            || (),
        );
        assert_eq!(*lock(&seen), "abb");
        assert_eq!(sinks.count(), 1);
        assert!(sinks.take(a.id()).is_none());
        assert!(sinks.take(b.id()).is_some());
        assert_eq!(sinks.count(), 0);
    }

    #[test]
    fn test_a_watch_added_in_a_call_gets_the_events_after_it() {
        let sinks = Sinks::new();
        sinks.add('a');
        let seen = Mutex::new(Vec::new());
        sinks.deliver(
            &[1, 2, 3],
            |s, e| {
                lock(&seen).push((*s, *e));
                if (*s, *e) == ('a', 1) {
                    sinks.add('b');
                }
            },
            || (),
        );
        assert_eq!(
            *lock(&seen),
            [('a', 1), ('a', 2), ('b', 2), ('a', 3), ('b', 3)]
        );
    }

    /// Off a delivery thread, ending a watch waits for its call; on one it
    /// does not, and no later event comes.
    #[test]
    fn test_ending_a_watch_waits_for_its_call_but_on_a_delivery_thread() {
        for delivers in [false, true] {
            let sinks = Arc::new(Sinks::new());
            let id = sinks.add(()).id();
            let (began, begins) = mpsc::channel();
            let (go, goes) = mpsc::channel::<()>();
            let s = Arc::clone(&sinks);
            let calls = std::thread::spawn(move || {
                let n = AtomicUsize::new(0);
                s.deliver(
                    &[1, 2, 3],
                    |(), _| {
                        n.fetch_add(1, Ordering::Relaxed);
                        let _ = began.send(());
                        let _ = goes.recv();
                    },
                    || (),
                );
                n.into_inner()
            });
            assert!(begins.recv().is_ok());
            let s = Arc::clone(&sinks);
            let (done, ended) = mpsc::channel();
            let ender = std::thread::spawn(move || {
                let _d = delivers.then(|| Arc::new(Delivery::default()).begin());
                drop(s.take(id));
                let _ = done.send(());
            });
            let soon = ended.recv_timeout(Duration::from_millis(200)).is_ok();
            assert_eq!(soon, delivers);
            drop(go);
            assert!(ender.join().is_ok());
            assert_eq!(calls.join().ok(), Some(1));
        }
    }

    #[test]
    fn test_a_delivery_is_waited_for_up_to_the_limit() {
        let d = Arc::new(Delivery::default());
        d.waiting().queued();
        d.waiting().queued();
        d.waiting().done();
        assert_eq!(d.wait(Duration::from_millis(5)), 1);
        let on = d.begin();
        let w = Arc::clone(&d);
        let t = std::thread::spawn(move || w.wait(Duration::MAX));
        drop(on);
        assert_eq!(t.join().ok(), Some(0));
        assert!(!DELIVERS.with(Cell::get));
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release
    //! --features remote --lib loom`.

    use loom::sync::atomic::AtomicBool as Flag;

    use super::*;

    #[test]
    fn loom_no_call_comes_after_a_watch_ended() {
        loom::model(|| {
            let sinks = Arc::new(Sinks::new());
            let id = sinks.add(()).id();
            let ended = loom::sync::Arc::new(Flag::new(false));
            let t = {
                let (sinks, ended) = (Arc::clone(&sinks), loom::sync::Arc::clone(&ended));
                loom::thread::spawn(move || {
                    sinks.deliver(
                        &[1, 2],
                        |(), _| {
                            assert!(!ended.load(Ordering::SeqCst), "called after its end");
                        },
                        || (),
                    );
                })
            };
            drop(sinks.take(id));
            ended.store(true, Ordering::SeqCst);
            assert!(t.join().is_ok());
            assert_eq!(sinks.count(), 0);
        });
    }
}
