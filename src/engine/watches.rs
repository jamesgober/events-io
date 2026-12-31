//! The watches of a connected engine (D-071): its sinks, and whether the
//! one watch it keeps on the link is on. The first sink starts the link's
//! watch and the last one to go stops it, whatever the threads adding and
//! removing them do meanwhile.
//!
//! Under `--cfg events_io_loom` the locks are loom's, for the models at the
//! end of this file.

#[cfg(not(all(test, events_io_loom)))]
use crate::locks::{Mutex, MutexGuard};
#[cfg(all(test, events_io_loom))]
use loom::sync::{Mutex, MutexGuard};

use std::sync::Arc;

use super::sinks::{Sinks, Taken, Watch};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The watch on the link, as the watches drive it.
pub(crate) trait LinkWatch {
    /// Starts the link's watch; why not, when the engine refused it or did
    /// not answer.
    fn start(&self) -> Result<(), String>;
    /// Stops the link's watch.
    fn stop(&self);
}

/// The sinks, and whether the link's watch is on.
pub(crate) struct Watches<S> {
    /// Whether the link's watch is on. Held over the link's request, and
    /// never while a sink is called or dropped.
    on: Mutex<bool>,
    sinks: Sinks<S>,
}

impl<S> Watches<S> {
    pub(crate) fn new() -> Self {
        Self {
            on: Mutex::new(false),
            sinks: Sinks::new(),
        }
    }

    /// Adds `sink`, starting the link's watch if it is off. When the link's
    /// watch will not start, the reason is returned too, for the caller to
    /// tell the sinks (and the next add tries again).
    pub(crate) fn add(&self, sink: S, link: &dyn LinkWatch) -> (Arc<Watch<S>>, Option<String>) {
        let mut on = lock(&self.on);
        let watch = self.sinks.add(sink);
        let mut refused = None;
        if !*on {
            match link.start() {
                Ok(()) => *on = true,
                Err(reason) => refused = Some(reason),
            }
        }
        (watch, refused)
    }

    /// Removes sink `id`, stopping the link's watch with the last one. The
    /// watch ends when what is returned drops, with no lock held.
    pub(crate) fn remove(&self, id: u64, link: &dyn LinkWatch) -> Option<Taken<S>> {
        let mut on = lock(&self.on);
        let taken = self.sinks.take(id);
        if self.sinks.count() == 0 && *on {
            link.stop();
            *on = false;
        }
        taken
    }

    /// Calls `f` with every sink, in the order they were added.
    pub(crate) fn deliver<E>(&self, events: &[E], f: impl Fn(&mut S, &E), done: impl Fn()) {
        self.sinks.deliver(events, f, done);
    }

    /// Forgets that the link's watch is on (the link is closed).
    pub(crate) fn closed(&self) {
        *lock(&self.on) = false;
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{LinkWatch, Watches};

    /// A link whose watch starts unless `refuse`, counting starts and stops.
    #[derive(Default)]
    struct Link {
        refuse: bool,
        starts: AtomicUsize,
        stops: AtomicUsize,
    }

    impl LinkWatch for Link {
        fn start(&self) -> Result<(), String> {
            if self.refuse {
                return Err("refused".to_owned());
            }
            self.starts.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn stop(&self) {
            self.stops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_the_first_sink_starts_the_link_watch_and_the_last_stops_it() {
        let link = Link::default();
        let w = Watches::new();
        let a = w.add('a', &link).0.id();
        let b = w.add('b', &link).0.id();
        assert_eq!(link.starts.load(Ordering::Relaxed), 1);
        let seen = crate::locks::Mutex::new(String::new());
        w.deliver(&[()], |s, ()| super::lock(&seen).push(*s), || ());
        assert_eq!(*super::lock(&seen), "ab");
        assert!(w.remove(a, &link).is_some());
        assert_eq!(link.stops.load(Ordering::Relaxed), 0);
        assert!(w.remove(a, &link).is_none(), "removed once");
        assert!(w.remove(b, &link).is_some());
        assert_eq!(link.stops.load(Ordering::Relaxed), 1);
        // A new first sink starts it again.
        let _ = w.add('c', &link);
        assert_eq!(link.starts.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_a_refused_link_watch_is_said_and_tried_again() {
        let refusing = Link {
            refuse: true,
            ..Link::default()
        };
        let w = Watches::new();
        assert_eq!(w.add('a', &refusing).1.as_deref(), Some("refused"));
        assert_eq!(w.add('b', &refusing).1.as_deref(), Some("refused"));
        let link = Link::default();
        assert_eq!(w.add('c', &link).1, None);
        assert_eq!(link.starts.load(Ordering::Relaxed), 1);
        // Closed: the next add starts a new one.
        w.closed();
        let _ = w.add('d', &link);
        assert_eq!(link.starts.load(Ordering::Relaxed), 2);
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release
    //! --features remote --lib loom`.

    use loom::sync::{Arc, Mutex};

    use super::{LinkWatch, Watches, lock};

    /// A link that records whether its watch is on, and fails the model on
    /// a start while on or a stop while off.
    #[derive(Default)]
    struct Link {
        on: Mutex<bool>,
    }

    impl LinkWatch for Link {
        #[allow(clippy::panic)]
        fn start(&self) -> Result<(), String> {
            let mut on = lock(&self.on);
            if *on {
                panic!("the link's watch started twice");
            }
            *on = true;
            Ok(())
        }
        #[allow(clippy::panic)]
        fn stop(&self) {
            let mut on = lock(&self.on);
            if !*on {
                panic!("the link's watch stopped while off");
            }
            *on = false;
        }
    }

    #[test]
    fn loom_a_watch_added_while_the_last_goes_keeps_the_link_watch() {
        loom::model(|| {
            let link = Arc::new(Link::default());
            let w = Arc::new(Watches::new());
            let first = w.add(1u8, &*link).0.id();
            let t = {
                let (link, w) = (Arc::clone(&link), Arc::clone(&w));
                loom::thread::spawn(move || {
                    let _ = w.add(2u8, &*link);
                })
            };
            let _ = w.remove(first, &*link);
            let _ = t.join();
            // One sink is left, so the link's watch is on.
            assert!(*lock(&link.on));
        });
    }

    #[test]
    fn loom_the_last_two_going_together_stop_the_link_watch_once() {
        loom::model(|| {
            let link = Arc::new(Link::default());
            let w = Arc::new(Watches::new());
            let a = w.add(1u8, &*link).0.id();
            let b = w.add(2u8, &*link).0.id();
            let t = {
                let (link, w) = (Arc::clone(&link), Arc::clone(&w));
                loom::thread::spawn(move || {
                    let _ = w.remove(a, &*link);
                })
            };
            let _ = w.remove(b, &*link);
            let _ = t.join();
            assert!(!*lock(&link.on));
        });
    }
}
