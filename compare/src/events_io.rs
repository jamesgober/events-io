//! events-io as a system under test: an embedded engine, in the load
//! generator's process. Its figures go in the embedded column, never beside
//! Kafka's (RULES.md section 1). A durable engine flushes before it
//! acknowledges an emit (tier T-2, RULES.md section 2).
//! The workload's key travels in a header named `key`, because events-io's
//! own event key is a dedupe key (section 3).

use std::{path::Path, sync::Arc, time::Duration};

use events_io::Engine;

use crate::{
    adapter::{Error, Event, Sender, Sink, System},
    clock::Clock,
    payload,
};

/// An embedded events-io engine and the topic a run emits on.
pub struct EventsIo {
    engine: Arc<Engine>,
    topic: String,
    name: String,
}

impl EventsIo {
    /// A durable engine in `dir` with `workers` worker threads.
    ///
    /// # Errors
    ///
    /// The engine did not open.
    pub fn durable(dir: &Path, workers: usize) -> Result<Self, Error> {
        let engine = Engine::builder()
            .dir(dir)
            .workers(workers)
            .build()
            .map_err(Error::of)?;
        Ok(Self::with(engine, "events-io (durable, embedded)"))
    }

    /// A memory engine with `workers` worker threads (tier T-0).
    ///
    /// # Errors
    ///
    /// The engine did not open.
    pub fn memory(workers: usize) -> Result<Self, Error> {
        let engine = Engine::builder()
            .memory()
            .workers(workers)
            .build()
            .map_err(Error::of)?;
        Ok(Self::with(engine, "events-io (memory, embedded)"))
    }

    fn with(engine: Engine, name: &str) -> Self {
        Self {
            engine: Arc::new(engine),
            topic: "compare.events".into(),
            name: name.into(),
        }
    }

    /// The engine, for checks after a run.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Stops the engine, waiting up to `wait` for work in flight. Every
    /// sender must have been dropped.
    ///
    /// # Errors
    ///
    /// A sender is still alive, or the engine did not stop cleanly.
    pub fn shutdown(self, wait: Duration) -> Result<(), Error> {
        let engine = Arc::try_unwrap(self.engine)
            .map_err(|_| Error("a sender still holds the engine".into()))?;
        engine.shutdown(wait).map(|_| ()).map_err(Error::of)
    }
}

impl System for EventsIo {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn sender(&self) -> Result<Box<dyn Sender>, Error> {
        Ok(Box::new(Emitter {
            engine: Arc::clone(&self.engine),
            topic: self.topic.clone(),
        }))
    }

    /// One pipeline on the run's topic whose one step reports its start: the
    /// moment the handler starts is when the subscriber has the event.
    fn subscribe(&self, sink: Arc<dyn Sink>) -> Result<(), Error> {
        self.engine
            .on(&self.topic, move |ctx| {
                if let Some((seq, intended)) = payload::read_stamp(ctx.input()) {
                    sink.started(seq, intended);
                }
                Ok(())
            })
            .map(|_| ())
            .map_err(Error::of)
    }
}

/// One generator thread's emits.
struct Emitter {
    engine: Arc<Engine>,
    topic: String,
}

impl Sender for Emitter {
    fn publish(&mut self, event: &Event<'_>, _clock: &dyn Clock) -> Result<(), Error> {
        self.engine
            .emit_with(&self.topic, event.payload)
            .header("key", event.key)
            .send()
            .map(|_| ())
            .map_err(Error::of)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        clock::RealClock,
        generator::{self, Plan, Timing},
    };

    /// A directory removed when dropped.
    struct TempDir(std::path::PathBuf);

    impl TempDir {
        fn new(name: &str) -> Result<Self, Error> {
            let n = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(Error::of)?
                .as_nanos();
            let p = std::env::temp_dir().join(format!("events-io-compare-{name}-{n}"));
            std::fs::create_dir_all(&p).map_err(Error::of)?;
            Ok(Self(p))
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_a_short_durable_run_delivers_every_acknowledged_event_once() -> Result<(), Error> {
        let dir = TempDir::new("durable")?;
        let system = EventsIo::durable(&dir.0.join("engine"), 4)?;
        let plan = Plan {
            rate: 500,
            events: 500,
            senders: 2,
            payload_len: 100,
            keys: 10_000,
            seed: 3,
            lead: 20_000_000,
            keep_raw: false,
            drain: Duration::from_secs(10),
        };
        let r = generator::run(&plan, &system, Timing::Real(RealClock::new()), true)?;
        assert_eq!((r.acked, r.errors), (500, 0), "{:?}", r.first_error);
        assert_eq!((r.missing, r.duplicates), (0, 0));
        let started = r
            .started
            .as_ref()
            .ok_or("no deliveries")
            .map_err(Error::of)?;
        assert_eq!(started.len(), 500);
        // A handler starts after its event is acknowledged durable or about
        // then, never before it was meant to be sent.
        assert!(started.min() > 0 && r.acks.min() > 0);
        system.shutdown(Duration::from_secs(5))?;
        Ok(())
    }
}
