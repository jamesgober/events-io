//! What a system under test provides: senders that publish an event and
//! return once the system acknowledges it, and, for end-to-end workloads,
//! a subscriber whose handler reports each event it starts on.

use std::{fmt, sync::Arc};

use crate::clock::{Clock, Nanos};

/// One event of a run.
#[derive(Debug, Clone, Copy)]
pub struct Event<'a> {
    /// Its number in the run, from 0.
    pub seq: u64,
    /// When it is meant to be sent, on the run's clock.
    pub intended: Nanos,
    /// Its key (RULES.md section 3).
    pub key: &'a [u8],
    /// Its payload. The first 16 bytes carry `seq` and `intended`, so a
    /// subscriber can report them ([`crate::payload::stamp`]).
    pub payload: &'a [u8],
}

/// A system's failure, as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl Error {
    /// An error from anything that displays.
    pub fn of(e: impl fmt::Display) -> Self {
        Self(e.to_string())
    }
}

/// A system under test.
pub trait System: Send + Sync {
    /// Its name, for reports.
    fn name(&self) -> String;

    /// A sender for one generator thread.
    ///
    /// # Errors
    ///
    /// The system could not make one.
    fn sender(&self) -> Result<Box<dyn Sender>, Error>;

    /// Starts delivering every event of the run's topic to `sink`, from the
    /// moment each one's handler starts. Called before the first event is
    /// sent.
    ///
    /// # Errors
    ///
    /// The system cannot deliver, or could not start.
    fn subscribe(&self, sink: Arc<dyn Sink>) -> Result<(), Error> {
        let _ = sink;
        Err(Error(format!("{} does not deliver", self.name())))
    }
}

/// Publishes events for one generator thread.
pub trait Sender: Send {
    /// Publishes `event` and returns once the system acknowledges it at the
    /// run's durability tier (RULES.md section 2). `clock` is the clock the
    /// call is timed on: a real system ignores it, and a fake one waits on
    /// it for its reply.
    ///
    /// # Errors
    ///
    /// The system refused the event or failed.
    fn publish(&mut self, event: &Event<'_>, clock: &dyn Clock) -> Result<(), Error>;
}

/// Where a subscriber reports the events whose handlers started.
pub trait Sink: Send + Sync {
    /// The handler of event `seq`, meant to be sent at `intended`, started.
    fn started(&self, seq: u64, intended: Nanos);
}
