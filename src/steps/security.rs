//! Security events (PLAN-0.5 D-h): what events-io reports when it refuses
//! something for a security reason, and the seam that carries it out.

use crate::locks::Mutex;
use std::net::IpAddr;

use crate::id::RunId;

/// Where events-io sends its security events (PLAN-0.5 D-h).
///
/// A refusal is never only a local log line: the HTTP step reports each
/// destination it refuses here, and also to the monitor as
/// [`MonitorEvent::SecurityRefusal`](crate::MonitorEvent::SecurityRefusal).
/// In remote mode every link the engine refuses (an unknown key, a failed
/// handshake, a frame that does not open, rights exceeded, a banned source)
/// is reported here and to the monitor as `MonitorEvent::LinkRefusal`.
/// The application connects the sink to its security pipeline; an HTTP
/// step cannot be defined without one.
///
/// `report` runs on the worker that refused, so it should hand the signal
/// on and return.
///
/// # Examples
///
/// ```
/// use events_io::{SecuritySignal, SecuritySink};
///
/// struct Stderr;
/// impl SecuritySink for Stderr {
///     fn report(&self, signal: &SecuritySignal) {
///         eprintln!("{} {}: {}", signal.generator, signal.path, signal.reason);
///     }
/// }
/// # let _ = Stderr;
/// ```
pub trait SecuritySink: Send + Sync + 'static {
    /// Takes one security event.
    fn report(&self, signal: &SecuritySignal);
}

/// One security event, shaped after the portfolio's signal record: who
/// detected it, what it is, how bad and how sure, and the subject. It
/// never carries payload bytes or credentials.
///
/// # Examples
///
/// ```
/// let log = events_io::SecurityLog::new();
/// assert!(log.signals().is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SecuritySignal {
    /// The module that detected it: `"events-io"`.
    pub generator: &'static str,
    /// The signal's number within the generator.
    pub id: u32,
    /// Bumped when the detection logic changes.
    pub revision: u16,
    /// One of the fixed categories; a refused destination is `"policy"`,
    /// a refused link `"auth"` or `"abuse"`, a definition from a link
    /// `"audit"`.
    pub category: &'static str,
    /// A readable name, such as `"egress.destination.refused"` or
    /// `"remote.handshake.failed"`.
    pub path: &'static str,
    /// How bad it is if true, in tenths on the 0 to 10 scale (70 is 7.0,
    /// High).
    pub severity: u8,
    /// How sure the detector is, 0 to 100 (90 and up is verified).
    pub confidence: u8,
    /// The run whose step was refused; `None` for a refused link.
    pub run: Option<RunId>,
    /// The pipeline (empty for a refused link, or the pipeline a link
    /// defined).
    pub pipeline: String,
    /// The step (empty for a refused link).
    pub step: String,
    /// The host as the step's URL names it, or the address of a refused
    /// link.
    pub host: String,
    /// The port, or the port of a refused link.
    pub port: u16,
    /// The refused address, when one address was the reason.
    pub addr: Option<IpAddr>,
    /// The id of the link key involved, when one is.
    pub key_id: Option<u32>,
    /// The name of the engine's key with that id, when it holds one.
    pub key_name: Option<String>,
    /// Why, in words.
    pub reason: String,
}

/// The id of [`SecuritySignal`]s for a refused HTTP destination.
#[cfg_attr(not(feature = "http"), allow(dead_code))]
pub const SIGNAL_EGRESS_REFUSED: u32 = 1;

/// A [`SecuritySink`] that keeps signals in memory: for tests, and for an
/// application that reads them itself. It keeps the latest 1,024 and counts
/// the ones it let go, so a flood of refusals cannot grow it without bound.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use events_io::{SecurityLog, SecuritySink};
/// let log = Arc::new(SecurityLog::new());
/// let sink: Arc<dyn SecuritySink> = log.clone();
/// # let _ = sink;
/// assert_eq!(log.signals().len(), 0);
/// ```
#[derive(Debug, Default)]
pub struct SecurityLog {
    kept: Mutex<Kept>,
}

#[derive(Debug, Default)]
struct Kept {
    signals: std::collections::VecDeque<SecuritySignal>,
    dropped: u64,
}

/// The most signals a [`SecurityLog`] keeps.
pub const SECURITY_LOG_CAP: usize = 1024;

impl SecurityLog {
    /// An empty log.
    ///
    /// # Examples
    ///
    /// ```
    /// let log = events_io::SecurityLog::new();
    /// # let _ = log;
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The signals kept, oldest first.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::SecurityLog::new().signals().is_empty());
    /// ```
    #[must_use]
    pub fn signals(&self) -> Vec<SecuritySignal> {
        let k = self
            .kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        k.signals.iter().cloned().collect()
    }

    /// How many older signals were let go to stay within
    /// [`SECURITY_LOG_CAP`].
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::SecurityLog::new().dropped(), 0);
    /// ```
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .dropped
    }
}

impl SecuritySink for SecurityLog {
    fn report(&self, signal: &SecuritySignal) {
        let mut k = self
            .kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if k.signals.len() == SECURITY_LOG_CAP {
            k.signals.pop_front();
            k.dropped += 1;
        }
        k.signals.push_back(signal.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal(n: u16) -> SecuritySignal {
        SecuritySignal {
            generator: "events-io",
            id: SIGNAL_EGRESS_REFUSED,
            revision: 1,
            category: "policy",
            path: "egress.destination.refused",
            severity: 70,
            confidence: 95,
            run: Some(RunId::from_bytes([1; 16])),
            pipeline: "p".into(),
            step: "s".into(),
            host: "h".into(),
            port: n,
            addr: None,
            key_id: None,
            key_name: None,
            reason: "r".into(),
        }
    }

    #[test]
    fn test_log_keeps_the_latest_and_counts_the_rest() {
        let log = SecurityLog::new();
        for n in 0..=u16::try_from(SECURITY_LOG_CAP).unwrap() {
            log.report(&signal(n));
        }
        let kept = log.signals();
        assert_eq!(kept.len(), SECURITY_LOG_CAP);
        assert_eq!(kept[0].port, 1);
        assert_eq!(log.dropped(), 1);
    }
}
