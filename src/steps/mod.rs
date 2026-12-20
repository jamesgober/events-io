//! Built-in steps (0.5.0): steps the engine runs itself, through a seam the
//! application configures. Each resolves to a handler name no application
//! can register (it starts with `@`), so it runs through the same path as a
//! handler: leases, retries, effect policies and the monitor (PLAN D-056).

use std::fmt;

pub(crate) mod db;
#[cfg(feature = "http")]
pub(crate) mod egress;
pub(crate) mod email;
pub(crate) mod http;
#[cfg(feature = "http")]
pub(crate) mod http_send;
pub(crate) mod notify;
#[cfg(any(feature = "http", feature = "remote"))]
pub(crate) mod security;
#[cfg(any(feature = "email", feature = "http"))]
pub(crate) mod wire;

/// The handler name of [`Step::db_write`](crate::Step::db_write).
pub(crate) const DB_WRITE: &str = "@db_write";

/// The handler name of [`Step::notify`](crate::Step::notify).
pub(crate) const NOTIFY: &str = "@notify";

/// The handler name of [`Step::email`](crate::Step::email).
pub(crate) const EMAIL: &str = "@email";

/// The handler name of [`Step::http`](crate::Step::http).
pub(crate) const HTTP: &str = "@http";

/// Whether `name` is a built-in step's handler name.
pub(crate) fn builtin(name: &str) -> bool {
    matches!(name, DB_WRITE | NOTIFY | EMAIL | HTTP)
}

/// Every text [`needs`] gives, in a fixed order: a link sends the index,
/// so a connected process names what the engine lacks whatever its own
/// features (D-070). Only appended to.
pub(crate) const NEEDS: [&str; 7] = [
    "Builder::database",
    "Builder::notifier or Builder::notify_topic",
    "Builder::smtp and Builder::wire_key",
    "feature `email`, then Builder::smtp and Builder::wire_key",
    "Builder::http, Builder::security_sink and Builder::wire_key",
    "feature `http`, then Builder::http, Builder::security_sink and Builder::wire_key",
    "a built-in this version does not have",
];

/// What the application must configure for the built-in `name`.
pub(crate) fn needs(name: &str) -> &'static str {
    NEEDS[match name {
        DB_WRITE => 0,
        NOTIFY => 1,
        EMAIL if cfg!(feature = "email") => 2,
        EMAIL => 3,
        HTTP if cfg!(feature = "http") => 4,
        HTTP => 5,
        _ => 6,
    }]
}

/// A value a built-in step reads as its input (a [`Write`](crate::Write))
/// is not valid. The step fails for good with this as its reason.
///
/// # Examples
///
/// ```
/// let err = events_io::Write::decode(b"\x09").err().ok_or("decoded")?;
/// assert_eq!(err.at(), 0);
/// assert!(err.to_string().contains("version"));
/// # Ok::<(), &str>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueError {
    at: usize,
    reason: &'static str,
}

impl ValueError {
    pub(crate) const fn new(at: usize, reason: &'static str) -> Self {
        Self { at, reason }
    }

    /// The byte offset where the value stops being valid.
    ///
    /// # Examples
    ///
    /// ```
    /// let err = events_io::Write::decode(&[]).err().ok_or("decoded")?;
    /// assert_eq!(err.at(), 0);
    /// # Ok::<(), &str>(())
    /// ```
    #[must_use]
    pub const fn at(&self) -> usize {
        self.at
    }

    /// What is wrong.
    ///
    /// # Examples
    ///
    /// ```
    /// let err = events_io::Write::decode(&[]).err().ok_or("decoded")?;
    /// assert!(!err.reason().is_empty());
    /// # Ok::<(), &str>(())
    /// ```
    #[must_use]
    pub const fn reason(&self) -> &'static str {
        self.reason
    }
}

impl fmt::Display for ValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "byte {}: {}", self.at, self.reason)
    }
}

impl std::error::Error for ValueError {}

impl From<crate::ledger::codec::DecodeError> for ValueError {
    fn from(e: crate::ledger::codec::DecodeError) -> Self {
        match e {
            crate::ledger::codec::DecodeError::Malformed { at, reason } => Self::new(at, reason),
            crate::ledger::codec::DecodeError::Unsupported { .. } => {
                Self::new(0, "written in a newer format")
            }
            crate::ledger::codec::DecodeError::Sealed(_) => Self::new(0, "a sealed field"),
        }
    }
}
