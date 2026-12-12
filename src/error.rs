//! Error types. Every enum is `#[non_exhaustive]`, keeps its cause as the
//! source, and says what to do.

use std::{fmt, io, path::PathBuf};

/// A failure of the ledger, the durable log every event and step result is
/// written to.
///
/// # Examples
///
/// ```
/// use events_io::LedgerError;
/// let e = LedgerError::Failed;
/// assert!(e.to_string().contains("restart"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum LedgerError {
    /// An operating-system call failed. `context` names what the ledger was
    /// doing. After a failed write or flush the ledger stops (see
    /// [`Failed`](Self::Failed)), because the operating system may have
    /// dropped what it could not write.
    Io {
        /// What the ledger was doing.
        context: &'static str,
        /// The operating-system error.
        source: io::Error,
    },
    /// An earlier write or flush failed, so nothing more can be made durable
    /// through this handle and nothing more is acknowledged. Restart the
    /// process: opening the ledger again recovers everything that was
    /// acknowledged.
    Failed,
    /// One entry is larger than a ledger record may be. Keep payloads,
    /// outputs and checkpoints under their limits, or raise the record limit.
    TooLarge {
        /// The entry's encoded size in bytes.
        size: usize,
        /// The largest record the ledger accepts, in bytes.
        limit: usize,
    },
    /// Every token epoch has been used (more than four billion opens). Move
    /// the engine to a fresh ledger directory.
    EpochsExhausted,
    /// The ledger was closed. Nothing more can be written through it.
    Closed,
}

impl fmt::Display for LedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { context, source } => write!(f, "ledger I/O failed while trying to {context}: {source}"),
            Self::Failed => f.write_str(
                "an earlier ledger write or flush failed, so nothing more is acknowledged; restart the process to recover",
            ),
            Self::TooLarge { size, limit } => {
                write!(f, "a ledger entry of {size} bytes is over the {limit}-byte record limit; keep payloads under their limits")
            }
            Self::EpochsExhausted => f.write_str("the ledger has used every token epoch; move the engine to a fresh ledger directory"),
            Self::Closed => f.write_str("the ledger is closed"),
        }
    }
}

impl std::error::Error for LedgerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// A failure to open a ledger.
///
/// # Examples
///
/// ```
/// use events_io::OpenError;
/// let e = OpenError::Locked { dir: "data/events".into() };
/// assert!(e.to_string().contains("another engine"));
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum OpenError {
    /// Another engine holds this ledger directory. Two engines writing one
    /// ledger would destroy it, so the second is refused. Stop the other
    /// engine, or run this one as a standby that waits for the lock.
    Locked {
        /// The ledger directory.
        dir: PathBuf,
    },
    /// An operating-system call failed while opening.
    Io {
        /// What the ledger was doing.
        context: &'static str,
        /// The operating-system error.
        source: io::Error,
    },
    /// A damaged record sits in the middle of the ledger, with intact records
    /// after it. The ledger is not opened and nothing is cut, because cutting
    /// would drop acknowledged entries. Restore the directory from a backup,
    /// or inspect it; a damaged record at the very end (a write torn by a
    /// crash) never causes this and is cut on its own.
    Corrupt {
        /// The byte offset of the damaged record in the log.
        offset: u64,
        /// What was wrong with it.
        reason: String,
    },
    /// The ledger was written by a newer version of events-io, in a format
    /// this version does not read. Upgrade events-io.
    Unsupported {
        /// The format version found.
        version: u8,
    },
    /// The ledger failed while it was being opened (writing the new epoch).
    Ledger(LedgerError),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Locked { dir } => write!(
                f,
                "another engine holds the ledger in {}; stop it, or run this engine as a standby",
                dir.display()
            ),
            Self::Io { context, source } => write!(
                f,
                "opening the ledger failed while trying to {context}: {source}"
            ),
            Self::Corrupt { offset, reason } => write!(
                f,
                "the ledger has a damaged record at byte {offset} with intact records after it ({reason}); it was not opened and nothing was cut"
            ),
            Self::Unsupported { version } => {
                write!(
                    f,
                    "the ledger uses format version {version}, newer than this events-io reads; upgrade events-io"
                )
            }
            Self::Ledger(e) => write!(f, "the ledger failed while opening: {e}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Ledger(e) => Some(e),
            _ => None,
        }
    }
}

impl From<LedgerError> for OpenError {
    fn from(e: LedgerError) -> Self {
        Self::Ledger(e)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn test_ledger_error_display_says_what_to_do() {
        let cases = [
            LedgerError::Io {
                context: "flush the log",
                source: io::Error::other("disk gone"),
            },
            LedgerError::Failed,
            LedgerError::TooLarge { size: 10, limit: 5 },
            LedgerError::EpochsExhausted,
            LedgerError::Closed,
        ];
        for e in &cases {
            assert!(!e.to_string().is_empty());
        }
        assert!(cases[0].source().is_some());
        assert!(cases[1].source().is_none());
        assert!(cases[2].to_string().contains("10 bytes"));
    }

    #[test]
    fn test_open_error_display_and_source() {
        let io = OpenError::Io {
            context: "lock",
            source: io::Error::other("x"),
        };
        assert!(io.source().is_some());
        let corrupt = OpenError::Corrupt {
            offset: 77,
            reason: "checksum".into(),
        };
        assert!(corrupt.to_string().contains("77"));
        assert!(corrupt.source().is_none());
        assert!(
            OpenError::Unsupported { version: 9 }
                .to_string()
                .contains('9')
        );
        let wrapped = OpenError::from(LedgerError::Failed);
        assert!(wrapped.source().is_some());
        assert!(
            OpenError::Locked { dir: "d".into() }
                .to_string()
                .contains("standby")
        );
    }
}
