//! Identifiers: runs, events, fencing tokens, and idempotency keys.
//!
//! Run and event ids are 16 bytes: an 8-byte prefix drawn at random when an
//! engine opens, then an 8-byte counter. Making one is a single atomic add on
//! the calling thread, with no clock read and no system call. Two engines (or
//! two opens of one engine) pick different prefixes with probability
//! 1 - 2^-64 per pair, so ids do not collide in practice across restarts and
//! nodes writing to one place.

use std::{
    fmt,
    str::FromStr,
    sync::atomic::{AtomicU64, Ordering},
};

macro_rules! id16 {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name([u8; 16]);

        impl $name {
            /// The id as 16 bytes, for storing or sending.
            ///
            /// # Examples
            ///
            /// ```
            #[doc = concat!("use events_io::", stringify!($name), ";")]
            #[doc = concat!("let id = ", stringify!($name), "::from_bytes([7; 16]);")]
            /// assert_eq!(id.to_bytes(), [7; 16]);
            /// ```
            #[must_use]
            pub const fn to_bytes(self) -> [u8; 16] {
                self.0
            }

            /// Rebuilds an id from the 16 bytes [`to_bytes`](Self::to_bytes) gave.
            ///
            /// # Examples
            ///
            /// ```
            #[doc = concat!("use events_io::", stringify!($name), ";")]
            #[doc = concat!("let id = ", stringify!($name), "::from_bytes([1; 16]);")]
            #[doc = concat!("assert_eq!(", stringify!($name), "::from_bytes(id.to_bytes()), id);")]
            /// ```
            #[must_use]
            pub const fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(bytes)
            }
        }

        impl fmt::Display for $name {
            /// 32 lowercase hexadecimal digits.
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write_hex(f, &self.0)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({})"), self)
            }
        }

        impl FromStr for $name {
            type Err = ParseIdError;

            /// Parses the 32 hexadecimal digits that `Display` prints, in
            /// either case.
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                parse_hex16(s).map(Self)
            }
        }
    };
}

id16! {
    /// The id of one run: one execution of one pipeline version.
    ///
    /// Opaque: compare it, store it, print it, parse it back. It carries no
    /// time and no order a caller may rely on.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::RunId;
    /// let id: RunId = "000102030405060708090a0b0c0d0e0f".parse()?;
    /// assert_eq!(id.to_string(), "000102030405060708090a0b0c0d0e0f");
    /// # Ok::<(), events_io::ParseIdError>(())
    /// ```
    RunId
}

id16! {
    /// The id of one accepted event.
    ///
    /// Opaque, like [`RunId`].
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::EventId;
    /// let id = EventId::from_bytes([0xab; 16]);
    /// assert_eq!(id.to_string(), "abababababababababababababababab");
    /// ```
    EventId
}

/// The error from parsing a [`RunId`] or [`EventId`]: the text was not
/// exactly 32 hexadecimal digits.
///
/// # Examples
///
/// ```
/// use events_io::RunId;
/// assert!("not an id".parse::<RunId>().is_err());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParseIdError;

impl fmt::Display for ParseIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an id is exactly 32 hexadecimal digits; check the value was copied whole")
    }
}

impl std::error::Error for ParseIdError {}

/// A fencing token: the identity of one task (one attempt of one step).
///
/// A step's result is recorded only with its task's current token. When the
/// monitor gives a task to another worker, the old token stops being current,
/// so a late result from the replaced worker is refused. Tokens only grow,
/// across restarts: the high 32 bits are the ledger's epoch, which goes up by
/// one every time the ledger opens, and the low 32 bits count within it.
///
/// # Examples
///
/// ```
/// use events_io::Token;
/// let t = Token::from_u64(0x0000_0002_0000_0007);
/// assert_eq!(t.get(), 0x0000_0002_0000_0007);
/// assert!(t > Token::from_u64(0x0000_0001_ffff_ffff));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token(u64);

impl Token {
    /// The token as a number.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Token;
    /// assert_eq!(Token::from_u64(9).get(), 9);
    /// ```
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Rebuilds a token from [`get`](Self::get).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Token;
    /// let t = Token::from_u64(42);
    /// assert_eq!(Token::from_u64(t.get()), t);
    /// ```
    #[must_use]
    pub const fn from_u64(value: u64) -> Self {
        Self(value)
    }

    /// The ledger epoch the token was issued in.
    #[cfg(test)]
    pub(crate) const fn epoch(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Token({self})")
    }
}

/// The idempotency key of one step of one run, or of one sub-task inside it.
///
/// It is the same for every attempt of the step: retries, replacements of a
/// stuck worker, and attempts after a restart all see one key, so a target
/// that remembers keys applies the step's effect once. events-io passes it to
/// remote services, to built-in steps, and as the `Idempotency-Key` header of
/// HTTP calls.
///
/// The key is the run id, the step's number in its pipeline version, and, for
/// a sub-task, the sub-task's name. Two different steps or sub-tasks never
/// share a key.
///
/// # Examples
///
/// ```
/// use events_io::{IdempotencyKey, RunId};
/// let run = RunId::from_bytes([1; 16]);
/// let key = IdempotencyKey::new(run, 3);
/// assert_eq!(key.to_string(), "01010101010101010101010101010101.3");
/// assert_eq!(key.subtask("upload").to_string(), "01010101010101010101010101010101.3.upload");
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct IdempotencyKey {
    run: RunId,
    step: u16,
    subtask: Option<Box<str>>,
}

impl IdempotencyKey {
    /// The key of step number `step` of `run`.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// let key = IdempotencyKey::new(RunId::from_bytes([0; 16]), 0);
    /// assert_eq!(key.step(), 0);
    /// ```
    #[must_use]
    pub const fn new(run: RunId, step: u16) -> Self {
        Self {
            run,
            step,
            subtask: None,
        }
    }

    /// The key of the sub-task `name` inside this step.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// let step = IdempotencyKey::new(RunId::from_bytes([0; 16]), 1);
    /// assert_ne!(step.subtask("a"), step.subtask("b"));
    /// ```
    #[must_use]
    pub fn subtask(&self, name: &str) -> Self {
        Self {
            run: self.run,
            step: self.step,
            subtask: Some(name.into()),
        }
    }

    /// The run this key belongs to.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// let run = RunId::from_bytes([5; 16]);
    /// assert_eq!(IdempotencyKey::new(run, 0).run(), run);
    /// ```
    #[must_use]
    pub const fn run(&self) -> RunId {
        self.run
    }

    /// The step's number in its pipeline version.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// assert_eq!(IdempotencyKey::new(RunId::from_bytes([0; 16]), 7).step(), 7);
    /// ```
    #[must_use]
    pub const fn step(&self) -> u16 {
        self.step
    }

    /// The sub-task's name, when this is a sub-task's key.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// let key = IdempotencyKey::new(RunId::from_bytes([0; 16]), 0);
    /// assert_eq!(key.subtask_name(), None);
    /// assert_eq!(key.subtask("x").subtask_name(), Some("x"));
    /// ```
    #[must_use]
    pub fn subtask_name(&self) -> Option<&str> {
        self.subtask.as_deref()
    }

    /// The key as bytes, for targets that store keys as binary: the 16 bytes
    /// of the run id, the step number as 2 big-endian bytes, then the
    /// sub-task's name in UTF-8 when there is one.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{IdempotencyKey, RunId};
    /// let key = IdempotencyKey::new(RunId::from_bytes([0; 16]), 258);
    /// assert_eq!(&key.to_bytes()[16..], &[1, 2]);
    /// ```
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let name = self.subtask.as_deref().unwrap_or("");
        let mut out = Vec::with_capacity(18 + name.len());
        out.extend_from_slice(&self.run.0);
        out.extend_from_slice(&self.step.to_be_bytes());
        out.extend_from_slice(name.as_bytes());
        out
    }
}

impl fmt::Display for IdempotencyKey {
    /// `<run>.<step>` or `<run>.<step>.<sub-task>`, safe as an HTTP header
    /// value when the sub-task name is (names are checked where they are made).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.run, self.step)?;
        if let Some(name) = &self.subtask {
            write!(f, ".{name}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IdempotencyKey({self})")
    }
}

/// Makes run and event ids: a random prefix fixed at creation and a counter.
#[derive(Debug)]
pub(crate) struct IdSource {
    prefix: [u8; 8],
    counter: AtomicU64,
}

impl IdSource {
    /// A source with a fresh random prefix.
    pub(crate) fn new() -> std::io::Result<Self> {
        let mut prefix = [0u8; 8];
        mod_rand::tier3::fill_bytes(&mut prefix)?;
        Ok(Self::with_prefix(prefix))
    }

    /// A source with a given prefix, for tests and deterministic runs. An
    /// all-zero prefix gets a 1 in its last byte, so the source never makes
    /// the all-zero id: in the event log an anchor of zeros means that no
    /// event comes before (EVENT-LOG.md section 10).
    pub(crate) const fn with_prefix(mut prefix: [u8; 8]) -> Self {
        if u64::from_ne_bytes(prefix) == 0 {
            prefix[7] = 1;
        }
        Self {
            prefix,
            counter: AtomicU64::new(0),
        }
    }

    fn next(&self) -> [u8; 16] {
        // Relaxed: uniqueness needs only atomicity of the add, not ordering
        // with other memory.
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let mut out = [0u8; 16];
        out[..8].copy_from_slice(&self.prefix);
        out[8..].copy_from_slice(&n.to_be_bytes());
        out
    }

    pub(crate) fn run(&self) -> RunId {
        RunId(self.next())
    }

    pub(crate) fn event(&self) -> EventId {
        EventId(self.next())
    }
}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut buf = [0u8; 32];
    for (i, b) in bytes.iter().enumerate().take(16) {
        buf[2 * i] = DIGITS[usize::from(b >> 4)];
        buf[2 * i + 1] = DIGITS[usize::from(b & 0x0f)];
    }
    let text = std::str::from_utf8(&buf[..2 * bytes.len().min(16)]).map_err(|_| fmt::Error)?;
    f.write_str(text)
}

fn parse_hex16(s: &str) -> Result<[u8; 16], ParseIdError> {
    let bytes = s.as_bytes();
    if bytes.len() != 32 {
        return Err(ParseIdError);
    }
    let mut out = [0u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        let hi = hex_value(bytes[2 * i]).ok_or(ParseIdError)?;
        let lo = hex_value(bytes[2 * i + 1]).ok_or(ParseIdError)?;
        *byte = (hi << 4) | lo;
    }
    Ok(out)
}

const fn hex_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn test_run_id_display_then_parse_round_trips() {
        let id = RunId([
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff,
        ]);
        let text = id.to_string();
        assert_eq!(text, "00112233445566778899aabbccddeeff");
        assert_eq!(text.parse::<RunId>(), Ok(id));
        assert_eq!(text.to_uppercase().parse::<RunId>(), Ok(id));
    }

    #[test]
    fn test_parse_id_with_wrong_length_or_digit_fails() {
        assert_eq!("".parse::<RunId>(), Err(ParseIdError));
        assert_eq!("0".repeat(31).parse::<RunId>(), Err(ParseIdError));
        assert_eq!("0".repeat(33).parse::<RunId>(), Err(ParseIdError));
        let mut bad = "0".repeat(31);
        bad.push('g');
        assert_eq!(bad.parse::<EventId>(), Err(ParseIdError));
        // A multi-byte character in a 32-byte string.
        let mut wide = "0".repeat(30);
        wide.push('é');
        assert_eq!(wide.parse::<RunId>(), Err(ParseIdError));
    }

    #[test]
    fn test_id_source_never_repeats_an_id() {
        let source = IdSource::with_prefix([9; 8]);
        let ids: HashSet<RunId> = (0..10_000).map(|_| source.run()).collect();
        assert_eq!(ids.len(), 10_000);
    }

    #[test]
    fn test_id_source_never_makes_the_all_zero_id() {
        let source = IdSource::with_prefix([0; 8]);
        assert_ne!(source.event(), EventId::from_bytes([0; 16]));
        assert_ne!(source.run(), RunId::from_bytes([0; 16]));
    }

    #[test]
    fn test_id_source_from_os_random_prefixes_differ() {
        let a = IdSource::new().map(|s| s.run());
        let b = IdSource::new().map(|s| s.run());
        assert!(matches!((a, b), (Ok(a), Ok(b)) if a != b));
    }

    #[test]
    fn test_id_source_across_threads_never_repeats_an_id() {
        let source = std::sync::Arc::new(IdSource::with_prefix([1; 8]));
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let s = std::sync::Arc::clone(&source);
                std::thread::spawn(move || (0..2_000).map(|_| s.event()).collect::<Vec<_>>())
            })
            .collect();
        let mut all = HashSet::new();
        for h in handles {
            for id in h.join().unwrap_or_default() {
                assert!(all.insert(id));
            }
        }
        assert_eq!(all.len(), 8_000);
    }

    #[test]
    fn test_token_epoch_is_the_high_half() {
        assert_eq!(Token::from_u64(0x0000_0005_0000_0001).epoch(), 5);
        assert_eq!(Token::from_u64(7).to_string(), "0000000000000007");
    }

    #[test]
    fn test_idempotency_key_bytes_differ_for_step_and_subtask() {
        let run = RunId([3; 16]);
        let a = IdempotencyKey::new(run, 1);
        let b = IdempotencyKey::new(run, 2);
        let c = a.subtask("x");
        assert_ne!(a.to_bytes(), b.to_bytes());
        assert_ne!(a.to_bytes(), c.to_bytes());
        assert_eq!(c.to_bytes().len(), 19);
        assert_eq!(c.subtask_name(), Some("x"));
        assert_eq!(c.run(), run);
    }
}
