//! The database write step (FR-30): a `Write` value from the step before,
//! applied through the application's `Database` with the step's
//! idempotency key.

use crate::locks::Mutex;
use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    sync::PoisonError,
};

use super::ValueError;
use crate::{
    IdempotencyKey,
    engine::{Ctx, StepError},
    ledger::codec::{Reader, put_varint},
    pipeline::name_ok,
};

/// The format byte of an encoded [`Write`].
const WRITE_FORMAT: u8 = 1;
/// The longest row key a write may name.
pub const MAX_ROW_KEY: usize = 1024;
/// The most bytes a write may carry. The whole encoded write is a step's
/// output, which is capped at 64 KiB, so this is a little less.
pub const MAX_ROW_BYTES: usize = 62 * 1024;

/// What a [`Write`] does to its row.
///
/// # Examples
///
/// ```
/// use events_io::{Write, WriteOp};
/// assert_eq!(Write::delete("users", b"7").op(), WriteOp::Delete);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WriteOp {
    /// Adds the row; it is an error if the row exists.
    Insert,
    /// Adds the row or replaces it.
    Upsert,
    /// Removes the row, if it exists.
    Delete,
}

/// One row change for [`Step::db_write`](crate::Step::db_write): the
/// value a handler before it sets as its output, encoded.
///
/// The encoding is events-io's own (PLAN D-b): a format byte, the
/// operation, then the table, the row key and the bytes, each with its
/// length. [`Write::decode`] checks every limit before it allocates: a
/// table is a valid name (up to 128 bytes of ASCII letters, digits and
/// `_ . - : * #`), a row key is 1 to 1,024 bytes, the bytes are at most
/// 62 KiB, and a delete carries none.
///
/// # Examples
///
/// ```
/// use events_io::{Write, WriteOp};
///
/// let w = Write::upsert("users", b"42", b"{\"name\":\"Ada\"}");
/// let back = Write::decode(&w.encode())?;
/// assert_eq!(back, w);
/// assert_eq!((back.table(), back.key(), back.op()), ("users", &b"42"[..], WriteOp::Upsert));
/// # Ok::<(), events_io::ValueError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Write {
    op: WriteOp,
    table: String,
    key: Vec<u8>,
    bytes: Vec<u8>,
}

impl fmt::Debug for Write {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The row's bytes may hold personal data: their length only.
        f.debug_struct("Write")
            .field("op", &self.op)
            .field("table", &self.table)
            .field("key_len", &self.key.len())
            .field("bytes_len", &self.bytes.len())
            .finish()
    }
}

impl Write {
    /// A write that adds a row, and fails if the row exists.
    ///
    /// # Examples
    ///
    /// ```
    /// let w = events_io::Write::insert("orders", b"o-1", b"paid");
    /// assert_eq!(w.bytes(), b"paid");
    /// ```
    #[must_use]
    pub fn insert(table: &str, key: &[u8], bytes: &[u8]) -> Self {
        Self::new(WriteOp::Insert, table, key, bytes)
    }

    /// A write that adds a row or replaces it.
    ///
    /// # Examples
    ///
    /// ```
    /// let w = events_io::Write::upsert("orders", b"o-1", b"shipped");
    /// assert_eq!(w.table(), "orders");
    /// ```
    #[must_use]
    pub fn upsert(table: &str, key: &[u8], bytes: &[u8]) -> Self {
        Self::new(WriteOp::Upsert, table, key, bytes)
    }

    /// A write that removes a row, if it exists.
    ///
    /// # Examples
    ///
    /// ```
    /// let w = events_io::Write::delete("orders", b"o-1");
    /// assert!(w.bytes().is_empty());
    /// ```
    #[must_use]
    pub fn delete(table: &str, key: &[u8]) -> Self {
        Self::new(WriteOp::Delete, table, key, &[])
    }

    fn new(op: WriteOp, table: &str, key: &[u8], bytes: &[u8]) -> Self {
        Self {
            op,
            table: table.to_owned(),
            key: key.to_vec(),
            bytes: bytes.to_vec(),
        }
    }

    /// What the write does.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{Write, WriteOp};
    /// assert_eq!(Write::insert("t", b"k", b"").op(), WriteOp::Insert);
    /// ```
    #[must_use]
    pub const fn op(&self) -> WriteOp {
        self.op
    }

    /// The table.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Write::delete("users", b"7").table(), "users");
    /// ```
    #[must_use]
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The row key.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Write::delete("users", b"7").key(), b"7");
    /// ```
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// The row's new bytes (empty for a delete).
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Write::upsert("t", b"k", b"v").bytes(), b"v");
    /// ```
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Encodes the write, for a handler to set as its output.
    /// [`Write::decode`] checks the limits; a write over them fails the
    /// step that reads it, for good.
    ///
    /// # Examples
    ///
    /// ```
    /// let bytes = events_io::Write::delete("users", b"7").encode();
    /// assert_eq!(bytes[0], 1);
    /// ```
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.table.len() + self.key.len() + self.bytes.len());
        out.push(WRITE_FORMAT);
        out.push(match self.op {
            WriteOp::Insert => 0,
            WriteOp::Upsert => 1,
            WriteOp::Delete => 2,
        });
        for field in [self.table.as_bytes(), &self.key, &self.bytes] {
            put_varint(&mut out, field.len() as u64);
            out.extend_from_slice(field);
        }
        out
    }

    /// Decodes a write. Every byte is treated as hostile.
    ///
    /// # Errors
    ///
    /// [`ValueError`] when the bytes break the format or a limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Write;
    /// let w = Write::insert("t", b"k", b"v");
    /// assert_eq!(Write::decode(&w.encode())?, w);
    /// assert!(Write::decode(b"\x01\x02\x01t\x00\x00").is_err()); // an empty row key
    /// # Ok::<(), events_io::ValueError>(())
    /// ```
    pub fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
        let mut r = Reader::new(bytes);
        if r.u8()? != WRITE_FORMAT {
            return Err(ValueError::new(
                0,
                "not a write in a version this release reads",
            ));
        }
        let op = match r.u8()? {
            0 => WriteOp::Insert,
            1 => WriteOp::Upsert,
            2 => WriteOp::Delete,
            _ => return Err(ValueError::new(1, "unknown operation")),
        };
        let table = r.str(
            crate::pipeline::NAME_MAX,
            "a table name is at most 128 bytes",
        )?;
        if !name_ok(table) {
            return Err(ValueError::new(
                2,
                "a table name is ASCII letters, digits and _ . - : * #",
            ));
        }
        let key = r.bytes(MAX_ROW_KEY, "a row key is at most 1,024 bytes")?;
        if key.is_empty() {
            return Err(ValueError::new(2, "a row key is not empty"));
        }
        let row = r.bytes(MAX_ROW_BYTES, "a row's bytes are at most 62 KiB")?;
        if op == WriteOp::Delete && !row.is_empty() {
            return Err(ValueError::new(2, "a delete carries no bytes"));
        }
        if !r.is_empty() {
            return r.err("bytes after the write").map_err(Into::into);
        }
        Ok(Self::new(op, table, key, row))
    }
}

/// What [`Database::apply`] did.
///
/// # Examples
///
/// ```
/// use events_io::{Applied, Database, IdempotencyKey, MemoryDatabase, RunId, Write};
/// let db = MemoryDatabase::new();
/// let key = IdempotencyKey::new(RunId::from_bytes([1; 16]), 0);
/// let w = Write::insert("t", b"k", b"v");
/// assert_eq!(db.apply(&w, &key), Ok(Applied::New));
/// assert_eq!(db.apply(&w, &key), Ok(Applied::Already));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Applied {
    /// The write was applied now.
    New,
    /// A write with this idempotency key was applied before; nothing
    /// changed now.
    Already,
}

/// Why [`Database::apply`] did not apply a write. The step that asked
/// retries, fails for good, or (at most once) ends as an unknown effect.
///
/// # Examples
///
/// ```
/// use events_io::DbError;
/// let e = DbError::Temporary("the pool is exhausted".into());
/// assert!(e.to_string().contains("pool"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DbError {
    /// It may work later (a lost connection before the write was sent, a
    /// lock timeout): the step retries.
    Temporary(String),
    /// It will never work (a constraint, a missing table): the step fails
    /// for good.
    Permanent(String),
    /// The write was sent and no answer came: it may or may not have been
    /// applied. A retry for an at-least-once step, which a key-honouring
    /// database answers with [`Applied::Already`]; the end of an
    /// at-most-once one.
    Unknown(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Temporary(r) => write!(f, "temporary database error: {r}"),
            Self::Permanent(r) => write!(f, "database error: {r}"),
            Self::Unknown(r) => write!(f, "database outcome unknown: {r}"),
        }
    }
}

impl std::error::Error for DbError {}

/// Where [`Step::db_write`](crate::Step::db_write) applies its writes: a
/// tier 3 seam, set with [`Builder::database`](crate::Builder::database).
///
/// `apply` must honour the idempotency key: a key applied before is
/// answered with [`Applied::Already`] and changes nothing, so a step that
/// runs again after a crash writes once (C-2). Store the key with the row,
/// in the same transaction. It may be called from several workers at once.
///
/// # Examples
///
/// ```
/// use events_io::{Applied, Database, DbError, IdempotencyKey, Write};
/// use std::{collections::HashSet, sync::Mutex};
///
/// /// Logs writes, once per key.
/// struct Log(Mutex<(HashSet<IdempotencyKey>, Vec<String>)>);
///
/// impl Database for Log {
///     fn apply(&self, write: &Write, key: &IdempotencyKey) -> Result<Applied, DbError> {
///         let mut log = self.0.lock().map_err(|_| DbError::Temporary("poisoned".into()))?;
///         if !log.0.insert(key.clone()) {
///             return Ok(Applied::Already);
///         }
///         log.1.push(write.table().to_owned());
///         Ok(Applied::New)
///     }
/// }
///
/// let engine = events_io::Engine::builder()
///     .inline()
///     .database(Log(Mutex::default()))
///     .build()?;
/// # Ok::<(), events_io::OpenError>(())
/// ```
pub trait Database: Send + Sync + 'static {
    /// Applies `write` once for `key`.
    ///
    /// # Errors
    ///
    /// [`DbError`]: temporary, permanent, or unknown.
    fn apply(&self, write: &Write, key: &IdempotencyKey) -> Result<Applied, DbError>;
}

/// A [`Database`] in memory that honours keys: for tests, and as the
/// reference for what the seam must do.
///
/// # Examples
///
/// ```
/// use events_io::{Engine, MemoryDatabase, Pipeline, Step, Write};
/// use std::sync::Arc;
///
/// let db = Arc::new(MemoryDatabase::new());
/// let engine = Engine::builder().inline().database(Arc::clone(&db)).build()?;
/// engine.handler("build", |ctx| {
///     ctx.set_output(&Write::upsert("users", b"42", ctx.input()).encode())?;
///     Ok(())
/// })?;
/// engine.pipeline(
///     Pipeline::new("signup")
///         .on("user.signed_up")
///         .step(Step::new("build"))
///         .step(Step::db_write("save").input("build")),
/// )?;
/// engine.emit("user.signed_up", b"Ada")?;
/// engine.run_until_idle()?;
/// assert_eq!(db.get("users", b"42").as_deref(), Some(&b"Ada"[..]));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Default)]
pub struct MemoryDatabase {
    inner: Mutex<Memory>,
}

#[derive(Debug, Default)]
struct Memory {
    tables: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>>,
    keys: HashSet<IdempotencyKey>,
}

impl MemoryDatabase {
    /// An empty database.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::MemoryDatabase::new().applied(), 0);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> crate::locks::MutexGuard<'_, Memory> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A row's bytes, if it exists.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::MemoryDatabase::new().get("t", b"k"), None);
    /// ```
    #[must_use]
    pub fn get(&self, table: &str, key: &[u8]) -> Option<Vec<u8>> {
        self.lock().tables.get(table)?.get(key).cloned()
    }

    /// How many rows a table has.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::MemoryDatabase::new().rows("t"), 0);
    /// ```
    #[must_use]
    pub fn rows(&self, table: &str) -> usize {
        self.lock().tables.get(table).map_or(0, BTreeMap::len)
    }

    /// How many idempotency keys have been applied.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::MemoryDatabase::new().applied(), 0);
    /// ```
    #[must_use]
    pub fn applied(&self) -> usize {
        self.lock().keys.len()
    }
}

impl Database for MemoryDatabase {
    fn apply(&self, write: &Write, key: &IdempotencyKey) -> Result<Applied, DbError> {
        let mut m = self.lock();
        if m.keys.contains(key) {
            return Ok(Applied::Already);
        }
        if !m.tables.contains_key(&write.table) {
            m.tables.insert(write.table.clone(), BTreeMap::new());
        }
        let Some(table) = m.tables.get_mut(&write.table) else {
            return Err(DbError::Temporary("the table vanished".into()));
        };
        match write.op {
            WriteOp::Insert if table.contains_key(&write.key) => {
                return Err(DbError::Permanent(format!(
                    "a row with this key is already in table {:?}",
                    write.table
                )));
            }
            WriteOp::Insert | WriteOp::Upsert => {
                table.insert(write.key.clone(), write.bytes.clone());
            }
            WriteOp::Delete => {
                table.remove(&write.key);
            }
        }
        m.keys.insert(key.clone());
        Ok(Applied::New)
    }
}

impl<D: Database> Database for std::sync::Arc<D> {
    fn apply(&self, write: &Write, key: &IdempotencyKey) -> Result<Applied, DbError> {
        (**self).apply(write, key)
    }
}

/// The handler a `db_write` step runs: decodes its input as a [`Write`] and
/// applies it with the step's key. Its output is `new` or `already`.
pub(crate) fn handler(
    db: std::sync::Arc<dyn Database>,
) -> impl Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static {
    move |ctx| {
        let write = Write::decode(ctx.input())
            .map_err(|e| StepError::permanent(format!("the input is not a write: {e}")))?;
        let applied = db
            .apply(&write, ctx.idempotency_key())
            .map_err(|e| match e {
                DbError::Temporary(r) => StepError::retry(r),
                DbError::Permanent(r) => StepError::permanent(r),
                DbError::Unknown(r) => StepError::unknown(r),
            })?;
        ctx.set_output(match applied {
            Applied::New => b"new",
            Applied::Already => b"already",
        })?;
        Ok(())
    }
}

/// The fuzz check: decoding never panics, and whatever decodes encodes back
/// to the same bytes.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    if let Ok(w) = Write::decode(data)
        && w.encode() != data
    {
        return Err("a decoded write does not encode back to the same bytes".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RunId;

    fn key(step: u16) -> IdempotencyKey {
        IdempotencyKey::new(RunId::from_bytes([7; 16]), step)
    }

    #[test]
    fn test_writes_round_trip_at_their_limits() -> Result<(), ValueError> {
        let table = "t".repeat(crate::pipeline::NAME_MAX);
        let row_key = vec![0xff; MAX_ROW_KEY];
        let bytes = vec![0; MAX_ROW_BYTES];
        for w in [
            Write::insert("users", b"1", b""),
            Write::upsert(&table, &row_key, &bytes),
            Write::delete("a.b-c:d", b"\x00"),
        ] {
            let enc = w.encode();
            assert_eq!(Write::decode(&enc)?, w);
            assert_eq!(fuzz_check(&enc), Ok(()));
        }
        // The largest write fits a step's output.
        assert!(Write::upsert(&table, &row_key, &bytes).encode().len() <= crate::MAX_OUTPUT);
        Ok(())
    }

    #[test]
    fn test_decode_refuses_what_breaks_the_format_or_a_limit() {
        let ok = Write::upsert("t", b"k", b"v").encode();
        let mut cases: Vec<(Vec<u8>, &str)> = vec![
            (vec![], "ends"),
            (vec![2, 0], "version"),
            (vec![1, 3, 1, b't', 1, b'k', 0], "operation"),
            (vec![1, 0, 0, 1, b'k', 0], "table name"),
            (vec![1, 0, 1, b' ', 1, b'k', 0], "table name"),
            (vec![1, 0, 1, b't', 0, 0], "row key"),
            (vec![1, 2, 1, b't', 1, b'k', 1, b'v'], "delete"),
            ([&ok[..], &[0]].concat(), "after"),
            (ok[..ok.len() - 1].to_vec(), "ends"),
        ];
        let mut long_key = vec![1, 0, 1, b't'];
        put_varint(&mut long_key, (MAX_ROW_KEY + 1) as u64);
        cases.push((long_key, "1,024"));
        let mut long_row = vec![1, 1, 1, b't', 1, b'k'];
        put_varint(&mut long_row, (MAX_ROW_BYTES + 1) as u64);
        cases.push((long_row, "62 KiB"));
        // A hostile length costs nothing.
        cases.push((
            vec![1, 1, 1, b't', 1, b'k', 0xff, 0xff, 0xff, 0xff, 0x0f],
            "62 KiB",
        ));
        for (bytes, want) in cases {
            match Write::decode(&bytes) {
                Ok(w) => panic!("{bytes:?} decoded as {w:?}"),
                Err(e) => assert!(e.to_string().contains(want), "{bytes:?}: {e}"),
            }
            assert_eq!(fuzz_check(&bytes), Ok(()));
        }
    }

    #[test]
    fn test_the_debug_output_hides_the_row() {
        let shown = format!(
            "{:?}",
            Write::upsert("users", b"secret-key", b"secret-bytes")
        );
        assert!(!shown.contains("secret"), "{shown}");
        assert!(shown.contains("users"));
    }

    #[test]
    fn test_memory_database_honours_keys_and_each_operation() {
        let db = MemoryDatabase::new();
        assert_eq!(
            db.apply(&Write::insert("t", b"a", b"1"), &key(0)),
            Ok(Applied::New)
        );
        // The same key changes nothing, whatever the write says.
        assert_eq!(
            db.apply(&Write::upsert("t", b"a", b"2"), &key(0)),
            Ok(Applied::Already)
        );
        assert_eq!(db.get("t", b"a").as_deref(), Some(&b"1"[..]));
        // A second insert of the row under a new key is refused.
        assert!(matches!(
            db.apply(&Write::insert("t", b"a", b"3"), &key(1)),
            Err(DbError::Permanent(_))
        ));
        assert_eq!(
            db.apply(&Write::upsert("t", b"a", b"4"), &key(2)),
            Ok(Applied::New)
        );
        assert_eq!(db.get("t", b"a").as_deref(), Some(&b"4"[..]));
        assert_eq!(
            db.apply(&Write::delete("t", b"a"), &key(3)),
            Ok(Applied::New)
        );
        assert_eq!(
            db.apply(&Write::delete("t", b"a"), &key(4)),
            Ok(Applied::New)
        );
        assert_eq!((db.rows("t"), db.applied()), (0, 4));
    }

    #[test]
    fn test_db_errors_name_their_kind() {
        assert!(
            DbError::Permanent("x".into())
                .to_string()
                .starts_with("database error")
        );
        assert!(DbError::Unknown("x".into()).to_string().contains("unknown"));
    }
}
