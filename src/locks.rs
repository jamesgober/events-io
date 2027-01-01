//! The crate's locks: std's, and nothing else, except under
//! `--cfg events_io_lock_order` in a test build.
//!
//! There each lock notes, as it is taken, which other locks its thread
//! holds. Two threads can wait for each other for good only if one kind of
//! lock is taken under another somewhere, and the other way round, over any
//! number of steps, somewhere else. That is seen here from the orders
//! alone, before the lock is taken: the two places need not meet in time,
//! only each run once, in any test and on any thread.
//!
//! A kind is the line that makes the lock and the type it guards, so the
//! shards of every engine are one kind. Two locks of one kind may be held
//! together only in the order of their addresses, which for the shards is
//! that of their index. A thread that waits, for a condition variable or
//! for the ledger, may hold no other lock either than ones the thread it
//! waits for never takes; those waits are listed, not judged.
//!
//! A cycle ends the process with both places' backtraces. With
//! `EVENTS_IO_LOCK_ORDER_FILE` set, every order, wait and cycle is written
//! to that file instead, and the run goes on.
//!
//! Not seen: a lock inside another crate, a thread waited for by `join`,
//! and an order no test runs.

#[cfg(all(test, events_io_lock_order))]
pub(crate) use checked::{Condvar, Mutex, MutexGuard, RwLock, waits};
#[cfg(not(all(test, events_io_lock_order)))]
#[allow(unused_imports, reason = "a build without `remote` uses fewer")]
pub(crate) use std::sync::{Condvar, Mutex, MutexGuard, RwLock};

#[cfg(all(test, events_io_lock_order))]
mod checked {
    use std::{
        any::type_name,
        backtrace::Backtrace,
        cell::RefCell,
        collections::{HashMap, HashSet},
        fmt,
        io::Write,
        ops::{Deref, DerefMut},
        panic::Location,
        sync::{LockResult, PoisonError, TryLockError, TryLockResult, WaitTimeoutResult},
        time::Duration,
    };

    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    struct Kind(&'static str, u32, u32, &'static str);

    impl fmt::Display for Kind {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "[{}:{} {}]", self.0, self.1, self.3)
        }
    }

    thread_local! {
        /// The locks this thread holds, in the order it took them.
        static HELD: RefCell<Vec<(Kind, usize)>> = const { RefCell::new(Vec::new()) };
        /// The orders this thread has already noted.
        static SEEN: RefCell<HashSet<(Kind, Kind)>> = RefCell::new(HashSet::new());
    }

    /// Every order seen: the second kind was taken under the first, there.
    static ORDERS: std::sync::Mutex<Option<HashMap<Kind, HashMap<Kind, String>>>> =
        std::sync::Mutex::new(None);
    static WAITS: std::sync::Mutex<Option<HashSet<(String, Kind)>>> = std::sync::Mutex::new(None);

    fn note(text: &str) {
        if let Some(path) = std::env::var_os("EVENTS_IO_LOCK_ORDER_FILE") {
            let f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path);
            if let Ok(mut f) = f {
                let _ = f.write_all(format!("{text}\n").as_bytes());
            }
        }
    }

    fn wrong(text: &str) {
        note(text);
        if std::env::var_os("EVENTS_IO_LOCK_ORDER_FILE").is_none() {
            // Not `eprintln`, which a test captures.
            let _ = std::io::stderr().write_all(format!("{text}\n").as_bytes());
            std::process::abort();
        }
    }

    /// This crate's lines of the current backtrace.
    fn here() -> String {
        let all = Backtrace::force_capture().to_string();
        let lines: Vec<&str> = all.lines().collect();
        let mut out = String::new();
        for w in lines.windows(2) {
            let at = w[1].trim();
            if w[0].contains("events_io") && at.starts_with("at ") && !at.contains("locks.rs") {
                let name = w[0].split_once(": ").map_or(w[0], |(_, n)| n);
                out.push_str(&format!("\n      {name} {at}"));
            }
        }
        out
    }

    /// A way from `from` to `to` through the orders seen.
    fn way(
        orders: &HashMap<Kind, HashMap<Kind, String>>,
        from: Kind,
        to: Kind,
    ) -> Option<Vec<(Kind, Kind)>> {
        let mut back: HashMap<Kind, Kind> = HashMap::new();
        let mut next = vec![from];
        while let Some(k) = next.pop() {
            for n in orders.get(&k).into_iter().flat_map(HashMap::keys) {
                if *n == from || back.contains_key(n) {
                    continue;
                }
                back.insert(*n, k);
                if *n == to {
                    let mut at = to;
                    let mut out = Vec::new();
                    while at != from {
                        out.push((back[&at], at));
                        at = back[&at];
                    }
                    out.reverse();
                    return Some(out);
                }
                next.push(*n);
            }
        }
        None
    }

    /// The thread is about to take a lock of `kind` at `addr`.
    fn before(kind: Kind, addr: usize) {
        let held = HELD.try_with(|h| h.borrow().clone()).unwrap_or_default();
        for (k, a) in held {
            if k == kind {
                if a >= addr {
                    wrong(&format!(
                        "CYCLE {kind} taken under {}{}",
                        if a == addr {
                            "itself"
                        } else {
                            "a later one of its kind"
                        },
                        here()
                    ));
                }
                continue;
            }
            if !SEEN
                .try_with(|s| s.borrow_mut().insert((k, kind)))
                .unwrap_or(false)
            {
                continue;
            }
            let mut all = ORDERS.lock().unwrap_or_else(PoisonError::into_inner);
            let all = all.get_or_insert_default();
            if all.get(&k).is_some_and(|n| n.contains_key(&kind)) {
                continue;
            }
            let at = here();
            note(&format!("ORDER {k} -> {kind}{at}"));
            if let Some(way) = way(all, kind, k) {
                let mut text = format!("CYCLE {k} -> {kind}{at}");
                for (a, b) in way {
                    text.push_str(&format!("\n   and {a} -> {b}{}", all[&a][&b]));
                }
                wrong(&text);
            }
            all.entry(k).or_default().insert(kind, at);
        }
    }

    fn took(kind: Kind, addr: usize) {
        let _ = HELD.try_with(|h| h.borrow_mut().push((kind, addr)));
    }

    fn left(kind: Kind, addr: usize) {
        let _ = HELD.try_with(|h| {
            let mut h = h.borrow_mut();
            if let Some(i) = h.iter().rposition(|x| *x == (kind, addr)) {
                h.remove(i);
            }
        });
    }

    /// The thread is about to wait for `what`, which another thread does.
    pub(crate) fn waits(what: &str) {
        let held = HELD.try_with(|h| h.borrow().clone()).unwrap_or_default();
        for (k, _) in held {
            let mut all = WAITS.lock().unwrap_or_else(PoisonError::into_inner);
            if all.get_or_insert_default().insert((what.to_owned(), k)) {
                note(&format!("WAIT for {what} under {k}{}", here()));
            }
        }
    }

    fn relock<G, H>(r: LockResult<G>, f: impl FnOnce(G) -> H) -> LockResult<H> {
        match r {
            Ok(g) => Ok(f(g)),
            Err(p) => Err(PoisonError::new(f(p.into_inner()))),
        }
    }

    /// As [`relock`], for a try. It never waits, so it is no order of its
    /// own, but what it took is held.
    fn retry<G, H>(r: TryLockResult<G>, f: impl FnOnce(G) -> H) -> TryLockResult<H> {
        match r {
            Ok(g) => Ok(f(g)),
            Err(TryLockError::Poisoned(p)) => Err(PoisonError::new(f(p.into_inner())).into()),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
        }
    }

    pub(crate) struct Mutex<T: ?Sized> {
        at: &'static Location<'static>,
        inner: std::sync::Mutex<T>,
    }

    pub(crate) struct MutexGuard<'a, T: ?Sized> {
        kind: Kind,
        addr: usize,
        /// `None` only while a condition variable has it.
        inner: Option<std::sync::MutexGuard<'a, T>>,
    }

    impl<T> Mutex<T> {
        #[track_caller]
        pub(crate) const fn new(v: T) -> Self {
            Self {
                at: Location::caller(),
                inner: std::sync::Mutex::new(v),
            }
        }

        #[allow(dead_code, reason = "as std has it")]
        pub(crate) fn into_inner(self) -> LockResult<T> {
            self.inner.into_inner()
        }
    }

    impl<T: ?Sized> Mutex<T> {
        pub(crate) fn lock(&self) -> LockResult<MutexGuard<'_, T>> {
            let kind = Kind(
                self.at.file(),
                self.at.line(),
                self.at.column(),
                type_name::<T>(),
            );
            let addr = std::ptr::from_ref(&self.inner).addr();
            before(kind, addr);
            let r = self.inner.lock();
            took(kind, addr);
            relock(r, |g| MutexGuard {
                kind,
                addr,
                inner: Some(g),
            })
        }

        pub(crate) fn try_lock(&self) -> TryLockResult<MutexGuard<'_, T>> {
            let kind = Kind(
                self.at.file(),
                self.at.line(),
                self.at.column(),
                type_name::<T>(),
            );
            let addr = std::ptr::from_ref(&self.inner).addr();
            retry(self.inner.try_lock(), |g| {
                took(kind, addr);
                MutexGuard {
                    kind,
                    addr,
                    inner: Some(g),
                }
            })
        }

        #[allow(dead_code, reason = "as std has it")]
        pub(crate) fn get_mut(&mut self) -> LockResult<&mut T> {
            self.inner.get_mut()
        }
    }

    impl<T: Default> Default for Mutex<T> {
        #[track_caller]
        fn default() -> Self {
            Self::new(T::default())
        }
    }

    impl<T: ?Sized + fmt::Debug> fmt::Debug for Mutex<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.fmt(f)
        }
    }

    impl<T: ?Sized> Deref for MutexGuard<'_, T> {
        type Target = T;
        fn deref(&self) -> &T {
            self.inner.as_ref().unwrap()
        }
    }

    impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
        fn deref_mut(&mut self) -> &mut T {
            self.inner.as_mut().unwrap()
        }
    }

    impl<T: ?Sized + fmt::Debug> fmt::Debug for MutexGuard<'_, T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            (**self).fmt(f)
        }
    }

    impl<T: ?Sized> Drop for MutexGuard<'_, T> {
        fn drop(&mut self) {
            if self.inner.take().is_some() {
                left(self.kind, self.addr);
            }
        }
    }

    #[derive(Default, Debug)]
    pub(crate) struct Condvar(std::sync::Condvar);

    impl Condvar {
        pub(crate) const fn new() -> Self {
            Self(std::sync::Condvar::new())
        }

        pub(crate) fn notify_one(&self) {
            self.0.notify_one();
        }

        pub(crate) fn notify_all(&self) {
            self.0.notify_all();
        }

        /// The guard leaves the thread for the wait and comes back.
        fn through<'a, T, X>(
            mut g: MutexGuard<'a, T>,
            f: impl FnOnce(std::sync::MutexGuard<'a, T>) -> LockResult<X>,
        ) -> (Kind, usize, LockResult<X>) {
            let (kind, addr) = (g.kind, g.addr);
            let inner = g.inner.take().unwrap();
            left(kind, addr);
            waits(&format!("a change of {kind}"));
            before(kind, addr);
            let r = f(inner);
            took(kind, addr);
            (kind, addr, r)
        }

        pub(crate) fn wait<'a, T>(&self, g: MutexGuard<'a, T>) -> LockResult<MutexGuard<'a, T>> {
            let (kind, addr, r) = Self::through(g, |g| self.0.wait(g));
            relock(r, |g| MutexGuard {
                kind,
                addr,
                inner: Some(g),
            })
        }

        pub(crate) fn wait_timeout<'a, T>(
            &self,
            g: MutexGuard<'a, T>,
            d: Duration,
        ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResult)> {
            let (kind, addr, r) = Self::through(g, |g| self.0.wait_timeout(g, d));
            relock(r, |(g, t)| {
                (
                    MutexGuard {
                        kind,
                        addr,
                        inner: Some(g),
                    },
                    t,
                )
            })
        }

        pub(crate) fn wait_timeout_while<'a, T>(
            &self,
            g: MutexGuard<'a, T>,
            d: Duration,
            cond: impl FnMut(&mut T) -> bool,
        ) -> LockResult<(MutexGuard<'a, T>, WaitTimeoutResult)> {
            let (kind, addr, r) = Self::through(g, |g| self.0.wait_timeout_while(g, d, cond));
            relock(r, |(g, t)| {
                (
                    MutexGuard {
                        kind,
                        addr,
                        inner: Some(g),
                    },
                    t,
                )
            })
        }
    }

    /// Readers and writers are one kind: a reader under a reader waits for
    /// good once a writer waits between them.
    pub(crate) struct RwLock<T> {
        at: &'static Location<'static>,
        inner: std::sync::RwLock<T>,
    }

    pub(crate) struct Guard<G> {
        kind: Kind,
        addr: usize,
        inner: Option<G>,
    }

    impl<T> RwLock<T> {
        #[track_caller]
        pub(crate) const fn new(v: T) -> Self {
            Self {
                at: Location::caller(),
                inner: std::sync::RwLock::new(v),
            }
        }

        fn guard<'a, G>(
            &'a self,
            f: impl FnOnce(&'a std::sync::RwLock<T>) -> LockResult<G>,
        ) -> LockResult<Guard<G>> {
            let kind = Kind(
                self.at.file(),
                self.at.line(),
                self.at.column(),
                type_name::<T>(),
            );
            let addr = std::ptr::from_ref(&self.inner).addr();
            before(kind, addr);
            let r = f(&self.inner);
            took(kind, addr);
            relock(r, |g| Guard {
                kind,
                addr,
                inner: Some(g),
            })
        }

        fn tried<'a, G>(
            &'a self,
            f: impl FnOnce(&'a std::sync::RwLock<T>) -> TryLockResult<G>,
        ) -> TryLockResult<Guard<G>> {
            let kind = Kind(
                self.at.file(),
                self.at.line(),
                self.at.column(),
                type_name::<T>(),
            );
            let addr = std::ptr::from_ref(&self.inner).addr();
            retry(f(&self.inner), |g| {
                took(kind, addr);
                Guard {
                    kind,
                    addr,
                    inner: Some(g),
                }
            })
        }

        pub(crate) fn try_read(&self) -> TryLockResult<Guard<std::sync::RwLockReadGuard<'_, T>>> {
            self.tried(std::sync::RwLock::try_read)
        }

        pub(crate) fn try_write(&self) -> TryLockResult<Guard<std::sync::RwLockWriteGuard<'_, T>>> {
            self.tried(std::sync::RwLock::try_write)
        }

        pub(crate) fn read(&self) -> LockResult<Guard<std::sync::RwLockReadGuard<'_, T>>> {
            self.guard(std::sync::RwLock::read)
        }

        pub(crate) fn write(&self) -> LockResult<Guard<std::sync::RwLockWriteGuard<'_, T>>> {
            self.guard(std::sync::RwLock::write)
        }
    }

    impl<T: Default> Default for RwLock<T> {
        #[track_caller]
        fn default() -> Self {
            Self::new(T::default())
        }
    }

    impl<G: Deref> Deref for Guard<G> {
        type Target = G::Target;
        fn deref(&self) -> &G::Target {
            self.inner.as_ref().unwrap()
        }
    }

    impl<G: DerefMut> DerefMut for Guard<G> {
        fn deref_mut(&mut self) -> &mut G::Target {
            self.inner.as_mut().unwrap()
        }
    }

    impl<G> Drop for Guard<G> {
        fn drop(&mut self) {
            self.inner = None;
            left(self.kind, self.addr);
        }
    }
}

#[cfg(all(test, events_io_lock_order))]
mod tests {
    use std::process::{Command, Output};

    use super::Mutex;

    /// Set in the child: which orders it takes the two locks in.
    const ORDERS: &str = "EVENTS_IO_LOCK_ORDER_TEST";

    /// Takes the two locks, one after the other and never at once with
    /// another thread, so nothing can hang here.
    fn take(both_ways: bool) {
        let one = Mutex::new(1u8);
        let two = Mutex::new(2u16);
        {
            let _one = one.lock();
            let _two = two.lock();
        }
        if both_ways {
            let _two = two.lock();
            let _one = one.lock();
        }
    }

    fn child(orders: &str) -> std::io::Result<Output> {
        Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "locks::tests::test_two_locks_taken_both_ways_end_the_process",
            ])
            .env(ORDERS, orders)
            .env_remove("EVENTS_IO_LOCK_ORDER_FILE")
            .output()
    }

    /// The check itself works: a suite that passes under it means something.
    #[test]
    fn test_two_locks_taken_both_ways_end_the_process() -> std::io::Result<()> {
        if let Some(orders) = std::env::var_os(ORDERS) {
            take(orders == "both");
            return Ok(());
        }
        let ok = child("one")?;
        assert!(ok.status.success(), "{ok:?}");
        let ended = child("both")?;
        let said = String::from_utf8_lossy(&ended.stderr);
        assert!(!ended.status.success(), "it went on: {said}");
        assert!(said.contains("CYCLE"), "{said}");
        Ok(())
    }
}
