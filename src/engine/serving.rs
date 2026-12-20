//! Remote workers on the engine's side (PLAN-0.6 item 5, D-072): which
//! connections serve which handlers, the tasks waiting for one of them to
//! have room, and the lease of every task out on a link.
//!
//! A task out on a link is held while its worker shows it is alive: its
//! heartbeats, checkpoints and sub-tasks renew the lease. A lease that lapses
//! is no longer held, so the monitor's health check finds the step running
//! with nobody holding it and fences it (`Lost`), and it is dispatched again
//! with a new token and the same idempotency key. A lease belongs to its
//! token and secret, not to the connection that took it: a worker that
//! reconnects in time keeps its tasks, and they move to the connection its
//! next message arrives on.
//!
//! The table has its own lock and never calls into the engine while holding
//! it, so it is never held together with a shard lock.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

use super::{ctx::Task, lock};

/// Where a serving connection's tasks go.
pub(crate) trait TaskSink: Send + Sync {
    /// Queues an encoded frame for the connection; `false` when it is gone.
    fn push(&self, frame: Vec<u8>) -> bool;
}

/// A serving connection, as the table knows it.
pub(crate) type ServerId = u64;

/// The serving table.
#[derive(Default)]
pub(crate) struct Serving {
    table: Mutex<Table>,
}

#[derive(Default)]
struct Table {
    next: ServerId,
    /// Counts placements, so ties go to the connection used least recently.
    placed: u64,
    servers: HashMap<ServerId, Server>,
    /// Tasks for a handler whose connections are all full.
    waiting: HashMap<Arc<str>, VecDeque<Arc<Task>>>,
    leases: HashMap<u64, Lease>,
}

struct Server {
    key_id: u32,
    capacity: u32,
    held: u32,
    handlers: Vec<Arc<str>>,
    sink: Arc<dyn TaskSink>,
    /// The pipeline versions this connection has been sent.
    specs: HashSet<(Arc<str>, u32)>,
    used: u64,
    open: bool,
}

/// A task out on a link.
pub(crate) struct Lease {
    pub(crate) task: Arc<Task>,
    pub(crate) secret: u64,
    pub(crate) server: ServerId,
    /// The longest the worker may stay silent, in milliseconds.
    pub(crate) silence_ms: u64,
    /// The engine's monotonic clock when the task was sent.
    pub(crate) sent: u64,
    /// When the lease lapses unless renewed.
    pub(crate) until: u64,
    /// The step's timeout, in milliseconds.
    pub(crate) timeout_ms: u64,
    /// Its result was recorded: kept until `until`, so a resend after a lost
    /// answer is told so.
    pub(crate) settled: bool,
}

/// A task given to a connection: send `task` to `sink`, with its pipeline's
/// definition if `with_spec`.
pub(crate) struct Placed {
    pub(crate) sink: Arc<dyn TaskSink>,
    pub(crate) task: Arc<Task>,
    pub(crate) secret: u64,
    pub(crate) silence_ms: u64,
    pub(crate) with_spec: bool,
}

/// What a message about a task found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found<T> {
    /// The task is out on a link under this secret.
    Held(T),
    /// No lease has this token: the step was fenced, finished, or the engine
    /// restarted since the task was sent.
    Unknown,
    /// Its result was recorded a moment ago (a resend after a lost answer).
    Settled,
    /// A lease has this token but not this secret (T-5): the sender is not
    /// the worker the task was given to.
    Forged { key_id: u32 },
}

/// How a step's limits read for a task: the heartbeat window and the
/// step's timeout, both in milliseconds.
pub(crate) type Limits = (u64, u64);

impl Serving {
    /// Registers a connection that serves `handlers`, up to `capacity` tasks
    /// at once.
    pub(crate) fn open(
        &self,
        key_id: u32,
        capacity: u32,
        handlers: &[&str],
        sink: Arc<dyn TaskSink>,
    ) -> ServerId {
        let mut t = lock(&self.table);
        t.next += 1;
        let id = t.next;
        t.servers.insert(
            id,
            Server {
                key_id,
                capacity: capacity.max(1),
                held: 0,
                handlers: handlers.iter().map(|h| Arc::from(*h)).collect(),
                sink,
                specs: HashSet::new(),
                used: 0,
                open: true,
            },
        );
        id
    }

    /// The connection `id` closed. Its tasks keep their leases until they
    /// lapse or move to the worker's next connection. Returns the handlers
    /// no open connection serves any more.
    pub(crate) fn close(&self, id: ServerId) -> Vec<Arc<str>> {
        let mut t = lock(&self.table);
        let Some(s) = t.servers.get_mut(&id) else {
            return Vec::new();
        };
        s.open = false;
        let handlers = s.handlers.clone();
        if s.held == 0 {
            t.servers.remove(&id);
        }
        handlers.into_iter().filter(|h| !t.serves(h)).collect()
    }

    /// Whether an open connection serves `handler`.
    pub(crate) fn serves(&self, handler: &str) -> bool {
        lock(&self.table).serves(handler)
    }

    /// Gives `task` (whose step's handler is `handler`) to the connection
    /// with the most room, or queues it until one has room. `secret` is the
    /// task's fresh lease secret; `limits` its step's heartbeat window and
    /// timeout; `now` the engine's monotonic clock.
    pub(crate) fn place(
        &self,
        handler: &Arc<str>,
        task: Arc<Task>,
        secret: u64,
        limits: Limits,
        now: u64,
    ) -> Option<Placed> {
        let mut t = lock(&self.table);
        match t.roomiest(handler) {
            Some(id) => Some(t.give(id, task, secret, limits, now)),
            None => {
                t.waiting
                    .entry(Arc::clone(handler))
                    .or_default()
                    .push_back(task);
                None
            }
        }
    }

    /// Gives waiting tasks to connections that have room, with a fresh
    /// secret from `secret` and limits from `limits` for each. Stops when no
    /// secret can be drawn.
    pub(crate) fn pump(
        &self,
        now: u64,
        mut secret: impl FnMut() -> Option<u64>,
        limits: impl Fn(&Task) -> Limits,
    ) -> Vec<Placed> {
        let mut t = lock(&self.table);
        let mut out = Vec::new();
        let handlers: Vec<Arc<str>> = t.waiting.keys().cloned().collect();
        for h in handlers {
            while let Some(id) = t.roomiest(&h) {
                if t.waiting.get(&h).is_none_or(VecDeque::is_empty) {
                    break;
                }
                let Some(sec) = secret() else {
                    return out;
                };
                let Some(task) = t.waiting.get_mut(&h).and_then(VecDeque::pop_front) else {
                    break;
                };
                let l = limits(&task);
                out.push(t.give(id, task, sec, l, now));
            }
            if t.waiting.get(&h).is_some_and(VecDeque::is_empty) {
                t.waiting.remove(&h);
            }
        }
        out
    }

    /// Looks a task message up: the task, if `secret` is its lease's. A
    /// message from another connection of the same worker moves the lease
    /// there.
    pub(crate) fn find(&self, token: u64, secret: u64, from: ServerId) -> Found<Arc<Task>> {
        let mut t = lock(&self.table);
        let Some(l) = t.leases.get(&token) else {
            return Found::Unknown;
        };
        if l.secret != secret {
            let key_id = t.servers.get(&from).map_or(0, |s| s.key_id);
            return Found::Forged { key_id };
        }
        if l.settled {
            return Found::Settled;
        }
        let task = Arc::clone(&l.task);
        let old = l.server;
        if old != from && t.servers.get(&from).is_some_and(|s| s.open) {
            t.moved(token, old, from);
        }
        Found::Held(task)
    }

    /// Renews a lease: a heartbeat, a checkpoint or a sub-task from its
    /// worker.
    pub(crate) fn renew(&self, token: u64, secret: u64, from: ServerId, now: u64) -> Found<()> {
        let found = self.find(token, secret, from);
        if let Found::Held(_) = found {
            if let Some(l) = lock(&self.table).leases.get_mut(&token) {
                l.until = now.saturating_add(l.silence_ms);
            }
            return Found::Held(());
        }
        match found {
            Found::Forged { key_id } => Found::Forged { key_id },
            Found::Settled => Found::Settled,
            _ => Found::Unknown,
        }
    }

    /// Its result was recorded: frees its connection's room and keeps the
    /// lease for one more heartbeat window, so a resend of the result is told
    /// it was recorded.
    pub(crate) fn settle(&self, token: u64, now: u64) {
        let mut t = lock(&self.table);
        let Some(l) = t.leases.get_mut(&token) else {
            return;
        };
        if l.settled {
            return;
        }
        l.settled = true;
        l.until = now.saturating_add(l.silence_ms);
        let server = l.server;
        t.free(server);
    }

    /// Ends the lease of `token` (its step was fenced, or settled by another
    /// attempt) and frees its connection's room. Returns whether there was
    /// one.
    pub(crate) fn release(&self, token: u64) -> bool {
        let mut t = lock(&self.table);
        let Some(l) = t.leases.remove(&token) else {
            return false;
        };
        if !l.settled {
            t.free(l.server);
        }
        true
    }

    /// The tokens out on links whose leases have not lapsed, the tokens
    /// waiting for room, and the tasks past their step's timeout. Forgets
    /// settled leases whose window is over.
    pub(crate) fn health(&self, now: u64) -> (HashSet<u64>, HashSet<u64>, Vec<Arc<Task>>) {
        let mut t = lock(&self.table);
        t.leases.retain(|_, l| !(l.settled && l.until <= now));
        let held = t
            .leases
            .iter()
            .filter(|(_, l)| !l.settled && l.until > now)
            .map(|(k, _)| *k)
            .collect();
        let waiting = t
            .waiting
            .values()
            .flatten()
            .map(|task| task.token.get())
            .collect();
        let late = t
            .leases
            .values()
            .filter(|l| !l.settled && now.saturating_sub(l.sent) > l.timeout_ms)
            .map(|l| Arc::clone(&l.task))
            .collect();
        (held, waiting, late)
    }

    /// The tokens a connection holds (for a test, or a probe).
    /// The task out on a link under `token`, for the tests.
    #[cfg(test)]
    pub(crate) fn task(&self, token: u64) -> Option<Arc<Task>> {
        let t = lock(&self.table);
        t.leases.get(&token).map(|l| Arc::clone(&l.task))
    }

    #[cfg(test)]
    pub(crate) fn held_by(&self, id: ServerId) -> Vec<u64> {
        let t = lock(&self.table);
        let mut v: Vec<u64> = t
            .leases
            .iter()
            .filter(|(_, l)| l.server == id && !l.settled)
            .map(|(k, _)| *k)
            .collect();
        v.sort_unstable();
        v
    }

    /// Takes every waiting task, for the engine stopping: they stay recorded
    /// as started and resume at the next open.
    pub(crate) fn drain(&self) {
        let mut t = lock(&self.table);
        t.waiting.clear();
    }
}

impl Table {
    fn serves(&self, handler: &str) -> bool {
        self.servers
            .values()
            .any(|s| s.open && s.handlers.iter().any(|h| &**h == handler))
    }

    /// The open connection serving `handler` with the most room; ties go to
    /// the one used least recently.
    fn roomiest(&self, handler: &str) -> Option<ServerId> {
        self.servers
            .iter()
            .filter(|(_, s)| {
                s.open && s.held < s.capacity && s.handlers.iter().any(|h| &**h == handler)
            })
            .max_by_key(|(_, s)| (s.capacity - s.held, std::cmp::Reverse(s.used)))
            .map(|(id, _)| *id)
    }

    fn give(
        &mut self,
        id: ServerId,
        task: Arc<Task>,
        secret: u64,
        limits: Limits,
        now: u64,
    ) -> Placed {
        self.placed += 1;
        let placed = self.placed;
        let (silence_ms, timeout_ms) = limits;
        let version = (Arc::clone(&task.spec.name), task.version);
        let (sink, with_spec) = match self.servers.get_mut(&id) {
            Some(s) => {
                s.held += 1;
                s.used = placed;
                (Arc::clone(&s.sink), s.specs.insert(version))
            }
            // Chosen under this lock: always there.
            None => (Arc::new(Gone) as Arc<dyn TaskSink>, true),
        };
        self.leases.insert(
            task.token.get(),
            Lease {
                task: Arc::clone(&task),
                secret,
                server: id,
                silence_ms,
                sent: now,
                until: now.saturating_add(silence_ms),
                timeout_ms,
                settled: false,
            },
        );
        Placed {
            sink,
            task,
            secret,
            silence_ms,
            with_spec,
        }
    }

    fn free(&mut self, id: ServerId) {
        if let Some(s) = self.servers.get_mut(&id) {
            s.held = s.held.saturating_sub(1);
            if !s.open && s.held == 0 {
                self.servers.remove(&id);
            }
        }
    }

    fn moved(&mut self, token: u64, from: ServerId, to: ServerId) {
        if let Some(l) = self.leases.get_mut(&token) {
            l.server = to;
        }
        self.free(from);
        if let Some(s) = self.servers.get_mut(&to) {
            s.held += 1;
        }
    }
}

/// A sink for a connection that is gone.
struct Gone;

impl TaskSink for Gone {
    fn push(&self, _frame: Vec<u8>) -> bool {
        false
    }
}

/// The handlers the engine's link keys may serve.
#[derive(Debug)]
pub(crate) enum Servable {
    /// No key may serve (or the engine does not listen).
    None,
    /// A key may serve any handler.
    Any,
    /// Only these.
    Only(HashSet<Box<str>>),
}

impl Servable {
    /// What the keys of an engine that listens (if it does) may serve.
    pub(crate) fn of(listens: bool, keys: &[Arc<crate::remote::keys::PeerKey>]) -> Self {
        use crate::remote::keys::Rights;
        if !listens {
            return Self::None;
        }
        let mut only = HashSet::new();
        for k in keys.iter().filter(|k| k.allowed().contains(Rights::SERVE)) {
            match k.handlers() {
                None => return Self::Any,
                Some(names) => only.extend(names.iter().cloned()),
            }
        }
        if only.is_empty() {
            Self::None
        } else {
            Self::Only(only)
        }
    }

    pub(crate) fn allows(&self, name: &str) -> bool {
        match self {
            Self::None => false,
            Self::Any => true,
            Self::Only(names) => names.contains(name),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::{
        IdempotencyKey, Pipeline, Policy, RunId, Step,
        core::Event,
        id::{EventId, Token},
    };

    type R = Result<(), Box<dyn std::error::Error>>;

    /// A connection's queue of frames.
    #[derive(Default)]
    struct Frames {
        got: Mutex<Vec<Vec<u8>>>,
        gone: bool,
    }

    impl TaskSink for Frames {
        fn push(&self, frame: Vec<u8>) -> bool {
            if self.gone {
                return false;
            }
            self.got
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(frame);
            true
        }
    }

    fn task(n: u64) -> Result<Arc<Task>, Box<dyn std::error::Error>> {
        let all = |_: &str| true;
        let spec =
            Pipeline::new("p")
                .on("x")
                .step(Step::new("h"))
                .resolve(&Policy::new(), &all, &all)?;
        let run = RunId::from_bytes([u8::try_from(n % 250)?; 16]);
        Ok(Arc::new(Task {
            run,
            step: 0,
            token: Token::from_u64(n),
            attempt: 1,
            spec: Arc::new(spec),
            version: 1,
            event: Arc::new(Event {
                id: EventId::from_bytes([1; 16]),
                at_ms: 5,
                topic: "x".into(),
                key: None,
                headers: Vec::new().into(),
                payload: b"pay".to_vec().into(),
            }),
            input: b"pay".to_vec().into(),
            outputs: Vec::new(),
            key: IdempotencyKey::new(run, 0),
            handler: Arc::new(|_| Ok(())),
            check: None,
            resume: None,
            subtasks: Vec::new(),
        }))
    }

    fn handler() -> Arc<str> {
        Arc::from("h")
    }

    const LIMITS: Limits = (100, 1000);

    #[test]
    fn test_a_task_goes_to_the_connection_with_most_room_and_waits_when_all_are_full() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], Arc::new(Frames::default()));
        let b = s.open(2, 2, &["h"], Arc::new(Frames::default()));
        // b has more room, then each has one left: the one used least
        // recently (a), then b.
        let first = s.place(&handler(), task(1)?, 11, LIMITS, 0);
        assert!(first.as_ref().is_some_and(|p| p.with_spec));
        let second = s.place(&handler(), task(2)?, 12, LIMITS, 0);
        let third = s.place(&handler(), task(3)?, 13, LIMITS, 0);
        assert!(first.is_some() && second.is_some() && third.is_some());
        assert_eq!(s.held_by(b), vec![1, 3]);
        assert_eq!(s.held_by(a), vec![2]);
        // Everyone is full: the fourth waits, and is counted as waiting.
        assert!(s.place(&handler(), task(4)?, 14, LIMITS, 0).is_none());
        let (held, waiting, _) = s.health(1);
        assert_eq!(held.len(), 3);
        assert_eq!(waiting, HashSet::from([4]));
        // A settled result frees its room, and the pump hands the waiting
        // task over with a fresh secret.
        s.settle(2, 1);
        let placed = s.pump(1, || Some(99), |_| LIMITS);
        assert_eq!(placed.len(), 1);
        assert_eq!((placed[0].task.token.get(), placed[0].secret), (4, 99));
        assert_eq!(s.held_by(a), vec![4]);
        Ok(())
    }

    #[test]
    fn test_a_spec_is_sent_once_per_connection_and_version() -> R {
        let s = Serving::default();
        s.open(1, 4, &["h"], Arc::new(Frames::default()));
        let with = |n| -> Result<bool, Box<dyn std::error::Error>> {
            Ok(s.place(&handler(), task(n)?, n, LIMITS, 0)
                .ok_or("not placed")?
                .with_spec)
        };
        assert!(with(1)?);
        assert!(!with(2)?);
        Ok(())
    }

    #[test]
    fn test_a_lease_is_held_while_renewed_and_lapses_without() -> R {
        let s = Serving::default();
        let a = s.open(1, 4, &["h"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, (100, 10_000), 0);
        assert!(s.health(99).0.contains(&1));
        assert_eq!(s.renew(1, 11, a, 90), Found::Held(()));
        assert!(s.health(150).0.contains(&1));
        assert!(!s.health(190).0.contains(&1), "a lease not renewed lapses");
        Ok(())
    }

    #[test]
    fn test_a_wrong_secret_is_forged_and_an_unknown_token_unknown() -> R {
        let s = Serving::default();
        let a = s.open(7, 4, &["h"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        assert!(matches!(s.find(1, 12, a), Found::Forged { key_id: 7 }));
        assert_eq!(s.renew(1, 12, a, 5), Found::Forged { key_id: 7 });
        assert!(matches!(s.find(2, 11, a), Found::Unknown));
        assert!(matches!(s.find(1, 11, a), Found::Held(_)));
        Ok(())
    }

    #[test]
    fn test_a_lease_moves_to_the_workers_next_connection_and_keeps_its_room() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        // The connection drops: its lease stays, and nobody serves "h".
        assert_eq!(s.close(a), vec![handler()]);
        assert!(!s.serves("h"));
        assert!(s.health(1).0.contains(&1));
        // The worker reconnects; its heartbeat moves the lease, which then
        // fills the new connection's room.
        let b = s.open(1, 1, &["h"], Arc::new(Frames::default()));
        assert_eq!(s.renew(1, 11, b, 2), Found::Held(()));
        assert_eq!(s.held_by(b), vec![1]);
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 2).is_none());
        Ok(())
    }

    #[test]
    fn test_a_settled_result_is_known_for_one_window_then_forgotten() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, (100, 10_000), 0);
        s.settle(1, 10);
        assert!(matches!(s.find(1, 11, a), Found::Settled));
        assert!(!s.health(20).0.contains(&1), "a settled lease is not held");
        let _ = s.health(111);
        assert!(matches!(s.find(1, 11, a), Found::Unknown));
        Ok(())
    }

    #[test]
    fn test_a_task_past_its_timeout_is_reported_late() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, (100, 500), 0);
        let _ = s.renew(1, 11, a, 450);
        assert!(s.health(499).2.is_empty());
        let late = s.health(501).2;
        assert_eq!(late.len(), 1);
        assert!(s.release(1));
        assert!(!s.release(1));
        Ok(())
    }

    #[test]
    fn test_the_pump_stops_without_a_secret() -> R {
        let s = Serving::default();
        s.open(1, 4, &["x"], Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        // "h" has no server, so its task waits; then one appears.
        s.open(2, 4, &["h"], Arc::new(Frames::default()));
        assert!(s.pump(0, || None, |_| LIMITS).is_empty());
        assert_eq!(s.pump(0, || Some(5), |_| LIMITS).len(), 1);
        Ok(())
    }
}
