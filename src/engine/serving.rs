//! Remote workers on the engine's side (PLAN-0.6 item 5, D-072, D-073):
//! which connections serve which handlers, the tasks waiting for one of them
//! to have room, and the lease of every task out on a link.
//!
//! A task out on a link is held while its worker shows it is alive: its
//! heartbeats, checkpoints and sub-tasks renew the lease. A lease belongs to
//! its token and secret, not to the connection that took it: a worker that
//! reconnects in time keeps its tasks, and they move to the connection its
//! next message arrives on.
//!
//! The monitor sweeps the table ([`Serving::sweep`]) and judges, as it
//! judges a local worker's tasks (PLAN 6.7):
//!
//! - a task past its step's timeout is `TimedOut`;
//! - a task whose heartbeats arrive but whose progress has not moved for
//!   the step's stall timeout is `Stalled`;
//! - a task whose lease lapsed is probed: its connection is sent a `Probe`,
//!   and the worker answers with the tasks it runs. A task it runs is
//!   `Frozen`, one it does not is `Lost`. No answer within the probe timeout,
//!   or no open connection to ask, is `Dead`, and the connection is closed.
//!
//! A task taken away while its worker may still run it (judged frozen,
//! stalled or timed out, or fenced or cancelled by the engine) keeps its
//! room on its connection: the worker's thread is busy until the handler
//! returns, and a task given to that room would wait behind it, silent,
//! until its own lease lapsed and the probe found it not running. The
//! connection is asked about it within a second (`ASK_MS`, or its heartbeat
//! window if shorter) and as often until a probe's answer no longer lists
//! it, which frees its room. A task a probe's answer lists that the table
//! does not know (taken away on an earlier connection of the same worker)
//! holds room the same way, while the worker's tasks taken away number less
//! than its capacity: rooms held by tasks the same answer shows were never
//! started do not count against it. A probe that goes unanswered judges
//! every lapsed lease of the connection `Dead`. Probes about tasks taken
//! away that go unanswered for a whole heartbeat window of those tasks
//! judge the connection `Dead` too, unless one of its leases is live.
//!
//! A new connection is probed before it is given any task (`greet`): the
//! answer holds room for the tasks its worker still runs from an earlier
//! connection or an engine since restarted, and moves a lease of the same
//! key from a closed connection. A lease notes when its worker asks to hold
//! the task (`started`), which it does before the task's handler runs, and
//! waits for the answer. So a task whose worker never asked never ran, and
//! taking it away counts nothing against its step: judged `Lost`, `Dead`,
//! `TimedOut` or `Frozen` it is not started (`Judged::started`), and the
//! engine takes it back, up to [`MAX_TAKEN_BACK`] times in a row (D-086).
//! `Frozen` is one that started as the probe's answer was written: the
//! answer goes before the request to hold it.
//!
//! A frozen or stalled task's connection is suspect for one heartbeat
//! window: it is given no tasks, and so is one that lost a task it never
//! asked for. A connection whose failed attempts keep
//! succeeding elsewhere is quarantined (D-034's misbehaving worker): it is
//! given no tasks for the quarantine time.
//!
//! The table has its own lock and never calls into the engine while holding
//! it, so it is only ever the last of the engine's locks a thread takes: a
//! dispatch looks a handler up in it with a shard held.

use crate::locks::Mutex;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};

use super::{ctx::Task, lease::Arrivals, lock};
use crate::{RunId, ledger::entry::Verdict, remote::wire::TaskRef};

/// Where a serving connection's tasks go.
pub(crate) trait TaskSink: Send + Sync {
    /// Queues an encoded frame for the connection; `false` when it is gone.
    fn push(&self, frame: Vec<u8>) -> bool;
    /// Ends the connection: its worker was judged dead.
    fn close(&self);
}

/// A serving connection, as the table knows it.
pub(crate) type ServerId = u64;

/// The worker ids of serving connections have this bit set, so they never
/// meet a local worker's, which count up from 1.
pub(crate) const REMOTE_WORKER: u32 = 1 << 31;

/// The worker id of the connection `id`.
pub(crate) fn worker_id(id: ServerId) -> u32 {
    REMOTE_WORKER | u32::try_from(id & u64::from(!REMOTE_WORKER)).unwrap_or(0)
}

/// Failed attempts, of steps that then succeeded elsewhere, that quarantine
/// a connection (as three retire a local worker, D-034).
const MISBEHAVE_AFTER: u32 = 3;

/// The longest wait before a connection is asked again about the tasks
/// taken away from it.
const ASK_MS: u64 = 1_000;

/// How long a worker may be silent about a task it runs that the table does
/// not know, listed in the answer to a new connection's first probe: the
/// default heartbeat window.
const UNKNOWN_WINDOW_MS: u64 = 15_000;

/// How many times in a row a step's task may be taken back without its
/// worker asking to hold it before the next time counts against the poison
/// limit. A task taken back this way never ran a handler, so it is sent
/// again without counting; but a payload that kills or wedges its worker
/// before the worker asks (while decoding, say) would then go round the
/// workers without end. Reconnects and engine restarts take a task back at
/// most once each, and only when they land between the task being sent and
/// its worker asking, a few milliseconds on a working link. What 4 costs:
/// a fifth break in a row inside that gap counts as one replacement, and a
/// payload that kills its worker before it asks ends 4 workers more than
/// the poison limit does. Kept low because each such death also counts
/// against every task that had started on that worker. The engine cannot
/// tell a reconnect from a new process yet, so reconnects count too.
pub(crate) const MAX_TAKEN_BACK: u32 = 4;

/// From how many takes in a row the health check names a step: more than
/// one reconnect would cause.
const SHOW_TAKEN_BACK: u32 = 2;

/// The most steps whose takes are counted at once. Past it a new step's
/// takes are not counted, as after a restart.
const MAX_COUNTED_STEPS: usize = 65_536;

/// The most started tasks taken away that the table remembers the run and
/// step of; past it the oldest is forgotten.
const MAX_GONE: usize = 65_536;

/// Where to send a task's `Cancel`.
pub(crate) type Cancel = (Arc<dyn TaskSink>, TaskRef);

/// How long the table waits for a probe's answer, and how long a
/// misbehaving connection is quarantined, in milliseconds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Judging {
    pub(crate) probe_ms: u64,
    pub(crate) quarantine_ms: u64,
}

impl Default for Judging {
    fn default() -> Self {
        Self {
            probe_ms: 2_000,
            quarantine_ms: 600_000,
        }
    }
}

/// The serving table.
#[derive(Default)]
pub(crate) struct Serving {
    table: Mutex<Table>,
    judging: Judging,
    /// Run by the next request about a task once its lease is found, for
    /// the tests.
    #[cfg(test)]
    pub(crate) after_find: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Default)]
struct Table {
    next: ServerId,
    /// Counts placements, so ties go to the connection used least recently.
    placed: u64,
    next_probe: u64,
    servers: HashMap<ServerId, Server>,
    /// Tasks for a handler whose connections are all full.
    waiting: HashMap<Arc<str>, VecDeque<Arc<Task>>>,
    leases: HashMap<u64, Lease>,
    /// Steps whose tasks were taken back without their worker asking to
    /// hold them, with how many times in a row. In memory only: a restart
    /// counts from nothing. An entry goes when the step's worker asks to
    /// hold a task, its result is recorded, or its run is cancelled.
    taken_back: HashMap<(RunId, u16), TakenBack>,
    /// The run and step of each started task taken away whose worker may
    /// still run it, oldest first: a probe's or a new connection's answer
    /// that lists the token says the attempt is not over. In memory only: a
    /// restart knows none of them.
    gone: HashMap<u64, (RunId, u16)>,
    gone_order: VecDeque<u64>,
}

/// A step's tasks taken back without being asked for.
struct TakenBack {
    times: u32,
    pipeline: Arc<str>,
    step: Arc<str>,
}

struct Server {
    key_id: u32,
    /// The instance a supervisor started the worker as, if it says.
    instance: Option<Arc<str>>,
    capacity: u32,
    held: u32,
    handlers: Vec<Arc<str>>,
    sink: Arc<dyn TaskSink>,
    /// The pipeline versions this connection has been sent.
    specs: HashSet<(Arc<str>, u32)>,
    used: u64,
    open: bool,
    /// The probe sent to it and not answered yet.
    probe: Option<Probe>,
    /// It is given no tasks until then: a task of its froze or stalled.
    suspect_until: u64,
    /// It is given no tasks until then: it misbehaved.
    quarantined_until: u64,
    /// Its failed attempts of steps that then succeeded elsewhere, since its
    /// last success.
    marks: u32,
    /// Tasks taken away that its worker may still run, with how often to ask
    /// about each (its heartbeat window, at most `ASK_MS`): each holds room
    /// until a probe's answer no longer lists it.
    stopping: HashMap<u64, Stopping>,
    /// When the first question about `stopping` still without any answer
    /// went out.
    silent_since: Option<u64>,
    /// When to ask again about `stopping` (0 while it is empty).
    ask_at: u64,
    /// New, and asked what its worker runs: it is given no tasks until it
    /// answers or the question goes unanswered.
    fresh: bool,
    /// Its task requests not answered yet, by the lease each names
    /// (D-087).
    arrivals: Arc<Arrivals>,
}

impl Server {
    fn takes(&self, handler: &str, now: u64) -> bool {
        self.open
            && !self.fresh
            && self.held < self.capacity
            && self.suspect_until <= now
            && self.quarantined_until <= now
            && self.handlers.iter().any(|h| &**h == handler)
    }
}

/// A task taken away that its worker may still run.
#[derive(Clone, Copy)]
struct Stopping {
    /// Its heartbeat window: how long its worker may be silent.
    window: u64,
    /// An answer listed it after it was taken away: its handler had not
    /// returned by then.
    seen: bool,
}

/// What the health check shows of the rooms on links.
pub(crate) struct Rooms {
    /// Tasks waiting for a room.
    pub(crate) waiting: usize,
    /// The connections whose handlers have tasks waiting while some of their
    /// rooms are held by tasks taken away, by worker number.
    pub(crate) held: Vec<HeldRooms>,
    /// Steps whose tasks were taken back at least 2 times in a row without
    /// their worker asking to hold them: pipeline, step and times.
    pub(crate) taken_back: Vec<(String, String, u32)>,
}

/// A connection with rooms held by tasks taken away while tasks for its
/// handlers wait.
pub(crate) struct HeldRooms {
    pub(crate) worker: u32,
    pub(crate) instance: Option<String>,
    /// Rooms held by tasks taken away whose handlers have not returned.
    pub(crate) stopped: u32,
    pub(crate) capacity: u32,
    /// Tasks waiting for one of its handlers.
    pub(crate) waiting: usize,
}

/// A probe: its nonce, when it goes unanswered, and the tasks it asks about.
struct Probe {
    nonce: u64,
    deadline: u64,
    tokens: Vec<u64>,
    /// The shortest heartbeat window among the tasks it asks about.
    window: u64,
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
    /// The step's stall timeout, in milliseconds.
    stall_ms: u64,
    /// The progress its heartbeats last reported, and when that changed (0
    /// while none was reported).
    progress: u64,
    progress_at: u64,
    /// Asked about by the probe out, and not renewed since.
    probed: bool,
    /// Its worker asked to hold it: its handler may have run. One that never
    /// asked is taken back without counting.
    started: bool,
    /// A probe's answer about it, for the next sweep.
    verdict: Option<Verdict>,
    /// Its worker is stopping and said it does not run it: the next sweep
    /// takes it back, unless its worker has asked to hold it by then.
    dropped: bool,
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

/// A step's limits as a task reads them, in milliseconds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// The heartbeat window: the longest the worker may stay silent.
    pub(crate) silence_ms: u64,
    pub(crate) timeout_ms: u64,
    pub(crate) stall_ms: u64,
}

/// A task taken away from its connection by a sweep, for the engine to
/// fence.
pub(crate) struct Judged {
    pub(crate) task: Arc<Task>,
    pub(crate) verdict: Verdict,
    /// Its handler may have run. `false` only for a task whose worker never
    /// asked to hold it: the engine takes it back and sends it again,
    /// counting nothing.
    pub(crate) started: bool,
    /// Where to send its `Cancel`, if its connection is open and alive.
    pub(crate) cancel: Option<Cancel>,
}

/// What a probe's answer changed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Probed {
    /// A task it asked about was judged: the monitor acts on it.
    pub(crate) judged: bool,
    /// A task taken away has ended: its room is free for a waiting task.
    pub(crate) freed: bool,
    /// Tasks taken away are still listed, and the time to ask about them
    /// again has passed while the probe was out: the monitor asks now.
    pub(crate) ask: bool,
}

/// What a sweep found and did.
#[derive(Default)]
pub(crate) struct Sweep {
    pub(crate) judged: Vec<Judged>,
    /// Probes to send: the connection's sink and an encoded `Probe`'s nonce.
    pub(crate) probes: Vec<(Arc<dyn TaskSink>, u64)>,
    /// Connections judged dead, to close, with their worker ids.
    pub(crate) dead: Vec<(Arc<dyn TaskSink>, u32)>,
    /// A connection may take tasks again (room freed, suspicion or
    /// quarantine over).
    pub(crate) reopened: bool,
    /// The next time something in the table is due.
    pub(crate) next: Option<u64>,
}

fn earliest(next: &mut Option<u64>, at: u64) {
    if at != u64::MAX {
        *next = Some(next.map_or(at, |n| n.min(at)));
    }
}

impl Serving {
    /// A table that waits `judging.probe_ms` for a probe's answer and
    /// quarantines for `judging.quarantine_ms`.
    pub(crate) fn new(judging: Judging) -> Self {
        Self {
            table: Mutex::default(),
            judging,
            #[cfg(test)]
            after_find: Mutex::default(),
        }
    }

    /// Registers a connection that serves `handlers`, up to `capacity` tasks
    /// at once.
    pub(crate) fn open(
        &self,
        key_id: u32,
        capacity: u32,
        handlers: &[&str],
        instance: Option<&str>,
        sink: Arc<dyn TaskSink>,
    ) -> ServerId {
        let mut t = lock(&self.table);
        t.next += 1;
        let id = t.next;
        t.servers.insert(
            id,
            Server {
                key_id,
                instance: instance.map(Arc::from),
                capacity: capacity.max(1),
                held: 0,
                handlers: handlers.iter().map(|h| Arc::from(*h)).collect(),
                sink,
                specs: HashSet::new(),
                used: 0,
                open: true,
                probe: None,
                suspect_until: 0,
                quarantined_until: 0,
                marks: 0,
                stopping: HashMap::new(),
                silent_since: None,
                ask_at: 0,
                fresh: false,
                arrivals: Arc::default(),
            },
        );
        id
    }

    /// The task requests connection `id` received and has not answered:
    /// its line counts each from its arrival (D-087). Given `keep`, the
    /// connection counts on that list from now on: its line served again,
    /// and requests queued before are still on it.
    pub(crate) fn arrivals(
        &self,
        id: ServerId,
        keep: Option<Arc<Arrivals>>,
    ) -> Option<Arc<Arrivals>> {
        let mut t = lock(&self.table);
        let s = t.servers.get_mut(&id)?;
        if let Some(k) = keep {
            s.arrivals = k;
        }
        Some(Arc::clone(&s.arrivals))
    }

    /// Asks the new connection `id` what its worker runs before it is given
    /// any task, at `now`: the worker may still run handlers it took on an
    /// earlier connection, or from an engine that has since restarted, and
    /// a task sent to wait behind them would be judged lost. The answer
    /// holds a room for each, as for a task taken away; a lease of the same
    /// key on a closed connection moves here. Returns the probe's nonce, to
    /// send.
    pub(crate) fn greet(&self, id: ServerId, now: u64) -> Option<u64> {
        let mut t = lock(&self.table);
        t.next_probe += 1;
        let nonce = t.next_probe;
        let deadline = now.saturating_add(self.judging.probe_ms);
        let s = t.servers.get_mut(&id).filter(|s| s.open)?;
        s.fresh = true;
        s.probe = Some(Probe {
            nonce,
            deadline,
            tokens: Vec::new(),
            window: UNKNOWN_WINDOW_MS,
        });
        Some(nonce)
    }

    /// The open serving connections, as a snapshot shows them, by worker
    /// id.
    pub(crate) fn workers(&self, now: u64) -> Vec<crate::RemoteWorker> {
        let t = lock(&self.table);
        let mut out: Vec<crate::RemoteWorker> = t
            .servers
            .iter()
            .filter(|(_, s)| s.open)
            .map(|(id, s)| crate::RemoteWorker {
                worker: worker_id(*id),
                key_id: s.key_id,
                instance: s.instance.as_deref().map(str::to_owned),
                handlers: s.handlers.iter().map(|h| h.to_string()).collect(),
                capacity: s.capacity,
                held: s.held,
                suspect: s.suspect_until > now,
                quarantined: s.quarantined_until > now,
            })
            .collect();
        out.sort_by_key(|w| w.worker);
        out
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
        s.probe = None;
        // No answer will come about them on this connection.
        let stopping = u32::try_from(s.stopping.len()).unwrap_or(u32::MAX);
        s.held = s.held.saturating_sub(stopping);
        s.stopping.clear();
        s.ask_at = 0;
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
    /// task's fresh lease secret; `limits` its step's limits; `now` the
    /// engine's monotonic clock.
    pub(crate) fn place(
        &self,
        handler: &Arc<str>,
        task: Arc<Task>,
        secret: u64,
        limits: Limits,
        now: u64,
    ) -> Option<Placed> {
        let mut t = lock(&self.table);
        match t.roomiest(handler, now) {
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
            while let Some(id) = t.roomiest(&h, now) {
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

    /// Looks a task message up: the task and the worker id of the
    /// connection holding it, if `secret` is its lease's. A message from
    /// another connection of the same worker moves the lease there.
    pub(crate) fn find(&self, token: u64, secret: u64, from: ServerId) -> Found<(Arc<Task>, u32)> {
        lock(&self.table).find(token, secret, from)
    }

    /// As [`find`](Self::find), for a request the engine then holds until
    /// its answer is ready (D-087): counted on the task's `asks`, and moved
    /// from `from`'s requests that wait for their lease to those that found
    /// it, under the lock the sweep judges under. The caller ends it with
    /// [`Asked::end`].
    pub(crate) fn ask(&self, token: u64, secret: u64, from: ServerId) -> Found<Asked> {
        let mut t = lock(&self.table);
        match t.find(token, secret, from) {
            Found::Held((task, worker)) => {
                task.asks.begin();
                Found::Held(Asked { task, worker })
            }
            Found::Forged { key_id } => Found::Forged { key_id },
            Found::Settled => Found::Settled,
            Found::Unknown => Found::Unknown,
        }
    }
}

/// A request about a task the engine holds: see [`Serving::ask`].
pub(crate) struct Asked {
    pub(crate) task: Arc<Task>,
    pub(crate) worker: u32,
}

impl Asked {
    /// Its answer is ready, at `now` on the judging clock: the task's
    /// heartbeat window runs again from then, once no other request about
    /// it is held.
    pub(crate) fn end(&self, now: u64) {
        self.task.asks.end(now);
    }
}

impl Table {
    fn find(&mut self, token: u64, secret: u64, from: ServerId) -> Found<(Arc<Task>, u32)> {
        let t = self;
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
        let mut at = l.server;
        if at != from && t.servers.get(&from).is_some_and(|s| s.open) {
            t.moved(token, at, from);
            at = from;
        }
        Found::Held((task, worker_id(at)))
    }
}

impl Serving {
    /// Renews a lease: a heartbeat (with the progress it reports), a
    /// checkpoint or a sub-task from its worker. A probe's answer not yet
    /// acted on is forgotten: the task is alive.
    pub(crate) fn renew(
        &self,
        token: u64,
        secret: u64,
        from: ServerId,
        now: u64,
        progress: Option<u64>,
    ) -> Found<()> {
        match self.find(token, secret, from) {
            Found::Held(_) => {
                if let Some(l) = lock(&self.table).leases.get_mut(&token) {
                    l.until = now.saturating_add(l.silence_ms);
                    l.probed = false;
                    l.verdict = None;
                    if let Some(p) = progress
                        && (l.progress_at == 0 || p != l.progress)
                    {
                        l.progress = p;
                        l.progress_at = now.max(1);
                    }
                }
                Found::Held(())
            }
            Found::Forged { key_id } => Found::Forged { key_id },
            Found::Settled => Found::Settled,
            Found::Unknown => Found::Unknown,
        }
    }

    /// The worker asked to hold the task `token` under `secret`: noted on its
    /// lease, which then counts if it is replaced. `false` if the lease is
    /// gone (judged, or taken back) or settled: the worker must not run it.
    pub(crate) fn started(&self, token: u64, secret: u64) -> bool {
        let mut t = lock(&self.table);
        match t.leases.get_mut(&token) {
            Some(l) if l.secret == secret && !l.settled => {
                l.started = true;
                let key = (l.task.run, l.task.step);
                t.taken_back.remove(&key);
                true
            }
            _ => false,
        }
    }

    /// The run `run` ended: its steps' takes are no longer counted or shown.
    pub(crate) fn ended(&self, run: RunId) {
        lock(&self.table).taken_back.retain(|(r, _), _| *r != run);
    }

    /// The runs of the steps health shows as taken back too often, so the
    /// health check can drop those of runs that ended meanwhile, whatever
    /// ended them.
    pub(crate) fn shown_runs(&self) -> Vec<RunId> {
        lock(&self.table)
            .taken_back
            .iter()
            .filter(|(_, b)| b.times >= SHOW_TAKEN_BACK)
            .map(|((run, _), _)| *run)
            .collect()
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
        let key = (l.task.run, l.task.step);
        t.free(server);
        t.taken_back.remove(&key);
    }

    /// Ends the lease of `token` (its step was fenced, or settled by another
    /// attempt) at `now`. Its worker may still run it: its room stays held
    /// until a probe's answer no longer lists it. `None` if there was no
    /// lease; else where to send the task's `Cancel`, if its connection is
    /// open.
    pub(crate) fn release(&self, token: u64, now: u64) -> Option<Option<Cancel>> {
        let mut t = lock(&self.table);
        let l = t.leases.remove(&token)?;
        if !l.settled {
            t.stopping(l.server, token, l.silence_ms, now);
            t.note_gone(token, &l);
        }
        Some(t.cancel_of(&l))
    }

    /// Ends the lease of `token`, which its worker does not run (it was
    /// never sent, or its worker reported its result), and frees its room.
    pub(crate) fn forget(&self, token: u64) {
        let mut t = lock(&self.table);
        if let Some(l) = t.leases.remove(&token)
            && !l.settled
        {
            t.free(l.server);
        }
    }

    /// Ends the leases of the run `run`'s tasks at `now` and forgets those
    /// waiting for room (the run was cancelled). Each keeps its room while
    /// its worker may still run it. Returns where to send the `Cancel` of
    /// each task out on an open connection.
    #[cfg(test)]
    pub(crate) fn release_run(&self, run: RunId, now: u64) -> Vec<Cancel> {
        self.release_run_tokens(run, now).0
    }

    /// [`release_run`](Self::release_run), with the tokens of the tasks
    /// it took away.
    pub(crate) fn release_run_tokens(&self, run: RunId, now: u64) -> (Vec<Cancel>, Vec<u64>) {
        let mut t = lock(&self.table);
        for q in t.waiting.values_mut() {
            q.retain(|task| task.run != run);
        }
        t.waiting.retain(|_, q| !q.is_empty());
        t.taken_back.retain(|(r, _), _| *r != run);
        let tokens: Vec<u64> = t
            .leases
            .iter()
            .filter(|(_, l)| l.task.run == run && !l.settled)
            .map(|(k, _)| *k)
            .collect();
        let mut out = Vec::new();
        for token in &tokens {
            if let Some(l) = t.leases.remove(token) {
                t.stopping(l.server, *token, l.silence_ms, now);
                t.note_gone(*token, &l);
                out.extend(t.cancel_of(&l));
            }
        }
        (out, tokens)
    }

    /// The tasks waiting for a room, and the connections that keep them
    /// waiting with rooms held by tasks taken away: for the health check.
    pub(crate) fn rooms(&self) -> Rooms {
        let t = lock(&self.table);
        let mut out = Rooms {
            waiting: t.waiting.values().map(VecDeque::len).sum(),
            held: Vec::new(),
            taken_back: t
                .taken_back
                .values()
                .filter(|b| b.times >= SHOW_TAKEN_BACK)
                .map(|b| (b.pipeline.to_string(), b.step.to_string(), b.times))
                .collect(),
        };
        out.taken_back
            .sort_by(|a, b| b.2.cmp(&a.2).then_with(|| (&a.0, &a.1).cmp(&(&b.0, &b.1))));
        for (id, s) in &t.servers {
            let stopped = s.stopping.values().filter(|w| w.seen).count();
            if !s.open || stopped == 0 {
                continue;
            }
            let waiting: usize = s
                .handlers
                .iter()
                .filter_map(|h| t.waiting.get(h))
                .map(VecDeque::len)
                .sum();
            if waiting > 0 {
                out.held.push(HeldRooms {
                    worker: worker_id(*id),
                    instance: s.instance.as_deref().map(str::to_owned),
                    stopped: u32::try_from(stopped).unwrap_or(u32::MAX),
                    capacity: s.capacity,
                    waiting,
                });
            }
        }
        out.held.sort_by_key(|h| h.worker);
        out
    }

    /// The tokens out on links that no verdict has taken away yet, and the
    /// tokens waiting for room.
    pub(crate) fn tokens(&self) -> (HashSet<u64>, HashSet<u64>) {
        let t = lock(&self.table);
        let held = t
            .leases
            .iter()
            .filter(|(_, l)| !l.settled)
            .map(|(k, _)| *k)
            .collect();
        let waiting = t
            .waiting
            .values()
            .flatten()
            .map(|task| task.token.get())
            .collect();
        (held, waiting)
    }

    /// Judges the tasks out on links at `now` (see the module's doc): takes
    /// away the tasks judged, starts the probes due, ends the connections
    /// whose probe went unanswered, and forgets settled leases whose window
    /// is over.
    pub(crate) fn sweep(&self, now: u64) -> Sweep {
        let mut t = lock(&self.table);
        let probe_ms = self.judging.probe_ms;
        let mut out = Sweep::default();
        t.leases.retain(|_, l| !(l.settled && l.until <= now));
        let mut unanswered: HashSet<ServerId> = HashSet::new();
        // Unanswered about stopped tasks: dead, unless a lease of its is live.
        let mut mute: HashSet<ServerId> = HashSet::new();
        for (id, s) in &mut t.servers {
            if s.suspect_until != 0 && s.suspect_until <= now {
                s.suspect_until = 0;
                out.reopened = true;
            }
            if s.quarantined_until != 0 && s.quarantined_until <= now {
                s.quarantined_until = 0;
                out.reopened = true;
            }
            if s.suspect_until != 0 {
                earliest(&mut out.next, s.suspect_until);
            }
            if s.quarantined_until != 0 {
                earliest(&mut out.next, s.quarantined_until);
            }
            if let Some(p) = &s.probe {
                if now >= p.deadline {
                    unanswered.insert(*id);
                    if p.tokens.iter().any(|k| s.stopping.contains_key(k)) {
                        // As patient as a lease: silent for a whole window.
                        let since = *s
                            .silent_since
                            .get_or_insert(p.deadline.saturating_sub(probe_ms));
                        let window = s.stopping.values().map(|w| w.window).min().unwrap_or(0);
                        if now.saturating_sub(since) >= window {
                            mute.insert(*id);
                        }
                    }
                } else {
                    earliest(&mut out.next, p.deadline);
                }
            }
        }
        let mut judged: Vec<(u64, Verdict)> = Vec::new();
        let mut to_probe: HashMap<ServerId, Vec<u64>> = HashMap::new();
        let mut dead: HashSet<ServerId> = HashSet::new();
        // The leases named by requests received and not answered, on any
        // connection: a lease may be asked about on a connection it has not
        // moved to yet (D-087).
        let mut asked: HashSet<(u64, u64)> = HashSet::new();
        for s in t.servers.values() {
            s.arrivals.add_to(&mut asked);
        }
        // Connections with a lease that is live, or held by a request.
        let mut alive: HashSet<ServerId> = HashSet::new();
        let tt = &mut *t;
        for (token, l) in &mut tt.leases {
            if l.settled {
                earliest(&mut out.next, l.until);
                continue;
            }
            let timeout_at = l.sent.saturating_add(l.timeout_ms);
            if now >= timeout_at {
                judged.push((*token, Verdict::TimedOut));
                continue;
            }
            let stalled_at = if l.progress_at == 0 {
                u64::MAX
            } else {
                l.progress_at.saturating_add(l.stall_ms)
            };
            earliest(&mut out.next, timeout_at);
            // While the engine holds a request about the task, the time is
            // the engine's: its window stands still, and a probe out or
            // answered is forgotten, as a renewal forgets it. The window
            // runs again from the last answer (D-087). Its timeout and its
            // stall timeout keep counting.
            let quiet = l.task.asks.quiet_since();
            let held = quiet.is_none() || asked.contains(&(*token, l.secret));
            if held {
                l.probed = false;
                l.verdict = None;
                alive.insert(l.server);
                if now >= stalled_at {
                    judged.push((*token, Verdict::Stalled));
                } else {
                    earliest(
                        &mut out.next,
                        now.saturating_add(l.silence_ms).min(stalled_at),
                    );
                }
                continue;
            }
            if let Some(ended) = quiet
                && ended != 0
                && ended.saturating_add(l.silence_ms) > l.until
            {
                l.until = ended.saturating_add(l.silence_ms);
                l.probed = false;
                l.verdict = None;
            }
            if l.dropped && !l.started {
                judged.push((*token, Verdict::Lost));
                continue;
            }
            if let Some(v) = l.verdict {
                judged.push((*token, v));
                continue;
            }
            if l.until > now {
                alive.insert(l.server);
                if now >= stalled_at {
                    judged.push((*token, Verdict::Stalled));
                } else {
                    earliest(&mut out.next, l.until.min(stalled_at));
                }
                continue;
            }
            match tt.servers.get(&l.server) {
                Some(s) if s.open => match &s.probe {
                    Some(_) if unanswered.contains(&l.server) => {
                        judged.push((*token, Verdict::Dead));
                        dead.insert(l.server);
                    }
                    Some(p) if p.tokens.contains(token) => {}
                    // A probe already out asks about others; this one waits
                    // for the next.
                    Some(_) => {}
                    None => to_probe.entry(l.server).or_default().push(*token),
                },
                // No connection to ask.
                _ => judged.push((*token, Verdict::Dead)),
            }
        }
        for id in &alive {
            mute.remove(id);
        }
        dead.extend(mute);
        for id in unanswered {
            if let Some(s) = t.servers.get_mut(&id) {
                s.probe = None;
                if s.fresh {
                    // Unanswered: it runs nothing the table must wait for.
                    s.fresh = false;
                    out.reopened = true;
                }
                if dead.contains(&id) {
                    s.open = false;
                    out.dead.push((Arc::clone(&s.sink), worker_id(id)));
                }
            }
        }
        // Tasks taken away that may still run: asked about again within
        // `ASK_MS`, with any probe going out anyway or on their own.
        for (id, s) in &t.servers {
            if !s.open || s.stopping.is_empty() {
                continue;
            }
            if s.ask_at > now {
                earliest(&mut out.next, s.ask_at);
            } else if s.probe.is_none() {
                to_probe.entry(*id).or_default().extend(s.stopping.keys());
            }
        }
        for (id, tokens) in to_probe {
            t.next_probe += 1;
            let nonce = t.next_probe;
            let mut window = u64::MAX;
            for token in &tokens {
                if let Some(l) = t.leases.get_mut(token) {
                    l.probed = true;
                    window = window.min(l.silence_ms);
                }
            }
            if let Some(s) = t.servers.get_mut(&id) {
                if let Some(w) = s.stopping.values().map(|w| w.window).min() {
                    window = window.min(w);
                    s.ask_at = now.saturating_add(w.min(ASK_MS)).max(1);
                }
                let deadline = now.saturating_add(probe_ms);
                s.probe = Some(Probe {
                    nonce,
                    deadline,
                    tokens,
                    window,
                });
                out.probes.push((Arc::clone(&s.sink), nonce));
                earliest(&mut out.next, deadline);
            }
        }
        for (token, verdict) in judged {
            let Some(l) = t.leases.remove(&token) else {
                continue;
            };
            match verdict {
                // Its worker does not run it, or is gone.
                Verdict::Lost | Verdict::Dead => t.free(l.server),
                _ => t.stopping(l.server, token, l.silence_ms, now),
            }
            // A dead connection's worker may still run it, and say so on a
            // new connection.
            if verdict != Verdict::Lost {
                t.note_gone(token, &l);
            }
            out.reopened = true;
            let cancel = match verdict {
                Verdict::Dead => None,
                _ => t.cancel_of(&l),
            };
            // Dropped by a worker that is stopping: nothing to hold against
            // it, nor against the step.
            let given_back = verdict == Verdict::Lost && l.dropped && !l.started;
            // A task it never asked for and does not run: it may drop tasks,
            // so the next copy goes elsewhere first.
            let dropped = verdict == Verdict::Lost && !l.started && !given_back;
            if (dropped || matches!(verdict, Verdict::Frozen | Verdict::Stalled))
                && let Some(s) = t.servers.get_mut(&l.server)
            {
                // A dropped task only sends the next copy elsewhere first: a
                // short rest does that, and does not idle the only worker.
                let rest = if dropped {
                    l.silence_ms.min(ASK_MS)
                } else {
                    l.silence_ms
                };
                s.suspect_until = now.saturating_add(rest).max(1);
                earliest(&mut out.next, s.suspect_until);
            }
            let started = !given_back
                && (l.started
                    || !matches!(
                        verdict,
                        Verdict::Lost | Verdict::Dead | Verdict::TimedOut | Verdict::Frozen
                    )
                    || t.take_back(&l.task) > MAX_TAKEN_BACK);
            out.judged.push(Judged {
                task: l.task,
                verdict,
                started,
                cancel,
            });
        }
        // Tasks this sweep took away are asked about too: the monitor must
        // wake for them, though nothing else is due. A time already passed
        // is not taken: a probe is out then (an answer that clears it, or
        // its deadline, wakes the monitor), and a wake in the past would
        // keep it from sleeping until then.
        for s in t.servers.values() {
            if s.open && !s.stopping.is_empty() && s.ask_at > now {
                earliest(&mut out.next, s.ask_at);
            }
        }
        let gone: Vec<ServerId> = t
            .servers
            .iter()
            .filter(|(_, s)| !s.open && s.held == 0)
            .map(|(id, _)| *id)
            .collect();
        for id in gone {
            t.servers.remove(&id);
        }
        out
    }

    /// A probe's answer from `from` at `now`: the worker runs `tokens`.
    /// Each task the probe asked about that was not renewed since is judged
    /// `Frozen` if the worker runs it and `Lost` if not; the next sweep acts
    /// on it. A task taken away that the answer no longer lists frees its
    /// room; one the answer lists that the table does not know holds room
    /// until an answer no longer lists it.
    pub(crate) fn probed(&self, from: ServerId, nonce: u64, tokens: &[u64], now: u64) -> Probed {
        let mut t = lock(&self.table);
        let Some(probe) = t
            .servers
            .get_mut(&from)
            .and_then(|s| s.probe.take_if(|p| p.nonce == nonce))
        else {
            return Probed::default();
        };
        // Read once into a set: an answer may list up to a frame's worth of
        // tokens, and every token asked about is looked up in it.
        let answered: HashSet<u64> = tokens.iter().copied().collect();
        let mut out = Probed::default();
        // Tasks taken away that this answer shows have ended.
        let mut ended = Vec::new();
        for token in &probe.tokens {
            if let Some(l) = t.leases.get_mut(token)
                && !l.settled
                && l.probed
                && l.server == from
            {
                l.verdict = Some(if answered.contains(token) {
                    Verdict::Frozen
                } else {
                    Verdict::Lost
                });
                out.judged = true;
            }
        }
        if t.servers.get(&from).is_some_and(|s| s.fresh) {
            // A new connection's first answer: leases its worker took on a
            // closed connection of the same key move here, with their rooms.
            let key = t.servers.get(&from).map(|s| s.key_id);
            let moving: Vec<(u64, ServerId)> = answered
                .iter()
                // One whose result is recorded holds no room any more.
                .filter_map(|k| {
                    t.leases
                        .get(k)
                        .filter(|l| !l.settled)
                        .map(|l| (*k, l.server))
                })
                .filter(|(_, at)| {
                    *at != from
                        && t.servers
                            .get(at)
                            .is_some_and(|s| !s.open && Some(s.key_id) == key)
                })
                .collect();
            for (token, at) in moving {
                t.moved(token, at, from);
            }
        }
        if t.servers.get(&from).is_some_and(|s| s.fresh) {
            out.judged |= t.dropped(from, &answered);
        }
        let known: HashSet<u64> = answered
            .iter()
            .copied()
            // Leased elsewhere and listed here: it runs here (the old
            // connection is gone, though the engine does not know yet), so
            // it holds a room here too, until its lease moves.
            .filter(|k| {
                t.leases
                    .get(k)
                    .is_some_and(|l| l.settled || l.server == from)
            })
            .collect();
        let Some(s) = t.servers.get_mut(&from) else {
            return out;
        };
        s.silent_since = None;
        if s.fresh {
            s.fresh = false;
            out.freed = true;
        }
        for token in &probe.tokens {
            if answered.contains(token) {
                if let Some(w) = s.stopping.get_mut(token) {
                    w.seen = true;
                }
            } else if s.stopping.remove(token).is_some() {
                s.held = s.held.saturating_sub(1);
                out.freed = true;
                ended.push(*token);
            }
        }
        if s.open {
            // A worker runs at most its capacity of handlers at once. Rooms
            // are not a limit here: they may be held by tasks this answer
            // shows were never started, which are judged lost next.
            let room = usize::try_from(s.capacity).unwrap_or(usize::MAX);
            for token in &answered {
                if s.stopping.len() >= room {
                    break;
                }
                if !known.contains(token) && !s.stopping.contains_key(token) {
                    let window = probe.window;
                    s.stopping.insert(*token, Stopping { window, seen: true });
                    s.held += 1;
                    let at = now.saturating_add(window.min(ASK_MS)).max(1);
                    s.ask_at = if s.ask_at == 0 { at } else { s.ask_at.min(at) };
                }
            }
        }
        if s.stopping.is_empty() {
            s.ask_at = 0;
        } else if s.open && s.ask_at <= now {
            out.ask = true;
        }
        for token in ended {
            t.gone.remove(&token);
        }
        out
    }

    /// A started task of run `run`, of a step `of` takes, taken away while
    /// its worker still runs it, as far as the table knows: listed by an
    /// open connection's last answer, or not asked about yet. The step, the
    /// worker's number and its instance. A connection that closed, and an
    /// engine that restarted, know nothing of the tasks they had.
    pub(crate) fn still_running(
        &self,
        run: RunId,
        of: impl Fn(u16) -> bool,
    ) -> Option<(u16, u32, Option<String>)> {
        let t = lock(&self.table);
        t.servers
            .iter()
            .filter(|(_, s)| s.open)
            .find_map(|(id, s)| {
                s.stopping.keys().find_map(|token| {
                    t.gone
                        .get(token)
                        .filter(|(r, step)| *r == run && of(*step))
                        .map(|(_, step)| {
                            (
                                *step,
                                worker_id(*id),
                                s.instance.as_deref().map(str::to_owned),
                            )
                        })
                })
            })
    }

    /// One of `worker`'s failed attempts was followed by a success on
    /// another worker. At three since its last success the connection is
    /// quarantined from `now`, and the answer is `true`.
    pub(crate) fn mark(&self, worker: u32, now: u64) -> bool {
        let mut t = lock(&self.table);
        let quarantine_ms = self.judging.quarantine_ms;
        let Some(s) = t.servers.get_mut(&u64::from(worker & !REMOTE_WORKER)) else {
            return false;
        };
        s.marks += 1;
        if s.marks < MISBEHAVE_AFTER {
            return false;
        }
        s.marks = 0;
        s.quarantined_until = now.saturating_add(quarantine_ms).max(1);
        true
    }

    /// A step succeeded on `worker`: its marks are cleared.
    pub(crate) fn clear_marks(&self, worker: u32) {
        let mut t = lock(&self.table);
        if let Some(s) = t.servers.get_mut(&u64::from(worker & !REMOTE_WORKER)) {
            s.marks = 0;
        }
    }

    /// How long a probe's answer is waited for, for the tests.
    #[cfg(test)]
    pub(crate) fn probe_ms(&self) -> u64 {
        self.judging.probe_ms
    }

    /// The task out on a link under `token`, for the tests.
    #[cfg(test)]
    pub(crate) fn task(&self, token: u64) -> Option<Arc<Task>> {
        let t = lock(&self.table);
        t.leases.get(&token).map(|l| Arc::clone(&l.task))
    }

    /// Every task out on a link, for the tests.
    #[cfg(test)]
    pub(crate) fn tasks(&self) -> Vec<Arc<Task>> {
        let t = lock(&self.table);
        t.leases.values().map(|l| Arc::clone(&l.task)).collect()
    }

    /// The tokens a connection holds, for the tests.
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

    /// The open connection serving `handler` with the most room, among those
    /// neither suspect nor quarantined; ties go to the one used least
    /// recently.
    fn roomiest(&self, handler: &str, now: u64) -> Option<ServerId> {
        self.servers
            .iter()
            .filter(|(_, s)| s.takes(handler, now))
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
                silence_ms: limits.silence_ms,
                sent: now,
                until: now.saturating_add(limits.silence_ms),
                timeout_ms: limits.timeout_ms,
                stall_ms: limits.stall_ms,
                progress: 0,
                progress_at: 0,
                probed: false,
                started: false,
                dropped: false,
                verdict: None,
                settled: false,
            },
        );
        Placed {
            sink,
            task,
            secret,
            silence_ms: limits.silence_ms,
            with_spec,
        }
    }

    /// Remembers the run and step of `token`, taken away from `l`'s
    /// worker, if the worker asked to hold it: its handler may still run.
    fn note_gone(&mut self, token: u64, l: &Lease) {
        if !l.started {
            return;
        }
        if self.gone.insert(token, (l.task.run, l.task.step)).is_none() {
            self.gone_order.push_back(token);
        }
        while self.gone_order.len() > MAX_GONE {
            if let Some(old) = self.gone_order.pop_front() {
                self.gone.remove(&old);
            }
        }
    }

    /// The task `token`, taken away from the connection `id` at `now`, may
    /// still run there: it keeps its room until a probe's answer no longer
    /// lists it, asked `window` from now, at most `ASK_MS`. A closed
    /// connection's room is freed instead.
    fn stopping(&mut self, id: ServerId, token: u64, window: u64, now: u64) {
        match self.servers.get_mut(&id) {
            Some(s) if s.open => {
                let w = Stopping {
                    window,
                    seen: false,
                };
                if s.stopping.insert(token, w).is_some() {
                    // Already holding its room.
                    s.held = s.held.saturating_sub(1);
                }
                let at = now.saturating_add(window.min(ASK_MS)).max(1);
                s.ask_at = if s.ask_at == 0 { at } else { s.ask_at.min(at) };
            }
            _ => self.free(id),
        }
    }

    /// The first answer of connection `from`, which lists what its worker
    /// runs. If it serves nothing, its worker is stopping: it took its
    /// queued tasks out before it said so, and none that this answer leaves
    /// out will start there. Those sent on the same line that it never
    /// asked to hold are marked, for the next sweep to take back; whether
    /// there are any. One it did ask for has started, and one that asks from
    /// now on is refused once it is taken back.
    fn dropped(&mut self, from: ServerId, runs: &HashSet<u64>) -> bool {
        let Some(line) = self
            .servers
            .get(&from)
            .filter(|s| s.handlers.is_empty())
            .map(|s| Arc::clone(&s.arrivals))
        else {
            return false;
        };
        // What the line served before is over, but its entries are here for
        // as long as they have leases, with the line's one list of requests.
        // A lease of another line is left alone: it may be another worker's.
        let servers = &self.servers;
        let mut any = false;
        for (token, l) in &mut self.leases {
            if !l.settled
                && !l.started
                && !runs.contains(token)
                && servers
                    .get(&l.server)
                    .is_some_and(|s| Arc::ptr_eq(&s.arrivals, &line))
            {
                l.dropped = true;
                any = true;
            }
        }
        any
    }

    /// Counts `task` taken back without its worker asking to hold it, and
    /// returns how many times in a row its step has been.
    fn take_back(&mut self, task: &Task) -> u32 {
        let key = (task.run, task.step);
        if !self.taken_back.contains_key(&key) && self.taken_back.len() >= MAX_COUNTED_STEPS {
            return 1;
        }
        let b = self.taken_back.entry(key).or_insert_with(|| TakenBack {
            times: 0,
            pipeline: Arc::clone(&task.spec.name),
            step: task
                .spec
                .steps
                .get(usize::from(task.step))
                .map_or_else(|| Arc::from(""), |s| Arc::from(&*s.name)),
        });
        b.times = b.times.saturating_add(1);
        b.times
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
        // A room it held there already, listed before its lease moved, is
        // the one its lease holds now.
        if let Some(s) = self.servers.get_mut(&to)
            && s.stopping.remove(&token).is_none()
        {
            s.held += 1;
        }
    }

    /// Where to send the `Cancel` of a lease taken away, if its connection
    /// is open.
    fn cancel_of(&self, l: &Lease) -> Option<Cancel> {
        let s = self.servers.get(&l.server).filter(|s| s.open)?;
        Some((
            Arc::clone(&s.sink),
            TaskRef {
                run: l.task.run,
                step: l.task.step,
                token: l.task.token,
                secret: l.secret,
            },
        ))
    }
}

/// A sink for a connection that is gone.
struct Gone;

impl TaskSink for Gone {
    fn push(&self, _frame: Vec<u8>) -> bool {
        false
    }

    fn close(&self) {}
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
    use crate::locks::Mutex;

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

        fn close(&self) {}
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
            alone: false,
            told: crate::engine::ctx::Told::default(),
            asks: crate::engine::lease::Asks::default(),
        }))
    }

    fn handler() -> Arc<str> {
        Arc::from("h")
    }

    const LIMITS: Limits = lim(100, 1000);

    const fn lim(silence_ms: u64, timeout_ms: u64) -> Limits {
        Limits {
            silence_ms,
            timeout_ms,
            stall_ms: 60_000,
        }
    }

    fn held(s: &Serving) -> HashSet<u64> {
        s.tokens().0
    }

    #[test]
    fn test_a_task_goes_to_the_connection_with_most_room_and_waits_when_all_are_full() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let b = s.open(2, 2, &["h"], None, Arc::new(Frames::default()));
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
        let (held, waiting) = s.tokens();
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
        s.open(1, 4, &["h"], None, Arc::new(Frames::default()));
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
    fn test_a_lease_is_probed_only_once_it_lapses() -> R {
        let s = Serving::default();
        let a = s.open(1, 4, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        assert!(s.sweep(99).probes.is_empty());
        assert_eq!(s.renew(1, 11, a, 90, None), Found::Held(()));
        let sw = s.sweep(150);
        assert!(sw.probes.is_empty() && sw.judged.is_empty());
        assert_eq!(sw.next, Some(190), "due when the lease lapses");
        let sw = s.sweep(190);
        assert_eq!(sw.probes.len(), 1, "a lease not renewed is probed");
        assert!(held(&s).contains(&1), "held while the probe is out");
        Ok(())
    }

    /// Places task 1 on a fresh connection with a 100 ms window and lets
    /// its lease lapse at 100: the probe goes out then.
    fn probed_at_100() -> Result<(Serving, ServerId, u64), Box<dyn std::error::Error>> {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        let sw = s.sweep(100);
        let nonce = sw.probes.first().ok_or("no probe")?.1;
        assert_eq!(sw.next, Some(150), "due when the probe goes unanswered");
        Ok((s, a, nonce))
    }

    fn verdicts(sw: &Sweep) -> Vec<(u64, Verdict, bool)> {
        sw.judged
            .iter()
            .map(|j| (j.task.token.get(), j.verdict, j.cancel.is_some()))
            .collect()
    }

    #[test]
    fn test_a_probe_answered_with_the_task_judges_it_frozen_and_the_server_suspect() -> R {
        let (s, a, nonce) = probed_at_100()?;
        assert!(
            !s.probed(a, nonce + 1, &[1], 0).judged,
            "another nonce is no answer"
        );
        assert!(s.probed(a, nonce, &[1], 0).judged);
        let sw = s.sweep(110);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Frozen, true)]);
        assert!(held(&s).is_empty(), "the lease is gone, its room freed");
        // Suspect for a heartbeat window: given nothing until 210.
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 150).is_none());
        let sw = s.sweep(210);
        assert!(sw.reopened);
        assert_eq!(s.pump(210, || Some(13), |_| LIMITS).len(), 1);
        Ok(())
    }

    /// A task that starts as the probe's answer is written is listed there
    /// before its worker's request to hold it arrives. It never ran: the
    /// request is refused now, and nothing counts against its step. One
    /// whose worker asked in time counts.
    #[test]
    fn test_a_frozen_task_counts_only_if_its_worker_asked_for_it() -> R {
        for asked in [false, true] {
            let (s, a, nonce) = probed_at_100()?;
            if asked {
                assert!(s.started(1, 11));
            }
            assert!(s.probed(a, nonce, &[1], 0).judged);
            let sw = s.sweep(110);
            assert_eq!(verdicts(&sw), vec![(1, Verdict::Frozen, true)]);
            assert_eq!(sw.judged[0].started, asked);
            assert!(!s.started(1, 11), "too late to start");
        }
        Ok(())
    }

    /// The nonce of the one probe `sw` sends.
    fn nonce_of(sw: &Sweep) -> Result<u64, Box<dyn std::error::Error>> {
        match sw.probes.as_slice() {
            [(_, n)] => Ok(*n),
            other => Err(format!("{} probes", other.len()).into()),
        }
    }

    #[test]
    fn test_a_frozen_task_keeps_its_room_until_its_worker_no_longer_runs_it() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        let nonce = nonce_of(&s.sweep(100))?;
        assert!(s.probed(a, nonce, &[1], 100).judged);
        assert_eq!(verdicts(&s.sweep(110)), vec![(1, Verdict::Frozen, true)]);
        // Its handler still holds the worker's one thread: the next task
        // waits here, not behind it on the worker.
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 150).is_none());
        let sw = s.sweep(210);
        assert!(sw.reopened, "no longer suspect");
        assert!(s.pump(210, || Some(13), |_| LIMITS).is_empty(), "no room");
        // Asked again one window on: still running.
        let nonce = nonce_of(&sw)?;
        assert_eq!(s.probed(a, nonce, &[1], 215), Probed::default());
        assert!(s.sweep(300).probes.is_empty(), "asked again at 310");
        let nonce = nonce_of(&s.sweep(310))?;
        // Its handler returned: the room is free.
        let p = s.probed(a, nonce, &[], 320);
        assert!(p.freed && !p.judged);
        let placed = s.pump(320, || Some(14), |_| LIMITS);
        assert_eq!(placed.len(), 1);
        assert_eq!(placed[0].task.token.get(), 2);
        let sw = s.sweep(330);
        assert!(sw.probes.is_empty(), "nothing left to ask about");
        Ok(())
    }

    #[test]
    fn test_a_task_the_worker_runs_that_the_table_does_not_know_holds_room() -> R {
        let (s, a, nonce) = probed_at_100()?;
        // Task 77 was taken away on an earlier connection of this worker,
        // and still runs. Task 1 started and ended.
        assert!(s.started(1, 11));
        assert!(s.probed(a, nonce, &[77], 100).judged);
        assert_eq!(verdicts(&s.sweep(110)), vec![(1, Verdict::Lost, true)]);
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 110).is_some());
        assert!(
            s.place(&handler(), task(3)?, 13, LIMITS, 110).is_none(),
            "one of two held by 77"
        );
        let sw = s.sweep(200);
        let nonce = nonce_of(&sw)?;
        assert!(s.probed(a, nonce, &[2], 201).freed);
        assert_eq!(s.pump(201, || Some(15), |_| LIMITS).len(), 1);
        Ok(())
    }

    /// A worker answers a probe just after its result was refused and the
    /// lease ended, before its thread moved on: the answer lists a task the
    /// table no longer knows. It holds the room only until the next
    /// question, a second later whatever the heartbeat window.
    #[test]
    fn test_a_finished_task_listed_in_an_answer_holds_its_room_a_second_at_most() -> R {
        let s = Serving::new(Judging {
            probe_ms: 2_000,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(60_000, 600_000), 0);
        let nonce = nonce_of(&s.sweep(60_000))?;
        s.forget(1);
        let _ = s.probed(a, nonce, &[1], 60_001);
        assert!(
            s.place(&handler(), task(2)?, 12, LIMITS, 60_500).is_none(),
            "held by 1"
        );
        let sw = s.sweep(60_500);
        assert!(
            sw.probes.is_empty() && sw.next.is_some_and(|n| n <= 61_001),
            "{:?}",
            sw.next
        );
        let nonce = nonce_of(&s.sweep(61_001))?;
        assert!(s.probed(a, nonce, &[], 61_002).freed);
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 61_002).is_some());
        Ok(())
    }

    /// A task taken away whose worker does not answer the question about
    /// it within a second: the time to ask again passes while the probe is
    /// out. Each sweep then names a time still ahead as the next one due,
    /// the probe's deadline, and never one already passed, which would wake
    /// the monitor at once, again and again, until the deadline. An answer
    /// that comes after the time to ask again says to ask at once.
    #[test]
    fn test_a_probe_out_past_the_time_to_ask_again_is_waited_for_not_spun_on() -> R {
        let s = Serving::new(Judging {
            probe_ms: 2_000,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(10_000, 600_000), 0);
        assert!(s.started(1, 11));
        assert!(matches!(s.release(1, 0), Some(Some(_))));
        // Asked at 1000: unanswered at 3000, asked again from 2000.
        let sw = s.sweep(1_000);
        nonce_of(&sw)?;
        assert_eq!(sw.next, Some(2_000));
        for now in [1_500, 2_000, 2_001, 2_500, 2_999] {
            let sw = s.sweep(now);
            assert!(sw.probes.is_empty(), "at {now}: asked twice at once");
            let due = if now < 2_000 { 2_000 } else { 3_000 };
            assert_eq!(sw.next, Some(due), "at {now}");
        }
        // Unanswered: asked again at once.
        let sw = s.sweep(3_000);
        let nonce = nonce_of(&sw)?;
        assert!(sw.next.is_some_and(|n| n > 3_000), "{:?}", sw.next);
        // Answered after the time to ask again, still running.
        let p = s.probed(a, nonce, &[1], 4_500);
        assert!(p.ask && !p.freed && !p.judged, "{p:?}");
        let sw = s.sweep(4_500);
        nonce_of(&sw)?;
        assert!(sw.next.is_some_and(|n| n > 4_500), "{:?}", sw.next);
        Ok(())
    }

    #[test]
    fn test_a_closed_connection_forgets_the_tasks_it_was_asked_about() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        assert!(matches!(s.release(1, 0), Some(Some(_))));
        let _ = s.close(a);
        assert!(s.workers(0).is_empty(), "gone with nothing held");
        Ok(())
    }

    /// Task 1 was taken away and is asked about each window; task 2 is
    /// healthy until the worker stops answering. Task 2's own question must
    /// still go out, and go unanswered.
    #[test]
    fn test_held_probes_about_stopped_tasks_do_not_starve_a_lapsed_lease() -> R {
        let s = Serving::new(Judging {
            probe_ms: 2_000,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(1_000, 600_000), 0);
        s.place(&handler(), task(2)?, 12, lim(1_000, 600_000), 0);
        assert!(matches!(s.release(1, 10), Some(Some(_))));
        let mut now = 10;
        let mut probes = 0;
        // Task 2 beats until 900; nothing is answered from then on.
        let _ = s.renew(2, 12, a, 900, None);
        while now < 600_000 {
            let sw = s.sweep(now);
            probes += sw.probes.len();
            if !sw.dead.is_empty() {
                assert!(now < 10_000, "judged only at {now} ms");
                return Ok(());
            }
            now = sw.next.ok_or("nothing due")?.max(now + 1);
        }
        Err(format!("never judged dead in 10 minutes, {probes} probes unanswered").into())
    }

    /// A worker that serves may answer a probe with any tokens. The table's
    /// one lock is held while the answer is read.
    #[test]
    #[ignore = "a measurement: run it in release"]
    fn test_held_a_probe_answer_of_made_up_tokens_is_read_quickly() -> R {
        const N: u64 = 65_536;
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, u32::MAX, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 600_000), 0);
        let nonce = nonce_of(&s.sweep(100))?;
        let made_up = |round: u64| -> Vec<u64> { (0..N).map(|i| (round << 32) | i).collect() };
        let at = std::time::Instant::now();
        let _ = s.probed(a, nonce, &made_up(1), 100);
        println!(
            "first answer: {:?}, held {}",
            at.elapsed(),
            s.workers(100)[0].held
        );
        let mut now = 201;
        let mut worst = std::time::Duration::ZERO;
        for round in 2..5 {
            let nonce = nonce_of(&s.sweep(now))?;
            let at = std::time::Instant::now();
            let _ = s.probed(a, nonce, &made_up(round), now);
            worst = worst.max(at.elapsed());
            println!(
                "answer {round}: {:?}, held {}",
                at.elapsed(),
                s.workers(now)[0].held
            );
            now += 101;
        }
        assert!(
            worst < std::time::Duration::from_millis(50),
            "{worst:?} under the lock"
        );
        Ok(())
    }

    /// The worker's one thread runs task 1 from an earlier connection. Task 2
    /// is given to the new one, never starts and is judged lost. The answer
    /// named task 1, so its room is held: nothing more is sent behind it.
    #[test]
    fn test_an_old_task_in_the_answer_holds_room_though_the_rooms_were_full() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let mut now = 0;
        let mut lost = 0;
        for n in 2..8 {
            if s.place(&handler(), task(n)?, n, lim(100, 600_000), now)
                .is_none()
            {
                break;
            }
            now += 100;
            let nonce = nonce_of(&s.sweep(now))?;
            let _ = s.probed(b, nonce, &[1], now);
            let v = verdicts(&s.sweep(now + 1));
            assert_eq!(v, vec![(n, Verdict::Lost, true)]);
            lost += 1;
            now += 2;
        }
        assert_eq!(lost, 1, "tasks sent behind the old handler and judged lost");
        Ok(())
    }

    /// The link dropped without a word (no close reached the engine yet), and
    /// the worker is back on a new connection of the same key. Its answer
    /// lists the task it still runs: that thread is taken.
    #[test]
    fn test_a_task_listed_by_a_new_connection_holds_room_though_the_old_one_is_still_open() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let _a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(15_000, 600_000), 0)
            .ok_or("not placed")?;
        assert!(s.started(1, 11));
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        let _ = s.probed(b, nonce, &[1], 110);
        let sent = s.place(&handler(), task(2)?, 12, lim(15_000, 600_000), 120);
        assert!(sent.is_none(), "sent to wait behind task 1");
        Ok(())
    }

    /// A step whose timeout is shorter than its window (a handler that does
    /// not heartbeat): a task never asked for did not run, and does not
    /// count.
    #[test]
    fn test_a_task_never_asked_for_does_not_count_when_its_timeout_comes_first() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(600_000, 300_000), 0)
            .ok_or("not placed")?;
        let sw = s.sweep(300_000);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::TimedOut, true)]);
        assert!(!sw.judged[0].started, "counted, though it never started");
        Ok(())
    }

    #[test]
    fn test_a_probe_answered_without_the_task_judges_it_lost() -> R {
        let (s, a, nonce) = probed_at_100()?;
        // Its worker asked to hold it, so it may have run.
        assert!(s.started(1, 11));
        assert!(s.probed(a, nonce, &[], 0).judged);
        let sw = s.sweep(110);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Lost, true)]);
        assert!(sw.judged[0].started);
        // Lost says nothing about the server: it takes tasks at once.
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 111).is_some());
        Ok(())
    }

    #[test]
    fn test_a_lost_task_never_asked_for_is_not_started_and_its_server_suspect() -> R {
        let (s, a, nonce) = probed_at_100()?;
        assert!(s.probed(a, nonce, &[], 0).judged);
        let sw = s.sweep(110);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Lost, true)]);
        assert!(!sw.judged[0].started, "taken back, not counted");
        // Its worker may drop tasks: the next copy goes elsewhere first.
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 111).is_none());
        // A late ask to hold the old copy finds no lease: it must not run.
        assert!(!s.started(1, 11));
        Ok(())
    }

    /// A connection serving `h` with the tasks 1 to 4 out on it, of which
    /// the first was asked for. Its line then serves `then`, and its answer
    /// lists the first task alone. The new connection's number too.
    fn four_out_then(then: &[&str]) -> Result<(Serving, ServerId), Box<dyn std::error::Error>> {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 4, &["h"], None, Arc::new(Frames::default()));
        let line = s.arrivals(a, None);
        for n in 1..=4 {
            s.place(&handler(), task(n)?, 10 + n, lim(60_000, 600_000), 0)
                .ok_or("not placed")?;
        }
        assert!(s.started(1, 11));
        let _ = s.close(a);
        let b = s.open(1, 4, then, None, Arc::new(Frames::default()));
        let _ = s.arrivals(b, line);
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        assert_eq!(s.probed(b, nonce, &[1], 110).judged, then.is_empty());
        Ok((s, b))
    }

    fn sorted(sw: &Sweep) -> Vec<(u64, Verdict, bool)> {
        let mut v: Vec<_> = sw
            .judged
            .iter()
            .map(|j| (j.task.token.get(), j.verdict, j.started))
            .collect();
        v.sort_unstable_by_key(|j| j.0);
        v
    }

    /// A worker that is stopping drops the tasks it had queued: they are
    /// taken back with its first answer, long before their leases lapse, and
    /// count nothing. The one it runs is left with it.
    #[test]
    fn test_a_stopping_workers_dropped_tasks_are_taken_back_at_once() -> R {
        let (s, b) = four_out_then(&[])?;
        assert_eq!(
            sorted(&s.sweep(111)),
            [2, 3, 4].map(|n| (n, Verdict::Lost, false))
        );
        assert_eq!(s.held_by(b), vec![1], "the task it runs");
        assert!(s.rooms().taken_back.is_empty(), "counted");
        assert!(!s.started(2, 12), "too late to start");
        // The one it runs is judged as before: by its lease.
        assert!(s.sweep(59_000).judged.is_empty());
        Ok(())
    }

    /// A task whose worker asks to hold it as the answer is under way has
    /// started: it is not taken back, whether the engine has come to the
    /// request yet or not.
    #[test]
    fn test_a_task_asked_for_as_its_worker_stops_is_not_taken_back() -> R {
        let (s, b) = four_out_then(&[])?;
        assert!(s.started(2, 12));
        let line = s.arrivals(b, None).ok_or("no connection")?;
        line.arrived((3, 13));
        assert_eq!(sorted(&s.sweep(111)), [(4, Verdict::Lost, false)]);
        assert!(s.started(3, 13), "its request came in time");
        line.answered((3, 13));
        assert!(s.sweep(112).judged.is_empty());
        Ok(())
    }

    /// A task the answer lists stays with its worker, though the request to
    /// hold it is still on its way.
    #[test]
    fn test_a_listed_task_is_not_taken_back_before_it_is_asked_for() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        let line = s.arrivals(a, None);
        for n in 1..=2 {
            s.place(&handler(), task(n)?, 10 + n, lim(60_000, 600_000), 0)
                .ok_or("not placed")?;
        }
        let _ = s.close(a);
        let b = s.open(1, 2, &[], None, Arc::new(Frames::default()));
        let _ = s.arrivals(b, line);
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        assert!(s.probed(b, nonce, &[1], 110).judged);
        assert_eq!(sorted(&s.sweep(111)), [(2, Verdict::Lost, false)]);
        assert!(s.started(1, 11));
        Ok(())
    }

    /// A worker that serves something still runs what it has queued, sooner
    /// or later: nothing is taken back from it before its lease lapses.
    #[test]
    fn test_a_worker_that_still_serves_keeps_its_queued_tasks() -> R {
        let (s, _) = four_out_then(&["g"])?;
        assert!(s.sweep(111).judged.is_empty());
        assert!(s.started(2, 12));
        Ok(())
    }

    /// Two workers may share a key: one that stops says nothing of the
    /// other's tasks, though the other's connection is down just then.
    #[test]
    fn test_a_stopping_worker_gives_back_no_other_workers_tasks() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let other = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let _ = s.arrivals(other, None);
        s.place(&handler(), task(1)?, 11, lim(60_000, 600_000), 0)
            .ok_or("not placed")?;
        let _ = s.close(other);
        let b = s.open(1, 1, &[], None, Arc::new(Frames::default()));
        let _ = s.arrivals(b, None);
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        assert!(!s.probed(b, nonce, &[], 110).judged);
        assert!(s.sweep(111).judged.is_empty());
        assert!(s.started(1, 11));
        Ok(())
    }

    /// However often a step's task is dropped so, it counts nothing: that
    /// workers are stopped says nothing about the step.
    #[test]
    fn test_a_step_dropped_by_many_stopping_workers_never_counts() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        for k in 0..u64::from(MAX_TAKEN_BACK) + 3 {
            let (token, now) = (1 + 250 * k, 1_000 * k);
            let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
            let line = s.arrivals(a, None);
            s.place(&handler(), task(token)?, 9, lim(60_000, 600_000), now)
                .ok_or("not placed")?;
            let _ = s.close(a);
            let b = s.open(1, 1, &[], None, Arc::new(Frames::default()));
            let _ = s.arrivals(b, line);
            let nonce = s.greet(b, now).ok_or("no greeting")?;
            assert!(s.probed(b, nonce, &[], now).judged);
            assert_eq!(sorted(&s.sweep(now)), [(token, Verdict::Lost, false)]);
            let _ = s.close(b);
        }
        Ok(())
    }

    /// Places the task `token`, lets its lease lapse, and answers the probe
    /// without it: judged lost. Returns whether that counted.
    fn taken_back(
        s: &Serving,
        b: ServerId,
        token: u64,
        now: &mut u64,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        s.place(&handler(), task(token)?, token, lim(100, 600_000), *now)
            .ok_or("not placed")?;
        *now += 101;
        let nonce = nonce_of(&s.sweep(*now))?;
        assert!(s.probed(b, nonce, &[], *now).judged);
        let sw = s.sweep(*now + 1);
        assert_eq!(verdicts(&sw), vec![(token, Verdict::Lost, true)]);
        // Past the window its connection is given nothing for.
        *now += 300;
        Ok(sw.judged[0].started)
    }

    /// A step whose tasks keep being taken back without its worker asking to
    /// hold them (a payload that ends the worker before it asks): the first
    /// `MAX_TAKEN_BACK` count nothing, and every one after counts. Tokens 250
    /// apart are tasks of the same run.
    #[test]
    fn test_a_step_taken_back_too_often_without_being_asked_for_counts() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let mut now = 0;
        for k in 0..u64::from(MAX_TAKEN_BACK) {
            assert!(!taken_back(&s, b, 1 + 250 * k, &mut now)?, "take {k}");
        }
        assert_eq!(
            s.rooms().taken_back,
            vec![("p".to_owned(), "h".to_owned(), MAX_TAKEN_BACK)]
        );
        let next = 1 + 250 * u64::from(MAX_TAKEN_BACK);
        assert!(taken_back(&s, b, next, &mut now)?, "past the limit");
        assert!(
            taken_back(&s, b, next + 250, &mut now)?,
            "and every one after"
        );
        Ok(())
    }

    /// Any task of the step its worker asks to hold sets the count back to
    /// nothing; so does a cancel of its run.
    #[test]
    fn test_a_hold_sets_the_count_of_takes_back_to_nothing() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let mut now = 0;
        let mut token = 1;
        for _ in 0..MAX_TAKEN_BACK {
            assert!(!taken_back(&s, b, token, &mut now)?);
            token += 250;
        }
        assert_eq!(s.rooms().taken_back.len(), 1);
        // A task its worker asks to hold, and that then ends.
        s.place(&handler(), task(token)?, token, lim(100, 600_000), now)
            .ok_or("not placed")?;
        assert!(s.started(token, token));
        assert!(s.rooms().taken_back.is_empty());
        s.settle(token, now);
        token += 250;
        now += 200;
        // A whole limit of takes again, none counted.
        for k in 0..MAX_TAKEN_BACK {
            assert!(
                !taken_back(&s, b, token, &mut now)?,
                "take {k} after the hold"
            );
            token += 250;
        }
        let _ = s.release_run(task(token)?.run, now);
        assert!(s.rooms().taken_back.is_empty());
        Ok(())
    }

    /// One take is not shown: a reconnect may cause it.
    #[test]
    fn test_one_take_back_is_not_shown() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let mut now = 0;
        assert!(!taken_back(&s, b, 1, &mut now)?);
        assert!(s.rooms().taken_back.is_empty());
        assert!(!taken_back(&s, b, 251, &mut now)?);
        assert_eq!(s.rooms().taken_back.len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_new_connection_takes_nothing_until_its_first_probe_is_answered() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        // A worker held task 1 on a connection that dropped.
        let a = s.open(1, 3, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        s.close(a);
        // It reconnects, still running task 1 and task 9, a task taken
        // away from it before (or by an engine since restarted).
        let b = s.open(1, 3, &["h"], None, Arc::new(Frames::default()));
        let nonce = s.greet(b, 10).ok_or("no greeting")?;
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 10).is_none());
        assert_eq!(s.sweep(20).next, Some(60), "due when it goes unanswered");
        let p = s.probed(b, nonce, &[1, 9], 20);
        assert!(p.freed);
        // Task 1's lease moved here, and task 9 holds a room: one left.
        assert_eq!(s.held_by(b), vec![1]);
        let placed = s.pump(20, || Some(13), |_| LIMITS);
        assert_eq!(placed.len(), 1);
        assert!(s.place(&handler(), task(3)?, 14, LIMITS, 20).is_none());
        Ok(())
    }

    #[test]
    fn test_a_lease_of_another_key_does_not_move_on_a_first_answer() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        s.close(a);
        let b = s.open(2, 1, &["h"], None, Arc::new(Frames::default()));
        let nonce = s.greet(b, 10).ok_or("no greeting")?;
        let _ = s.probed(b, nonce, &[1], 20);
        assert!(s.held_by(b).is_empty());
        Ok(())
    }

    #[test]
    fn test_a_first_probe_unanswered_lets_the_connection_take_tasks() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.greet(a, 0).ok_or("no greeting")?;
        assert!(s.place(&handler(), task(1)?, 11, LIMITS, 10).is_none());
        let sw = s.sweep(50);
        assert!(sw.reopened && sw.dead.is_empty());
        assert_eq!(s.pump(50, || Some(12), |_| LIMITS).len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_heartbeat_after_the_probe_answer_keeps_the_task() -> R {
        let (s, a, nonce) = probed_at_100()?;
        assert!(s.probed(a, nonce, &[1], 0).judged);
        assert_eq!(s.renew(1, 11, a, 111, None), Found::Held(()));
        assert!(s.sweep(112).judged.is_empty());
        Ok(())
    }

    #[test]
    fn test_an_unanswered_probe_judges_the_task_dead_and_closes_the_connection() -> R {
        let (s, a, _) = probed_at_100()?;
        assert!(s.sweep(149).judged.is_empty());
        let sw = s.sweep(150);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Dead, false)]);
        assert_eq!(sw.dead.len(), 1);
        assert_eq!(sw.dead[0].1, worker_id(a));
        assert!(!s.serves("h"), "a dead connection is given nothing more");
        Ok(())
    }

    /// A task listed by a new connection moves there with its next message:
    /// its room there is counted once, and is free again when it ends.
    #[test]
    fn test_a_room_held_before_the_lease_moved_is_counted_once() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(15_000, 600_000), 0)
            .ok_or("not placed")?;
        assert!(s.started(1, 11));
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        let _ = s.probed(b, nonce, &[1], 110);
        assert!(matches!(s.renew(1, 11, b, 120, None), Found::Held(())));
        s.settle(1, 130);
        let _ = s.close(a);
        let sent = s.place(&handler(), task(2)?, 12, lim(15_000, 600_000), 140);
        assert!(sent.is_some(), "the room is still held after task 1 ended");
        Ok(())
    }

    /// The link goes as a result is recorded, before its answer is there. The
    /// worker still lists the task on its next connection, though the task
    /// is over and its room free: it takes no room there, and none twice
    /// from the last one.
    #[test]
    fn test_a_finished_task_listed_by_a_new_connection_takes_no_room_there() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        for n in 1..=2 {
            s.place(&handler(), task(n)?, 10 + n, lim(15_000, 600_000), 0)
                .ok_or("not placed")?;
            assert!(s.started(n, 10 + n));
        }
        s.settle(1, 10);
        let _ = s.close(a);
        let b = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        let nonce = s.greet(b, 100).ok_or("no greeting")?;
        let _ = s.probed(b, nonce, &[1, 2], 110);
        assert_eq!(s.held_by(b), vec![2]);
        // Its resent result is told so, and the other one ends too.
        assert_eq!(s.renew(1, 11, b, 120, None), Found::Settled);
        s.settle(2, 130);
        // Both rooms are free again, long after both leases are forgotten.
        assert!(s.sweep(60_000).judged.is_empty());
        for n in 3..=4 {
            let sent = s.place(&handler(), task(n)?, 10 + n, LIMITS, 60_000);
            assert!(sent.is_some(), "task {n} waits though nothing runs");
        }
        Ok(())
    }

    /// A busy connection holds only the leases its waiting requests name,
    /// by token and secret: its silent tasks are probed and judged as on an
    /// idle one, and a request naming a wrong secret or an unknown token
    /// holds nothing (D-087).
    #[test]
    fn test_a_request_waiting_on_a_busy_connection_holds_only_the_lease_it_names() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 4, &["h"], None, Arc::new(Frames::default()));
        for n in 1..=3 {
            s.place(&handler(), task(n)?, 10 + n, lim(100, 10_000), 0);
        }
        let arrivals = s.arrivals(a, None).ok_or("no connection")?;
        arrivals.arrived((1, 11));
        arrivals.arrived((2, 99));
        arrivals.arrived((7, 17));
        let sw = s.sweep(100);
        let nonce = nonce_of(&sw)?;
        assert!(s.probed(a, nonce, &[1, 2, 3], 100).judged);
        let mut judged = verdicts(&s.sweep(110));
        judged.sort_unstable_by_key(|j| j.0);
        assert_eq!(
            judged,
            vec![(2, Verdict::Frozen, true), (3, Verdict::Frozen, true)]
        );
        assert_eq!(s.held_by(a), vec![1], "the lease asked about is held");
        // Its request answered, the lease is judged as any other.
        arrivals.answered((1, 11));
        let sw = s.sweep(1_200);
        let nonce = nonce_of(&sw)?;
        assert!(s.probed(a, nonce, &[1], 1_200).judged);
        assert_eq!(verdicts(&s.sweep(1_210)), vec![(1, Verdict::Frozen, true)]);
        Ok(())
    }

    /// A line that serves again keeps its list of waiting requests: the new
    /// connection counts on it, so a request queued before still holds its
    /// lease once the lease moves there and the old connection is gone.
    #[test]
    fn test_a_list_kept_by_a_line_that_serves_again_still_holds_its_lease() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        let list = s.arrivals(a, None).ok_or("no connection")?;
        list.arrived((1, 11));
        let b = s.open(1, 2, &["h", "g"], None, Arc::new(Frames::default()));
        let kept = s
            .arrivals(b, Some(Arc::clone(&list)))
            .ok_or("no connection")?;
        assert!(Arc::ptr_eq(&kept, &list));
        let nonce = s.greet(b, 10).ok_or("no greeting")?;
        let _ = s.probed(b, nonce, &[1], 20);
        assert!(matches!(s.renew(1, 11, b, 30, None), Found::Held(())));
        let _ = s.close(a);
        let sw = s.sweep(500);
        assert!(sw.probes.is_empty(), "{:?}", sw.probes.len());
        assert!(sw.judged.is_empty());
        assert_eq!(s.held_by(b), vec![1]);
        Ok(())
    }

    #[test]
    fn test_a_lapsed_lease_with_no_connection_to_ask_is_dead_at_once() -> R {
        let s = Serving::default();
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        let _ = s.close(a);
        let sw = s.sweep(100);
        assert!(sw.probes.is_empty());
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Dead, false)]);
        assert!(sw.dead.is_empty(), "nothing left to close");
        Ok(())
    }

    #[test]
    fn test_a_second_lapse_waits_for_the_probe_already_out() -> R {
        let (s, a, nonce) = probed_at_100()?;
        s.place(&handler(), task(2)?, 12, lim(10, 10_000), 100);
        assert!(s.sweep(120).probes.is_empty(), "one probe at a time");
        assert!(s.probed(a, nonce, &[1, 2], 0).judged);
        let sw = s.sweep(121);
        assert_eq!(verdicts(&sw), vec![(1, Verdict::Frozen, true)]);
        assert_eq!(sw.probes.len(), 1, "then the next probe asks about 2");
        Ok(())
    }

    #[test]
    fn test_heartbeats_without_progress_judge_the_task_stalled() -> R {
        let s = Serving::default();
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        let l = Limits {
            silence_ms: 100,
            timeout_ms: 10_000,
            stall_ms: 300,
        };
        s.place(&handler(), task(1)?, 11, l, 0);
        // No progress reported yet: never stalled.
        for now in [50, 140, 230, 320, 410] {
            let _ = s.renew(1, 11, a, now, None);
            assert!(s.sweep(now).judged.is_empty());
        }
        let _ = s.renew(1, 11, a, 420, Some(5));
        let _ = s.renew(1, 11, a, 500, Some(6));
        for now in [590, 680, 770] {
            let _ = s.renew(1, 11, a, now, Some(6));
            assert!(s.sweep(now).judged.is_empty(), "at {now}");
        }
        let _ = s.renew(1, 11, a, 800, Some(6));
        assert_eq!(verdicts(&s.sweep(800)), vec![(1, Verdict::Stalled, true)]);
        Ok(())
    }

    #[test]
    fn test_three_marks_quarantine_a_connection_and_a_success_clears_them() -> R {
        let s = Serving::new(Judging {
            probe_ms: 50,
            quarantine_ms: 1_000,
        });
        let a = s.open(1, 4, &["h"], None, Arc::new(Frames::default()));
        let w = worker_id(a);
        assert!(!s.mark(w, 0) && !s.mark(w, 0));
        s.clear_marks(w);
        assert!(!s.mark(w, 0) && !s.mark(w, 0));
        assert!(s.mark(w, 10), "the third mark since the last success");
        assert!(s.place(&handler(), task(1)?, 11, LIMITS, 500).is_none());
        let sw = s.sweep(1_010);
        assert!(sw.reopened);
        assert_eq!(s.pump(1_010, || Some(12), |_| LIMITS).len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_cancelled_run_releases_its_tasks_and_forgets_those_waiting() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        let one = task(1)?;
        let run = one.run;
        s.place(&handler(), one, 11, LIMITS, 0);
        // Same run (task ids map to runs mod 250), waiting for room.
        s.place(&handler(), task(251)?, 12, LIMITS, 0);
        let cancels = s.release_run(run, 0);
        assert_eq!(cancels.len(), 1);
        assert_eq!((cancels[0].1.token.get(), cancels[0].1.secret), (1, 11));
        assert_eq!(s.tokens(), (HashSet::new(), HashSet::new()));
        assert!(s.held_by(a).is_empty());
        // Its worker may still run it: the room is held until a probe's
        // answer says otherwise.
        assert!(s.place(&handler(), task(2)?, 13, LIMITS, 1).is_none());
        let nonce = nonce_of(&s.sweep(100))?;
        assert!(s.probed(a, nonce, &[], 100).freed);
        assert_eq!(s.pump(100, || Some(14), |_| LIMITS).len(), 1);
        Ok(())
    }

    #[test]
    fn test_a_released_lease_says_where_its_cancel_goes() -> R {
        let s = Serving::default();
        let a = s.open(1, 2, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        s.place(&handler(), task(2)?, 12, LIMITS, 0);
        assert!(matches!(s.release(1, 0), Some(Some(_))));
        assert!(s.release(1, 0).is_none());
        let _ = s.close(a);
        assert!(
            matches!(s.release(2, 0), Some(None)),
            "no Cancel to a closed connection"
        );
        Ok(())
    }

    #[test]
    fn test_a_wrong_secret_is_forged_and_an_unknown_token_unknown() -> R {
        let s = Serving::default();
        let a = s.open(7, 4, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        assert!(matches!(s.find(1, 12, a), Found::Forged { key_id: 7 }));
        assert_eq!(s.renew(1, 12, a, 5, None), Found::Forged { key_id: 7 });
        assert!(matches!(s.find(2, 11, a), Found::Unknown));
        assert!(matches!(s.find(1, 11, a), Found::Held(_)));
        Ok(())
    }

    #[test]
    fn test_a_lease_moves_to_the_workers_next_connection_and_keeps_its_room() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        // The connection drops: its lease stays, and nobody serves "h".
        assert_eq!(s.close(a), vec![handler()]);
        assert!(!s.serves("h"));
        assert!(held(&s).contains(&1));
        // The worker reconnects; its heartbeat moves the lease, which then
        // fills the new connection's room.
        let b = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        assert_eq!(s.renew(1, 11, b, 2, None), Found::Held(()));
        assert_eq!(s.held_by(b), vec![1]);
        assert!(s.place(&handler(), task(2)?, 12, LIMITS, 2).is_none());
        Ok(())
    }

    #[test]
    fn test_a_settled_result_is_known_for_one_window_then_forgotten() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 10_000), 0);
        s.settle(1, 10);
        assert!(matches!(s.find(1, 11, a), Found::Settled));
        assert!(!held(&s).contains(&1), "a settled lease is not held");
        let _ = s.sweep(111);
        assert!(matches!(s.find(1, 11, a), Found::Unknown));
        Ok(())
    }

    #[test]
    fn test_a_task_past_its_timeout_is_timed_out() -> R {
        let s = Serving::default();
        let a = s.open(1, 1, &["h"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, lim(100, 500), 0);
        let _ = s.renew(1, 11, a, 450, None);
        assert!(s.sweep(499).judged.is_empty());
        assert_eq!(verdicts(&s.sweep(500)), vec![(1, Verdict::TimedOut, true)]);
        assert!(s.release(1, 0).is_none(), "the sweep ended the lease");
        Ok(())
    }

    #[test]
    fn test_the_pump_stops_without_a_secret() -> R {
        let s = Serving::default();
        s.open(1, 4, &["x"], None, Arc::new(Frames::default()));
        s.place(&handler(), task(1)?, 11, LIMITS, 0);
        // "h" has no server, so its task waits; then one appears.
        s.open(2, 4, &["h"], None, Arc::new(Frames::default()));
        assert!(s.pump(0, || None, |_| LIMITS).is_empty());
        assert_eq!(s.pump(0, || Some(5), |_| LIMITS).len(), 1);
        Ok(())
    }
}
