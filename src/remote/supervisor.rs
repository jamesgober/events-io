//! The supervisor for worker processes (PLAN 6.11, D-075): it starts them
//! from a command line, restarts them when they exit, and kills them when
//! the engine's monitor retires them, so "delete the bad worker and start
//! a new one" is literal for process workers.
//!
//! **Which process owns a connection.** Each child gets
//! [`INSTANCE_ENV`] in its environment: the supervisor's random tag, the
//! child's index and its generation (how many times that index was
//! started). A connected engine sends the value with its `Serve`, and the
//! engine reports it in [`MonitorEvent::RemoteWorkerJoined`] and the
//! snapshot. The supervisor kills only a process whose instance carries
//! its own tag and its current generation: never a process it did not
//! start, and never a restarted child for its predecessor's verdict.
//!
//! **Exit without polling.** A child's standard output and error are piped
//! to a thread each, which forwards its lines (or drops them) until the
//! pipe ends. Both ended means the child exited; the control thread then
//! reaps it. A thread blocked in `Child::wait` would hold the child, and
//! the control thread could not kill it.

use crate::locks::Mutex;
use std::{
    collections::HashMap,
    ffi::{OsStr, OsString},
    io::{self, BufRead, BufReader, Read, Write},
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, PoisonError,
        atomic::{AtomicU8, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crate::{Engine, Monitor, MonitorEvent, MonitorSink, remote::wire::MAX_INSTANCE};

/// The environment variable that names a supervised process's instance.
/// A connected engine reads it once when built and sends it to the engine
/// with what it serves; it is set by [`Supervisor`] and needs no handling
/// in the worker's code.
///
/// # Examples
///
/// ```
/// assert_eq!(events_io::INSTANCE_ENV, "EVENTS_IO_INSTANCE");
/// ```
pub const INSTANCE_ENV: &str = "EVENTS_IO_INSTANCE";

/// The most instances one supervisor runs.
const MAX_INSTANCES: usize = 1024;

/// A child that stayed up this long restarts after the shortest pause
/// again.
const STABLE_AFTER: Duration = Duration::from_secs(60);

/// This process's instance, if a supervisor started it.
pub(crate) fn instance_of_env() -> Option<String> {
    std::env::var(INSTANCE_ENV)
        .ok()
        .filter(|s| !s.is_empty() && s.len() <= MAX_INSTANCE)
}

fn lock<T>(m: &Mutex<T>) -> crate::locks::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Starts worker processes and keeps them running (feature `remote`).
///
/// Each instance runs `program` with the arguments and environment given,
/// plus [`INSTANCE_ENV`]. One that exits is started again, after a pause
/// that doubles from the shortest (100 ms) to the longest (30 s) while it
/// keeps exiting within a minute of starting. One whose connection the
/// engine retires, because it answered no probe (`Dead`) or kept failing
/// where others succeed (`Misbehaving`), is killed, and so started again.
///
/// The supervisor watches the engine's monitor through any [`Engine`] with
/// the right to: the one that owns the ledger, or one connected with
/// `Rights::MONITOR`, on the workers' host. A killed worker is a crash to
/// the engine: its tasks are sent again when their leases lapse, and an
/// at-most-once step it was running is dead-lettered as `EffectUnknown`.
///
/// # Examples
///
/// ```no_run
/// use events_io::{Engine, RemoteKey, Supervisor};
/// let engine = Engine::builder()
///     .connect(&["engine.internal:7400"], RemoteKey::new(3, &[7u8; 32]))
///     .build()?;
/// let workers = Supervisor::new("/usr/local/bin/media-worker")
///     .arg("--config")
///     .arg("/etc/media-worker.toml")
///     .instances(4)
///     .start(&engine)?;
/// // ...
/// workers.stop();
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct Supervisor {
    program: OsString,
    args: Vec<OsString>,
    envs: Vec<(OsString, OsString)>,
    dir: Option<PathBuf>,
    instances: usize,
    backoff: (Duration, Duration),
    forward: bool,
    name: String,
}

impl Supervisor {
    /// A supervisor for one instance of `program`.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker");
    /// # let _ = s;
    /// ```
    pub fn new(program: impl AsRef<OsStr>) -> Self {
        let program = program.as_ref().to_owned();
        let name = std::path::Path::new(&program)
            .file_stem()
            .map_or_else(|| "worker".to_owned(), |s| s.to_string_lossy().into_owned());
        Self {
            program,
            args: Vec::new(),
            envs: Vec::new(),
            dir: None,
            instances: 1,
            backoff: (Duration::from_millis(100), Duration::from_secs(30)),
            forward: true,
            name,
        }
    }

    /// Adds an argument.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").arg("--verbose");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.args.push(arg.as_ref().to_owned());
        self
    }

    /// Adds arguments.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").args(["--queue", "thumbs"]);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.args
            .extend(args.into_iter().map(|a| a.as_ref().to_owned()));
        self
    }

    /// Sets an environment variable for every instance.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").env("RUST_LOG", "info");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn env(mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> Self {
        self.envs
            .push((key.as_ref().to_owned(), value.as_ref().to_owned()));
        self
    }

    /// Sets the directory the instances run in.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").current_dir("/srv/media");
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn current_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.dir = Some(dir.into());
        self
    }

    /// How many instances run at once (default 1, at most 1,024).
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").instances(4);
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn instances(mut self, n: usize) -> Self {
        self.instances = n.clamp(1, MAX_INSTANCES);
        self
    }

    /// The pause before a restart: `shortest` after a child that stayed up
    /// for a minute, doubling up to `longest` while it keeps exiting sooner
    /// (default 100 ms and 30 s).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// let s = events_io::Supervisor::new("media-worker")
    ///     .restart_backoff(Duration::from_millis(500), Duration::from_secs(60));
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn restart_backoff(mut self, shortest: Duration, longest: Duration) -> Self {
        let shortest = shortest.max(Duration::from_millis(1));
        self.backoff = (shortest, longest.max(shortest));
        self
    }

    /// Drops the instances' output instead of forwarding it. By default
    /// each line a child writes is written to this process's standard
    /// output or error, after the program's name and the instance's index.
    ///
    /// # Examples
    ///
    /// ```
    /// let s = events_io::Supervisor::new("media-worker").discard_output();
    /// # let _ = s;
    /// ```
    #[must_use]
    pub fn discard_output(mut self) -> Self {
        self.forward = false;
        self
    }

    /// Starts every instance, and watches `engine`'s monitor to kill those
    /// it retires.
    ///
    /// # Errors
    ///
    /// An instance could not be started (the program is missing, or not
    /// executable); none is left running.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let engine = events_io::Engine::memory()?;
    /// let workers = events_io::Supervisor::new("media-worker").start(&engine)?;
    /// workers.stop();
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn start(self, engine: &Engine) -> io::Result<Supervising> {
        let mut b = [0u8; 8];
        let _ = mod_rand::tier3::fill_bytes(&mut b);
        let tag = format!("{:016x}", u64::from_le_bytes(b));
        let monitor = engine.monitor();
        let (tx, rx) = mpsc::channel();
        // The watch starts before the first child, so no join is missed.
        let watch = monitor.watch(Forward(tx.clone()));
        let epoch = Instant::now();
        let mut plan = Plan::new(tag, self.instances, self.backoff, STABLE_AFTER);
        let mut children: Vec<Option<Child>> = (0..self.instances).map(|_| None).collect();
        let report = Arc::new(Mutex::new(Vec::new()));
        for i in 0..self.instances {
            let generation = plan.next_generation(i);
            match self.spawn(&plan, i, generation, &tx) {
                Ok(child) => {
                    plan.started(i, generation, child.id(), 0);
                    children[i] = Some(child);
                }
                Err(e) => {
                    for c in children.iter_mut().flatten() {
                        let _ = c.kill();
                        let _ = c.wait();
                    }
                    return Err(e);
                }
            }
        }
        *lock(&report) = plan.report();
        let control = Control {
            supervisor: self,
            plan,
            children,
            monitor,
            tx: tx.clone(),
            report: Arc::clone(&report),
            epoch,
            rechecks: Vec::new(),
        };
        // A thread that cannot start drops `control`, which kills the
        // children.
        let thread = std::thread::Builder::new()
            .name("events-io-supervisor".into())
            .spawn(move || control.run(&rx))?;
        Ok(Supervising {
            tx,
            thread: Some(thread),
            report,
            _watch: watch,
        })
    }

    fn spawn(&self, plan: &Plan, i: usize, generation: u64, tx: &Sender<Msg>) -> io::Result<Child> {
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args)
            .envs(self.envs.iter().map(|(k, v)| (k, v)))
            .env(INSTANCE_ENV, plan.instance(i, generation))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(d) = &self.dir {
            cmd.current_dir(d);
        }
        let mut child = cmd.spawn()?;
        let open = Arc::new(AtomicU8::new(2));
        let prefix = format!("[{} {i}] ", self.name);
        let out = child.stdout.take();
        let err = child.stderr.take();
        for (stream, to_err) in [
            (out.map(|s| Box::new(s) as Box<dyn Read + Send>), false),
            (err.map(|s| Box::new(s) as Box<dyn Read + Send>), true),
        ] {
            let open = Arc::clone(&open);
            let tx = tx.clone();
            let prefix = prefix.clone();
            let forward = self.forward;
            let ended = move || {
                if open.fetch_sub(1, Ordering::AcqRel) == 1 {
                    let _ = tx.send(Msg::Exited { i, generation });
                }
            };
            match stream {
                Some(s) => {
                    let spawned = std::thread::Builder::new()
                        .name("events-io-supervisor-output".into())
                        .spawn(move || {
                            pass_lines(s, forward, to_err, &prefix);
                            ended();
                        });
                    if spawned.is_err() {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(io::Error::other("could not start an output thread"));
                    }
                }
                None => ended(),
            }
        }
        Ok(child)
    }
}

/// Forwards `s`'s lines, after `prefix`, to this process's standard output
/// or error, or drops them, until it ends.
fn pass_lines(s: Box<dyn Read + Send>, forward: bool, to_err: bool, prefix: &str) {
    let mut r = BufReader::new(s);
    let mut line = Vec::new();
    loop {
        line.clear();
        match r.read_until(b'\n', &mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {
                if !forward {
                    continue;
                }
                if !line.ends_with(b"\n") {
                    line.push(b'\n');
                }
                let _ = if to_err {
                    let mut e = io::stderr().lock();
                    e.write_all(prefix.as_bytes())
                        .and_then(|()| e.write_all(&line))
                } else {
                    let mut o = io::stdout().lock();
                    o.write_all(prefix.as_bytes())
                        .and_then(|()| o.write_all(&line))
                };
            }
        }
    }
}

/// The running supervisor. Dropping it stops it, as [`stop`](Self::stop)
/// does.
pub struct Supervising {
    tx: Sender<Msg>,
    thread: Option<JoinHandle<()>>,
    report: Arc<Mutex<Vec<WorkerProcess>>>,
    _watch: crate::WatchHandle,
}

impl std::fmt::Debug for Supervising {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Supervising")
            .field("instances", &*lock(&self.report))
            .finish_non_exhaustive()
    }
}

impl Supervising {
    /// Each instance: its process, and how often it was started, exited
    /// and was killed.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let engine = events_io::Engine::memory()?;
    /// let workers = events_io::Supervisor::new("media-worker").start(&engine)?;
    /// for i in workers.instances() {
    ///     println!("{} pid {:?}: {} starts, {} kills", i.index, i.pid, i.starts, i.kills);
    /// }
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn instances(&self) -> Vec<WorkerProcess> {
        lock(&self.report).clone()
    }

    /// Kills every instance and waits for each to exit. A killed worker is
    /// a crash to the engine, which sends its tasks again.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let engine = events_io::Engine::memory()?;
    /// let workers = events_io::Supervisor::new("media-worker").start(&engine)?;
    /// workers.stop();
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        if let Some(t) = self.thread.take() {
            let _ = self.tx.send(Msg::Stop);
            let _ = t.join();
        }
    }
}

impl Drop for Supervising {
    fn drop(&mut self) {
        self.halt();
    }
}

/// One supervised instance, as [`Supervising::instances`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerProcess {
    /// Its index, from 0.
    pub index: usize,
    /// Its value of [`INSTANCE_ENV`] now: the supervisor's tag, the index
    /// and the generation.
    pub instance: String,
    /// Its process id while it runs.
    pub pid: Option<u32>,
    /// How many times it was started.
    pub starts: u64,
    /// How many times it exited (killed or not).
    pub exits: u64,
    /// How many times the supervisor killed it for a verdict.
    pub kills: u64,
    /// How it last exited.
    pub last_exit: Option<ExitStatus>,
    /// Why it last could not be started, if it could not.
    pub last_error: Option<String>,
}

/// What the control thread is told.
enum Msg {
    Event(MonitorEvent),
    Exited { i: usize, generation: u64 },
    Stop,
}

/// The watch: the events the supervisor acts on, sent to its thread.
struct Forward(Sender<Msg>);

impl MonitorSink for Forward {
    fn event(&mut self, event: &MonitorEvent) {
        if matches!(
            event,
            MonitorEvent::RemoteWorkerJoined { .. }
                | MonitorEvent::WorkerRetired { .. }
                | MonitorEvent::Dropped { .. }
        ) {
            let _ = self.0.send(Msg::Event(event.clone()));
        }
    }
}

/// The control thread's state.
struct Control {
    supervisor: Supervisor,
    plan: Plan,
    children: Vec<Option<Child>>,
    monitor: Monitor,
    tx: Sender<Msg>,
    report: Arc<Mutex<Vec<WorkerProcess>>>,
    epoch: Instant,
    /// Children whose output ended but which still ran: (index,
    /// generation, when to look again, the pause after that).
    rechecks: Vec<(usize, u64, u64, u64)>,
}

impl Control {
    fn now(&self) -> u64 {
        millis(self.epoch.elapsed())
    }

    fn run(mut self, rx: &Receiver<Msg>) {
        loop {
            let now = self.now();
            self.due(now);
            *lock(&self.report) = self.plan.report();
            let next = self
                .plan
                .next_restart()
                .into_iter()
                .chain(self.rechecks.iter().map(|r| r.2))
                .min();
            let msg = match next {
                Some(at) => {
                    let wait = Duration::from_millis(at.saturating_sub(self.now()));
                    match rx.recv_timeout(wait) {
                        Ok(m) => m,
                        Err(RecvTimeoutError::Timeout) => continue,
                        Err(RecvTimeoutError::Disconnected) => Msg::Stop,
                    }
                }
                None => rx.recv().unwrap_or(Msg::Stop),
            };
            match msg {
                Msg::Stop => break,
                Msg::Exited { i, generation } => self.reap(i, generation, 50),
                Msg::Event(e) => self.event(&e),
            }
        }
        // Dropping `self` kills every child.
    }

    fn event(&mut self, e: &MonitorEvent) {
        match e {
            MonitorEvent::RemoteWorkerJoined {
                worker, instance, ..
            } => self.plan.joined(*worker, instance.as_deref()),
            MonitorEvent::WorkerRetired { worker, .. } => {
                if let Some((i, generation)) = self.plan.retired(*worker) {
                    self.kill(i, generation);
                }
            }
            MonitorEvent::Dropped { .. } => self.catch_up(),
            _ => {}
        }
    }

    /// Events were dropped: what they would have said, from a snapshot.
    fn catch_up(&mut self) {
        let Ok(s) = self.monitor.snapshot() else {
            return;
        };
        for w in &s.remote_workers {
            self.plan.joined(w.worker, w.instance.as_deref());
        }
        for r in &s.retired {
            if let Some((i, generation)) = self.plan.retired(r.worker) {
                self.kill(i, generation);
            }
        }
    }

    fn kill(&mut self, i: usize, generation: u64) {
        if !self.plan.is_current(i, generation) {
            return;
        }
        if let Some(c) = self.children.get_mut(i).and_then(Option::as_mut) {
            let _ = c.kill();
            self.plan.killed(i);
        }
    }

    /// The child `i` of `generation` closed its output: reaped if it
    /// exited, otherwise looked at again after `pause_ms`.
    fn reap(&mut self, i: usize, generation: u64, pause_ms: u64) {
        if !self.plan.is_current(i, generation) {
            return;
        }
        let Some(child) = self.children.get_mut(i).and_then(Option::as_mut) else {
            return;
        };
        match child.try_wait() {
            Ok(Some(status)) => {
                self.children[i] = None;
                let now = self.now();
                self.plan.exited(i, Some(status), None, now);
            }
            Ok(None) => {
                let at = self.now().saturating_add(pause_ms);
                self.rechecks
                    .push((i, generation, at, (pause_ms * 2).min(2_000)));
            }
            Err(e) => {
                self.children[i] = None;
                let now = self.now();
                self.plan.exited(i, None, Some(e.to_string()), now);
            }
        }
    }

    /// Restarts and rechecks that are due.
    fn due(&mut self, now: u64) {
        let rechecks = std::mem::take(&mut self.rechecks);
        for (i, generation, at, pause) in rechecks {
            if at <= now {
                self.reap(i, generation, pause);
            } else {
                self.rechecks.push((i, generation, at, pause));
            }
        }
        for i in self.plan.due(now) {
            let generation = self.plan.next_generation(i);
            match self.supervisor.spawn(&self.plan, i, generation, &self.tx) {
                Ok(child) => {
                    self.plan.started(i, generation, child.id(), now);
                    self.children[i] = Some(child);
                }
                Err(e) => self.plan.exited(i, None, Some(e.to_string()), now),
            }
        }
    }
}

impl Drop for Control {
    /// Kills every child and waits for it to exit.
    fn drop(&mut self) {
        for c in self.children.iter_mut().flatten() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

/// Which child runs, which to start when, and which connection is whose:
/// the supervisor's decisions, kept apart from processes so they are
/// tested on their own.
struct Plan {
    tag: String,
    slots: Vec<Slot>,
    /// Remote worker number to (index, generation), for this supervisor's
    /// instances only.
    owners: HashMap<u32, (usize, u64)>,
    shortest: u64,
    longest: u64,
    stable: u64,
}

#[derive(Default)]
struct Slot {
    generation: u64,
    running: bool,
    pid: Option<u32>,
    started_at: u64,
    pause: u64,
    restart_at: Option<u64>,
    starts: u64,
    exits: u64,
    kills: u64,
    last_exit: Option<ExitStatus>,
    last_error: Option<String>,
}

impl Plan {
    fn new(tag: String, n: usize, backoff: (Duration, Duration), stable: Duration) -> Self {
        let shortest = millis(backoff.0);
        Self {
            tag,
            slots: (0..n)
                .map(|_| Slot {
                    pause: shortest,
                    ..Slot::default()
                })
                .collect(),
            owners: HashMap::new(),
            shortest,
            longest: millis(backoff.1),
            stable: millis(stable),
        }
    }

    fn instance(&self, i: usize, generation: u64) -> String {
        format!("{}-{i}-{generation}", self.tag)
    }

    /// The (index, generation) an instance names, if it is one of ours.
    fn ours(&self, instance: &str) -> Option<(usize, u64)> {
        let rest = instance
            .strip_prefix(self.tag.as_str())?
            .strip_prefix('-')?;
        let (i, generation) = rest.split_once('-')?;
        let i: usize = i.parse().ok()?;
        let generation: u64 = generation.parse().ok()?;
        (i < self.slots.len()).then_some((i, generation))
    }

    fn is_current(&self, i: usize, generation: u64) -> bool {
        self.slots
            .get(i)
            .is_some_and(|s| s.running && s.generation == generation)
    }

    fn next_generation(&self, i: usize) -> u64 {
        self.slots.get(i).map_or(1, |s| s.generation + 1)
    }

    fn started(&mut self, i: usize, generation: u64, pid: u32, now: u64) {
        if let Some(s) = self.slots.get_mut(i) {
            s.generation = generation;
            s.running = true;
            s.pid = Some(pid);
            s.started_at = now;
            s.restart_at = None;
            s.starts += 1;
            s.last_error = None;
        }
    }

    /// A connection joined: recorded if it is one of our running children.
    fn joined(&mut self, worker: u32, instance: Option<&str>) {
        if let Some((i, generation)) = instance.and_then(|s| self.ours(s))
            && self.is_current(i, generation)
        {
            self.owners.insert(worker, (i, generation));
        }
    }

    /// The child to kill for a retired connection: ours, and still the
    /// generation that opened it.
    fn retired(&self, worker: u32) -> Option<(usize, u64)> {
        let (i, generation) = *self.owners.get(&worker)?;
        self.is_current(i, generation).then_some((i, generation))
    }

    fn killed(&mut self, i: usize) {
        if let Some(s) = self.slots.get_mut(i) {
            s.kills += 1;
        }
    }

    /// The child `i` exited (or could not be started): it restarts after
    /// its pause, which doubles while it keeps exiting soon after starting.
    fn exited(&mut self, i: usize, status: Option<ExitStatus>, error: Option<String>, now: u64) {
        let (shortest, longest, stable) = (self.shortest, self.longest, self.stable);
        let Some(s) = self.slots.get_mut(i) else {
            return;
        };
        let generation = s.generation;
        if s.running {
            s.exits += 1;
            if now.saturating_sub(s.started_at) >= stable {
                s.pause = shortest;
            }
        }
        s.running = false;
        s.pid = None;
        s.last_exit = status.or(s.last_exit);
        if error.is_some() {
            s.last_error = error;
        }
        s.restart_at = Some(now.saturating_add(s.pause));
        s.pause = s.pause.saturating_mul(2).min(longest);
        self.owners
            .retain(|_, (oi, og)| !(*oi == i && *og == generation));
    }

    /// The instances due to start at `now`.
    fn due(&mut self, now: u64) -> Vec<usize> {
        let mut out = Vec::new();
        for (i, s) in self.slots.iter_mut().enumerate() {
            if !s.running && s.restart_at.is_some_and(|at| at <= now) {
                s.restart_at = None;
                out.push(i);
            }
        }
        out
    }

    fn next_restart(&self) -> Option<u64> {
        self.slots.iter().filter_map(|s| s.restart_at).min()
    }

    fn report(&self) -> Vec<WorkerProcess> {
        self.slots
            .iter()
            .enumerate()
            .map(|(i, s)| WorkerProcess {
                index: i,
                instance: self.instance(i, s.generation),
                pid: s.pid,
                starts: s.starts,
                exits: s.exits,
                kills: s.kills,
                last_exit: s.last_exit,
                last_error: s.last_error.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
