//! What the engine's state looks like on a link (D-070): the answers to
//! queries (a snapshot, a run, a task list, the dead letters) and the
//! monitor events a watch receives, each in one canonical encoding.
//!
//! The connected side decodes these from the engine, so every count and
//! length is checked before anything is allocated, as in the wire format,
//! and whatever decodes encodes back to the same bytes (fuzzed through
//! `wire_decode`). Names the engine uses as fixed texts (a health check's
//! component, a refusal's signal path) travel as text and come back as the
//! connected side's own copy of that text, or as "unknown" for one a newer
//! engine added.

use std::net::{IpAddr, SocketAddr};

use crate::{
    DeadLetter, DeadLetterKind, MonitorEvent, RunId,
    engine::monitor::{
        AttemptFailure, ComponentHealth, Health, LedgerInfo, PipelineRuns, RemoteWorker,
        RetiredWorker, RunDetail, RunStatus, Snapshot, StepDetail, StepLatency, StepStatus, Stuck,
        TaskInfo, WorkerInfo, WorkerState,
    },
    id::EventId,
    ledger::{
        codec::{DecodeError, EncodeError, NAME_MAX, REASON_MAX, Reader, put_bytes, put_varint},
        entry::Verdict,
    },
};

/// The longest free text a view carries (a reason, a detail).
const TEXT_MAX: usize = 64 * 1024;

/// The most items in one list of a view.
const LIST_MAX: usize = 1 << 20;

/// The health checks' components, as the engine names them.
const COMPONENTS: [&str; 7] = [
    "monitor",
    "ledger",
    "workers",
    "acknowledger",
    "remote rooms",
    "local alone",
    "unsettled effects",
];

/// The link refusals' signal paths.
const PATHS: [&str; 11] = [
    "remote.hello.malformed",
    "remote.key.unknown",
    "remote.handshake.failed",
    "remote.frame.refused",
    "remote.frame.oversize",
    "remote.message.refused",
    "remote.rights.exceeded",
    "remote.source.refused",
    "remote.source.banned",
    "remote.define",
    "remote.hello.slow",
];

fn known(table: &[&'static str], s: &str) -> &'static str {
    table
        .iter()
        .find(|t| **t == s)
        .copied()
        .unwrap_or("unknown")
}

// ------------------------------------------------------------------ writing

struct W(Vec<u8>);

impl W {
    fn u(&mut self, v: u64) {
        put_varint(&mut self.0, v);
    }

    fn n(&mut self, v: usize) {
        self.u(u64::try_from(v).unwrap_or(u64::MAX));
    }

    fn b(&mut self, v: bool) {
        self.0.push(u8::from(v));
    }

    fn byte(&mut self, v: u8) {
        self.0.push(v);
    }

    fn id(&mut self, v: [u8; 16]) {
        self.0.extend_from_slice(&v);
    }

    fn s(&mut self, v: &str, max: usize, what: &'static str) -> Result<(), EncodeError> {
        put_bytes(&mut self.0, v.as_bytes(), max, what)
    }

    fn name(&mut self, v: &str) -> Result<(), EncodeError> {
        self.s(v, NAME_MAX, "name over its limit")
    }

    fn text(&mut self, v: &str) -> Result<(), EncodeError> {
        self.s(v, TEXT_MAX, "text over its limit")
    }

    fn opt_u(&mut self, v: Option<u64>) {
        match v {
            None => self.byte(0),
            Some(v) => {
                self.byte(1);
                self.u(v);
            }
        }
    }

    fn opt_u32(&mut self, v: Option<u32>) {
        self.opt_u(v.map(u64::from));
    }

    fn opt_text(&mut self, v: Option<&str>) -> Result<(), EncodeError> {
        match v {
            None => self.byte(0),
            Some(v) => {
                self.byte(1);
                self.text(v)?;
            }
        }
        Ok(())
    }

    fn len(&mut self, n: usize) -> Result<(), EncodeError> {
        if n > LIST_MAX {
            return Err(EncodeError {
                reason: "list over its limit",
                sealing: false,
            });
        }
        self.n(n);
        Ok(())
    }

    fn ip(&mut self, ip: IpAddr) {
        match ip {
            IpAddr::V4(a) => {
                self.byte(4);
                self.0.extend_from_slice(&a.octets());
            }
            IpAddr::V6(a) => {
                self.byte(6);
                self.0.extend_from_slice(&a.octets());
            }
        }
    }

    fn opt_ip(&mut self, ip: Option<IpAddr>) {
        match ip {
            None => self.byte(0),
            Some(ip) => self.ip(ip),
        }
    }

    fn opt_peer(&mut self, peer: Option<SocketAddr>) {
        match peer {
            None => self.byte(0),
            Some(p) => {
                self.ip(p.ip());
                self.u(u64::from(p.port()));
            }
        }
    }
}

// ------------------------------------------------------------------ reading

fn bool_of(r: &mut Reader<'_>) -> Result<bool, DecodeError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => r.err("bad flag"),
    }
}

fn n_of(r: &mut Reader<'_>) -> Result<usize, DecodeError> {
    let v = r.varint()?;
    match usize::try_from(v) {
        Ok(n) => Ok(n),
        Err(_) => r.err("count past this platform"),
    }
}

fn name_of(r: &mut Reader<'_>) -> Result<String, DecodeError> {
    Ok(r.str(NAME_MAX, "name over its limit")?.to_owned())
}

fn text_of(r: &mut Reader<'_>) -> Result<String, DecodeError> {
    Ok(r.str(TEXT_MAX, "text over its limit")?.to_owned())
}

fn opt_u_of(r: &mut Reader<'_>) -> Result<Option<u64>, DecodeError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(r.varint()?)),
        _ => r.err("bad presence flag"),
    }
}

fn opt_u32_of(r: &mut Reader<'_>) -> Result<Option<u32>, DecodeError> {
    match opt_u_of(r)? {
        None => Ok(None),
        Some(v) => match u32::try_from(v) {
            Ok(v) => Ok(Some(v)),
            Err(_) => r.err("number over its limit"),
        },
    }
}

fn u32_of(r: &mut Reader<'_>) -> Result<u32, DecodeError> {
    r.u32()
}

fn opt_text_of(r: &mut Reader<'_>) -> Result<Option<String>, DecodeError> {
    match r.u8()? {
        0 => Ok(None),
        1 => Ok(Some(text_of(r)?)),
        _ => r.err("bad presence flag"),
    }
}

fn run_of(r: &mut Reader<'_>) -> Result<RunId, DecodeError> {
    Ok(RunId::from_bytes(r.fixed16()?))
}

fn ip_after(r: &mut Reader<'_>, tag: u8) -> Result<IpAddr, DecodeError> {
    match tag {
        4 => {
            let mut a = [0u8; 4];
            for b in &mut a {
                *b = r.u8()?;
            }
            Ok(IpAddr::from(a))
        }
        6 => Ok(IpAddr::from(r.fixed16()?)),
        _ => r.err("bad address"),
    }
}

fn opt_ip_of(r: &mut Reader<'_>) -> Result<Option<IpAddr>, DecodeError> {
    match r.u8()? {
        0 => Ok(None),
        tag => Ok(Some(ip_after(r, tag)?)),
    }
}

fn opt_peer_of(r: &mut Reader<'_>) -> Result<Option<SocketAddr>, DecodeError> {
    match r.u8()? {
        0 => Ok(None),
        tag => {
            let ip = ip_after(r, tag)?;
            Ok(Some(SocketAddr::new(ip, r.u16()?)))
        }
    }
}

/// A list's length, checked against what is left (`min` bytes an item).
fn list_of(r: &mut Reader<'_>, min: usize) -> Result<usize, DecodeError> {
    r.count(LIST_MAX, min, "list over its limit")
}

fn verdict_of(r: &mut Reader<'_>) -> Result<Verdict, DecodeError> {
    let c = r.u8()?;
    match Verdict::from_code(c) {
        Some(v) => Ok(v),
        None => r.err("unknown verdict"),
    }
}

fn finish<T>(r: &Reader<'_>, v: T) -> Result<T, DecodeError> {
    if r.is_empty() {
        Ok(v)
    } else {
        r.err("bytes after the view")
    }
}

// --------------------------------------------------------- the small enums

const fn run_status(s: RunStatus) -> u8 {
    match s {
        RunStatus::Running => 1,
        RunStatus::Compensating => 2,
        RunStatus::Completed => 3,
        RunStatus::Compensated => 4,
        RunStatus::Cancelled => 5,
        RunStatus::DeadLettered => 6,
    }
}

fn run_status_of(r: &mut Reader<'_>) -> Result<RunStatus, DecodeError> {
    Ok(match r.u8()? {
        1 => RunStatus::Running,
        2 => RunStatus::Compensating,
        3 => RunStatus::Completed,
        4 => RunStatus::Compensated,
        5 => RunStatus::Cancelled,
        6 => RunStatus::DeadLettered,
        _ => return r.err("unknown run status"),
    })
}

fn put_step_status(w: &mut W, s: StepStatus) {
    match s {
        StepStatus::Waiting => w.byte(1),
        StepStatus::Ready => w.byte(2),
        StepStatus::Running => w.byte(3),
        StepStatus::Retrying { at_ms } => {
            w.byte(4);
            w.u(at_ms);
        }
        StepStatus::Done => w.byte(5),
        StepStatus::Skipped => w.byte(6),
        StepStatus::Failed => w.byte(7),
    }
}

fn step_status_of(r: &mut Reader<'_>) -> Result<StepStatus, DecodeError> {
    Ok(match r.u8()? {
        1 => StepStatus::Waiting,
        2 => StepStatus::Ready,
        3 => StepStatus::Running,
        4 => StepStatus::Retrying { at_ms: r.varint()? },
        5 => StepStatus::Done,
        6 => StepStatus::Skipped,
        7 => StepStatus::Failed,
        _ => return r.err("unknown step status"),
    })
}

const fn health(h: Health) -> u8 {
    match h {
        Health::Ok => 1,
        Health::Slow => 2,
        Health::Down => 3,
    }
}

fn health_of(r: &mut Reader<'_>) -> Result<Health, DecodeError> {
    Ok(match r.u8()? {
        1 => Health::Ok,
        2 => Health::Slow,
        3 => Health::Down,
        _ => return r.err("unknown health"),
    })
}

const fn worker_state(s: WorkerState) -> u8 {
    match s {
        WorkerState::Idle => 1,
        WorkerState::Busy => 2,
        WorkerState::Retiring => 3,
        WorkerState::Abandoned => 4,
    }
}

fn worker_state_of(r: &mut Reader<'_>) -> Result<WorkerState, DecodeError> {
    Ok(match r.u8()? {
        1 => WorkerState::Idle,
        2 => WorkerState::Busy,
        3 => WorkerState::Retiring,
        4 => WorkerState::Abandoned,
        _ => return r.err("unknown worker state"),
    })
}

const fn dead_kind(k: DeadLetterKind) -> u8 {
    match k {
        DeadLetterKind::StepFailed => 1,
        DeadLetterKind::CompensationFailed => 2,
        // Sent as `EffectUnknown`, which a connected process of 0.7.2 or
        // older can read: a link carries no version to tell it from one
        // that reads 4. Its reason says what happened. 4 is for when a
        // link can tell.
        DeadLetterKind::EffectUnknown | DeadLetterKind::EffectUnsettled => 3,
    }
}

fn dead_kind_of(r: &mut Reader<'_>) -> Result<DeadLetterKind, DecodeError> {
    Ok(match r.u8()? {
        1 => DeadLetterKind::StepFailed,
        2 => DeadLetterKind::CompensationFailed,
        3 => DeadLetterKind::EffectUnknown,
        4 => DeadLetterKind::EffectUnsettled,
        _ => return r.err("unknown dead-letter kind"),
    })
}

// -------------------------------------------------------------- the views

fn put_task(w: &mut W, t: &TaskInfo) -> Result<(), EncodeError> {
    w.id(t.run.to_bytes());
    w.name(&t.pipeline)?;
    w.name(&t.step)?;
    w.u(u64::from(t.attempt));
    w.u(u64::from(t.worker));
    w.u(t.started_ms);
    w.u(t.age_ms);
    w.u(t.since_heartbeat_ms);
    w.opt_u(t.progress);
    w.opt_u(t.checkpoint);
    Ok(())
}

fn task_of(r: &mut Reader<'_>) -> Result<TaskInfo, DecodeError> {
    Ok(TaskInfo {
        run: run_of(r)?,
        pipeline: name_of(r)?,
        step: name_of(r)?,
        attempt: u32_of(r)?,
        worker: u32_of(r)?,
        started_ms: r.varint()?,
        age_ms: r.varint()?,
        since_heartbeat_ms: r.varint()?,
        progress: opt_u_of(r)?,
        checkpoint: opt_u_of(r)?,
    })
}

/// A task list, as `Monitor::tasks` gives it.
pub(crate) fn encode_tasks(tasks: &[TaskInfo]) -> Result<Vec<u8>, EncodeError> {
    let mut w = W(Vec::new());
    w.len(tasks.len())?;
    for t in tasks {
        put_task(&mut w, t)?;
    }
    Ok(w.0)
}

pub(crate) fn decode_tasks(body: &[u8]) -> Result<Vec<TaskInfo>, DecodeError> {
    let mut r = Reader::new(body);
    let n = list_of(&mut r, 26)?;
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        v.push(task_of(&mut r)?);
    }
    finish(&r, v)
}

fn put_dead(w: &mut W, d: &DeadLetter) -> Result<(), EncodeError> {
    w.id(d.run.to_bytes());
    w.id(d.event.to_bytes());
    w.name(&d.pipeline)?;
    w.u(u64::from(d.version));
    w.name(&d.step)?;
    w.text(&d.reason)?;
    w.u(u64::from(d.attempts));
    w.u(d.at_ms);
    w.byte(dead_kind(d.kind));
    Ok(())
}

fn dead_of(r: &mut Reader<'_>) -> Result<DeadLetter, DecodeError> {
    Ok(DeadLetter {
        run: run_of(r)?,
        event: EventId::from_bytes(r.fixed16()?),
        pipeline: name_of(r)?,
        version: u32_of(r)?,
        step: name_of(r)?,
        reason: text_of(r)?,
        attempts: u32_of(r)?,
        at_ms: r.varint()?,
        kind: dead_kind_of(r)?,
    })
}

/// The dead letters, as `DeadLetters::list` gives them.
pub(crate) fn encode_dead_letters(list: &[DeadLetter]) -> Result<Vec<u8>, EncodeError> {
    let mut w = W(Vec::new());
    w.len(list.len())?;
    for d in list {
        put_dead(&mut w, d)?;
    }
    Ok(w.0)
}

pub(crate) fn decode_dead_letters(body: &[u8]) -> Result<Vec<DeadLetter>, DecodeError> {
    let mut r = Reader::new(body);
    let n = list_of(&mut r, 40)?;
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        v.push(dead_of(&mut r)?);
    }
    finish(&r, v)
}

fn put_step_detail(w: &mut W, s: &StepDetail) -> Result<(), EncodeError> {
    w.name(&s.name)?;
    w.b(s.compensation);
    put_step_status(w, s.state);
    w.u(u64::from(s.attempts));
    w.len(s.failures.len())?;
    for f in &s.failures {
        w.u(f.at_ms);
        w.text(&f.reason)?;
        w.opt_u(f.retry_at_ms);
    }
    w.len(s.verdicts.len())?;
    for v in &s.verdicts {
        w.byte(v.code());
    }
    w.opt_u(s.checkpoint);
    w.len(s.subtasks.len())?;
    for t in &s.subtasks {
        w.name(t)?;
    }
    w.opt_u(s.done_ms);
    Ok(())
}

fn step_detail_of(r: &mut Reader<'_>) -> Result<StepDetail, DecodeError> {
    let name = name_of(r)?;
    let compensation = bool_of(r)?;
    let state = step_status_of(r)?;
    let attempts = u32_of(r)?;
    let n = list_of(r, 3)?;
    let mut failures = Vec::with_capacity(n);
    for _ in 0..n {
        failures.push(AttemptFailure {
            at_ms: r.varint()?,
            reason: text_of(r)?,
            retry_at_ms: opt_u_of(r)?,
        });
    }
    let n = list_of(r, 1)?;
    let mut verdicts = Vec::with_capacity(n);
    for _ in 0..n {
        verdicts.push(verdict_of(r)?);
    }
    let checkpoint = opt_u_of(r)?;
    let n = list_of(r, 1)?;
    let mut subtasks = Vec::with_capacity(n);
    for _ in 0..n {
        subtasks.push(name_of(r)?);
    }
    Ok(StepDetail {
        name,
        compensation,
        state,
        attempts,
        failures,
        verdicts,
        checkpoint,
        subtasks,
        done_ms: opt_u_of(r)?,
    })
}

/// A run, as `Monitor::run` gives it (`None` when the engine has no such
/// run).
pub(crate) fn encode_run(run: Option<&RunDetail>) -> Result<Vec<u8>, EncodeError> {
    let mut w = W(Vec::new());
    let Some(d) = run else {
        w.byte(0);
        return Ok(w.0);
    };
    w.byte(1);
    w.id(d.run.to_bytes());
    w.name(&d.pipeline)?;
    w.u(u64::from(d.version));
    w.name(&d.topic)?;
    w.id(d.event.to_bytes());
    w.u(d.started_ms);
    w.byte(run_status(d.status));
    w.opt_u(d.ended_ms);
    w.opt_text(d.reason.as_deref())?;
    w.len(d.steps.len())?;
    for s in &d.steps {
        put_step_detail(&mut w, s)?;
    }
    Ok(w.0)
}

pub(crate) fn decode_run(body: &[u8]) -> Result<Option<RunDetail>, DecodeError> {
    let mut r = Reader::new(body);
    if !bool_of(&mut r)? {
        return finish(&r, None);
    }
    let run = run_of(&mut r)?;
    let pipeline = name_of(&mut r)?;
    let version = u32_of(&mut r)?;
    let topic = name_of(&mut r)?;
    let event = EventId::from_bytes(r.fixed16()?);
    let started_ms = r.varint()?;
    let status = run_status_of(&mut r)?;
    let ended_ms = opt_u_of(&mut r)?;
    let reason = opt_text_of(&mut r)?;
    let n = list_of(&mut r, 10)?;
    let mut steps = Vec::with_capacity(n);
    for _ in 0..n {
        steps.push(step_detail_of(&mut r)?);
    }
    let d = RunDetail {
        run,
        pipeline,
        version,
        topic,
        event,
        started_ms,
        status,
        ended_ms,
        reason,
        steps,
        unsettled: Vec::new(),
    };
    finish(&r, Some(d))
}

/// A snapshot, as `Monitor::snapshot` gives it.
pub(crate) fn encode_snapshot(s: &Snapshot) -> Result<Vec<u8>, EncodeError> {
    let mut w = W(Vec::new());
    w.u(s.at_ms);
    w.n(s.live_runs);
    w.n(s.dead_letters);
    w.n(s.queued);
    w.len(s.pipelines.len())?;
    for p in &s.pipelines {
        w.name(&p.pipeline)?;
        w.n(p.live);
        w.n(p.running_steps);
        w.n(p.ready_steps);
        w.n(p.retrying_steps);
        w.n(p.dead);
        w.n(p.completed_kept);
    }
    w.len(s.tasks.len())?;
    for t in &s.tasks {
        put_task(&mut w, t)?;
    }
    w.len(s.stuck.len())?;
    for t in &s.stuck {
        w.id(t.run.to_bytes());
        w.name(&t.pipeline)?;
        w.name(&t.step)?;
        w.byte(t.verdict.code());
        w.opt_u32(t.worker);
        w.u(t.at_ms);
        w.b(t.dead_lettered);
    }
    w.len(s.workers.len())?;
    for k in &s.workers {
        w.u(u64::from(k.worker));
        w.byte(worker_state(k.state));
        w.u(k.completed);
        w.u(k.failed);
    }
    w.len(s.retired.len())?;
    for k in &s.retired {
        w.u(u64::from(k.worker));
        w.byte(k.verdict.code());
        w.u(k.at_ms);
    }
    w.n(s.zombies);
    w.u(s.ledger.size);
    w.u(s.ledger.compacted_size);
    w.b(s.ledger.compaction_wanted);
    w.opt_text(s.ledger.failure.as_deref())?;
    w.len(s.health.len())?;
    for h in &s.health {
        w.name(h.component)?;
        w.byte(health(h.health));
        w.text(&h.detail)?;
    }
    w.u(s.monitor_restarts);
    w.u(s.watch_dropped);
    w.len(s.latency.len())?;
    for l in &s.latency {
        w.name(&l.pipeline)?;
        w.name(&l.step)?;
        w.u(l.count);
        w.u(l.p50_us);
        w.u(l.p90_us);
        w.u(l.p99_us);
        w.u(l.max_us);
    }
    w.len(s.remote_workers.len())?;
    for k in &s.remote_workers {
        w.u(u64::from(k.worker));
        w.u(u64::from(k.key_id));
        w.opt_text(k.instance.as_deref())?;
        w.len(k.handlers.len())?;
        for h in &k.handlers {
            w.name(h)?;
        }
        w.u(u64::from(k.capacity));
        w.u(u64::from(k.held));
        w.b(k.suspect);
        w.b(k.quarantined);
    }
    Ok(w.0)
}

pub(crate) fn decode_snapshot(body: &[u8]) -> Result<Snapshot, DecodeError> {
    let mut r = Reader::new(body);
    let at_ms = r.varint()?;
    let live_runs = n_of(&mut r)?;
    let dead_letters = n_of(&mut r)?;
    let queued = n_of(&mut r)?;
    let n = list_of(&mut r, 7)?;
    let mut pipelines = Vec::with_capacity(n);
    for _ in 0..n {
        pipelines.push(PipelineRuns {
            pipeline: name_of(&mut r)?,
            live: n_of(&mut r)?,
            running_steps: n_of(&mut r)?,
            ready_steps: n_of(&mut r)?,
            retrying_steps: n_of(&mut r)?,
            dead: n_of(&mut r)?,
            completed_kept: n_of(&mut r)?,
        });
    }
    let n = list_of(&mut r, 26)?;
    let mut tasks = Vec::with_capacity(n);
    for _ in 0..n {
        tasks.push(task_of(&mut r)?);
    }
    let n = list_of(&mut r, 22)?;
    let mut stuck = Vec::with_capacity(n);
    for _ in 0..n {
        stuck.push(Stuck {
            run: run_of(&mut r)?,
            pipeline: name_of(&mut r)?,
            step: name_of(&mut r)?,
            verdict: verdict_of(&mut r)?,
            worker: opt_u32_of(&mut r)?,
            at_ms: r.varint()?,
            dead_lettered: bool_of(&mut r)?,
        });
    }
    let n = list_of(&mut r, 4)?;
    let mut workers = Vec::with_capacity(n);
    for _ in 0..n {
        workers.push(WorkerInfo {
            worker: u32_of(&mut r)?,
            state: worker_state_of(&mut r)?,
            completed: r.varint()?,
            failed: r.varint()?,
        });
    }
    let n = list_of(&mut r, 3)?;
    let mut retired = Vec::with_capacity(n);
    for _ in 0..n {
        retired.push(RetiredWorker {
            worker: u32_of(&mut r)?,
            verdict: verdict_of(&mut r)?,
            at_ms: r.varint()?,
        });
    }
    let zombies = n_of(&mut r)?;
    let ledger = LedgerInfo {
        size: r.varint()?,
        compacted_size: r.varint()?,
        compaction_wanted: bool_of(&mut r)?,
        failure: opt_text_of(&mut r)?,
    };
    let n = list_of(&mut r, 3)?;
    let mut health = Vec::with_capacity(n);
    for _ in 0..n {
        let component = known(&COMPONENTS, r.str(NAME_MAX, "name over its limit")?);
        health.push(ComponentHealth {
            component,
            health: health_of(&mut r)?,
            detail: text_of(&mut r)?,
        });
    }
    let monitor_restarts = r.varint()?;
    let watch_dropped = r.varint()?;
    let n = list_of(&mut r, 7)?;
    let mut latency = Vec::with_capacity(n);
    for _ in 0..n {
        latency.push(StepLatency {
            pipeline: name_of(&mut r)?,
            step: name_of(&mut r)?,
            count: r.varint()?,
            p50_us: r.varint()?,
            p90_us: r.varint()?,
            p99_us: r.varint()?,
            max_us: r.varint()?,
        });
    }
    let n = list_of(&mut r, 8)?;
    let mut remote_workers = Vec::with_capacity(n);
    for _ in 0..n {
        let worker = u32_of(&mut r)?;
        let key_id = u32_of(&mut r)?;
        let instance = opt_text_of(&mut r)?;
        let m = list_of(&mut r, 1)?;
        let mut handlers = Vec::with_capacity(m);
        for _ in 0..m {
            handlers.push(name_of(&mut r)?);
        }
        remote_workers.push(RemoteWorker {
            worker,
            key_id,
            instance,
            handlers,
            capacity: u32_of(&mut r)?,
            held: u32_of(&mut r)?,
            suspect: bool_of(&mut r)?,
            quarantined: bool_of(&mut r)?,
        });
    }
    let s = Snapshot {
        at_ms,
        live_runs,
        dead_letters,
        queued,
        pipelines,
        tasks,
        stuck,
        workers,
        retired,
        zombies,
        ledger,
        health,
        monitor_restarts,
        watch_dropped,
        latency,
        remote_workers,
    };
    finish(&r, s)
}

/// A monitor event, as a watch receives it.
pub(crate) fn encode_event(e: &MonitorEvent) -> Result<Vec<u8>, EncodeError> {
    let mut w = W(Vec::new());
    match e {
        MonitorEvent::RunStarted { run, pipeline } => {
            w.byte(1);
            w.id(run.to_bytes());
            w.name(pipeline)?;
        }
        MonitorEvent::StepStarted {
            run,
            pipeline,
            step,
            attempt,
            worker,
        } => {
            w.byte(2);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
            w.u(u64::from(*attempt));
            w.u(u64::from(*worker));
        }
        MonitorEvent::StepCompleted {
            run,
            pipeline,
            step,
            micros,
        } => {
            w.byte(3);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
            w.u(*micros);
        }
        MonitorEvent::StepSkipped {
            run,
            pipeline,
            step,
        } => {
            w.byte(4);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
        }
        MonitorEvent::StepFailed {
            run,
            pipeline,
            step,
            attempt,
            reason,
            retry_at_ms,
        } => {
            w.byte(5);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
            w.u(u64::from(*attempt));
            w.text(reason)?;
            w.opt_u(*retry_at_ms);
        }
        MonitorEvent::TaskFenced {
            run,
            pipeline,
            step,
            verdict,
            worker,
        } => {
            w.byte(6);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
            w.byte(verdict.code());
            w.opt_u32(*worker);
        }
        MonitorEvent::Compensating {
            run,
            pipeline,
            reason,
        } => {
            w.byte(7);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.text(reason)?;
        }
        MonitorEvent::StepCompensated {
            run,
            pipeline,
            step,
        } => {
            w.byte(8);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
        }
        MonitorEvent::RunFinished {
            run,
            pipeline,
            status,
        } => {
            w.byte(9);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.byte(run_status(*status));
        }
        MonitorEvent::WorkerStarted { worker } => {
            w.byte(10);
            w.u(u64::from(*worker));
        }
        MonitorEvent::WorkerRetired { worker, verdict } => {
            w.byte(11);
            w.u(u64::from(*worker));
            w.byte(verdict.code());
        }
        MonitorEvent::Health {
            component,
            health: h,
            detail,
        } => {
            w.byte(12);
            w.name(component)?;
            w.byte(health(*h));
            w.text(detail)?;
        }
        MonitorEvent::Dropped { events } => {
            w.byte(13);
            w.u(*events);
        }
        MonitorEvent::SecurityRefusal {
            run,
            pipeline,
            step,
            host,
            port,
            addr,
            reason,
        } => {
            w.byte(14);
            w.id(run.to_bytes());
            w.name(pipeline)?;
            w.name(step)?;
            w.s(host, REASON_MAX, "host over its limit")?;
            w.u(u64::from(*port));
            w.opt_ip(*addr);
            w.text(reason)?;
        }
        MonitorEvent::LinkRefusal {
            path,
            peer,
            key_id,
            key_name,
            reason,
        } => {
            w.byte(15);
            w.name(path)?;
            w.opt_peer(*peer);
            w.opt_u32(*key_id);
            match key_name {
                None => w.byte(0),
                Some(n) => {
                    w.byte(1);
                    w.name(n)?;
                }
            }
            w.text(reason)?;
        }
        MonitorEvent::RemoteDefine {
            pipeline,
            version,
            new,
            peer,
            key_id,
            key_name,
        } => {
            w.byte(16);
            w.name(pipeline)?;
            w.u(u64::from(*version));
            w.b(*new);
            w.opt_peer(*peer);
            w.u(u64::from(*key_id));
            w.name(key_name)?;
        }
        MonitorEvent::RemoteWorkerJoined {
            worker,
            key_id,
            instance,
        } => {
            w.byte(17);
            w.u(u64::from(*worker));
            w.u(u64::from(*key_id));
            w.opt_text(instance.as_deref())?;
        }
        MonitorEvent::RemoteWorkerLeft { worker } => {
            w.byte(18);
            w.u(u64::from(*worker));
        }
    }
    Ok(w.0)
}

pub(crate) fn decode_event(body: &[u8]) -> Result<MonitorEvent, DecodeError> {
    let mut r = Reader::new(body);
    let r = &mut r;
    let e = match r.u8()? {
        1 => MonitorEvent::RunStarted {
            run: run_of(r)?,
            pipeline: name_of(r)?,
        },
        2 => MonitorEvent::StepStarted {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
            attempt: u32_of(r)?,
            worker: u32_of(r)?,
        },
        3 => MonitorEvent::StepCompleted {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
            micros: r.varint()?,
        },
        4 => MonitorEvent::StepSkipped {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
        },
        5 => MonitorEvent::StepFailed {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
            attempt: u32_of(r)?,
            reason: text_of(r)?,
            retry_at_ms: opt_u_of(r)?,
        },
        6 => MonitorEvent::TaskFenced {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
            verdict: verdict_of(r)?,
            worker: opt_u32_of(r)?,
        },
        7 => MonitorEvent::Compensating {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            reason: text_of(r)?,
        },
        8 => MonitorEvent::StepCompensated {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
        },
        9 => MonitorEvent::RunFinished {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            status: run_status_of(r)?,
        },
        10 => MonitorEvent::WorkerStarted { worker: u32_of(r)? },
        11 => MonitorEvent::WorkerRetired {
            worker: u32_of(r)?,
            verdict: verdict_of(r)?,
        },
        12 => MonitorEvent::Health {
            component: known(&COMPONENTS, r.str(NAME_MAX, "name over its limit")?),
            health: health_of(r)?,
            detail: text_of(r)?,
        },
        13 => MonitorEvent::Dropped {
            events: r.varint()?,
        },
        14 => MonitorEvent::SecurityRefusal {
            run: run_of(r)?,
            pipeline: name_of(r)?,
            step: name_of(r)?,
            host: r.str(REASON_MAX, "host over its limit")?.to_owned(),
            port: r.u16()?,
            addr: opt_ip_of(r)?,
            reason: text_of(r)?,
        },
        15 => MonitorEvent::LinkRefusal {
            path: known(&PATHS, r.str(NAME_MAX, "name over its limit")?),
            peer: opt_peer_of(r)?,
            key_id: opt_u32_of(r)?,
            key_name: match r.u8()? {
                0 => None,
                1 => Some(name_of(r)?),
                _ => return r.err("bad presence flag"),
            },
            reason: text_of(r)?,
        },
        16 => MonitorEvent::RemoteDefine {
            pipeline: name_of(r)?,
            version: u32_of(r)?,
            new: bool_of(r)?,
            peer: opt_peer_of(r)?,
            key_id: u32_of(r)?,
            key_name: name_of(r)?,
        },
        17 => MonitorEvent::RemoteWorkerJoined {
            worker: u32_of(r)?,
            key_id: u32_of(r)?,
            instance: opt_text_of(r)?,
        },
        18 => MonitorEvent::RemoteWorkerLeft { worker: u32_of(r)? },
        _ => return r.err("unknown event"),
    };
    finish(r, e)
}

/// The fuzz check for a view body: whatever decodes as a view encodes, and
/// what it encodes to decodes to the same view. (Not to the same bytes: a
/// fixed name this version does not know comes back as "unknown".) An
/// unsettled letter comes back as the unknown one it is sent as
/// ([`dead_kind`]).
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    fn same<T: std::fmt::Debug>(
        what: &str,
        first: &T,
        again: Result<Vec<u8>, EncodeError>,
        decode: impl Fn(&[u8]) -> Result<T, DecodeError>,
    ) -> Result<(), String> {
        let bytes = again.map_err(|e| format!("a decoded {what} does not encode: {}", e.reason))?;
        let second = decode(&bytes)
            .map_err(|e| format!("an encoded {what} does not decode: {}", e.describe()))?;
        if format!("{first:?}") == format!("{second:?}") {
            Ok(())
        } else {
            Err(format!("a {what} changes through its encoding"))
        }
    }
    if let Ok(v) = decode_snapshot(data) {
        same("snapshot", &v, encode_snapshot(&v), decode_snapshot)?;
    }
    if let Ok(v) = decode_run(data) {
        same("run", &v, encode_run(v.as_ref()), decode_run)?;
    }
    if let Ok(v) = decode_tasks(data) {
        same("task list", &v, encode_tasks(&v), decode_tasks)?;
    }
    if let Ok(v) = decode_dead_letters(data) {
        let bytes = encode_dead_letters(&v);
        let mut sent = v;
        for l in &mut sent {
            if l.kind == DeadLetterKind::EffectUnsettled {
                l.kind = DeadLetterKind::EffectUnknown;
            }
        }
        same("dead-letter list", &sent, bytes, decode_dead_letters)?;
    }
    if let Ok(v) = decode_event(data) {
        same("event", &v, encode_event(&v), decode_event)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn run(n: u8) -> RunId {
        RunId::from_bytes([n; 16])
    }

    pub(crate) fn every_event() -> Vec<MonitorEvent> {
        let peer = Some(SocketAddr::from(([10, 0, 0, 9], 40_000)));
        vec![
            MonitorEvent::RunStarted {
                run: run(1),
                pipeline: "orders".into(),
            },
            MonitorEvent::StepStarted {
                run: run(1),
                pipeline: "orders".into(),
                step: "pack".into(),
                attempt: 2,
                worker: 7,
            },
            MonitorEvent::StepCompleted {
                run: run(1),
                pipeline: "orders".into(),
                step: "pack".into(),
                micros: 1234,
            },
            MonitorEvent::StepSkipped {
                run: run(1),
                pipeline: "orders".into(),
                step: "gift".into(),
            },
            MonitorEvent::StepFailed {
                run: run(1),
                pipeline: "orders".into(),
                step: "ship".into(),
                attempt: 1,
                reason: "carrier down".into(),
                retry_at_ms: Some(99),
            },
            MonitorEvent::StepFailed {
                run: run(1),
                pipeline: "orders".into(),
                step: "ship".into(),
                attempt: 3,
                reason: String::new(),
                retry_at_ms: None,
            },
            MonitorEvent::TaskFenced {
                run: run(2),
                pipeline: "orders".into(),
                step: "pack".into(),
                verdict: Verdict::Frozen,
                worker: Some(3),
            },
            MonitorEvent::Compensating {
                run: run(2),
                pipeline: "orders".into(),
                reason: "payment failed".into(),
            },
            MonitorEvent::StepCompensated {
                run: run(2),
                pipeline: "orders".into(),
                step: "reserve".into(),
            },
            MonitorEvent::RunFinished {
                run: run(2),
                pipeline: "orders".into(),
                status: RunStatus::Compensated,
            },
            MonitorEvent::WorkerStarted { worker: 4 },
            MonitorEvent::WorkerRetired {
                worker: 4,
                verdict: Verdict::Misbehaving,
            },
            MonitorEvent::Health {
                component: "ledger",
                health: Health::Slow,
                detail: "sync took 2 s".into(),
            },
            MonitorEvent::Dropped { events: 12 },
            MonitorEvent::SecurityRefusal {
                run: run(3),
                pipeline: "hooks".into(),
                step: "post".into(),
                host: "internal.example".into(),
                port: 443,
                addr: Some(IpAddr::from([0u16, 0, 0, 0, 0, 0, 0, 1])),
                reason: "loopback".into(),
            },
            MonitorEvent::LinkRefusal {
                path: "remote.handshake.failed",
                peer,
                key_id: Some(1),
                key_name: Some("web".into()),
                reason: "the welcome did not open".into(),
            },
            MonitorEvent::LinkRefusal {
                path: "remote.source.refused",
                peer: None,
                key_id: None,
                key_name: None,
                reason: String::new(),
            },
            MonitorEvent::RemoteDefine {
                pipeline: "audit".into(),
                version: 3,
                new: true,
                peer,
                key_id: 1,
                key_name: "web".into(),
            },
            MonitorEvent::RemoteWorkerJoined {
                worker: 0x8000_0001,
                key_id: 2,
                instance: Some("5d1f-0-1".into()),
            },
            MonitorEvent::RemoteWorkerJoined {
                worker: 0x8000_0002,
                key_id: 2,
                instance: None,
            },
            MonitorEvent::RemoteWorkerLeft {
                worker: 0x8000_0001,
            },
        ]
    }

    fn task() -> TaskInfo {
        TaskInfo {
            run: run(5),
            pipeline: "orders".into(),
            step: "pack".into(),
            attempt: 1,
            worker: 2,
            started_ms: 10,
            age_ms: 20,
            since_heartbeat_ms: 3,
            progress: Some(50),
            checkpoint: None,
        }
    }

    pub(crate) fn snapshot() -> Snapshot {
        Snapshot {
            at_ms: 1_700_000_000_000,
            live_runs: 3,
            dead_letters: 1,
            queued: 2,
            pipelines: vec![PipelineRuns {
                pipeline: "orders".into(),
                live: 3,
                running_steps: 1,
                ready_steps: 2,
                retrying_steps: 0,
                dead: 1,
                completed_kept: 9,
            }],
            tasks: vec![task()],
            stuck: vec![Stuck {
                run: run(6),
                pipeline: "orders".into(),
                step: "ship".into(),
                verdict: Verdict::TimedOut,
                worker: None,
                at_ms: 5,
                dead_lettered: true,
            }],
            workers: vec![WorkerInfo {
                worker: 1,
                state: WorkerState::Busy,
                completed: 40,
                failed: 2,
            }],
            retired: vec![RetiredWorker {
                worker: 0,
                verdict: Verdict::Crashed,
                at_ms: 4,
            }],
            zombies: 1,
            ledger: LedgerInfo {
                size: 1 << 20,
                compacted_size: 1 << 18,
                compaction_wanted: false,
                failure: Some("disk full".into()),
            },
            health: vec![ComponentHealth {
                component: "workers",
                health: Health::Ok,
                detail: String::new(),
            }],
            monitor_restarts: 0,
            watch_dropped: 7,
            latency: vec![StepLatency {
                pipeline: "orders".into(),
                step: "pack".into(),
                count: 100,
                p50_us: 10,
                p90_us: 20,
                p99_us: 30,
                max_us: 40,
            }],
            remote_workers: vec![RemoteWorker {
                worker: 0x8000_0003,
                key_id: 2,
                instance: Some("5d1f-0-1".into()),
                handlers: vec!["pack".into(), "ship".into()],
                capacity: 4,
                held: 1,
                suspect: false,
                quarantined: true,
            }],
        }
    }

    pub(crate) fn detail() -> RunDetail {
        RunDetail {
            run: run(7),
            pipeline: "orders".into(),
            version: 2,
            topic: "order.placed".into(),
            event: EventId::from_bytes([8; 16]),
            started_ms: 1,
            status: RunStatus::Running,
            ended_ms: None,
            reason: None,
            steps: vec![StepDetail {
                name: "pack".into(),
                compensation: false,
                state: StepStatus::Retrying { at_ms: 77 },
                attempts: 2,
                failures: vec![AttemptFailure {
                    at_ms: 3,
                    reason: "busy".into(),
                    retry_at_ms: Some(77),
                }],
                verdicts: vec![Verdict::Stalled],
                checkpoint: Some(4),
                subtasks: vec!["label".into()],
                done_ms: None,
            }],
            unsettled: Vec::new(),
        }
    }

    pub(crate) fn dead() -> DeadLetter {
        DeadLetter {
            run: run(9),
            event: EventId::from_bytes([10; 16]),
            pipeline: "orders".into(),
            version: 1,
            step: "ship".into(),
            reason: "carrier refused".into(),
            attempts: 5,
            at_ms: 11,
            kind: DeadLetterKind::EffectUnknown,
        }
    }

    type R = Result<(), Box<dyn std::error::Error>>;

    fn check(bytes: &[u8]) -> R {
        fuzz_check(bytes)?;
        Ok(())
    }

    #[test]
    fn test_every_view_round_trips_to_the_same_bytes() -> R {
        let d = |e: DecodeError| e.describe();
        for e in every_event() {
            let b = encode_event(&e).map_err(|e| e.reason)?;
            assert_eq!(
                format!("{:?}", decode_event(&b).map_err(d)?),
                format!("{e:?}")
            );
            check(&b)?;
        }
        let s = snapshot();
        let b = encode_snapshot(&s).map_err(|e| e.reason)?;
        assert_eq!(
            format!("{:?}", decode_snapshot(&b).map_err(d)?),
            format!("{s:?}")
        );
        check(&b)?;
        let r = detail();
        let b = encode_run(Some(&r)).map_err(|e| e.reason)?;
        assert_eq!(
            format!("{:?}", decode_run(&b).map_err(d)?),
            format!("{:?}", Some(r))
        );
        check(&b)?;
        let b = encode_run(None).map_err(|e| e.reason)?;
        assert!(decode_run(&b).map_err(d)?.is_none());
        let b = encode_tasks(&[task(), task()]).map_err(|e| e.reason)?;
        assert_eq!(decode_tasks(&b).map_err(d)?.len(), 2);
        check(&b)?;
        let b = encode_dead_letters(&[dead()]).map_err(|e| e.reason)?;
        assert_eq!(
            format!("{:?}", decode_dead_letters(&b).map_err(d)?),
            format!("{:?}", vec![dead()])
        );
        check(&b)?;
        // A letter of a run that ended by intent goes as one an older
        // connected process can read, with its reason.
        let unsettled = DeadLetter {
            kind: DeadLetterKind::EffectUnsettled,
            ..dead()
        };
        let b = encode_dead_letters(std::slice::from_ref(&unsettled)).map_err(|e| e.reason)?;
        assert_eq!(
            format!("{:?}", decode_dead_letters(&b).map_err(d)?),
            format!("{:?}", vec![dead()])
        );
        // One that comes with its own kind is read, and sent on so too.
        let mut own = b;
        assert_eq!(own.pop(), Some(3));
        own.push(4);
        assert_eq!(
            format!("{:?}", decode_dead_letters(&own).map_err(d)?),
            format!("{:?}", vec![unsettled])
        );
        check(&own)?;
        Ok(())
    }

    #[test]
    fn test_a_hostile_view_costs_nothing_and_never_panics() -> R {
        // A count far past what the bytes could hold is refused before
        // anything is allocated.
        let mut b = Vec::new();
        put_varint(&mut b, 1 << 19);
        assert!(decode_tasks(&b).is_err());
        assert!(decode_dead_letters(&b).is_err());
        // Every cut-short view is refused.
        for full in [
            encode_snapshot(&snapshot()).map_err(|e| e.reason)?,
            encode_run(Some(&detail())).map_err(|e| e.reason)?,
            encode_dead_letters(&[dead()]).map_err(|e| e.reason)?,
        ] {
            for cut in 0..full.len() {
                check(&full[..cut])?;
            }
        }
        // A newer engine's component or signal path comes back as unknown.
        let mut e = encode_event(&MonitorEvent::Health {
            component: "monitor",
            health: Health::Down,
            detail: String::new(),
        })
        .map_err(|e| e.reason)?;
        let at = e
            .windows(7)
            .position(|w| w == b"monitor")
            .ok_or("no name")?;
        e[at..at + 7].copy_from_slice(b"newpart");
        match decode_event(&e).map_err(|e| e.describe())? {
            MonitorEvent::Health { component, .. } => assert_eq!(component, "unknown"),
            other => return Err(format!("{other:?}").into()),
        }
        check(&e)?;
        Ok(())
    }
}
