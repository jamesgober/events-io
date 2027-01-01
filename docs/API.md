# events-io - API Reference

> Reference for every public item in `events-io`, with examples.
> **Status: approved at the `0.2.0` design lock (2026-12-12).** Items marked with a version later than the current release are the agreed API, not yet built; [What each version adds](#what-each-version-adds) says which version delivers each one. The design and the reasons behind it are in [`../dev/PLAN.md`](../dev/PLAN.md) (sections 6 and 7).

<sub>Copyright &copy; 2026 <strong>James Gober</strong>.</sub>

## Table of contents

- [What `0.1.0` ships](#what-010-ships)
- [What `0.2.0` ships](#what-020-ships)
- [What `0.3.0` ships](#what-030-ships)
- [What each version adds](#what-each-version-adds)
- [Tier 1: the defaults](#tier-1-the-defaults)
- [`Engine`](#engine)
- [Handlers, `Ctx` and `StepError`](#handlers-ctx-and-steperror)
- [Pipelines and steps](#pipelines-and-steps)
- [Emitting with options](#emitting-with-options)
- [`Builder`](#builder)
- [Built-in steps](#built-in-steps)
- [Pipeline and deployment files](#pipeline-and-deployment-files)
- [Monitoring](#monitoring)
- [Dead-letter queue](#dead-letter-queue)
- [Remote workers](#remote-workers)
- [Standby](#standby)
- [Identifiers](#identifiers)
- [Errors](#errors)
- [Tier 3: seams](#tier-3-seams)
- [Defaults and their reasons](#defaults-and-their-reasons)
- [Limits](#limits)
- [`VERSION`](#version)

---

## What `0.1.0` ships

The foundation the engine is built on. The ledger itself is internal; what is public is what the engine's API will hand out.

| Item | What it is |
|---|---|
| [`RunId`](#runid-and-eventid), [`EventId`](#runid-and-eventid) | opaque 16-byte ids, printed and parsed as 32 hex digits |
| [`Token`](#token) | a task's fencing token; tokens only grow, across restarts |
| [`IdempotencyKey`](#idempotencykey) | the key a step's effects carry: the same across retries, replacements and restarts |
| [`ParseIdError`](#runid-and-eventid) | an id string that is not 32 hex digits |
| [`OpenError`](#openerror), [`LedgerError`](#ledgererror) | failures to open and to write the ledger |
| [`VERSION`](#version) | the crate version |

Internally, 0.1.0 has the ledger: its record format and bounded decoder (fuzzed), the directory lock, epochs, a single committer thread with group commit, recovery under wal-db's strict open, and compaction by snapshot, crash-tested with the outage kit.

## What `0.2.0` ships

The local engine: every Tier 1 item, pipelines in code, retries, the dead-letter queue and the inline runner.

| Item | What it is |
|---|---|
| [`Engine`](#engine), [`Builder`](#builder) | open, memory, builder; `on`, `handler`, `pipeline`; `emit`, `emit_with`; `dead_letters`; `run_until_idle`; `shutdown` |
| [`EmitBuilder`](#emitting-with-options), `Emitted` | an emit with a dedupe key, headers, strict matching; what it started |
| [`Ctx`](#handlers-ctx-and-steperror), [`StepError`](#handlers-ctx-and-steperror) | a handler's input, ids, attempt, key, outputs and follow-up events; how it failed |
| [`Pipeline`](#pipelines-and-steps), `Step`, `Retry`, [`Policy`](#step-policy-per-engine-per-pipeline-per-step) | ordered and DAG pipelines, versioned; retry settings per engine, pipeline and step |
| `PipelineVersion` | the version a definition produced, and whether it was new |
| [`DeadLetters`](#dead-letter-queue), `DeadLetter` | list, replay, discard |
| `ShutdownReport` | workers still busy when the deadline passed |
| [Errors](#errors) | `DefineError`, `EmitError`, `CtxError`, `DeadLetterError`, `RunError`, `ShutdownError` |
| [Limits](#limits) | `MAX_PAYLOAD`, `MAX_HEADERS`, `MAX_HEADER_VALUE`, `MAX_KEY`, `MAX_OUTPUT`, `MAX_EMITS`, `MAX_EMIT_BYTES`, `MAX_REASON`, `MAX_STEPS`, `MAX_TRIGGERS`, `MAX_ATTEMPTS`, `NAME_MAX` |

Where 0.2.0 differs from the draft approved at the design lock:

- `Engine::memory()` returns `Result<Engine, OpenError>`: it starts threads, and starting a thread can fail.
- `on` and `handler` take any `F: Fn(&mut Ctx) -> Result<(), StepError> + Send + Sync + 'static` instead of `H: Handler`. A bound on a trait of our own stops Rust from inferring a closure's argument type, so `engine.on("t", |ctx| ...)` would need `|ctx: &mut Ctx|`; the `Fn` bound keeps the one-line form.
- Step timeouts (`Step::timeout`, `Policy::timeout`) and `Builder::retention` move to 0.3.0, where the task monitor that enforces timeouts and the run history that retention trims arrive. In 0.2.0 a step has no time limit.
- `DeadLetters::list` returns the entries directly (it cannot fail), and each entry carries the failed step, its attempt count and the last reason. The full history of every attempt comes with the monitor's run detail in 0.3.0.
- `ShutdownError::Handler` is dropped: a panic in a handler is always caught as a failed attempt, during shutdown too.

## What `0.3.0` ships

The task monitor: leases, heartbeats, progress, checkpoints and sub-tasks; health scans with verdicts; fencing, worker replacement and resume; poison tasks and the zombie cap; component health and the monitor's watchdog; the monitoring API with push-based `watch` and JSON; step timeouts and run history with retention. How it works is in [`ARCHITECTURE.md`](./ARCHITECTURE.md).

| Item | What it is |
|---|---|
| [`Ctx`](#handlers-ctx-and-steperror) | `heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`, `is_fenced` |
| [`Policy`, `Step`](#step-policy-per-engine-per-pipeline-per-step) | `timeout`, `heartbeat_timeout`, `stall_timeout`, `max_replacements` |
| [`Builder`](#builder) | `step_timeout`, `heartbeat_timeout`, `stall_timeout`, `max_replacements`, `health_every`, `zombie_cap`, `retention`, `history` |
| [`Monitor`](#monitoring) | `Engine::monitor`; `snapshot`, `run`, `tasks`, `watch` |
| `Snapshot` and its parts | `PipelineRuns`, `TaskInfo`, `Stuck`, `WorkerInfo`, `WorkerState`, `RetiredWorker`, `LedgerInfo`, `ComponentHealth`, `Health`, `StepLatency`; `write_json` |
| `RunDetail` | `StepDetail`, `AttemptFailure`, `RunStatus`, `StepStatus` |
| `MonitorEvent`, `MonitorSink`, `WatchHandle`, `TaskFilter`, `Verdict` | the watch feed and its sink; filters; the verdicts |
| `ShutdownReport::abandoned_workers` | workers the monitor gave up on that were still running at shutdown |
| `ShutdownReport::undelivered_events` | monitor events not delivered to the watchers when the deadline passed; delivered while the program runs on |
| `CtxError::Fenced`, `CtxError::Ledger` | the task was taken away; the record failed |
| [Limits](#limits) | `MAX_CHECKPOINT`, `MAX_SUBTASKS`, `MAX_SUBTASK_BYTES`, `MAX_REPLACEMENTS` |

Where 0.3.0 differs from the draft approved at the design lock:

- `Monitor::tasks` takes `&TaskFilter`, and `Snapshot::write_json` writes to any `std::io::Write` (a `Vec<u8>`, a file, a socket) instead of a `String`.
- `Monitor` has no `dead_letters()`: `Engine::dead_letters()` already lists, replays and discards them, and the snapshot counts them.
- `Builder::history(n)` is new: run history is kept in memory, so it needs a bound by count as well as by age (`retention`). `Builder::step_timeout` is new too, as the shorthand for the engine policy's `timeout`, next to `heartbeat_timeout` and `stall_timeout`.
- `Misbehaving` comes from evidence across workers only (a worker whose failures succeed elsewhere three times). The built-in steps (0.5.0) decode their input strictly, and an input that does not decode fails the step for good, but outputs and checkpoints are not judged as evidence of misbehaviour; checkpoint sequences are assigned by the engine, so they cannot go backwards. A misbehaving local thread is retired and replaced at once, with no quarantine period: quarantine belongs to remote workers (0.6.0).
- `Dead` exists as a verdict but is not produced before remote workers (0.6.0); there is no `probe_timeout` until then.
- The `Runner` seam moves to 0.6.0 (PLAN D-037): its `probe` and `retire` exist for remote workers, and the local runner is internal until then. 0.6.0 moves it again, to the release that brings the task-io runner (PLAN D-074): remote workers did not need it, and its probe must become asynchronous first.

## What each version adds

| Area | Items | In |
|---|---|---|
| Engine | `Engine::open`, `memory`, `builder`, `on`, `handler`, `pipeline`, `emit`, `emit_with`, `shutdown` | 0.2.0 |
| Steps | `Ctx` (input, outputs, ids, attempt, key, `emit`), `StepError`, retries, dead letters, dedupe keys | 0.2.0 |
| Pipelines in code | `Pipeline`, `Step` (`run`, `after`, `input`, `retries`), `Retry`, `Policy` | 0.2.0 |
| Testing | `Builder::inline`, `Engine::run_until_idle` | 0.2.0 |
| Task monitor | `Ctx::heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`, `is_fenced`; health scans; `Monitor`; `Step::timeout`, `Policy::timeout`, `Builder::retention` | 0.3.0 |
| Files and sagas | `Engine::load`, `load_str`; `Step::when`, `compensate`; `Engine::cancel`; `Step::delay`, `wait_cron`; cron triggers | 0.4.0 |
| Built-in steps | `Step::effect`, `Effect`, `StepError::unknown`, `DeadLetterKind`; `Step::db_write`, `Database`, `Write`, `MemoryDatabase`; `Step::notify`, `Notifier`, `Notification`, `Builder::notify_topic`; `Step::email`, `Email`, `Builder::smtp`, `Builder::wire_key` (feature `email`); `Step::http`, `Http`, `HttpConfig`, `EgressPolicy`, `SecuritySink` (feature `http`); `Pipeline::sealed`, `Builder::seal_key`, `Engine::unseal` (feature `seal`); `Builder::tenant_quota`, `tenant_quota_for`, `NO_TENANT` | 0.5.0 |
| Remote mode | `Builder::listen`, `peer_key`, `remote_define`, `remote_resend_window`, `connect`, `remote_timeout`, `probe_timeout`, `quarantine_for`, `door_budget`, `standby`; `Engine::listening`; `PeerKey`, `RemoteKey`, `Rights`; `SecuritySink`, `SecuritySignal`, `SecurityLog` (also feature `remote`); `MonitorError`; `Supervisor`, `Supervising`, `WorkerProcess`, `INSTANCE_ENV`; `RemoteWorker`, `Snapshot::remote_workers`, `MonitorEvent::LinkRefusal`, `RemoteDefine`, `RemoteWorkerJoined` and `RemoteWorkerLeft` | 0.6.0 |
| Process deaths | `Builder::crash_window`; the `local alone` health part; `Verdict::Crashed` for a step that ends the engine's own process (D-088) | 0.7.3 |
| Not built | routes (`Builder::routes`, `[service]`, `DefineError::UnknownRoute`), replaced by serving from connected processes; the same-host link and TLS under the link (0.8.0); the public `Transport` and `Runner` seams (with the task-io runner). PLAN D-074, D-077 | |

---

## Tier 1: the defaults

```rust
use std::time::Duration;
use events_io::Engine;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::open("data/events")?;
    engine.on("user.signed_up", |ctx| send_welcome(ctx.input()))?;
    engine.emit("user.signed_up", br#"{"id":42}"#)?;
    engine.shutdown(Duration::from_secs(10))?;
    Ok(())
}
```

**The guarantee:** an `emit` that returned `Ok` is never lost, and every step's completion is recorded at most once, so its effects run once per idempotency key wherever the target honours the key. Email cannot honour one, so an email step is at least once or at most once by its effect policy ([Built-in steps](#built-in-steps)).

`open` takes the ledger lock, recovers every run that was in flight, and starts dispatching. `on` defines a one-step pipeline triggered by the topic. `emit` returns once the event and the runs it starts are durable. `shutdown` stops taking events, waits for running steps up to the deadline, and closes the ledger; anything still running is resumed at the next open. Shut the engine down, or drop it, before the process exits: a durable engine counts the steps running at an exit without it as suspects ([A step that ends the process](#a-step-that-ends-the-process)).

---

## `Engine`

```rust
impl Engine {
    pub fn open(dir: impl AsRef<Path>) -> Result<Engine, OpenError>;
    pub fn memory() -> Result<Engine, OpenError>;
    pub fn builder() -> Builder;

    pub fn on<F>(&self, topic_pattern: &str, handler: F) -> Result<(), DefineError>
    where F: Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static;
    pub fn condition<F>(&self, name: &str, predicate: F) -> Result<(), DefineError> // 0.4.0
    where F: Fn(&Check<'_>) -> bool + Send + Sync + 'static;
    pub fn handler<F>(&self, name: &str, handler: F) -> Result<(), DefineError>
    where F: Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static;
    pub fn pipeline(&self, pipeline: Pipeline) -> Result<PipelineVersion, DefineError>;

    pub fn emit(&self, topic: &str, payload: &[u8]) -> Result<Emitted, EmitError>;
    pub fn emit_with<'a>(&'a self, topic: &'a str, payload: &'a [u8]) -> EmitBuilder<'a>;

    pub fn cancel(&self, run: RunId) -> Result<(), CancelError>;            // 0.4.0
    pub fn load(&self, path: impl AsRef<Path>) -> Result<(), DefineError>;  // 0.4.0
    pub fn load_str(&self, text: &str) -> Result<(), DefineError>;          // 0.4.0
    pub fn monitor(&self) -> Monitor;                                       // 0.3.0
    pub fn dead_letters(&self) -> DeadLetters<'_>;

    pub fn run_until_idle(&self) -> Result<usize, RunError>;  // inline runner only
    pub fn shutdown(self, deadline: Duration) -> Result<ShutdownReport, ShutdownError>;
}
```

- **`open`**: a durable single-node engine in `dir`. Fails with `OpenError::Locked` when another engine holds the directory.
- **`memory`**: the same engine over an in-memory log. Nothing survives the process; for tests and for work that may be lost.
- **`on`**: shorthand for a one-step pipeline named `on:<pattern>` whose step runs `handler`.
- **`handler`**: registers a named handler that pipeline steps refer to by name (`Step::run("name")`, or `run = "name"` in a file). Register every handler at start, before the pipelines that use it: after a restart, a recovered step waits until its handler is registered.
- **`pipeline`**: defines a pipeline, or a new version of one. An identical definition (as at every start) is the same version and records nothing. Runs in flight finish on the version they started on.

```rust
pub struct PipelineVersion {
    pub name: String,
    pub version: u32, // from 1
    pub new: bool,    // false when the definition matched the latest version
}
```
- **`emit`**: records the event and starts every pipeline whose trigger matches. Returns the run ids. An event that matches nothing is recorded and starts nothing.

```rust
pub struct Emitted {
    pub event: EventId,
    pub runs: Vec<RunId>,
    pub duplicate: bool, // true when a dedupe key matched an earlier emit
}
```

`Engine` is `Send + Sync`; share it with `Arc` or by reference.

---

## Handlers, `Ctx` and `StepError`

A handler is any `Fn(&mut Ctx) -> Result<(), StepError> + Send + Sync + 'static`. It runs on a worker thread and can block.

```rust
use events_io::{Ctx, StepError};

fn make_thumbnails(ctx: &mut Ctx) -> Result<(), StepError> {
    let listing: Listing = decode(ctx.input()).map_err(StepError::permanent)?; // bad input never retries
    let sizes = render(&listing)?;                                          // other errors retry
    ctx.set_output(&encode(&sizes))?;
    Ok(())
}
```

```rust
impl Ctx {
    // 0.2.0
    pub fn input(&self) -> &[u8];                  // the event payload, or the `input` step's output
    pub fn topic(&self) -> &str;
    pub fn header(&self, name: &str) -> Option<&[u8]>;
    pub fn run_id(&self) -> RunId;
    pub fn event_id(&self) -> EventId;
    pub fn step(&self) -> &str;
    pub fn attempt(&self) -> u32;                  // 1 for the first attempt
    pub fn idempotency_key(&self) -> &IdempotencyKey;
    pub fn set_output(&mut self, bytes: &[u8]) -> Result<(), CtxError>;
    pub fn output_of(&self, step: &str) -> Option<&[u8]>;
    pub fn emit(&mut self, topic: &str, payload: &[u8]) -> Result<(), CtxError>; // recorded with the completion

    // 0.3.0
    pub fn heartbeat(&self) -> Result<(), CtxError>;
    pub fn progress(&self, n: u64) -> Result<(), CtxError>;
    pub fn checkpoint(&mut self, state: &[u8]) -> Result<(), CtxError>;
    pub fn resume(&self) -> Option<&[u8]>;         // the last durable checkpoint
    pub fn subtask<F>(&mut self, name: &str, f: F) -> Result<Vec<u8>, StepError>
    where
        F: FnOnce(&IdempotencyKey) -> Result<Vec<u8>, StepError>;
    pub fn is_fenced(&self) -> bool;
}
```

- **`emit`** inside a handler does not send the event at once. It goes into the step's outbox and is recorded in the same ledger record as the step's completion, so a step's result and its follow-ups are recorded together or not at all.
- **`heartbeat`** costs one atomic load and two stores; nothing reaches the disk. `progress` and `checkpoint` heartbeat too. A handler that runs longer than the heartbeat timeout (15 s by default) must call it, or the monitor judges it `Frozen`.
- **`progress(n)`** reports any number that moves as work is done. Once a task has reported progress, the monitor judges it `Stalled` if the number stops moving for the stall timeout (60 s), even while heartbeats arrive.
- **`checkpoint`** returns once the state is durable. A worker that replaces this one after a health scan, the step's next attempt, or the step after a restart, starts with `resume()` returning this state or a later one. Write only real progress into a checkpoint: new data takes a step's suspicions away ([A step that ends the process](#a-step-that-ends-the-process)), so a time or a counter that changes without the work moving forward keeps a step that ends its process from ever being counted.
- **`subtask`** returns the recorded output if any attempt of the step finished the sub-task before, without calling `f`. Otherwise it calls `f` with the step's key plus the sub-task name, records the output, and returns it. A crash between `f` and the record calls `f` again with the same key, which is why the key is passed: the target should apply it once. If two attempts record the same sub-task (a fenced worker still inside `f`), the first record wins and both get its output.
- **`CtxError::Fenced`** means the monitor gave the task to another worker. Return at once: this attempt's result, checkpoints and sub-tasks are refused from then on. `is_fenced()` asks the same question without an error.
- **Limits:** an output up to 64 KiB; up to 256 follow-up events and 4 MiB of their payloads per step; a checkpoint up to 1 MiB; up to 1,024 sub-tasks and 4 MiB of their outputs (64 KiB each) per step. Checkpoints and sub-tasks are dropped when the step completes.

```rust
fn migrate(ctx: &mut Ctx) -> Result<(), StepError> {
    let start = ctx.resume().map_or(0, decode_position);   // where the last worker got to
    for batch in start..batches() {
        ctx.subtask(&format!("batch-{batch}"), |key| copy_batch(batch, key))?;
        ctx.checkpoint(&encode_position(batch + 1))?;       // durable before the next batch
    }
    Ok(())
}
```

```rust
impl StepError {
    pub fn retry(reason: impl fmt::Display) -> StepError;
    pub fn retry_after(delay: Duration, reason: impl fmt::Display) -> StepError;
    pub fn permanent(reason: impl fmt::Display) -> StepError;
    pub fn unknown(reason: impl fmt::Display) -> StepError; // 0.5.0
}
impl<E: std::error::Error> From<E> for StepError { /* a retry */ }
```

Reasons are kept up to 1 KiB. A panic in a handler is caught and counts as a retry with the panic message. `unknown` says the handler cannot tell whether its effect happened (a timeout after the request went out): a retry for an `AtLeastOnce` step, and the end of an `AtMostOnce` one, as a panic is too (see Effect policies).

---

## Pipelines and steps

```rust
use std::time::Duration;
use events_io::{Pipeline, Retry, Step};

let pipeline = Pipeline::new("listing_published")
    .on("listing.published")
    .step(Step::new("thumbnails").run("media.thumbnails").retries(Retry::attempts(8)))
    .step(Step::new("index").run("search.index").after(["thumbnails"]))
    .step(Step::new("tell_seller").run("notify.seller").after(["index"]).retries(Retry::attempts(3)));
engine.pipeline(pipeline)?;
```

```rust
impl Pipeline {
    pub fn new(name: &str) -> Pipeline;
    pub fn on(self, topic_pattern: &str) -> Pipeline;   // literal, `*` one segment, trailing `#`
    pub fn cron(self, expr: &str) -> Pipeline;          // 0.4.0, UTC
    pub fn catch_up(self, policy: CatchUp) -> Pipeline; // 0.4.0: One (default) or None
    pub fn compensate_on_cancel(self, yes: bool) -> Pipeline; // 0.4.0
    pub fn policy(self, policy: Policy) -> Pipeline;    // defaults for this pipeline's steps
    pub fn sealed(self, yes: bool) -> Pipeline;         // 0.5.0
    pub fn step(self, step: Step) -> Pipeline;
}

impl Step {
    pub fn new(name: &str) -> Step;
    pub fn run(self, handler: &str) -> Step;
    pub fn after<const N: usize>(self, steps: [&str; N]) -> Step;
    pub fn input(self, step: &str) -> Step;             // read another step's output as input
    pub fn timeout(self, d: Duration) -> Step;          // 0.3.0
    pub fn retries(self, r: Retry) -> Step;
    pub fn compensate(self, handler: &str) -> Step;     // 0.4.0
    pub fn when(self, c: Condition) -> Step;            // 0.4.0
    pub fn delay(name: &str, d: Duration) -> Step;      // 0.4.0, a timer step
    pub fn wait_cron(name: &str, expr: &str) -> Step;   // 0.4.0, a timer step
    pub fn effect(self, e: Effect) -> Step;             // 0.5.0
}
```

- With no `after` on any step, a pipeline is **ordered**: each step comes after the one before. With any `after`, it is a **DAG**, checked for cycles when it is defined. Steps whose dependencies are all met run at the same time.
- A step runs when every step it comes after has completed or been skipped.
- `Retry::attempts(n)` (1 to 100), `Retry::backoff(min, max)` (each up to 365 days, `min` not above `max`; zero retries at once), `Retry::none()`. The default is 5 attempts, exponential backoff with full jitter from 1 s to 10 min. `StepError::retry_after(d, ..)` overrides the backoff for one attempt and still counts as one. With no backoff, one bad worker can spend every attempt before it is retired: it is free again as soon as it fails, and it is retired only once three of its failed attempts were followed by a success on another worker before it succeeded itself. Use a backoff.
- A step's `input` must be a step it comes after, directly or not. Names are 1 to 128 bytes of ASCII letters, digits and `_ . - : * #`. Up to 256 steps and 64 triggers.
- **Conditions** (0.4.0): `Condition::header(name)` and `Condition::output(step)`, each followed by `.equals(value)`, `.not_equals(value)` or `.exists()`; `Condition::named("is_premium")` for a predicate registered with `Engine::condition` before the pipeline is defined. A false condition skips the step: it records `StepSkipped`, has no output, and satisfies the steps after it, as a completed step does. An output condition reads a step that comes before; a step that was skipped has no output, so `exists` is false for it and `not_equals` true. Values are at most 4 KiB (`MAX_CONDITION_VALUE`).
- The condition is checked on a worker just before the handler would run (PLAN D-048). A predicate sees a `Check`: the event's topic, payload and headers, and the outputs of completed steps. It should be quick and decide only from those. One that panics is a temporary failure of the step, retried as usual; one not registered after a restart parks the step until it is, as a missing handler does.
- **Sagas** (0.4.0): when a step fails for good and a completed step of its run has a `compensate` handler, the run compensates instead of going to the dead-letter queue. No step of it runs forward any more; steps already running finish first, and what they complete is compensated too. Then each completed step's compensation runs, one at a time, the step completed last first. A compensation is a handler like any other: its input is the original step's output, its idempotency key is the original step's, and it runs under the original step's retry policy and timeouts (a fresh series of attempts), with leases, heartbeats, checkpoints and fences as for any step. A compensation that takes longer than that timeout is taken away and started again, and again, until its attempts run out: make compensations idempotent, and give the step a timeout they fit in. It cannot send follow-up events (`CtxError::InCompensation`). The run ends `Compensated` once every compensation has run and its follow-ups are sent. A compensation that fails for good puts the run in the dead-letter queue as `CompensationFailed`; a replay runs the compensations that are left. A step that fails for good with nothing to compensate still dead-letters its run, as in 0.2.0 (PLAN D-049). A compaction keeps the walk as it was (0.7.3): its snapshot says which steps and which compensation were running. Before 0.7.3 it did not, so a run that failed while another step still ran, compacted then, could run two compensations at once, or in the wrong order, after a restart; a directory an older version compacted so runs them one at a time on 0.7.3, though their order may be wrong. Where 0.7.2 or older started two, as 0.7.2 can after a restart, 0.7.3 goes on with the first in the order, and the other waits its turn with its attempts and retry kept.
- **Cancel** (0.4.0): `Engine::cancel(run)` stops a live run. No step of it starts any more, and the results of attempts in flight are refused (a checkpoint or sub-task in one returns `CtxError::Fenced`). With `compensate_on_cancel(true)` its completed steps are compensated first, as above; an at-most-once step past its effect record that succeeds while they are (0.7.3) is taken as done and compensated after the compensation in flight, given its output (see the dead letters). The run ends `Cancelled` once that is done and its follow-ups are sent. Cancelling a run that is already compensating changes nothing; a finished or dead-lettered run returns `CancelError::Finished` (discard a dead letter instead). PLAN D-050.
- **Timers** (0.4.0): `Step::delay(name, d)` waits `d`, at most 365 days (`MAX_DELAY`); `Step::wait_cron(name, expr)` waits for the next tick of `expr`. The wait starts when the step becomes ready, and its deadline is recorded then, so a restart or a compaction keeps it: the step completes at the same time it would have without the restart. A timer step runs no handler, has no output, and takes no `run`, `when` or `compensate` (`DefineError::InvalidTimer`). The monitor does not watch it, and a run that is cancelled or compensating stops waiting. A wall clock set back or forward while the engine runs does not move a delay; a cron wait follows the wall clock; a delay counts the time the machine was suspended on Linux, Android and Windows, not on macOS (see ARCHITECTURE, "When the wall clock changes"). PLAN D-051, D-083, D-084.
- **Cron triggers** (0.4.0): `Pipeline::cron(expr)` starts the pipeline at every tick of `expr`, in UTC: five fields (minute 0-59, hour 0-23, day of month 1-31, month 1-12 or `jan`..`dec`, day of week 0-7 or `sun`..`sat`, 0 and 7 both Sunday), each `*`, a number, a range `a-b`, either with a step `/n`, or a comma list of those. When both day fields are restricted (neither starts with `*`), a day matches if either does. An expression that never fires (`0 0 30 2 *`) is refused (`DefineError::InvalidCron`). Each tick is recorded with the run it starts, so a restart never runs one twice; ticks from before the pipeline was defined never run. When ticks were missed, one run starts, for the latest: at start with `CatchUp::One` (the default), never with `CatchUp::None`, and at once if the engine fell behind while running. The run's event has the topic `cron` and the tick's time, in milliseconds since the Unix epoch, as decimal digits; it starts only that pipeline, and `max_in_flight` does not apply. A pipeline may have both `cron` and `on`. PLAN D-052.

---

## Emitting with options

```rust
let emitted = engine
    .emit_with("payment.cleared", &body)
    .key(&payment_id)            // accepted once per key inside the dedupe window
    .header("tenant", b"acme")
    .strict()                    // an event that matches no pipeline is an error
    .send()?;
```

A repeat with the same key inside the dedupe window (default 24 h) returns the first emit's runs with `duplicate: true` and starts nothing.

### Per-tenant quotas

Delivered in 0.5.0 (T-13). `max_in_flight` bounds the runs of the whole engine; a tenant quota bounds each tenant's, so one tenant cannot take every place.

```rust
let engine = Engine::builder()
    .tenant_quota(1_000)                     // every tenant
    .tenant_quota_for("acme", 10_000)        // one tenant
    .tenant_quota_for(NO_TENANT, 100)        // events without a tenant header
    .build()?;
```

- The tenant is the event's `tenant` header (the name is case-sensitive, as every header is). An event without one, or with an empty one, counts against the bucket `NO_TENANT` names, whose limit is the default unless it has its own (D-065).
- The check runs with `max_in_flight`, before anything is written: an emit that would start more runs than its tenant has left fails with `EmitError::TenantBusy { tenant, limit }` and records nothing. A run's place is given back when it completes, is compensated, is cancelled or goes to the dead-letter queue.
- Runs no emit asked for are counted under their own event's tenant but never refused: follow-ups (whose events carry no headers, so they count as `NO_TENANT`), cron ticks and dead-letter replays.
- With quotas on, a `tenant` header over 128 bytes is refused (`EmitError::InvalidHeader`). The counts are kept in a map with one entry per tenant with runs in flight, rebuilt from the live runs when the engine opens.
- B-15 (pinned to four cores, five runs, medians with ranges): an emit of a one-step run with a `tenant` header, in memory, inline, costs 1.72 us without a quota (1.66 to 1.74) and 1.76 us with one (1.70 to 1.80); running it costs 1.20 us (1.18 to 1.24) and 1.23 us (1.21 to 1.25). The ranges overlap; the median difference is about 40 ns an emit.

---

## `Builder`

```rust
let engine = Engine::builder()
    .dir("data/events")
    .workers(8)
    .dedupe_window(Duration::from_secs(3600))
    .max_in_flight(100_000)
    .build()?;
```

| Method | Default | In |
|---|---|---|
| `dir(path)` / `memory()` | memory | 0.2.0 |
| `ledger_store(impl wal_db::WalStore)` | segmented files in `dir` | 0.2.0 |
| `workers(n)` | available parallelism, at least 2 | 0.2.0 |
| `inline()` | off: run steps on the caller's thread in `run_until_idle` | 0.2.0 |
| `policy(Policy)` | the defaults below | 0.2.0 |
| `max_in_flight(n)` | 100,000 runs | 0.2.0 |
| `tenant_quota(n)`, `tenant_quota_for(name, n)` | no limit per tenant | 0.5.0 |
| `dedupe_window(d)` | 24 h | 0.2.0 |
| `retention(d)` | 7 days: how long a completed run stays in the history | 0.3.0 |
| `history(n)` | 10,000 completed runs kept for `Monitor::run` | 0.3.0 |
| `compact_after(bytes)` | 256 MiB | 0.2.0 |
| `step_timeout(d)` | 5 min | 0.3.0 |
| `heartbeat_timeout(d)` | 15 s | 0.3.0 |
| `stall_timeout(d)` | 60 s | 0.3.0 |
| `health_every(d)` | 5 s, only while work is in flight; at least 10 ms | 0.3.0 |
| `max_replacements(n)` | 3 | 0.3.0 |
| `zombie_cap(n)` | 16 abandoned threads | 0.3.0 |
| `crash_window(d)` | 10 s, at least 1 s: how long a suspect step holds the alone mark, from its handler's start; a death later in its run than this less 2 s is not counted ([A step that ends the process](#a-step-that-ends-the-process)) | 0.7.3 |
| `seal_key(id, key)` | none | 0.5.0 |
| `notifier(impl Notifier)`, `notify_topic(topic)`, `database(impl Database)` | none | 0.5.0 |
| `smtp(smtp_net::Server, message_id_domain)`, `wire_key(&[u8; 32])` (feature `email`) | none | 0.5.0 |
| `listen(addr)`, `peer_key(PeerKey)` (feature `remote`) | none: an engine that listens needs a `security_sink` | 0.6.0 |
| `remote_define(on)`, `remote_resend_window(d)` (feature `remote`) | on; 15 min, never longer than `dedupe_window` | 0.6.0 |
| `probe_timeout(d)`, `quarantine_for(d)`, `door_budget(connections, per_second)` (feature `remote`) | 2 s; 10 min; 256 and 50 per address | 0.6.0 |
| `connect(addrs, RemoteKey)`, `remote_timeout(d)` (feature `remote`) | none; 30 s | 0.6.0 |
| `standby(on)` | off: see [Standby](#standby) | 0.6.0 |

### Step policy: per engine, per pipeline, per step

Every setting that governs how a step runs is a `Policy`, and can be set at three levels. The most specific one wins: a step's own setting, then its pipeline's policy, then the engine's, then the default.

```rust
use events_io::{Engine, Pipeline, Policy, Retry, Step};

let engine = Engine::builder()
    .dir("data/events")
    .policy(Policy::new().retries(Retry::attempts(3)))         // every pipeline
    .build()?;

engine.pipeline(
    Pipeline::new("transcode")
        .on("media.uploaded")
        .policy(Policy::new().retries(Retry::attempts(8)))     // this pipeline
        .step(Step::new("probe").run("media.probe").retries(Retry::none())) // this step
        .step(Step::new("encode").run("media.encode").after(["probe"])),
)?;
```

| `Policy` setting | Default | Also on `Step` | In |
|---|---|---|---|
| `timeout(d)` | 5 min | yes | 0.3.0 |
| `retries(Retry)` | 5 attempts, 1 s to 10 min, full jitter | yes | 0.2.0 |
| `heartbeat_timeout(d)` | 15 s | yes | 0.3.0 |
| `stall_timeout(d)` | 60 s | yes | 0.3.0 |
| `max_replacements(n)` | 3 | yes | 0.3.0 |
| `effect(Effect)` | `AtLeastOnce` | yes | 0.5.0 |

Each setting resolves on its own: a step that sets only `stall_timeout` still takes its pipeline's `timeout` and the engine's retries. A duration must be more than zero and at most 365 days; `max_replacements` is 0 to 100 (0 sends the run to the dead-letter queue at the first verdict); a step that ends a durable engine's own process early in its run, every time, is dead-lettered after twice `max_replacements` plus 3 deaths. `Builder::step_timeout`, `heartbeat_timeout`, `stall_timeout` and `max_replacements` above are shorthands for the engine's policy. The other builder settings belong to the engine as a whole and have no per-pipeline form: `workers`, `max_in_flight` and `zombie_cap` size shared resources; `dedupe_window` applies before an event is matched to any pipeline; `retention` and `compact_after` govern the one ledger.

---

## Built-in steps

Delivered in 0.4.0 (delay, wait for cron) and 0.5.0 (the rest). Each runs on the local runner and follows the step's effect policy.

| Constructor | What it does | Exactly once when |
|---|---|---|
| `Step::email(name)` | sends the `Email` the `input` step produced, through smtp-net | never strictly: SMTP has no idempotency; see `Effect`. Its `Message-ID` is derived from the idempotency key, so a resend carries the same one and usually collapses into the first message in the recipient's client |
| `Step::notify(name)` | hands the `Notification` the `input` step produced to the application's `Notifier` with the key, or sends it as an event on a topic | the notifier honours the key; always, on a topic |
| `Step::db_write(name)` | applies the `Write` the `input` step produced through the application's `Database`, with the key | always, by the trait's contract |
| `Step::http(name, request)` | sends the request the definition holds, with the input as its body and an `Idempotency-Key` header, over http-net and tls-net | the endpoint honours the header |
| `Step::delay(name, d)` | waits up to 365 days on a durable timer | always |
| `Step::wait_cron(name, expr)` | waits for the next tick of a cron expression (UTC) | always |

Built-in steps resolve to handler names no application can register (they start with `@`), which the engine registers when the seam is configured. So a built-in runs through the same path as a handler: leases, retries, effect policies, the monitor. Defining one whose seam is missing is refused with `DefineError::NotConfigured`. In a pipeline file, `kind = "db_write"`, `"notify"`, `"email"` or `"http"` takes the place of `run`.

### Database writes

Delivered in 0.5.0 (FR-30).

```rust
impl Builder { pub fn database(self, db: impl Database) -> Builder; }
impl Step { pub fn db_write(name: &str) -> Step; }

pub struct Write { /* op, table, key, bytes */ }
impl Write {
    pub fn insert(table: &str, key: &[u8], bytes: &[u8]) -> Write;
    pub fn upsert(table: &str, key: &[u8], bytes: &[u8]) -> Write;
    pub fn delete(table: &str, key: &[u8]) -> Write;
    pub fn encode(&self) -> Vec<u8>;
    pub fn decode(bytes: &[u8]) -> Result<Write, ValueError>;
}
#[non_exhaustive] pub enum WriteOp { Insert, Upsert, Delete }
#[non_exhaustive] pub enum Applied { New, Already }
#[non_exhaustive] pub enum DbError { Temporary(String), Permanent(String), Unknown(String) }
```

```rust
let db = Arc::new(MemoryDatabase::new());
let engine = Engine::builder().database(Arc::clone(&db)).build()?;
engine.handler("build", |ctx| {
    ctx.set_output(&Write::upsert("users", b"42", ctx.input()).encode())?;
    Ok(())
})?;
engine.pipeline(
    Pipeline::new("signup")
        .on("user.signed_up")
        .step(Step::new("build"))
        .step(Step::db_write("save").input("build")),
)?;
```

- The step's input is an encoded `Write`, usually the output of the step before it. It is applied with the step's idempotency key, so a step that runs again after a crash is answered `Already` by a key-honouring database (C-2). The step's output is `new` or `already`.
- `DbError::Temporary` retries, `Permanent` fails the step for good, and `Unknown` (sent, no answer) is a retry at least once and the end of an at-most-once step. An input that is not a write fails the step for good.
- Limits, checked before anything is allocated: a table is a valid name, a row key is 1 to 1,024 bytes (`MAX_ROW_KEY`), the bytes at most 62 KiB (`MAX_ROW_BYTES`), so the whole write fits a step's output. `Debug` for a `Write` shows the lengths, not the bytes.
- B-11 (pinned, five runs): building a write and applying it costs 6.6 us per run through `db_write` and `MemoryDatabase`, against 4.7 us through a handler that only decodes it; most of the difference is the maps the reference database keeps.

### Notifications

Delivered in 0.5.0 (FR-29).

```rust
impl Builder {
    pub fn notifier(self, notifier: impl Notifier) -> Builder;   // the application delivers
    pub fn notify_topic(self, topic: &str) -> Builder;           // or an event on a topic
}
impl Step { pub fn notify(name: &str) -> Step; }

pub struct Notification { /* channel, recipient, title, body, data */ }
impl Notification {
    pub fn new(channel: &str, recipient: &str, title: &str) -> Notification;
    pub fn with_body(self, body: &str) -> Notification;
    pub fn with_data(self, data: &[u8]) -> Notification;
    pub fn encode(&self) -> Vec<u8>;
    pub fn decode(bytes: &[u8]) -> Result<Notification, ValueError>;
}
#[non_exhaustive] pub enum NotifyError { Temporary(String), Permanent(String), Unknown(String) }
```

- With `notifier`, the step hands the notification over with its idempotency key; a notifier that honours the key (passing it to the provider as its deduplication id) notifies once. `NotifyError` behaves as `DbError` does.
- With `notify_topic`, the step sends the encoded notification as an event on the topic, through its outbox: exactly once, with nothing outside to trust, for a pipeline of the same engine to deliver. A topic that is not valid fails `build` with `OpenError::InvalidConfig`. The later of the two settings wins.
- Limits, checked before anything is allocated: the channel is a valid name; the recipient is 1 to 512 bytes, the title up to 1 KiB and the body up to 16 KiB of UTF-8; the data up to 40 KiB. `Debug` shows the channel and lengths only.

### Email

Delivered in 0.5.0 (FR-28), with feature `email`.

```rust
impl Builder {
    pub fn smtp(self, server: smtp_net::Server, message_id_domain: &str) -> Builder;
    pub fn wire_key(self, key: &[u8; WIRE_KEY_LEN]) -> Builder;   // 32 bytes
}
impl Step { pub fn email(name: &str) -> Step; }

pub struct Email { /* from, to (1 to 50), subject, text, html */ }
impl Email {
    pub fn new(from: &str, to: &str, subject: &str) -> Email;
    pub fn with_recipient(self, to: &str) -> Email;
    pub fn with_text(self, text: &str) -> Email;
    pub fn with_html(self, html: &str) -> Email;
    pub fn encode(&self) -> Vec<u8>;
    pub fn decode(bytes: &[u8]) -> Result<Email, ValueError>;
}
```

- The server and its credentials come from code (`Builder::smtp`), never from a pipeline file. The engine keeps one smtp-net pool for it, with up to one connection per worker (at most 64). A server whose timeouts set no total gets 60 seconds per send; keep the total under the step's timeout.
- The `Message-ID` is `<id>@<message_id_domain>`, where `id` is keyed BLAKE3 under the wire key over the label `events-io/wire-id/v1`, the idempotency key and the domain (D-058): the same on every retry, opaque, and different for another domain. The raw key, which holds the run id, never goes on the wire. The step's output is the `Message-ID`.
- An email step is refused at definition without both `smtp` and `wire_key`. A `Message-ID` domain that is not a domain name fails `build` with `OpenError::InvalidConfig`.
- The wire key comes from the application's secret store. events-io keeps it in crypt-io's wiping type, never reads it from a file and never makes one up. Changing it changes the `Message-ID` of runs still in flight, so their retries may arrive as new messages: change it only with no runs in flight.
- Outcomes: accepted completes the step; a temporary failure (a busy server, a lost connection before the end of the data) retries, after the server's delay when it gives one; a refusal, an address that does not parse or an input that is not an email fails for good. A connection lost after the end of the data is an unknown outcome: an at-least-once step sends again with the same `Message-ID`, and an at-most-once step dead-letters as `EffectUnknown`.
- Limits, checked before anything is allocated: each address up to 512 bytes, 1 to 50 recipients, the subject up to 1 KiB, the text body up to 24 KiB and the HTML body up to 32 KiB. `Debug` shows counts and lengths only.
- B-12 (pinned, five runs, feature `email`): building an email and sending it through `Step::email` to smtp-net's test server on loopback costs 300 us per run (298 to 312), against 3.5 us through a handler that only decodes it. The difference is the message build, the keyed `Message-ID` and the SMTP transaction (greeting, `MAIL`, `RCPT`, `DATA`, the message) on one pooled connection; it was not split further.

### HTTP

Delivered in 0.5.0 (FR-31), with feature `http` for sending; `Http` and `Step::http` are always there, so a definition checks without it.

```rust
impl Builder {
    pub fn http(self, config: HttpConfig) -> Builder;
    pub fn security_sink(self, sink: Arc<dyn SecuritySink>) -> Builder;
    pub fn wire_key(self, key: &[u8; WIRE_KEY_LEN]) -> Builder;
}
impl Step { pub fn http(name: &str, request: Http) -> Step; }

pub struct Http { /* method, url, headers */ }
impl Http {
    pub fn get(url: &str) -> Http;      // also post, put, patch, delete
    pub fn header(self, name: &str, value: &str) -> Http;
}

pub struct HttpConfig { /* egress, timeout, max_response, trust, credentials */ }
impl HttpConfig {
    pub fn new() -> HttpConfig;
    pub fn egress(self, policy: impl EgressPolicy) -> HttpConfig;   // default StandardEgress
    pub fn timeout(self, total: Duration) -> HttpConfig;            // 30 s; 1 ms to 1 h
    pub fn max_response(self, bytes: usize) -> HttpConfig;          // up to MAX_OUTPUT (64 KiB)
    pub fn trust_pem(self, pem: &[u8]) -> HttpConfig;               // default: the Mozilla roots
    pub fn credential(self, host: &str, name: &str, value: &[u8]) -> HttpConfig;
}

pub trait EgressPolicy: Send + Sync + 'static {
    fn check(&self, host: &str, addrs: &[SocketAddr], port: u16) -> Result<SocketAddr, Refusal>;
}
pub trait SecuritySink: Send + Sync + 'static {
    fn report(&self, signal: &SecuritySignal);
}
```

```rust
let engine = Engine::builder()
    .http(HttpConfig::new().credential("api.example.com", "authorization", &token))
    .security_sink(Arc::new(SecurityLog::new()))
    .wire_key(&wire_key)
    .build()?;
engine.pipeline(
    Pipeline::new("orders")
        .on("order.placed")
        .step(Step::new("build"))
        .step(Step::http("submit", Http::post("https://api.example.com/v1/orders")
            .header("content-type", "application/json")).input("build")),
)?;
```

- The method, URL and fixed headers are part of the definition and stored with the pipeline (spec format 4); the body is the input step's output, and `GET` and `DELETE` send none. One request per connection (`connection: close`), so a retry never meets a connection a server half-closed (D-059).
- Every request carries `Idempotency-Key`: keyed BLAKE3 under the wire key over the idempotency key and the URL's host (D-058), the same on every retry. The raw key, which holds the run id, never goes on the wire. An HTTP step is refused at definition without `http`, `security_sink` and `wire_key`.
- The request is checked at definition (`DefineError::InvalidHttp`): `http` or `https` only, no user info or fragment, a URL of at most 2 KiB, at most 32 headers with values up to 1 KiB. Headers the client sets itself (`host`, `content-length`, `transfer-encoding`, `connection`, `idempotency-key` and the other hop-by-hop fields) are refused, and so are `authorization`, `cookie` and `proxy-*`, because a definition is stored in the ledger: credentials come from `HttpConfig::credential`, held in a wiping buffer and sent only over `https` (D-061).
- Outcomes (D-059): a 2xx completes the step with the response body as its output, up to `max_response`; a larger body fails the step for good (the request was applied, and its answer cannot be kept). 408, 425, 429 and 503 retry, after `Retry-After` when it gives seconds (at most an hour). Any other 5xx, or a connection lost after the request went out, is an unknown outcome: at least once sends it again with the same key, and at most once dead-letters as `EffectUnknown`. A failure to resolve, connect or complete the TLS handshake retries: nothing was sent. Redirects are not followed, and every other status fails for good.
- The total timeout bounds resolving, connecting, the handshake, sending and the whole response. The system resolver has no timeout of its own, so it runs on a helper thread that is left to finish if the deadline passes first. Keep the total under the step's timeout.
- Proxy variables (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and the like) are never read; a test runs a child process with all of them set to a listener that must see nothing.
- When the pipeline is sealed, a response body kept as output is sealed in the ledger like any other output (see [Sealing at rest](#sealing-at-rest)).
- B-13 (pinned to two cores, five runs, feature `http`): one HTTP step against a server on loopback that answers 200 at once costs 170 us per run over plain HTTP (160 to 218) and 1.17 ms over TLS (1.13 to 1.33), against 1.3 us for a handler that does nothing. The server runs in the same process on the same two cores. Each request opens a connection (D-059), so the 1 ms between the two figures is a full TLS handshake plus the record layer per request; it was not split further.

#### The destination check and security events

The host is resolved once, the `EgressPolicy` picks the address, and the connection goes to that address, so a second lookup cannot swap it (D-060). `StandardEgress`, the default, allows ports 80 and 443 (`with_ports`) and refuses:

- IPv4: `0.0.0.0/8`, `10/8`, `100.64/10`, `127/8`, `169.254/16`, `172.16/12`, `192.0.0/24`, `192.0.2/24`, `192.88.99/24`, `192.168/16`, `198.18/15`, `198.51.100/24`, `203.0.113/24`, `224/4` and `240/4` (which holds the broadcast address).
- IPv6: unspecified, loopback, `100::/64`, `2001:db8::/32`, `fc00::/7`, `fe80::/10`, `fec0::/10` and `ff00::/8`; and the forms that embed an IPv4 address, each refused when the address inside is: IPv4-mapped, IPv4-compatible `::/96`, NAT64 `64:ff9b::/96` and `64:ff9b:1::/48`, 6to4 `2002::/16` and Teredo `2001::/32` (whose client address is stored inverted).
- `allow(net, prefix)` opens one range for an internal service; a refusal names the range, or the embedded form and the address inside it.

A refused destination fails the step for good, with no retry, and is never contacted. It is reported to the `SecuritySink` as a `SecuritySignal` shaped after the portfolio's security signal records (generator `events-io`, `SIGNAL_EGRESS_REFUSED`, category `policy`, path `egress.destination.refused`, severity 7.0, confidence 95 of 100, the run, pipeline, step, host, port, address and reason, never payload bytes), and to the monitor as `MonitorEvent::SecurityRefusal`. `SecurityLog` keeps the latest 1,024 signals for an application that has no other sink yet; the coms bridge connects in process when it ships, so a refusal never stays only on the node.

### Effect policies

Delivered in 0.5.0, for every step, built-in or not.

```rust
#[non_exhaustive]
pub enum Effect { AtLeastOnce /* default */, AtMostOnce }

impl Step { pub fn effect(self, effect: Effect) -> Step; }
```

```rust
let pipeline = Pipeline::new("payout")
    .on("payout.approved")
    .step(Step::new("wire").run("bank.wire").effect(Effect::AtMostOnce));
```

- **`AtLeastOnce`** retries until the result is recorded. A crash between the effect and the record makes the effect again, with the same idempotency key, so the step runs exactly once where the target honours the key.
- **`AtMostOnce`** records `EffectStarted` and waits for it to be durable before the handler runs (one more flush per attempt). If the result is not recorded (the engine stopped, the monitor replaced the worker) or the handler panics or returns `StepError::unknown`, the step is not run again: the run goes to the dead-letter queue at once as `DeadLetterKind::EffectUnknown`, with no compensation, unless it is already ending (below). So does a started step whose last replacement makes it a poison task or meets the zombie cap. The letter names the step and says it may have run. An operator finds out whether the effect happened, then replays (the step runs again) or discards. A failure the handler reports (`retry`, `permanent`) is a result, and is retried or not as usual.
- The attempt that started may still be running when the letter is written, and make the effect later: a handler taken away at its timeout keeps running in its thread, and so does a remote worker cut off from the engine or outliving it. The letter says so: check once that worker has stopped. `DeadLetters::replay` of an `EffectUnknown` letter is refused with `DeadLetterError::StillRunning { run, step, worker }` while the engine knows the attempt runs: a worker of this process taken away inside the step whose thread has not ended, or a task taken away that a remote worker's open connection still lists (or has not been asked about yet; it is asked within a second). The way out is to wait until it ends, or to stop that worker or the application; there is no option to force the replay. A restart frees a handler that hangs for good. The engine does not know of an attempt on a connection that was lost, nor of one from before a restart, so a replay is taken then: the letter's words cover it.
- What closes it is the outside service: give it `Ctx::idempotency_key()`, the same for every attempt of the step in its run, replays included, and have it refuse a second request with the same key. A worker also checks, right before the handler, that its task was not taken away since the effect record was answered (a cancel, or a lease that lapsed on a connected worker); a task taken away there never starts.
- A replay runs an at-most-once step again only when the letter names it as `EffectUnknown`. A replay of a letter for another step of the run leaves a started at-most-once step alone: if its outcome is not recorded, the run comes back to the dead letters as `EffectUnknown` for it. A step fenced while its effect record is on its way to the disk never starts.
- Dead letters written by 0.7.2 or earlier stay as they were recorded: a poison-task letter (`StepFailed`) of a started at-most-once step runs it again when replayed. Check its effect before you replay such a letter.
- A run that is cancelled, or that compensates for another step's failure, after an at-most-once step's effect record and before its result keeps its end, `Cancelled` or `Compensated`, and the step goes to the dead letters as `DeadLetterKind::EffectUnsettled` once it settles (0.7.3). Its handler may succeed after the end: the letter says the step ran and was not undone. A cancelled run still compensating, with `compensate_on_cancel(true)` and a compensation for the step, takes such a success as the step done instead, with no letter: the success is recorded with the step's output, wherever the step ran, and the step's compensation runs once the compensation in flight has ended, given that output. Nothing else starts while a compensation of the run is in flight (ready, running, waiting for its retry, or failed), so a walk with no late success runs as before. The walk does not wait for the step: if its last compensation ends first, the run ends and the step gets the letter, so the outcome depends on which comes first. Compensations run at least once: one cut by a crash runs again, and a crash before the success is recorded leaves the letter saying the step may have run. A run already in the dead letters keeps `ran, and was not undone`: a replay of it does not compensate that step, since a person may have undone it by hand. Settle such letters before going back to 0.7.2 or older, where a replay of the run takes the step as done and compensates it; a compaction on an older version can have the same effect here. If 0.7.2 began that compensation and stopped before it ended, 0.7.3 does not run it again and the letter stays: check with the payment service whether the refund was made. Let cancelled runs that still compensate end before going back to 0.7.2 or older, too: a step that succeeded while another compensation ran is compensated once there, but not after that compensation. From a 0.7.3 snapshot its compensation runs first; from a log 0.7.3 did not compact, the two run at once. A compensation an older version recorded for the step settles it. Its outcome may be lost (a timeout or fence took it away, it returned `StepError::unknown` or panicked, or the engine stopped): the letter says it may have run, and that its compensation did not run. A handler that fails cleanly leaves no letter. A step that succeeds while its run compensates for another step's failure is compensated, as any completed step is. Until the step settles, `RunDetail::unsettled` names it and the run is kept, but to everything else the run has ended at once: the cancel returns, its end is told, and it holds no `max_in_flight` place. Check the effect and undo it if needed, then discard the letter; `replay` is refused with `DeadLetterError::EndedByIntent { run, step }`, since running the step again would undo the run's end. A discard settles the steps the letter names: another step of the run still in flight gets a letter of its own once it settles, and one that settles between the list and the discard is discarded with it, unread, so list again right before a discard. A remote step in flight when a cancel ends its run at once is told to stop, and its result is refused from then on: its letter says it may have run, even if its handler then fails cleanly or had not started. The letter keeps its run, with its steps' records, through compaction and restarts, until every such step is settled; there is no cap. At the first open after the upgrade, such runs a 0.7.2 or older engine left get their letters at once, in one list, with no event for each, and the `unsettled effects` health part counts them; runs those versions only kept stripped in the history cannot be found. A connected engine sees these letters as `EffectUnknown`, with the same reason, and `RunDetail::unsettled` empty.
- **When a remote worker is lost while its run is in the dead letters (0.7.4),** the letter says that its at-most-once step may have run as soon as the worker's lease has ended. In 0.7.3 it goes on saying `step "pay" runs at most once and is still running: its effect may still happen` until the next start. 0.7.2 and older do not name the step. Check whether the effect happened before you replay or discard the letter.
- Compensations always run at least once. A timer step takes no effect policy (`DefineError::InvalidTimer`).
- B-10 (pinned to two cores, five runs): one step in memory, inline, 1.7 us at least once and 2.7 us at most once; on disk, inline, 2.3 ms and 4.5 ms, the one flush more. With workers the flush is shared by the steps in flight.

---

## Sealing at rest

Delivered in 0.5.0 (6.14, T-9), with feature `seal`. A sealed pipeline's data is encrypted in the ledger with AES-256-GCM-SIV from crypt-io, as nex-db seals its audit records; memory holds plaintext, and the monitor shows what it always shows.

```rust
impl Builder { pub fn seal_key(self, id: u32, key: &[u8; SEAL_KEY_LEN]) -> Builder; }
impl Pipeline { pub fn sealed(self, yes: bool) -> Pipeline; }
impl Engine { pub fn unseal(&self, pipeline: Pipeline) -> Result<PipelineVersion, DefineError>; }
```

```rust
let engine = Engine::builder()
    .dir("/var/lib/events")
    .seal_key(2, &key_from_the_secret_store)
    .build()?;
engine.pipeline(Pipeline::new("payroll").on("salary.paid").sealed(true).step(Step::new("pay")))?;
```

- **What is sealed:** the event payload, its header values and its dedupe key; step outputs (an HTTP response body kept as output too); checkpoints; sub-task outputs; and outbox keys and bodies, so a follow-up event of a sealed run is sealed too, whatever it starts. Names stay plain (topic, pipeline, step, header and sub-task names, outbox targets), and so do times, counts and failure reasons: they are definitions and the monitor's view. An event is sealed when any pipeline it starts is; a dedupe key is restated sealed while any pipeline is sealed (D-062).
- **Envelope:** version byte, key id (u32), 12-byte nonce, ciphertext, 16-byte tag: 33 bytes more than the field. The associated data binds each field to where it sits: a domain string, the envelope version, the entry kind, the run or event id, the step, the field, its index in a list and the sub-task name, so a sealed field moved anywhere else does not open. Nonces are random, from the operating system (mod-rand's OS source, which crypt-io uses too); GCM-SIV keeps an accidental repeat from showing more than that two values are equal (PLAN-0.5 D-g). `tests/fixtures/sealed-v1.bin` fails the build if the format drifts.
- **Keys:** 32 bytes each, from the application's secret store, never from a pipeline file, held in crypt-io's wiping types. Several may be given; the highest id seals and every one opens. An entry under a key that is not given stops the open with `OpenError::UnknownSealKey { id }`; a field that does not open under its key is `OpenError::Corrupt`. Nothing sealed is ever read as plaintext.
- **Rotation:** add the new key with a higher id, and the next compaction (which runs on its own once the ledger has grown by `compact_after` bytes) restates everything under it. Once that compaction has finished, the old key can go.
- **Sealing an existing pipeline:** redefine it with `sealed(true)`. New entries are sealed at once; its runs are restated sealed at the next compaction. Until the ledger drops its old segments, entries written in plaintext before the snapshot stay in them: wal-db drops whole segments, and the one holding the snapshot's start is kept.
- **Unsealing:** `Engine::pipeline` refuses to redefine a sealed pipeline as unsealed (`DefineError::Sealing`), and so does a pipeline file. `Engine::unseal` does it on purpose: it redefines the pipeline and compacts, so its runs are restated in plaintext. A sealed pipeline defined on an engine with no key is refused too (fail closed).
- **Cost:** B-14 (pinned to four cores, five runs, medians with ranges): one step in memory, inline, with a payload and an output of 1 KiB each costs 3.9 us per run plain (3.9 to 4.1) and 6.1 us sealed (6.0 to 6.3); with 16 KiB each, 23.1 us (21.5 to 23.6) and 58.3 us (54.4 to 58.5). Each run seals its payload and its output, so the 16 KiB case seals 32 KiB, about 1.1 us per KiB on this machine (derived from those two figures, not measured alone). Opening and replaying 20,000 live runs on disk with 1 KiB payloads took 215 ms plain (183 to 232) and 231 ms sealed (226 to 258); the ranges overlap, so the opening cost there is within the disk's variation. Recovery opens each sealed entry once while it replays, and an unsealed record is decoded once, as before.

---

## Pipeline and deployment files

Delivered in 0.4.0; the full reference is [PIPELINE-FILES.md](PIPELINE-FILES.md). A strict subset of TOML: comments, tables, arrays of tables, strings, integers, booleans and one-line arrays. Unknown and duplicate keys are errors with line and column.

```rust
impl Engine {
    pub fn load(&self, path: impl AsRef<Path>) -> Result<Vec<PipelineVersion>, DefineError>;
    pub fn load_str(&self, text: &str) -> Result<Vec<PipelineVersion>, DefineError>;
}
```

```toml
[pipeline.listing_published]
on = "listing.published"

[[pipeline.listing_published.step]]
name = "thumbnails"
run = "media.thumbnails"
timeout = "2m"
attempts = 5
backoff = "1s..10m"
compensate = "media.delete_thumbnails"

[[pipeline.listing_published.step]]
name = "index"
run = "search.index"
after = ["thumbnails"]
```

- `attempts`, not `retries`: the file uses the builder's word for the builder's number (PLAN D-045). There is no `version` key; the engine numbers versions (D-046).
- `load` checks every pipeline in the file before it defines any (D-047). Errors in the text are `DefineError::File(FileError)`, with line and column.

A `[node]` table says what kind of engine the file is for, and may share a file with pipelines. It holds no secrets; keys come from the application through the builder. A file cannot choose how an engine is built, so `mode` is a check: an engine built another way refuses the file and names the fix (PLAN D-077).

```toml
[node]
mode = "connect"                   # "single", "engine" (listens) or "connect"
```

A handler runs wherever it is registered, so there is no table for routing one: register it with `Engine::handler` in a process built with `Builder::connect`. A `[service."NAME"]` table is refused with that advice.

---

## Monitoring

*Shipped in 0.3.0.* Reading a snapshot never blocks dispatch: it takes each shard's lock briefly, one at a time. `watch` pushes each change to its sink the moment it happens (a run starts or finishes, a step starts, completes or fails, a task is fenced, a worker starts or is retired, a component's health changes). Nothing polls, and with no change nothing is sent.

```rust
use events_io::{MonitorEvent, TaskFilter};

let monitor = engine.monitor();
let snap = monitor.snapshot()?;                     // Err only over a link (MonitorError)
for s in snap.stuck() {
    println!("{} {} {}", s.run, s.step, s.verdict);
}
let mut json = Vec::new();
snap.write_json(&mut json)?;                        // for the dashboard, no dependency

let slow = monitor.tasks(&TaskFilter::new().pipeline("transcode").older_than(Duration::from_secs(60)));

let (tx, rx) = std::sync::mpsc::channel();
let handle = monitor.watch(tx);                     // or any FnMut(&MonitorEvent)
if let Ok(MonitorEvent::TaskFenced { run, verdict, .. }) = rx.recv() {
    println!("{run} fenced: {verdict}");
}
handle.stop();                                      // dropping it stops too
```

```rust
impl Monitor {
    // From 0.6.0 each returns a Result: a connected engine may get no answer.
    pub fn snapshot(&self) -> Result<Snapshot, MonitorError>;
    pub fn run(&self, id: RunId) -> Result<Option<RunDetail>, MonitorError>;  // live, dead-lettered, or in the history
    pub fn tasks(&self, filter: &TaskFilter) -> Result<Vec<TaskInfo>, MonitorError>;
    pub fn watch(&self, sink: impl MonitorSink) -> WatchHandle;
}
```

| `Snapshot` field | What it holds |
|---|---|
| `at_ms`, `live_runs`, `dead_letters`, `queued` | when, and the counts |
| `pipelines: Vec<PipelineRuns>` | per pipeline: live runs, running, ready and retrying steps, dead letters, completed runs kept |
| `tasks: Vec<TaskInfo>` | every task a worker holds: run, pipeline, step, attempt, worker, start, age, time since its heartbeat, progress, checkpoint sequence |
| `stuck: Vec<Stuck>` | the latest verdicts (up to 256): run, pipeline, step, verdict, worker, when, whether the run was dead-lettered, by this verdict or before it |
| `workers: Vec<WorkerInfo>`, `retired: Vec<RetiredWorker>`, `zombies` | each worker's state (`Idle`, `Busy`, `Retiring`, `Abandoned`) and counts; retired workers with their verdicts; abandoned threads still running |
| `ledger: LedgerInfo` | size, size after the last compaction, whether a compaction is due, the failure if the ledger stopped |
| `health: Vec<ComponentHealth>` | `ledger`, `workers`, `acknowledger`, `monitor`, `local alone`, `unsettled effects` (0.7.3), and with feature `remote` `remote rooms`: `Ok`, `Slow` or `Down`, with a detail. `unsettled effects` is always `Ok`: it counts the `EffectUnsettled` letters, and those the open found. `local alone` is `Slow` while a suspect step waits or runs, and names it with how long it has waited and why ([A step that ends the process](#a-step-that-ends-the-process)); `queued` counts the tasks waiting behind it. `remote rooms` is `Slow` while tasks wait for a remote worker whose rooms are held by tasks taken away whose handlers have not returned; the detail names the worker, and the fix is to restart it |
| `monitor_restarts`, `watch_dropped` | watchdog restarts; events dropped because watchers fell behind |
| `latency: Vec<StepLatency>` | per pipeline and step: count, p50, p90, p99 and max handler time in microseconds, within 25% |
| `remote_workers: Vec<RemoteWorker>` | feature `remote` (empty without it): each serving connection's worker number, key, supervisor instance, handlers, capacity, tasks held, and whether it is suspect or quarantined (0.6.0) |

`RunDetail` holds a run's pipeline, version, topic, event, start, status (`Running`, `Compensating`, `Completed`, `Compensated`, `Cancelled`, `DeadLettered`), end and reason, and per step (`StepDetail`): its state, attempts, every failure kept (`AttemptFailure`: when, reason, retry time), its verdicts, checkpoint sequence, recorded sub-tasks, and when it completed, and (`unsettled`, 0.7.3) the at-most-once steps a cancel or a compensation left with an effect record and no result. The steps are listed in definition order, then the compensation of each step that has one (`StepDetail::compensation`). A completed, compensated or cancelled run is kept in the history, without its payload and outputs, for `retention` and up to `history` runs; the history survives compaction and restarts. A saga adds two events: `MonitorEvent::Compensating { run, pipeline, reason }` when a run starts to end, and `StepCompensated { run, pipeline, step }` for each compensation.

**Watch.** A sink is any `FnMut(&MonitorEvent) + Send + 'static` or an `mpsc::Sender<MonitorEvent>`. Events reach every sink in the order they were published, from one delivery thread, so a slow sink never slows a worker. `RunFinished` comes once the run's end is durable (0.7.3), after every event of the run published before its end was recorded. An event another thread publishes at about the same time, such as the `TaskFenced` of a fence recorded just before a cancel, can come after it; so, rarely, can the end before it, when a run that ended is replayed and ends again at once. If the ledger fails first it never comes, so watch for `Health` with the component `"ledger"` going `Down` as well. The other events, snapshots and run details show the state in memory, which can be a flush ahead of the disk: a step reported done can lose its result in a crash and run again. Shut the engine down, with time for what is on its way to the disk, before the program exits. When watchers fall 65,536 events behind, the newest are dropped and each sink then gets `MonitorEvent::Dropped { events }`. A sink that panics is removed. A sink may start and stop watches, its own included, use the engine, and hold its last handle (0.7.4). A watch started in a sink gets the events after the one it was started at. Stopping a watch waits for a call of its sink under way, so no call comes after; in a sink nothing is waited for, and the call under way is the last. So do not stop a watch while you hold a lock its sink takes. A sink that blocks holds up the other sinks, but not the engine: `shutdown` waits for it up to its deadline, and dropping the engine without one up to a second. Events not delivered by then still are while the program runs on. With no watcher, publishing costs one atomic load.

**Verdicts.** The monitor sleeps until the earliest deadline of the tasks in hand and judges each one: `TimedOut` (it ran past the step's timeout), `Frozen` (no heartbeat for the heartbeat timeout), `Stalled` (progress reported, then not moving for the stall timeout), `Crashed` (the worker's thread ended outside its handler, or the process ended while a suspect step held the alone mark), `Lost` (the ledger says the step runs, but no worker holds it, in two health checks in a row) or `Misbehaving` (a worker whose failed attempts succeed on other workers, three times). `Dead` is for remote workers (0.6.0): a worker that answers no probe. A remote worker's connection is reported as `RemoteWorkerJoined` when it starts serving and `RemoteWorkerLeft` when it closes. The task is fenced (`TaskFenced` in the ledger), a worker still inside the handler is abandoned and replaced, and the step is dispatched again; it resumes from its last checkpoint with its sub-tasks kept. A replacement is not a retry attempt. Past `max_replacements` verdicts in one attempt series, or once `zombie_cap` abandoned threads are still running, the run goes to the dead-letter queue instead, with the verdicts in its reason, and the step's timeout when one of them is `TimedOut` (0.7.3). A step's timeout runs from the moment a worker takes it, and counts the attempt's own writes to the disk: the wait until what it rests on is durable, an at-most-once step's effect record, its checkpoints. Make it longer than those take on that disk at its slowest.

**A verdict on a run that is not live (0.7.4).** A handler can outlive its run: another step fails for good while it runs, its letter is discarded, or the run is cancelled. Its timeouts still count, and the worker is taken back and replaced all the same. In a run in the dead letters the attempt is over from then on: a result that comes later is refused, as in a live run, and a replay starts the step again, or, for an at-most-once step whose effect record was written, brings the run back as `EffectUnknown`. Nothing is sent again before a replay, and no verdict there counts against `max_replacements`, since a replay starts that count over. In a cancelled or discarded run nothing of the step is left to record, except for an at-most-once step past its effect record. In 0.7.3 and older such a handler keeps its worker until it returns, so there give each call a handler makes a time limit of its own.

### A step that ends the process

*0.7.3 (D-088).* A handler, or a step's `when` condition, that ends the engine's own process (an abort, `std::process::exit`, a fault in native code) is counted by a durable engine, though no verdict can be recorded before the process dies:

- Each local worker notes the step it runs in a file in the ledger directory, `slots`, before the condition or handler, with how long the process had lived then, and clears it right after. The cost is two 64-byte positioned writes per local task (an at-most-once step adds two, around the wait for its effect record), and a header write about once a second while local work runs, none of them flushed. There is one flush per open and one per clean stop.
- A process that ends without `shutdown` or a drop leaves every step it was running a suspicion, and notes how far into the step's run the death came. A step with two suspicions is a suspect.
- **A crash is seen however quickly it comes after the step's start.** The slot shows that the attempt ran, even if its `TaskStarted` never reached the ledger, which `dispatch` does not wait for. The ledger says only whether the attempt ended: a result, a failure or a fence under its token, or a newer attempt. One death gives a step one suspicion, however many slots name it. A slot written under a token of the open's epoch or a later one, as from a ledger since restored from a backup, counts nothing. A step that cannot run again gains nothing: its run finished, is in the dead letters, or is ending (cancelled, or another step failed for good), unless the step is one of its compensations. A slot from a life before the one that just ended counts only if the ledger still has the step running under the slot's token.
- A return, or progress (a checkpoint with new data, or a sub-task recorded for the first time), takes all of a step's suspicions away, in any life, and restarts its count of such deaths. Worker thread crashes stay counted as before.
- **Each life marks or is free.** A life with no suspect is free. A life that marked is followed by one free life if it ended uncleanly, and by two if no suspect got the mark. Two marking lives in a row that each left a suspect waiting, or stopped cleanly after a suspect got the mark, are followed by one. In a free life suspects run at once, unmarked, and nothing is counted. A short clean life, one that does not waive the wait, such as a check, changes nothing if it marked nobody and left nobody waiting: it uses up no free life, and does not restart the row of lives that left a suspect waiting.
- **In a marking life,** after an unclean end, suspects wait until the new process has lived longer than the last four unclean lives: the longest of them, plus a tenth, plus 2 s, at least 10 s and at most 10 minutes. After a clean stop they wait for nothing, if that life lasted at least 2 s longer than the longest of those four: the age of an unclean life is saved once a second, so it can be a second short, or more on a busy machine, and a clean stop saves its exact age. A shorter clean life, such as a check or a migration that opens the directory and shuts down, keeps the wait. When no suspect could get the mark in a life, there is no wait: a step whose last crash came late is started at once and not counted. Nothing else waits.
- Then each suspect whose last death came no later in its run than `crash_window` less 2 s gets the alone mark in turn, the least recently marked first. It goes to the front of the queue and runs beside the other handlers, its slot marked, for up to `crash_window` (10 s by default) from its handler's start. The next gets the mark when it returns, makes progress, a verdict takes it away, or its window ends. The rest then start together, unmarked.
- **A death while a suspect holds the mark is counted** at the next open, as a `Crashed` verdict. That includes a kill from outside that lands then: a deploy, the OOM killer, `SIGKILL`. A death at any other time adds a suspicion and nothing else.
- No suspect gets the mark while an abandoned handler still runs, while another durable engine is open in the same process, on a worker that has no slot in the file, with counting off, or once `shutdown` has begun. Suspects then run at once. A second durable engine opened even for a moment while suspects wait ends marking for that whole life. `shutdown` and a drop take the mark off before they wait for handlers.
- **The inline runner marks no one.** An engine built with `Builder::inline` has no monitor to end a window, and its header does not move while a step runs. Its suspects run at once and its crashes are not counted, as on 0.7.1.
- **Only the time in the condition and the handler is watched.** An at-most-once step's slot is empty while its effect record is written to the disk, between its condition and its handler, so a death in that wait is not counted against it. A marked step keeps its mark through the wait, and its window starts with its handler. Such a step writes its slot twice more per task.
- **A crash later in a step's run than about `crash_window` less 2 s is not counted.** With the default, a step that ends the process after about 8 s, such as one whose memory runs out after 30 s, runs again at every start, as on 0.7.1. The `local alone` health part names it, with the age of its last death, while it waits beside a suspect that can be marked and while it runs, in any life. A larger window catches it.
- **A crasher that arrives in a life after its marks are over is not counted,** as on 0.7.1. The marks end before it arrives only when a waiting suspect is too late for the window, and only where no quiet wait holds them open: after a clean stop of a life at least 2 s longer than the last unclean ones, or more than 10 minutes in.
- **A step that causes its own memory shortage can be dead-lettered:** a kill for it while the step holds the mark counts. `max_replacements` is the control, and a dead letter can always be replayed.
- **A clean life longer than the application's unclean lives waives the next wait.** A check, a migration, or a clean run of the application itself, that lasts 2 s longer than the application's last unclean lives waives the next quiet wait. If the application then dies on its own within a healthy suspect's window, that death counts: a migration of 6 s before each start of an application that dies 2 s in can get a healthy step dead-lettered. 0.7.1 would keep that step and finish it once the application lives long enough; here it is in the dead letters, and must be replayed with `engine.dead_letters().replay(run_id)`.
- **A crasher in an application that never outlives the quiet wait is not counted,** as on 0.7.1. In a life that marks, suspects wait at least 10 s and longer than the last unclean lives; if the application always dies on its own, or stops cleanly, before that, no suspect is marked.
- **A suspect whose step never comes due keeps the quiet wait in every life that marks,** such as a run whose pipeline is no longer defined, and a suspect too late for the window waits in it beside it, so in jobs shorter than the wait that late suspect starts only in a free life; cancel the run that never comes due, and from the next start the late suspect starts at once.
- **Back up and restore `slots` together with `log/`,** or delete it, which only forgets suspicions. A slot file kept beside a log restored from an older backup counts nothing from its slots, but keeps suspicions that the restored ledger has no history for. A backup older than an at-most-once step's effect record does not know the step started: after the restore the step runs again, and no engine can tell. Before you open a restored backup, check the at-most-once steps that ran after it was taken.
- **Going back to 0.7.1 is safe for the data,** which ignores `slots`. But 0.7.1 does not know that progress forgave a process death: it counts every `Crashed` verdict of the step's attempts, so a step 0.7.3 kept can be dead-lettered there, and a compaction in 0.7.1 makes that count permanent, back on 0.7.3 too.

A step that ends the process early in its run, every time, is dead-lettered after twice `max_replacements` plus 3 deaths:

| `max_replacements` | Deaths before the dead-letter queue |
|---|---|
| 0 | 3 |
| 1 | 5 |
| 3 (default) | 9 |

With `max_replacements(0)` the process dies three times: the first two deaths make the step a suspect, the third comes while it holds the mark, and the fourth start finds it in the dead letters. An application that dies by itself at every start can get a healthy step dead-lettered; a replay after the repair brings it back.

**Compared with 0.7.1.** 0.7.1 counts no such death, so a step that ends the process runs again at every start. 0.7.3 is very rarely worse for a healthy step, and then the step can be replayed from the dead letters. A model of these rules, run through the engine's own decision functions:
- an application killed at random about every 60 s: healthy steps of 30 s and 120 s all finish, in the same life as on 0.7.1 for 30 s and one life later for 120 s (the median); of steps of 300 s, about 3 in 1,000 are dead-lettered, and the rest finish about 5 to 20 lives later than on 0.7.1;
- a crasher that ends the process at 15 s every time, beside a healthy step of 20 s whose last death came at its start: the healthy step finishes in the first life. On 0.7.1 it never does. Started together with the crasher in every life, it never finishes on either, and is never counted; if the crasher spares lives 3 and 5, which end 30 s in, it finishes in life 3 on both: no suspect could be marked in that life, so it has no quiet wait;
- deploys that stop the process cleanly or not, after 1 to 90 s, with a step of 40 s: it finishes in the second life, one later than on 0.7.1;
- a check that opens the directory and shuts down before every start of an application that dies 3 to 30 s in, with a step of 8 s: it finishes, as on 0.7.1, and is never counted. With random kills about every 60 s as well, 25 in 10,000 steps of 300 s are dead-lettered.

The `local alone` health part is `Slow` while a suspect waits or runs. It names the first waiting: its pipeline and step, how long it has waited, and why (the quiet time, with the time left, or the suspect that holds the mark), and why it would start without the mark. It gives the number of other suspects waiting. For a suspect that runs it says whether it holds the mark (with the time left of its window), runs on after its window ended, or started or runs on without the mark, and why. After suspects started without the mark, it names them and says why. A suspect whose last death came too late for the window is named with that age while it waits and for as long as it runs, in any life, and health says a larger `crash_window` would count it. In a free life it says the life marks no suspect. When processes keep dying before any suspect gets the mark, it says how many times in a row, after about how long, and that nothing was counted. A damaged slot file, or one longer than the largest valid one, is ignored and rewritten, and one that cannot be read or written turns counting off for that open; none ever fails an open. A memory engine and an engine in standby mode keep no file and count no such death. On Linux and Android an open after a reboot counts nothing; on Windows and macOS a power cut or a system crash while a suspect holds the mark can count it once.

---

## Dead-letter queue

```rust
for dead in engine.dead_letters().list()? {
    println!("{} {} {} {}", dead.run, dead.pipeline, dead.step, dead.reason);
}
engine.dead_letters().replay(run_id)?;   // a new attempt series from the failed steps
engine.dead_letters().discard(run_id)?;  // recorded in the ledger
```

```rust
pub struct DeadLetter {
    pub run: RunId,
    pub event: EventId,
    pub pipeline: String,
    pub version: u32,
    pub step: String,   // the step that failed
    pub reason: String, // why, with the attempt count
    pub attempts: u32,  // attempts in the last series
    pub at_ms: u64,     // when, in milliseconds since the Unix epoch
    pub kind: DeadLetterKind, // 0.5.0
}

#[non_exhaustive]
pub enum DeadLetterKind { StepFailed, CompensationFailed, EffectUnknown, EffectUnsettled /* 0.7.3 */ }
```

A step still waiting for a worker when its run goes to the dead letters does not run: it gets a failure that says `not run: the run went to the dead-letter queue while this step waited`, and a replay runs it. One whose condition is found false then is skipped, as in a live run. A handler already running goes on. Its result is recorded if it comes before the step's timeout, and a later one is refused (0.7.4).

A replayed run keeps its completed steps and its history; its failed steps start a new series of attempts, and a new allowance of `max_replacements`. `Monitor::run` shows every attempt kept and every verdict. For a run dead-lettered as `CompensationFailed`, `step` names the step whose compensation failed, and a replay runs the compensations that are left, from that one.

A letter's `reason` also names each other at-most-once step of the run whose effect is unsettled (0.7.3): `step "pay" runs at most once and is still running: its effect may still happen`, `... and may have run`, `step "pay" ran, and was not undone, after its run was cancelled` for one that succeeded once its run was in the dead letters, or, in a cancelled run whose compensation failed, `step "pay" succeeded after its run was cancelled, and its compensation has not run: a replay runs it`. A discard drops them with the run. A replay brings back one that may have run as `EffectUnknown`, and one that ran after a cancel stays known until its run ends, in an `EffectUnsettled` letter.

---

## Remote mode: the engine's side

Delivered in 0.6.0 (D-069, D-070), with feature `remote`. The engine listens; connected processes emit, define pipelines, read the engine's state, watch its monitor and operate on runs over sealed links (D-068).

```rust
impl Builder {
    pub fn listen(self, addr: &str) -> Builder;
    pub fn peer_key(self, key: PeerKey) -> Builder;             // one per connecting service
    pub fn remote_define(self, on: bool) -> Builder;            // default true
    pub fn remote_resend_window(self, window: Duration) -> Builder; // default 15 min
    pub fn security_sink(self, sink: Arc<dyn SecuritySink>) -> Builder; // required with listen
}
impl Engine { pub fn listening(&self) -> Vec<SocketAddr>; }
```

```rust
let engine = Engine::builder()
    .dir("/var/lib/orders")
    .listen("0.0.0.0:7400")
    .peer_key(PeerKey::new("web", 1, &web_secret).rights(Rights::EMIT))
    .security_sink(Arc::new(SecurityLog::new()))
    .build()?;
```

- A link that is full takes requests more slowly, and nothing else stops for it (0.7.4). A connected process keeps at most 64 MiB of requests not sent yet; a call past that waits for room, within `remote_timeout`. A call whose request could not be sent in that time fails with `LinkFull { after }` and is not sent later: sending it again is always safe, so handle it wherever you retry on `Unavailable`. `Unavailable { after }` means that it was sent, or that there was no link: whether it took effect is then not known.
- A request is answered once its record is durable. A connected process resends unanswered requests after a lost connection, and the engine answers a resend as a duplicate: with the application's key, or with a key generated for an emit without one, kept for `remote_resend_window`.
- A request beyond its key's rights, or a define with `remote_define(false)`, is answered with `NOT_ALLOWED` and reported as `rights.exceeded`; the connection stays. A failed handshake, a frame that does not open or a message only the engine sends closes the link and counts against the source at the door.
- A remote define is checked here: each built-in step must be configured on this engine and each named condition registered on it. It is a `remote.define` security signal and a `MonitorEvent::RemoteDefine` naming the key, and the ledger records which key made each new version.
- Limits: 1,024 requests in flight per connection; a hello must finish within 10 seconds (`remote.hello.slow` otherwise); a connection silent for four heartbeats (4 s) is closed.
- With `Rights::MONITOR` a link reads the engine's snapshot, a run, the tasks and the dead letters, and watches the monitor's events; with `Rights::OPERATE` it cancels runs and replays or discards dead letters (D-070). A connection holds one watch, and drops the events it has no room for (more than 4,096 or 8 MiB unsent), reporting how many in a `Dropped` event.
- An operation resent after a lost connection is done once: every copy gets the first one's answer. A copy resent across an engine restart counts as done when the run already stands where the first copy would have put it.
- Errors keep their fields across a link. Remote mode adds three variants to `EmitError`, `DefineError`, `CancelError` and `DeadLetterError`: `Unavailable { after }` (no reply in time), `NotAllowed { reason }` (beyond the key's rights) and `Remote { code, reason }` (a refusal this version cannot rebuild exactly). A connected process refuses the calls that belong to the engine owning the ledger with `NotOwner { call }`: `DefineError::NotOwner` for `condition` and `unseal`, and `RunError::NotOwner` for `run_until_idle`. Its `on` and `handler` serve the handler to the engine (see Remote workers). `Monitor::snapshot`, `run` and `tasks` and `DeadLetters::list` return `Result<_, MonitorError>` (`Unavailable`, `NotAllowed`, `ShuttingDown`, `Remote`; `#[non_exhaustive]`), so a caller can tell "nothing there" from "no answer". A local engine always answers `Ok`.

## Remote workers

Delivered in 0.6.0 (D-072), with feature `remote`. A worker is a connected engine (D-071) that registers handlers: it dials the engine (so it works behind NAT), authenticates with its key, says which handlers it serves, and runs their tasks with the same `execute` a local worker uses. The engine records every result, checkpoint and sub-task.

```rust
let worker = Engine::builder()
    .connect(&["engine.internal:7400"], RemoteKey::new(2, &media_secret))
    .workers(4)                       // tasks run here at once
    .build()?;
worker.handler("media.thumbnails", make_thumbnails)?;
```

- The key needs `Rights::SERVE`, and `PeerKey::serve_only` limits which handlers it may serve. A handler the engine registered itself runs on the engine's workers; otherwise its tasks go to the connections serving it, each holding at most its `workers` count, to the one with the most room. A step whose handler nobody serves waits until someone does.
- Named conditions run on the engine before a task is sent; a connected process cannot register one.
- Each task carries a fresh random secret, and every message about it must carry it back. One that does not is refused and reported as a `remote.task.forged` security signal naming the key.
- The handler heartbeats as locally, and `Ctx::progress` travels with the heartbeats. When the engine stops hearing from a remote task for its heartbeat timeout, it probes the worker's connection (D-073). A task the worker runs is `Frozen`, one it does not is `Lost`, and no answer within `Builder::probe_timeout` (default 2 s), or no connection to ask, is `Dead`: the connection is closed and the worker reported retired. Heartbeats whose progress has not moved for the stall timeout are `Stalled`, and the step's timeout is `TimedOut`. Every verdict sends the step again with a new token and the same attempt number, from its last checkpoint. A worker that cannot reach the engine for a whole heartbeat timeout fences the task itself: `Ctx::is_fenced` turns true and its result is not sent. Heartbeats, and the answers to probes, go before the requests that wait to be sent (0.7.4), so they wait only for the write under way, up to 64 KiB of small messages or one large message, and for what the operating system has taken and not sent yet. At 10 Mbit/s the write alone takes about a second for 1 MiB, and about 4 s for a result with 4 MiB of follow-up events, the most a step may send (calculated, not measured). The system's buffer comes on top: events-io sets no size for it, it can hold megabytes, and on a slow link it can take as long as the write. Keep the heartbeat timeout there well above both together. An answer that comes after `probe_timeout` all the same costs only the tasks that were silent already: the connection is closed, the worker connects again, and its other tasks go on.
- A task taken away is sent a `Cancel`, as is every task of a run that `Engine::cancel` ends (a run that compensates lets its running steps finish). The worker fences a running task (`Ctx::is_fenced` turns true) and drops a queued one.
- A connection with a frozen or stalled task gets no tasks for one heartbeat timeout. One whose failed attempts succeed on another worker three times, before it succeeds itself, is quarantined: no tasks for `Builder::quarantine_for` (default 10 minutes), reported as `WorkerRetired` with `Verdict::Misbehaving`. A remote worker's id has the top bit set. A worker that reconnects is a new connection and starts unmarked.
- The door admits up to 256 connections per address at once and 50 new ones per second, in bursts of 256, so a fleet on one host reconnects at once after the engine restarts; `Builder::door_budget(connections, per_second)` changes it.
- A result is answered `Recorded` once durable, `Already` when the same attempt's result was recorded before (a resend after a lost answer or an engine restart), and `Refused` otherwise (a fenced attempt). The worker resends a result over each new connection until it is answered. An at-most-once handler runs only after its start is recorded.
- `Engine::shutdown` on a worker stops taking tasks, waits up to the deadline for the running ones (0.7.3; before, it closed the link at once), and counts those still running in `ShutdownReport::busy_workers`; the engine sends them again once their leases lapse. A connection the process is making at that moment is not waited for (0.7.5): its thread ends by itself, up to about 10 s later, or once the system's name lookup returns. At most eight such threads are left in a process; past that `shutdown` waits for its own.

### Supervisor

Delivered in 0.6.0 (D-075), with feature `remote`. `Supervisor` starts worker processes from a command line, restarts them when they exit, and kills them when the monitor retires them, so "delete the bad worker and start a new one" is literal for process workers.

```rust
let engine = Engine::builder()
    .connect(&["engine.internal:7400"], RemoteKey::new(3, &ops_secret))   // Rights::MONITOR
    .build()?;
let workers = Supervisor::new("/usr/local/bin/media-worker")
    .args(["--config", "/etc/media-worker.toml"])
    .instances(4)
    .start(&engine)?;
// workers.instances(): pid, starts, exits, kills, last exit, per instance
workers.stop();                       // kills each, waits for it to exit
```

- It watches the monitor of any `Engine` it is given: the one that owns the ledger, or one connected with `Rights::MONITOR`, on the workers' host.
- Each child gets `INSTANCE_ENV` (`EVENTS_IO_INSTANCE`): the supervisor's random tag, the child's index and its generation. A connected engine sends it with what it serves, and the engine reports it in `MonitorEvent::RemoteWorkerJoined` and `Snapshot::remote_workers`. The worker's code does nothing for it.
- A connection retired as `Dead` or `Misbehaving` gets its process killed, if the process is this supervisor's (its tag) and still the generation that opened it. A process it did not start is never killed, and neither is a restarted child for its predecessor's verdict.
- A child that exits starts again after a pause: 100 ms after one that stayed up a minute, doubling up to 30 s while it keeps exiting sooner (`restart_backoff`).
- Children's output lines are forwarded to this process's standard output and error after `[program index]`, or dropped (`discard_output`). A child's exit is seen when its output ends, without polling.
- A kill is a crash to the engine: the worker's tasks go out again when their leases lapse, and an at-most-once step it was running is dead-lettered as `EffectUnknown`.
- Dropping `Supervising` stops it, as `stop` does.

## Standby

Delivered in 0.6.0 (D-076). Two or more engines share one ledger directory on shared storage; one owns it, the others wait in `build` and take over when it goes.

```rust
let engine = Engine::builder()
    .dir("/mnt/shared/events")
    .standby(true)
    .listen("0.0.0.0:7400")
    .build()?;            // returns once this engine owns the directory
```

- `build` waits for the directory's lock, then takes the directory over with the next term. Clients and workers list every engine's address; the one that owns the directory answers.
- A lock on shared storage can be lost while its holder still runs (a long pause, a frozen VM, a lost lease). Taking over fences that engine: after every durable write it reads the term back before it acknowledges anything, and a newer term fails its ledger closed (`LedgerError::Failed`; the monitor's ledger health is `Down` with the reason). It stops listening, so its links move to the next address.
- Nothing the fenced engine acknowledged is lost: it acknowledged a write only after the write was durable and the term was still its own, and the new owner measures the old log only after its own term is on the disk. What the fenced engine writes later is past that measure and never read; a client that never got its acknowledgement sends again with the same key.
- Every engine must see the directory at the same path, on storage where a flushed write is seen by the next open from any machine: a local disk, or NFS (close-to-open). SMB is expected to behave the same and is not tested here.
- The lock decides between running standbys: two live engines never take the same directory at once.
- The cost is one open and read of `owner` per group commit, in standby mode only. It is reopened each time because NFS shows another machine's write only to a new open. On Windows with an NVMe disk (B-16), a single emitter's durable acknowledgement goes from 414 to 542 us at the median, and 64 emitters from 85,500 to 72,300 events/s.
- An engine in standby mode keeps no `slots` file and does not count a step that ends its own process ([A step that ends the process](#a-step-that-ends-the-process)): a new owner, often on another machine, cannot tell such a death from the old owner's machine going down.
- Layout: `owner` (one record per takeover), `log-<term>/` (each term's log), `bound-<term>` (how far a fenced log is read). A takeover asks for a compaction at once, which drops the older logs. A 0.5.0 directory (`log/`) is taken over as it is; an engine without `standby(true)` refuses a directory in this layout.

---

## Identifiers

### `RunId` and `EventId`

*Shipped in 0.1.0.* Opaque 16-byte ids. Made without a clock read or a shared write: an 8-byte random prefix per engine and a counter.

```rust
use events_io::RunId;

let id = RunId::from_bytes([0xab; 16]);
let text = id.to_string();                 // 32 lowercase hex digits
assert_eq!(text.parse::<RunId>()?, id);
assert_eq!(id.to_bytes(), [0xab; 16]);
```

| Item | Notes |
|---|---|
| `from_bytes([u8; 16])`, `to_bytes()` | `const` |
| `Display`, `Debug` | 32 lowercase hex digits |
| `FromStr` | 32 hex digits, either case; anything else is `ParseIdError` |
| `Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash` | |

### `Token`

*Shipped in 0.1.0.* A task's fencing token: `(epoch << 32) | counter`. Each open of the ledger writes a new epoch durably before it hands out tokens, so tokens only grow, across restarts, without a durable write per task. A completion is recorded only with the task's current token.

```rust
use events_io::Token;

let t = Token::from_u64(0x0000_0002_0000_0007);
assert_eq!(t.get(), 0x0000_0002_0000_0007);
assert!(t > Token::from_u64(0x0000_0001_ffff_ffff));
```

### `IdempotencyKey`

*Shipped in 0.1.0.* The key a step's effects carry: the run id and the step's number in its pipeline version, plus the sub-task name for keys handed to `Ctx::subtask`. Retries, worker replacements and restarts all see the same key.

```rust
use events_io::{IdempotencyKey, RunId};

let key = IdempotencyKey::new(RunId::from_bytes([1; 16]), 3);
assert_eq!(key.to_string(), "01010101010101010101010101010101.3");
let sub = key.subtask("upload");
assert_eq!(sub.subtask_name(), Some("upload"));
assert_eq!(sub.to_bytes().len(), 16 + 2 + "upload".len());
```

| Item | Notes |
|---|---|
| `new(run, step)` | `const` |
| `subtask(name)` | the key for a named sub-task of this step |
| `run()`, `step()`, `subtask_name()` | |
| `to_bytes()` | run (16 bytes), step (2 bytes, big-endian), then the name; for headers and wire use |
| `Display`, `Debug` | `<run>.<step>` or `<run>.<step>.<name>` |

---

## Errors

Every error enum is `#[non_exhaustive]`, implements `std::error::Error` with its cause as the source, and its message says what to do.

### `OpenError`

*Shipped in 0.1.0.*

| Variant | Meaning and what to do |
|---|---|
| `Locked { dir }` | another engine holds this ledger directory; stop it, or run this engine as a standby |
| `Io { context, source }` | an operating-system call failed while opening; `context` names what it was doing |
| `Corrupt { offset, reason }` | a damaged record in the middle of the log, with intact records after it; the ledger is not opened and nothing is cut. A write torn by a crash at the very end never causes this |
| `Unsupported { version }` | written by a newer events-io; upgrade |
| `UnknownSealKey { id }` | from 0.5.0: the ledger holds entries sealed under key `id`, which is not configured (or the build has no feature `seal`); give the engine that key. Never read as plaintext |
| `InvalidConfig { what, reason }` | from 0.5.0: a builder setting is not valid (a seal key id given twice, a sealed pipeline in the ledger and no key) |
| `Ledger(LedgerError)` | the ledger failed while opening (writing the new epoch) |

### `LedgerError`

*Shipped in 0.1.0.*

| Variant | Meaning and what to do |
|---|---|
| `Io { context, source }` | an operating-system call failed; after a failed write or flush the ledger stops |
| `Failed` | an earlier write or flush failed, so nothing more is acknowledged; restart the process, and opening the ledger again recovers everything acknowledged |
| `TooLarge { size, limit }` | one entry is over the record limit; keep payloads under their limits |
| `EpochsExhausted` | more than four billion opens; move to a fresh ledger directory |
| `Closed` | the ledger was closed |

### Shipped in 0.2.0 and 0.3.0

| Type | Variants |
|---|---|
| `DefineError` | `InvalidName { name }`, `NoTrigger { pipeline }`, `TooManyTriggers { limit }`, `InvalidPattern { pattern, reason }`, `NoSteps { pipeline }`, `TooManySteps { limit }`, `DuplicateStep { name }`, `UnknownStep { name }`, `InputNotBefore { step, input }`, `Cycle { steps }`, `UnknownHandler { name }`, `DuplicateHandler { name }`, `InvalidPolicy { step, reason }`, `ShuttingDown`, `Ledger(LedgerError)` |
| `EmitError` | `InvalidTopic { topic, reason }`, `TooLarge { what, size, limit }`, `InvalidHeader { reason }`, `NoPipeline { topic }` (strict only), `TooManyRuns { limit }`, `Busy { limit }` (the in-flight limit is reached; retry later or raise `max_in_flight`), `ShuttingDown`, `Ledger(LedgerError)` |
| `CtxError` | `TooLarge { what, size, limit }`, `InvalidTopic { topic, reason }`, `TooManyEmits { limit }`; from 0.3.0 `Fenced` (the task was given to another worker; return now) and `Ledger { reason }` (a checkpoint or sub-task may not have been recorded) |
| `DeadLetterError` | `UnknownRun { run }`, `Busy { limit }`, `ShuttingDown`, `StillRunning { run, step, worker }` (0.7.3: an effect letter's attempt may still run), `EndedByIntent { run, step }` (0.7.3: the letter's run was cancelled or compensated), `Ledger(LedgerError)` |
| `RunError` | `NotInline` (`run_until_idle` on an engine with workers), `Ledger(LedgerError)` |
| `ShutdownError` | `Ledger(LedgerError)` |

### Shipped in 0.4.0

| Type | Variants |
|---|---|
| `DefineError` | adds `File(FileError)`, `InvalidCondition { step, reason }`, `UnknownCondition { name }`, `DuplicateCondition { name }`, `InvalidCron { expr, reason }`, `InvalidTimer { step, reason }` |
| `FileError` | `Read { path, source }`, `Syntax { line, column, reason }`, `UnknownKey { line, column, key }`, `Duplicate { line, column, key }`, `Invalid { line, column, key, reason }`, `Limit { what, limit }` |
| `CancelError` | `UnknownRun { run }`, `Finished { run }`, `ShuttingDown`, `Ledger(LedgerError)` |
| `CtxError` | adds `InCompensation` (a compensation asked to send a follow-up event) |

### Shipped in 0.5.0

| Type | Variants |
|---|---|
| `DefineError` | adds `NotConfigured { step, needs }` (a built-in step whose seam the engine was built without), `InvalidHttp { step, reason }`, `Sealing { pipeline, reason }` (a sealed pipeline with no seal key, or a sealed pipeline redefined unsealed without `Engine::unseal`) |
| `OpenError` | adds `InvalidConfig { what, reason }`, `UnknownSealKey { id }` |
| `EmitError` | adds `TenantBusy { tenant, limit }` (the tenant's quota is reached; retry later or raise it) |

### Shipped in 0.6.0

| Type | Variants |
|---|---|
| `EmitError`, `DefineError`, `CancelError`, `DeadLetterError` | add `Unavailable { after }` (no reply over the link in time), `NotAllowed { reason }` (beyond the key's rights) and `Remote { code, reason }` (a refusal this version cannot rebuild exactly) |
| `EmitError`, `DefineError`, `CancelError`, `DeadLetterError`, `MonitorError` | add `LinkFull { after }` (0.7.4): the link was up, and the request still waited to be sent when the timeout ran out; it was never sent and had no effect |
| `DefineError` | adds `NotOwner { call }` (`condition` or `unseal` in a connected process) |
| `RunError` | adds `NotOwner { call }` (`run_until_idle` in a connected process) |
| `MonitorError` | new: `Unavailable { after }`, `NotAllowed { reason }`, `ShuttingDown`, `Remote { code, reason }`; returned by `Monitor::snapshot`, `run`, `tasks` and `DeadLetters::list` |
| `OpenError` | `InvalidConfig { what: "dir", .. }` also for a directory in the standby layout opened without `standby(true)` |
| `FileError` | `Invalid` at a `[node] mode` that does not match the engine, and at any `[service]` table (PLAN D-077) |

`DefineError::UnknownRoute`, planned for 0.6.0, is not built: there are no routes (PLAN D-077).

---

## Tier 3: seams

```rust
pub trait Runner: Send + Sync + 'static {                       // with task-io (PLAN D-074); probe to become asynchronous
    fn submit(&self, task: Task) -> Result<(), RunnerFull>;
    fn probe(&self, worker: WorkerId, token: Token) -> Probe;
    fn retire(&self, worker: WorkerId, verdict: Verdict);
    fn health(&self) -> ComponentHealth;
}

pub trait Database: Send + Sync + 'static {                     // shipped in 0.5.0
    fn apply(&self, write: &Write, key: &IdempotencyKey) -> Result<Applied, DbError>;
}

pub trait Notifier: Send + Sync + 'static {                     // shipped in 0.5.0
    fn notify(&self, n: &Notification, key: &IdempotencyKey) -> Result<(), NotifyError>;
}

pub trait MonitorSink: Send + 'static {                         // shipped in 0.3.0
    fn event(&mut self, event: &MonitorEvent);
}

// `Transport` stays crate-private (net-io, and a simulated network for the tests) and goes
// public with `Runner` (PLAN D-077).
```

- `Database::apply` must apply each key once and say so: `Applied::New` or `Applied::Already`. Store the key with the row, in the same transaction. `MemoryDatabase` is the reference, for tests.
- Any `wal_db::WalStore` can hold the ledger through `Builder::ledger_store`: files, segments, memory, or an adapter's store.

---

## Defaults and their reasons

| Setting | Default | Why |
|---|---|---|
| step timeout | 5 min | long enough for an upload or a slow API; short enough that a hung step is found the same hour |
| retries | 5 attempts, 1 s to 10 min, full jitter | rides out a deploy or a short outage without a thundering herd |
| heartbeat timeout | 15 s | three missed heartbeats at a 5 s interval; local heartbeats are free |
| stall timeout | 60 s | longer than any one blocking call a handler should make between progress reports |
| max replacements | 3 | a task that breaks three workers is the problem, not the workers |
| zombie cap | 16 threads | a handler that hangs every thread cannot grow the process without limit |
| crash window | 10 s | most steps that end their process do it within seconds of starting; a longer window counts later crashes too, and so also more kills from outside that land while a healthy suspect holds the mark |
| dedupe window | 24 h | covers client retries across a day |
| max in flight | 100,000 runs | bounded memory; `EmitError::Busy` past it |
| segment size | 64 MiB | compaction drops whole segments |
| compact after | 256 MiB, at least half dead | compaction is rare and always worth it |
| retention | 7 days | audit queries for a week of finished runs |
| history | 10,000 runs | the history is in memory: a bound by count as well as age |
| health checks | every 5 s while work is in flight | a component failing is noticed within seconds; an idle engine makes no wake-ups |
| probe timeout | 2 s | a live worker answers from its reading thread at once; a dead one is judged within the heartbeat timeout plus 2 s |
| quarantine | 10 min | long enough for an operator to look; a worker that reconnects starts clean |
| door budget | 256 connections and 50 new per second, per address | a fleet on one host reconnects at once; a flood from one address is still cut |

---

## Limits

*Shipped in 0.2.0, extended in 0.3.0.* Every input is bounded; past a limit the call returns an error naming it.

| Constant | Value | Applies to |
|---|---|---|
| `MAX_PAYLOAD` | 1 MiB | an event's payload |
| `MAX_HEADERS`, `MAX_HEADER_VALUE` | 64, 4 KiB | an event's headers (names 1 to 128 bytes of ASCII letters, digits and `_ . -`) |
| `MAX_KEY` | 256 bytes | a dedupe key |
| `MAX_OUTPUT` | 64 KiB | one step's output |
| `MAX_EMITS`, `MAX_EMIT_BYTES` | 256, 4 MiB | one step's follow-up events |
| `MAX_REASON` | 1 KiB | a failure reason (longer ones are cut at a character boundary) |
| `MAX_STEPS`, `MAX_TRIGGERS` | 256, 64 | one pipeline |
| `MAX_ATTEMPTS` | 100 | `Retry::attempts` |
| `MAX_CHECKPOINT` | 1 MiB | one checkpoint (0.3.0) |
| `MAX_SUBTASKS`, `MAX_SUBTASK_BYTES` | 1,024, 4 MiB | one step's recorded sub-tasks and their outputs (0.3.0) |
| `MAX_REPLACEMENTS` | 100 | `max_replacements` (0.3.0) |
| `NAME_MAX` | 128 bytes | pipeline, step and handler names |
| (topics) | 128 bytes | a topic or trigger pattern: `[a-z0-9_-]` segments joined by dots |
| (runs) | 256 | the pipelines one event may start |

---

## `VERSION`

*Shipped in 0.1.0.*

```rust
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
```

```rust
assert!(!events_io::VERSION.is_empty());
```
