# events-io - API Reference

> Reference for every public item in `events-io`, with examples.
> **Status: draft for the `0.2.0` design lock, not yet approved.** Only the items under [What `0.1.0` ships](#what-010-ships) exist today; everything else is the proposed API, with the version that delivers it. Defaults are proposals. The design and the reasons behind it are in [`../dev/PLAN.md`](../dev/PLAN.md) (sections 6 and 7).

<sub>Copyright &copy; 2026 <strong>James Gober</strong>.</sub>

## Table of contents

- [What `0.1.0` ships](#what-010-ships)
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
- [Identifiers](#identifiers)
- [Errors](#errors)
- [Tier 3: seams](#tier-3-seams)
- [Defaults and their reasons](#defaults-and-their-reasons)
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

## What each version adds

| Area | Items | In |
|---|---|---|
| Engine | `Engine::open`, `memory`, `builder`, `on`, `handler`, `pipeline`, `emit`, `emit_with`, `shutdown` | 0.2.0 |
| Steps | `Ctx` (input, outputs, ids, attempt, key, `emit`), `StepError`, retries, dead letters, dedupe keys | 0.2.0 |
| Pipelines in code | `Pipeline`, `Step` (`run`, `after`, `timeout`, `retries`) | 0.2.0 |
| Testing | `Builder::inline`, `Engine::run_until_idle` | 0.2.0 |
| Task monitor | `Ctx::heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`, `is_fenced`; health scans; `Monitor` | 0.3.0 |
| Files and sagas | `Engine::load`, `load_str`; `Step::when`, `compensate`; `Engine::cancel`; `Step::delay`, `wait_cron`; cron triggers | 0.4.0 |
| Built-in steps | `Step::email`, `notify`, `db`, `http`; `Effect`; sealing; `Database`, `Notifier` | 0.5.0 |
| Remote mode | `Builder::listen`, `routes`; `worker::connect`; `Supervisor`; `Transport` | 0.6.0 |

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

`open` takes the ledger lock, recovers every run that was in flight, and starts dispatching. `on` defines a one-step pipeline triggered by the topic. `emit` returns once the event and the runs it starts are durable. `shutdown` stops taking events, waits for running steps up to the deadline, and closes the ledger; anything still running is resumed at the next open.

---

## `Engine`

```rust
impl Engine {
    pub fn open(dir: impl AsRef<Path>) -> Result<Engine, OpenError>;
    pub fn memory() -> Engine;
    pub fn builder() -> Builder;

    pub fn on<H: Handler>(&self, topic: &str, handler: H) -> Result<(), DefineError>;
    pub fn handler<H: Handler>(&self, name: &str, handler: H) -> Result<(), DefineError>;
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
- **`on`**: shorthand for a pipeline named after the topic with one step that runs `handler`.
- **`handler`**: registers a named handler that pipeline steps refer to by name (`Step::run("name")`, or `run = "name"` in a file).
- **`pipeline`**: defines a pipeline, or a new version of one. Runs in flight finish on the version they started on.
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
- **`heartbeat`** costs one atomic load and two stores; nothing reaches the disk. `progress` and `checkpoint` heartbeat too.
- **`checkpoint`** returns once the state is durable. A worker that replaces this one after a health scan starts the step again with `resume()` returning this state.
- **`subtask`** runs `f` at most once per run for effect: its output is recorded, and a later attempt gets the recorded output back without calling `f`. The key passed to `f` is the step's key plus the sub-task name.
- **`CtxError::Fenced`** means the task was given to another worker. Return at once; whatever this attempt does next is refused.

```rust
impl StepError {
    pub fn retry(reason: impl fmt::Display) -> StepError;
    pub fn retry_after(delay: Duration, reason: impl fmt::Display) -> StepError;
    pub fn permanent(reason: impl fmt::Display) -> StepError;
}
impl<E: std::error::Error> From<E> for StepError { /* a retry */ }
```

Reasons are kept up to 1 KiB. A panic in a handler is caught and counts as a retry with the panic message.

---

## Pipelines and steps

```rust
use std::time::Duration;
use events_io::{Pipeline, Retry, Step};

let pipeline = Pipeline::new("listing_published")
    .on("listing.published")
    .step(Step::new("thumbnails").run("media.thumbnails").timeout(Duration::from_secs(120)))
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
    pub fn sealed(self, yes: bool) -> Pipeline;         // 0.5.0
    pub fn step(self, step: Step) -> Pipeline;
}

impl Step {
    pub fn new(name: &str) -> Step;
    pub fn run(self, handler: &str) -> Step;
    pub fn after<const N: usize>(self, steps: [&str; N]) -> Step;
    pub fn input(self, step: &str) -> Step;             // read another step's output as input
    pub fn timeout(self, d: Duration) -> Step;
    pub fn retries(self, r: Retry) -> Step;
    pub fn compensate(self, handler: &str) -> Step;     // 0.4.0
    pub fn when(self, c: Condition) -> Step;            // 0.4.0
    pub fn effect(self, e: Effect) -> Step;             // 0.5.0
}
```

- With no `after` on any step, a pipeline is **ordered**: each step comes after the one before. With any `after`, it is a **DAG**, checked for cycles when it is defined. Steps whose dependencies are all met run at the same time.
- A step runs when every step it comes after has completed or been skipped.
- `Retry::attempts(n)`, `Retry::backoff(min, max)`, `Retry::none()`. The default is 5 attempts, exponential backoff with full jitter from 1 s to 10 min.
- `Condition::header(name).equals(value)`, `Condition::output(step).exists()`, `Condition::named("is_premium")` (a predicate registered in code). A false condition skips the step, and a skipped step satisfies the steps after it.
- **Sagas** (0.4.0): when a step fails for good, every completed step with a `compensate` handler is compensated in reverse order of completion, with the original step's key and output. The run ends `Compensated`, or in the dead-letter queue as `CompensationFailed` if a compensation fails for good.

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

---

## `Builder`

```rust
let engine = Engine::builder()
    .dir("data/events")
    .workers(8)
    .heartbeat_timeout(Duration::from_secs(15))
    .max_in_flight(100_000)
    .build()?;
```

| Method | Default | In |
|---|---|---|
| `dir(path)` / `memory()` | memory | 0.2.0 |
| `ledger_store(impl wal_db::WalStore)` | segmented files in `dir` | 0.2.0 |
| `workers(n)` | available parallelism, at least 2 | 0.2.0 |
| `inline()` | off: run steps on the caller's thread in `run_until_idle` | 0.2.0 |
| `max_in_flight(n)` | 100,000 runs | 0.2.0 |
| `dedupe_window(d)` | 24 h | 0.2.0 |
| `retention(d)` | 7 days | 0.2.0 |
| `compact_after(bytes)` | 256 MiB | 0.2.0 |
| `heartbeat_timeout(d)` | 15 s | 0.3.0 |
| `stall_timeout(d)` | 60 s | 0.3.0 |
| `health_every(d)` | 5 s, only while work is in flight | 0.3.0 |
| `max_replacements(n)` | 3 | 0.3.0 |
| `zombie_cap(n)` | 16 abandoned threads | 0.3.0 |
| `seal_key(id, key)` | none | 0.5.0 |
| `notifier(impl Notifier)`, `database(impl Database)` | none | 0.5.0 |
| `smtp(SmtpConfig)` | none | 0.5.0 |
| `listen(addr)`, `service_key(service, id, key)`, `routes(..)` | none | 0.6.0 |

---

## Built-in steps

Delivered in 0.4.0 (delay, wait for cron) and 0.5.0 (the rest). Each runs on the local runner and follows the step's effect policy.

| Constructor | What it does | Exactly once when |
|---|---|---|
| `Step::email(name)` | sends the `Email` the `input` step produced, through smtp-net | never strictly: SMTP has no idempotency; see `Effect` |
| `Step::notify(name)` | hands a `Notification` to the application's `Notifier` with the key | the notifier honours the key |
| `Step::db(name)` | hands a `DbWrite` to the application's `Database` with the key | always, by the trait's contract |
| `Step::http(name)` | sends a request with an `Idempotency-Key` header, over tls-net | the endpoint honours the header |
| `Step::delay(name, d)` | waits up to 365 days on a durable timer | always |
| `Step::wait_cron(name, expr)` | waits for the next tick of a cron expression (UTC) | always |

`Effect::AtLeastOnce` (default) retries until the effect is acknowledged. `Effect::AtMostOnce` records "effect started" durably first; after a crash between that mark and the result, the step is not repeated and the run goes to the dead-letter queue as `EffectUnknown` for an operator to settle.

---

## Pipeline and deployment files

Delivered in 0.4.0. A strict subset of TOML: comments, tables, arrays of tables, strings, integers, booleans and one-line arrays. Unknown and duplicate keys are errors with line and column.

```toml
[pipeline.listing_published]
on = "listing.published"
version = 3

[[pipeline.listing_published.step]]
name = "thumbnails"
run = "media.thumbnails"
timeout = "2m"
retries = 5
backoff = "1s..10m"
compensate = "media.delete_thumbnails"

[[pipeline.listing_published.step]]
name = "index"
run = "search.index"
after = ["thumbnails"]
```

The deployment file says where handlers run. It holds no secrets; keys come from the application through the builder.

```toml
[node]
mode = "remote"

[service."media.thumbnails"]
remote = "media-workers"
```

---

## Monitoring

Delivered in 0.3.0. Reading a snapshot never blocks dispatch.

```rust
let monitor = engine.monitor();
let snap = monitor.snapshot();
for task in snap.stuck() {
    println!("{} {} {:?}", task.run, task.step, task.verdict);
}
let mut json = String::new();
snap.write_json(&mut json)?; // for the dashboard, no dependency
```

```rust
impl Monitor {
    pub fn snapshot(&self) -> Snapshot;
    pub fn run(&self, id: RunId) -> Option<RunDetail>;       // full detail and audit trail
    pub fn tasks(&self, filter: TaskFilter) -> Vec<TaskInfo>;
    pub fn watch(&self, sink: impl MonitorSink) -> WatchHandle;
}
```

A `Snapshot` holds: runs in flight by pipeline and state; every live task (run, pipeline, step, attempt, worker, age, last heartbeat, progress, checkpoint sequence); stuck tasks with their verdicts; workers with their state and counters; the dead-letter count; ledger size and compaction state; component health; per-step latency percentiles.

**Verdicts.** When a task's lease lapses or its timeout passes, the monitor scans its worker and records one of: `Frozen` (alive, no heartbeat, no progress), `Stalled` (heartbeats but no progress for `stall_timeout`), `Crashed` (the worker ended outside its handler), `Dead` (a remote worker does not answer), `Lost` (the worker no longer holds the task), `Misbehaving` (invalid output, checkpoints going backwards, or failures that succeed elsewhere), or `TimedOut`. The task is fenced, the worker retired and replaced, and the task dispatched again from its last checkpoint.

---

## Dead-letter queue

```rust
for dead in engine.dead_letters().list()? {
    println!("{} {} {}", dead.run, dead.pipeline, dead.reason);
}
engine.dead_letters().replay(run_id)?;   // a new attempt series from the first incomplete step
engine.dead_letters().discard(run_id)?;  // recorded in the audit trail
```

Each entry carries every attempt with its reason and every scan verdict. List and replay are in 0.2.0; scan verdicts appear from 0.3.0.

---

## Remote workers

Delivered in 0.6.0. A worker process dials the engine (so it works behind NAT), authenticates with its service key, says which handlers it serves, and receives tasks over that connection.

```rust
events_io::worker::connect("engine.internal:7400", service_key)
    .handler("media.thumbnails", make_thumbnails)
    .capacity(4)
    .serve()?;
```

`Supervisor::new(command).instances(n)` starts worker processes, restarts them when they exit, and kills them when the monitor retires them.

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

### Proposed

| Type | Variants (draft) | In |
|---|---|---|
| `DefineError` | `InvalidName`, `UnknownHandler { name }`, `Cycle { steps }`, `UnknownStep { name }`, `TooManySteps { limit }`, `Duplicate`, `SealedWithoutKey`, `UnknownRoute`, `File(FileError)` | 0.2.0 |
| `EmitError` | `InvalidTopic`, `TooLarge { size, limit }`, `NoPipeline` (strict only), `Busy` (the in-flight limit is reached; retry later or raise `max_in_flight`), `ShuttingDown`, `Ledger(LedgerError)` | 0.2.0 |
| `CtxError` | `Fenced` (the task was given to another worker; return now), `TooLarge`, `Ledger` | 0.2.0 |
| `ShutdownError` | `Handler` (a handler panicked during drain), `Ledger` | 0.2.0 |
| `CancelError` | `UnknownRun`, `Finished`, `Ledger` | 0.4.0 |
| `FileError` | `Syntax { line, column, reason }`, `UnknownKey`, `Duplicate`, `Limit` | 0.4.0 |

---

## Tier 3: seams

```rust
pub trait Runner: Send + Sync + 'static {                       // 0.3.0
    fn submit(&self, task: Task) -> Result<(), RunnerFull>;
    fn probe(&self, worker: WorkerId, token: Token) -> Probe;
    fn retire(&self, worker: WorkerId, verdict: Verdict);
    fn health(&self) -> ComponentHealth;
}

pub trait Database: Send + Sync + 'static {                     // 0.5.0
    fn write(&self, key: &IdempotencyKey, write: &DbWrite) -> Result<Applied, DbError>;
}

pub trait Notifier: Send + Sync + 'static {                     // 0.5.0
    fn notify(&self, key: &IdempotencyKey, n: &Notification) -> Result<(), NotifyError>;
}

pub trait MonitorSink: Send + 'static {                         // 0.3.0
    fn event(&mut self, event: &MonitorEvent);
}

pub trait Transport: Send + Sync + 'static { /* 0.6.0: net-io by default, in-memory for tests */ }
```

- `Database::write` must apply each key once and say so: `Applied::New` or `Applied::Already`. A reference in-memory database ships for tests.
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
| dedupe window | 24 h | covers client retries across a day |
| max in flight | 100,000 runs | bounded memory; `EmitError::Busy` past it |
| segment size | 64 MiB | compaction drops whole segments |
| compact after | 256 MiB, at least half dead | compaction is rare and always worth it |
| retention | 7 days | audit queries for a week of finished runs |

---

## `VERSION`

*Shipped in 0.1.0.*

```rust
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
```

```rust
assert!(!events_io::VERSION.is_empty());
```
