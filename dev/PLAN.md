# events-io - Project Plan

> The specification for `events-io`, written to the portfolio's library specification standard. Read order: `REPS.md` (root, authoritative), then this plan, then [`ROADMAP.md`](./ROADMAP.md) (phases and exit criteria) and [`DIRECTIVES.md`](./DIRECTIVES.md) (engineering law and definition of done). The public API is drafted in [`../docs/API.md`](../docs/API.md).

| | |
|---|---|
| Crate | `events-io` (library name `events_io`) |
| Collection folder | `io-collection/events-io` |
| Repository | `jamesgober/events-io` |
| State | 0.1.0 in development: plan, scaffold, durable ledger |
| Owner | James Gober |
| Read order | REPS.md, this plan, ROADMAP.md, DIRECTIVES.md, docs/API.md |

## Contents

1. [Purpose](#1-purpose)
2. [Position in the stack](#2-position-in-the-stack)
3. [Scope](#3-scope)
4. [Requirements](#4-requirements)
5. [Standards](#5-standards)
6. [Design and architecture](#6-design-and-architecture)
7. [API specification](#7-api-specification)
8. [Parity matrix](#8-parity-matrix)
9. [Security](#9-security)
10. [Performance](#10-performance)
11. [Testing plan](#11-testing-plan)
12. [Documentation deliverables](#12-documentation-deliverables)
13. [Version roadmap](#13-version-roadmap)
14. [Release routine](#14-release-routine)
15. [Definition of done](#15-definition-of-done)
16. [Gaps in other crates](#16-gaps-in-other-crates)
17. [Open decisions](#17-open-decisions)
18. [Decision log](#18-decision-log)
19. [Ideas](#19-ideas)
20. [References](#20-references)

---

## 1. Purpose

### 1.1 What it is

events-io is the event and task pipeline engine. Something happens (a listing is published, a user signs up, a payment clears, a clock reaches 03:00), the application **emits an event**, and events-io runs the **pipelines** that event triggers: ordered or branching series of **steps**, each one a local handler, a remote service, or a built-in action (send an email, raise a notification, write a database record, call an HTTP endpoint, wait, wait for a schedule).

It makes four promises:

1. **Nothing is lost or forgotten.** An event is in a durable log before `emit` returns. Every run, every step attempt, every completed sub-task and every result is recorded before anything depends on it. A crash, a dead worker, or a frozen remote service never makes a task disappear: the engine knows every task that exists, who holds it, and how far it got.
2. **Nothing happens twice for effect.** Steps are delivered at least once and their effects are applied once, through idempotency keys that stay the same across retries, worker replacements and restarts, and through completions fenced by lease tokens so a late result from a replaced worker is refused.
3. **Fire on touch.** Work is pushed the moment it is ready: an emit starts its runs, a completed step dispatches its successors, a remote worker is sent its task over a connection it already holds. Nothing polls. An idle engine makes no wake-ups at all.
4. **Same pipelines, one process or many.** In single-node mode every step runs in one process on one machine. The same pipeline definitions move steps to remote services by configuration alone.

### 1.2 What it is not

- Not a general pub/sub bus. In-process typed callbacks are `mod-events`; a topic bus with subscribers is `event-distro`. events-io's triggers route an event to pipelines, durably.
- Not a worker pool library. Generic job dispatch with lanes and a self-sizing controller is `task-io`. events-io runs step attempts on workers and monitors them, and uses task-io for local execution once task-io is published (section 6.9, D-007).
- Not a storage engine. The durable log is `wal-db`.
- Not a cryptography library. Every cipher, MAC and hash comes from `crypt-io`.
- Not a scripting engine. Step logic is Rust code (local handlers) or another service (remote steps). Pipeline files describe structure and policy, never code.
- Not a replicated consensus system before 1.0. One engine owns one ledger at a time; a standby takes over through the ledger lock (section 6.12). A replicated ledger over `raft-io` is planned with the dist crates (O-3).

---

## 2. Position in the stack

### 2.1 Who uses it

| Consumer | What it needs |
|---|---|
| WASP (gateway-io and its services) | pipelines for content and features: listing publication, media processing, search indexing, moderation, notifications, emails; a dashboard view of every running task |
| Fast Boats (first site on WASP) | the above, in closed beta about a month from 2026-12-12: email on signup and listing events, image processing, DB writes, seller notifications |
| Hive and later services | the same engine, with steps on remote services by configuration |
| Any Rust service | a durable workflow engine with no external server, no tokio, and no lock-in |

### 2.2 What it uses

| Crate | Use | Published |
|---|---|---|
| `wal-db` 1.8 | the ledger: lock-free appends, group commit, segmented files, head truncation for compaction | yes |
| `crypt-io` 1.11 | sealing payloads at rest (`seal_with_aad`/`open_with_aad`), authenticating remote frames (ChaCha20-Poly1305 with a pre-shared key, HKDF), constant-time tag checks, wiping | yes |
| `mod-rand` 1.1 | random ids, nonces for tokens, jitter | yes |
| `net-io` 0.8 | the remote transport: connections in and out, limits, drain (feature `remote`) | yes |
| `smtp-net` 0.8 | the email step, with its temporary, permanent and possibly-delivered classification (feature `email`) | yes |
| `http-net` 0.10 | the HTTP step's request and response codec (feature `http`) | yes |
| `tls-net` 0.11 | TLS for the HTTP step and optional TLS for remote links (feature `tls`) | yes |
| `outage` 0.9 | crash tests only, under `cfg(outage)`, never in a normal build | yes |
| `task-io` | local execution of step attempts once it is published (D-007) | **no** (gap G-T1) |
| `event-distro` | its topic matcher, if it ships one (D-008) | **no** (gap G-E1) |
| `mod-events` | not used: it depends on `parking_lot`, a third-party crate (D-008, gap G-M1) | yes |

### 2.3 Where it sits in WASP

```
 WASP service code ──emit──▶ events-io engine ──▶ ledger (wal-db)
                                 │
              ┌──────────────────┼───────────────────────┐
              ▼                  ▼                       ▼
        local handlers     built-in steps          remote services
        (worker threads)   email, notify, db,      (workers on other hosts,
                           http, delay, cron        connected over net-io)
                                 │
                       monitoring API ──▶ WASP dashboard (gateway-io)
```

---

## 3. Scope

### 3.1 In scope

- Events: `emit` with topic, payload, optional dedupe key and headers; triggers that map topics (with wildcards) and cron schedules to pipelines.
- Pipelines: ordered or DAG; steps with a handler or service name, timeout, retry policy, compensation step, condition, effect policy; defined in code or in a pipeline file; versioned, with in-flight runs pinned to the version they started on.
- The ledger: every accepted event, run, attempt, checkpoint, sub-task, result, timer and outbox entry, durable before anything depends on it; recovery; compaction.
- The task monitor: a durable copy of every pending task and a record of each completed sub-task; leases and heartbeats; deadline-driven health scans that tell frozen, crashed, dead and misbehaving workers apart; replacement of a bad worker and resumption from the last checkpoint.
- Engine heartbeats: a timed health check of every primary component while work is in flight.
- Sagas: compensation of completed steps in reverse order when a run fails for good.
- Idempotency and exactly-once effects: dedupe on emit; stable per-step and per-sub-task keys; fenced completions; an outbox written atomically with step results; effect policies per step.
- Built-in steps: email (smtp-net), notify, DB write, HTTP call, delay, wait for a cron tick.
- Single-node in-process mode and remote mode, chosen by configuration.
- The monitoring API for the WASP dashboard: live tasks, stuck tasks, dead-letter queue with replay and discard, audit trail, per-step latency, component health, a JSON export, a live event feed.
- Security: authenticated and encrypted remote links, payloads sealed at rest, limits before allocation, fuzzed decoders.

### 3.2 Out of scope, and where it goes

| Not here | Where it lives | Why |
|---|---|---|
| Generic job queue, lanes, self-sizing worker controller | `task-io` | single purpose; events-io uses it for local execution (D-007) |
| In-process typed callbacks | `mod-events` | different job |
| Topic pub/sub with subscribers and replay | `event-distro` | different job; events-io routes events to pipelines, not to subscribers |
| A replicated ledger, consensus, membership | `raft-io` and the dist crates (O-3) | events-io keeps the ledger behind `wal_db::WalStore`, so a replicated store can slot in |
| Message templates | the application or `luminess` | the email step sends what a previous step produced |
| Push notification delivery (web push, APNs, SMS) | the application, through the `Notifier` seam | provider-specific |
| Database drivers | the application or an adapter, through the `Database` seam | many databases, one contract |
| An HTTP client library | `fetch-net` (planned, does not exist yet) | events-io's HTTP step is a narrow client on `http-net`; it moves to fetch-net when that ships (D-012) |

---

## 4. Requirements

### 4.1 Functional

**Events and triggers**
- FR-1 `emit(topic, payload)` appends the event and the runs it starts to the ledger and returns only after they are durable (durable mode) or applied (memory mode). It returns the ids of the runs it started.
- FR-2 Topics are 1 to 128 bytes of `[a-z0-9_.-]` in dot-separated segments. Triggers match a literal topic, `*` for exactly one segment, and a trailing `#` for one or more segments.
- FR-3 An emit with a dedupe key is accepted once per key within the dedupe window (default 24 h); a repeat returns the runs of the first.
- FR-4 A pipeline may be triggered by a cron schedule. Each tick is recorded with the run it starts, so a restart never fires a tick twice; a tick missed while the engine was down runs once at start (policy `catch_up = "one"`, default) or not at all (`"none"`).
- FR-5 An emit with no matching trigger is recorded (audit) and returns no runs; it is not an error unless the caller asks with `emit_strict`.

**Pipelines**
- FR-6 A pipeline is a named, versioned list of up to 256 steps. Each step names what runs it and, optionally, the steps it comes after. A pipeline with no `after` on any step is ordered: each step comes after the previous one. Otherwise it is a DAG, checked acyclic at definition.
- FR-7 A step runs when every step it comes after has completed or been skipped. Steps with no unmet dependency run concurrently.
- FR-8 A step has a timeout (default 5 min), a retry policy (default 5 attempts, exponential backoff with full jitter from 1 s to 10 min), an optional compensation step, an optional condition, and an effect policy.
- FR-9 A condition is a named predicate registered in code, or a test on an event header or a previous step's output (`equals`, `not_equals`, `exists`). A false condition skips the step; skipped steps satisfy their dependents.
- FR-10 A step's output (up to 64 KiB, 1 MiB per run in total by default) is recorded with its completion and readable by later steps.
- FR-11 Pipelines are defined in code (builder) or loaded from a pipeline file (section 6.10). Both produce the same `PipelineSpec`, recorded in the ledger. Redefining a pipeline creates a new version; runs in flight finish on the version they started on.
- FR-12 A run can be cancelled. A cancelled run dispatches nothing more; attempts in flight are fenced; completed steps are compensated if the pipeline asks for it (`compensate_on_cancel`).

**Task monitor**
- FR-13 Every dispatched step attempt is a **task** with a lease and a fencing token. The engine keeps the task (its run, step, attempt, input and last checkpoint) in memory and the ledger until the step is complete.
- FR-14 A worker sends heartbeats (`Ctx::heartbeat`, or automatically from `Ctx::progress` and `Ctx::checkpoint`). Each heartbeat extends the lease. Local heartbeats cost one atomic store; nothing about a heartbeat is written to disk.
- FR-15 `Ctx::checkpoint(state)` records the step's progress durably and returns once it is durable. `Ctx::subtask(name, f)` runs `f` once per run: its output is recorded, and a later attempt gets the recorded output back without running `f` again.
- FR-16 When a task's lease lapses (no heartbeat for `heartbeat_timeout`, default 15 s) or its step timeout passes, the monitor runs a health scan on its worker and classifies it: **frozen** (alive, no heartbeat, no progress), **stalled** (heartbeats arrive but progress has not moved for `stall_timeout`), **crashed** (the worker thread or process ended outside its handler), **dead** (a remote worker does not answer a probe, or its connection is gone), **lost** (the worker answers but no longer holds the task), or **misbehaving** (output or checkpoints fail validation, checkpoints go backwards, or the worker keeps failing tasks that succeed elsewhere).
- FR-17 After the scan the monitor fences the task (its token is no longer current, so any late completion is refused), retires the bad worker (a local thread is abandoned and replaced; a remote worker is disconnected and marked unhealthy; a supervised worker process is killed and restarted), and dispatches the task again to a healthy worker, resuming from the last checkpoint with every completed sub-task kept.
- FR-18 A task that has caused `max_replacements` (default 3) worker replacements is a poison task: its run goes to the dead-letter queue with every scan verdict, instead of taking down more workers.
- FR-19 The engine, the dispatcher, the monitor and each runner expose a health check. While any work is in flight, the monitor calls each one every `health_every` (default 5 s) and records the result; a component that fails its check is restarted where it can be (dispatcher, monitor thread, runner threads) and reported in every case. When no work is in flight, the timer parks; health is still answered on demand from live counters.

**Failure handling and sagas**
- FR-20 A handler returns `StepError::retry` (temporary), `StepError::retry_after(d)`, or `StepError::permanent`. Any `std::error::Error` converts to a retry. A panic is caught and counts as a retry with the panic message.
- FR-21 A step that fails permanently or runs out of attempts fails its run. If any completed step of the run has a compensation step, the run compensates: each compensation runs in reverse order of completion, with the original step's idempotency key and output, under its own retry policy. The run ends `Compensated`, or `Failed` with the reason if nothing needed compensating.
- FR-22 A compensation that fails for good puts the run in the dead-letter queue as `CompensationFailed`; nothing more runs for it until an operator replays or discards it.
- FR-23 The dead-letter queue lists failed runs with every attempt, reason and scan verdict; `replay` restarts a run from its first incomplete step (a new attempt series, history kept); `discard` removes it, recorded in the audit trail.

**Idempotency and effects**
- FR-24 Every step attempt carries an idempotency key made of the run id and the step's number in its pipeline version (`<run>.<step>`, 18 bytes in binary), identical across retries, replacements and restarts; `Ctx::subtask` keys add the sub-task name (`<run>.<step>.<name>`). Remote calls and built-in steps pass it on (for HTTP as the `Idempotency-Key` header).
- FR-25 A step completion is recorded only if its token is current. At most one completion per step per run is ever recorded.
- FR-26 Follow-up events (`Ctx::emit`) and built-in effects requested by a handler are written to the outbox in the same ledger record as the step's completion, so a step's result and its follow-ups are recorded together or not at all.
- FR-27 Each step has an effect policy: `at_least_once` (default; retried until acknowledged; exactly once where the target honours the idempotency key) or `at_most_once` (a durable "effect started" mark comes first; after a crash between the mark and the result the step is not repeated and the run goes to the dead-letter queue as `EffectUnknown` for an operator to settle).

**Built-in steps**
- FR-28 Email: sends a message produced by the previous step's output (events-io's `Email` value) through smtp-net with the engine's configured server; temporary failures retry, permanent ones fail the step, `possibly_delivered` follows the effect policy.
- FR-29 Notify: hands a notification (channel, recipient, title, body, data) to the application's `Notifier` with the idempotency key; also available as an in-process event on a topic.
- FR-30 DB write: hands a write (table, key, operation, bytes) to the application's `Database` with the idempotency key; the contract requires the database to apply each key once (`Applied` or `AlreadyApplied`). A reference in-memory database ships for tests.
- FR-31 HTTP call: method, URL, headers, body from the step's input or a previous output; `Idempotency-Key` header always sent; response status classes map to retry (408, 425, 429, 5xx, network errors) or permanent (other 4xx); TLS through tls-net.
- FR-32 Delay: waits a fixed duration (up to 365 days) on a durable timer that survives restarts.
- FR-33 Wait for cron: waits until the next tick of a cron expression (UTC), durable the same way.

**Modes**
- FR-34 Single-node mode runs every step in one process: local handlers on local workers, built-in steps on local workers, remote steps refused at definition unless a remote route is configured.
- FR-35 Remote mode routes a step's handler name to a remote service by configuration. The same pipeline file runs in either mode; only the deployment configuration changes. (0.6.0: replaced by serving. A handler runs wherever a connected process registers it, so nothing is configured; D-077.)
- FR-36 Remote workers connect to the engine (outbound from the worker, so they work behind NAT), authenticate, advertise the handler names they serve and their capacity, and receive tasks pushed over the connection. Heartbeats, checkpoints, sub-task records, completions and failures travel the same connection.

**Monitoring**
- FR-37 `Monitor::snapshot` returns, without blocking dispatch: runs in flight by pipeline and state; every live task (run, pipeline, step, attempt, worker, age, last heartbeat, progress, checkpoint sequence); stuck tasks with their verdicts; workers (local and remote) with their state and counters; the dead-letter queue size; ledger size and compaction state; component health; per-step latency percentiles.
- FR-38 `Monitor::run(id)` returns a run's full detail and audit trail. `Monitor::watch(sink)` streams monitor events as they happen. `Snapshot::write_json` renders a snapshot as JSON for the dashboard with no dependency.

### 4.2 Non-functional

- NFR-1 **No lost tasks.** Every acknowledged event's runs reach a terminal state (completed, compensated, failed, cancelled, or in the dead-letter queue with its reason) in every crash state the outage kit can produce, and in every seeded fault run.
- NFR-2 **No duplicate effects.** No step completion is recorded twice; no effect with an idempotency-honouring target is applied twice, across every crash state and fault run.
- NFR-3 **Durability before acknowledgement.** `emit`, `checkpoint`, `subtask` and step completions return only once durable; a failed sync is never acknowledged and stops the engine (fail-stop, D-005).
- NFR-4 **Zero idle CPU.** With no work in flight and no timer due, every engine thread is parked with no timeout.
- NFR-5 **Bounded memory.** Runs in flight, tasks, outputs, payloads, timers, dedupe keys, dead letters, audit entries and connections all have configured limits, checked before memory is committed.
- NFR-6 **Throughput, latency and recovery** as in section 10, measured and published.
- NFR-7 **No panics** in library code; every error typed and actionable.
- NFR-8 **Cross-platform**: Linux, macOS and Windows on stable and the MSRV.

### 4.3 Enterprise and distributed

events-io is a **stateful** crate (spec standard 2.16, second row). How each point is met:

| Point | How |
|---|---|
| state behind a trait | the ledger sits on `wal_db::WalStore`: a file, a directory of segments, memory, or any store an adapter provides (a replicated log later) |
| no design that only works in one process | remote mode runs steps in other processes and hosts; the ledger lock lets a standby engine on shared storage take over |
| clock skew tolerated | leases and timers use the monotonic clock in-process; durable times are wall-clock milliseconds compared only on one host; remote workers never compare clocks with the engine (lease time is the engine's) |
| idempotent operations | every ledger entry is idempotent on replay; every step has a stable idempotency key; completions are fenced |
| partition behaviour | a remote worker cut off from the engine loses its lease when its heartbeats stop reaching the engine; its late result is refused by the token; the engine keeps running every other task |
| multi-node tests | remote-mode suites with several worker processes, killed and partitioned, before 0.7 exits |
| observable | `EventSink`-style monitor events, health, stable error codes, audit trail |
| operable | every limit configurable with a safe default; overload refused cleanly (`EmitError::Busy`) |
| compliant | audit trail of every step; payload sealing; no payloads in events or logs |

---

## 5. Standards

Copied from the portfolio standard (LIBRARY-SPEC-STANDARD section 2) and adapted where events-io differs. The adaptations are marked **(adapted)**.

### 5.1 The bar
- Best of its kind, measured against the best existing engines in any language, at least 20% faster than the best Rust competitor at equal or stronger guarantees, numbers measured and published, never asserted.
- Production-ready from the first line. No placeholders in shipped code; no hard task deferred unless the roadmap records the move and the reason.
- Whole classes of failure made impossible by design; the rest proven by tests.

### 5.2 Performance
- No allocation on the dispatch, heartbeat and completion paths for small payloads; proven by a counting allocator in tests.
- Zero-copy where the data allows; bounded work per call; nothing quadratic on any input.
- No locks on hot paths where sharding or atomics do the job; measured **(adapted: the engine core is sharded by run id behind short critical sections, D-010; heartbeats are lock-free)**.
- criterion benchmarks for every hot path, with baselines; a regression over 5% blocks the change.

### 5.3 Efficiency
- Zero CPU when idle; no polling loops; timers wake only when something is due.
- Memory bounded by configuration, never by input. Buffers reused where measured to matter.

### 5.4 Security
- Fail closed. Every budget checked before allocation or work. Every decoder fuzzed; every threat has an attack test.
- Constant-time comparison for secrets; secrets wiped; no secret in `Debug`, `Display`, errors or logs.
- Checked arithmetic on untrusted values. Every security measure states its cost. At least one new defence idea per version (section 19).

### 5.5 Stability and durability
- No panics in library code (`unwrap`, `expect`, `todo!`, `unimplemented!`, `unreachable!` only in tests).
- Every error variant documented, tested and actionable; error enums `#[non_exhaustive]`.
- Deterministic behaviour; graceful degradation under overload.
- Crash-safe writes, checksums, tested by cutting power at every point with the outage kit.

### 5.6 Concurrency
- `Send` and `Sync` checked at compile time; no global mutable state; bounded queues; explicit back-pressure; loom models of every concurrency protocol; soak tests before 1.0.

### 5.7 Cross-platform
- Linux, macOS and Windows on stable and MSRV in CI. No `cfg(unix)` path without a Windows counterpart or a documented reason.

### 5.8 Dependencies and runtime **(adapted)**
- Zero third-party runtime dependencies in events-io's own code. First-party crates by published version only: `wal-db`, `mod-rand` (always); `crypt-io`, `net-io`, `smtp-net`, `http-net`, `tls-net` behind features. Third-party crates reached through first-party ones are the recorded exceptions: audited cryptography inside `crypt-io`, `rustls` inside `tls-net`, and `error-forge` inside `wal-db` (first-party, with no third-party crate in the features wal-db uses).
- No async runtime. Workers are threads; remote links run on net-io.
- Dev-dependencies (`proptest`, `criterion`, `loom` under `cfg(loom)`, `outage` under `cfg(outage)`) are allowed.

### 5.9 Unsafe code
- `#![forbid(unsafe_code)]`. Nothing in events-io needs an OS call that `std` and its dependencies do not provide (D-004).

### 5.10 API design
- A simple API is a hard requirement. Tier 1: `Engine::open`, `on`, `emit`, `shutdown`, four lines for the common case. Tier 2: builders and pipeline files. Tier 3: seams (`Database`, `Notifier`, `Transport`, `LedgerStore`) for other libraries.
- `#[non_exhaustive]`, `#[must_use]`, `pub(crate)` by default; plain names; every public item documented with a runnable example.

### 5.11 Testing
- Unit tests at the bottom of each file; integration tests in `tests/`; names `test_<subject>_<condition>_<expected>`.
- Edge cases for every input; proptest for every invariant; fuzz targets for every decoder; counting-allocator tests; loom for every concurrency protocol; crash tests at every step boundary.

### 5.12 Documentation
- README from the template, every section; `docs/API.md` in the metrics-lib format; `docs/README.md`; by 1.0 `ARCHITECTURE.md`, `PERFORMANCE.md`, `SECURITY.md`, `PLATFORM-NOTES.md`, `STABILITY-1.0.md`; Keep a Changelog; release notes per version. Plain prose, no banned words, no em dash, no emoji.

### 5.13 Repository and tooling
- customs-sec layout; `Cargo.toml` edition 2024, MSRV 1.89 **(adapted, D-003)**, `Apache-2.0 OR MIT`, release profile as standard.
- CI matrix Linux, macOS, Windows by stable and MSRV; fmt; clippy in three feature modes; tests in three modes; examples; docs with `-D warnings`; audit and deny; loom; fuzz smoke; crash suite under `cfg(outage)`.
- Local gate before every push: fmt, clippy (stable and MSRV), tests, docs. Build output under `D:\build\events-io` with `-j 6`.

### 5.14 Git and authorship
- Commits as `James Gober <me@jamesgober.com>`; no co-author lines and no tool attribution anywhere. Explicit paths when staging; never `--no-verify`; never force-push. Every design decision recorded in section 18 in the same change.

---

## 6. Design and architecture

### 6.1 Vocabulary

| Term | Meaning |
|---|---|
| event | `(topic, payload, headers, optional dedupe key)`, accepted once, durable |
| trigger | a rule that maps a topic pattern or a cron schedule to a pipeline |
| pipeline | a named, versioned set of steps with dependencies |
| run | one execution of one pipeline version for one event or tick |
| step | one node of a pipeline: what runs it, its policies |
| task | one attempt of one step of one run, given to one worker under a lease |
| worker | whatever runs a task: a local thread, a remote worker process, the built-in step runner |
| token | the fencing token of a task; a completion is recorded only with the current token |
| checkpoint | durable progress inside a step; a replacement worker resumes from it |
| sub-task | a named unit inside a step whose result is recorded once per run |
| outbox | follow-up events and effects recorded with a step's completion |

### 6.2 Module map

```
src/
  lib.rs              Tier 1 re-exports, VERSION
  error.rs            every public error type
  id.rs               RunId, EventId, Token, IdempotencyKey
  topic.rs            topic validation and the trigger matcher
  ledger/
    mod.rs            Ledger: lock, committer, epochs, recovery, snapshot compaction
    codec.rs          entry encoding and the bounded decoder (fuzzed)
    entry.rs          the Entry enum: every durable fact
    crash_tests.rs    the ledger's crash suite, under cfg(outage)
  core.rs             state and apply: events, runs and steps, DAG readiness, shards,
                      the pipeline registry, the dedupe window, snapshot restatement
  pipeline.rs         Pipeline, Step, Retry, Policy; resolution into a Spec (validation,
                      cycles, policy layering); the Spec codec (fuzzed)
  pipeline/           (0.4.0) file.rs, the pipeline file parser; cron.rs (see G-T3)
  engine/
    mod.rs            Engine, Builder: emit, dispatch, completion, failure, retries,
                      outbox, dead letters, recovery, compaction, shutdown, acknowledger
    ctx.rs            Ctx and StepError (heartbeat, checkpoint, subtask from 0.3.0)
    queue.rs          the ready queue and the retry timers (loom models)
    tests.rs, model_tests.rs, crash_tests.rs, monitor_tests.rs
    lease.rs          (0.3.0) the lease slot protocol and the monitor's wake-up (loom models)
    monitor.rs        (0.3.0) health scans, verdicts, fencing, replacement, component
                      health, watchdog; Monitor, Snapshot, RunDetail, watch, JSON
    runner.rs         (0.6.0, D-037) the Runner seam, with the local thread runner behind it
  steps/              built-in steps: email, notify, db, http, delay, cron
  remote/             wire protocol, transport on net-io, worker side, supervisor
  observe/            (later, if monitor.rs grows past a file) the monitoring API
```

### 6.3 The core: one state machine, one code path

All engine state is a deterministic function of the ledger. The core has two operations:

- `decide(command) -> Result<Vec<Entry>, E>`: checks a command (emit, complete, fail, checkpoint, expire, cancel, replay) against the current state and returns the entries it would write, without changing anything.
- `apply(entry)`: changes the state. Used for live commands after their entries are appended, and for recovery when the ledger is replayed.

Because recovery and live operation share `apply`, the state after a restart is the state before the crash, minus whatever was never durable. A property test drives random command sequences through the core and through a plain reference model and checks they agree after every step, and after a replay of the log at every prefix (section 11).

Live write path for any command, per shard:

1. Lock the shard. `decide`. Submit the entries to the ledger, which encodes them into its pending batch and returns a ticket (D-017). `apply`, marking the state change as pending durability. Unlock.
2. Wait on the ticket. The ledger's committer thread writes whatever is pending as one wal-db record and syncs it, so concurrent commands share one flush (group commit).
3. Only then act on it: acknowledge the caller, dispatch successor tasks, fire outbox effects.

Why this is safe: any later command that reads the pending state was decided under the same shard lock after it, so its entries were submitted later and sit at a higher log position, and its own durability wait covers the earlier entries. If a sync fails, wal-db fails every later sync covering it, so nothing that depended on undurable state is ever acted on (D-005).

Entries that need no durability before acting are appended without waiting: a task's dispatch (`TaskStarted`). After a crash the run's state shows the step as ready again, and the new attempt uses a fresh token from the new epoch, so a worker still holding the old attempt is fenced (section 6.6).

### 6.4 The ledger

- One wal-db log per engine, as a directory of segments (`SegmentedStore`, 64 MiB segments by default) so compaction can drop whole segments. Any `WalStore` works (Tier 3), including `MemStore` for memory mode tests and the crash suite's store over `outage::fs`.
- Each wal-db record is one **batch**: a format byte, then the entries to the end of the record. events-io's own codec: tag byte per entry, minimal LEB128 lengths and integers, every length and list count checked against its limit and against the bytes left before any allocation.
- **One committer** (D-017). Callers submit encoded entries into a pending buffer; one thread writes the buffer as one record with `append_and_sync`, one record at a time, and wakes the callers whose entries it covered. Every record is durable before the next is written, so a damaged record followed by an intact one can only be real damage, and wal-db's strict open refuses it exactly. A failed sync stops the ledger: every waiter and every later submit gets `LedgerError::Failed` (D-005). wal-db's CRC protects the record; the decoder still treats every byte as hostile (fuzz target `ledger_decode`).
- **Epochs.** At open the engine appends `Epoch { n }` (one more than the highest epoch in the log) and syncs before dispatching anything. Tokens are `(epoch << 32) | counter`; a counter that would overflow writes the next epoch. So tokens only grow, across restarts, without a durable counter write per task.
- **Lock.** The engine takes an exclusive OS lock on `LOCK` in the ledger directory (`std::fs::File::try_lock`, stable since Rust 1.89, D-003) before opening the log, and holds it for its life. A second engine on the same directory fails with `OpenError::Locked`. A standby waits on the lock (section 6.12).
- **Compaction.** When the log exceeds `compact_after` (default 256 MiB) and at least half of it is dead (entries of finished runs past retention), the engine writes a snapshot into the log itself: `SnapshotBegin` first in a record of its own, with every pipeline version after it in the same record (before 0.7.2 they were separate units, and a run started on another thread could come between them; the head cut then took the older definition away), then each shard's live state restated as ordinary entries (dedupe keys, cron positions, the entries of every live run, dead letters), then `SnapshotEnd { begin }`, synced; then `truncate_before(begin)`. Recovery finds the last complete snapshot (a `SnapshotBegin` with its `SnapshotEnd` after it) and replays from its `SnapshotBegin`, skipping everything before it, whether or not the head was cut yet; with no complete snapshot it replays from the head. Every pipeline definition in that part is applied before the rest is replayed, so a log written before 0.7.2 with a run ahead of its version's definition opens too. A snapshot without its `SnapshotEnd` is replayed as ordinary entries, which restate state already in the log, so apply must be idempotent and must ignore entries for runs it does not know (D-006, D-018). No second file and no rename, so nothing depends on directory syncs that Windows cannot make.
- **Retention.** Finished runs stay in the log, readable by the monitor's audit queries, for `retention` (default 7 days), then drop at the next compaction. Dead letters stay until replayed or discarded.

### 6.5 Entries

| Entry | Written when | Durable before acting |
|---|---|---|
| `Epoch { n }` | open, counter overflow | yes |
| `PipelineDefined { name, version, spec }` | define or redefine | yes |
| `EventAccepted { id, topic, headers, payload, key, at }` | emit | yes, with the run starts in the same record |
| `RunStarted { run, pipeline, version, event, at }` | emit, cron tick, replay | yes |
| `CronTick { pipeline, tick }` | cron tick, with its `RunStarted` | yes |
| `TaskStarted { run, step, attempt, token, worker, lease }` | dispatch | no (D-009) |
| `EffectStarted { run, step, token }` | `at_most_once` steps, before the effect | yes |
| `Checkpoint { run, step, token, seq, state }` | `Ctx::checkpoint` | yes |
| `SubtaskDone { run, step, token, name, output }` | `Ctx::subtask` | yes |
| `StepCompleted { run, step, token, output, outbox }` | completion | yes |
| `StepFailed { run, step, token, reason, retry_at \| permanent }` | failure | yes |
| `StepSkipped { run, step }` | condition false | yes (D-048) |
| `TaskFenced { run, step, token, verdict }` | health scan replaces a worker | yes |
| `OutboxDone { run, step, index }` | an outbox effect acknowledged | yes |
| `RunFinished { run, state, reason }` | completed, compensated, failed, cancelled, dead-lettered | yes |
| `Compensating { run, at, end, reason }`, `CompensationDone { run, step, token, at }` | sagas and cancel (D-049, D-050) | yes |
| `DeadLetterReplayed { run, new_run }`, `DeadLetterDiscarded { run }` | operator | yes |
| `SnapshotBegin { epoch }`, restated entries, `SnapshotEnd { begin }` | compaction | yes |

### 6.6 Tasks, leases and fencing

A dispatched task holds a slot in the shard's lease table:

```
LeaseSlot {
    token:     AtomicU64,   // current token; 0 = free
    deadline:  AtomicU64,   // monotonic ms when the lease lapses
    beat:      AtomicU64,   // monotonic ms of the last heartbeat
    progress:  AtomicU64,   // last value from Ctx::progress / checkpoint seq
    worker:    AtomicU32,   // worker id
}
```

- A heartbeat is a load of `token` (to check the task is still current) and two relaxed stores. No lock, no allocation, no disk.
- Completion takes the shard lock and compares the token: only the current token completes. The monitor's fence also takes the shard lock and replaces the token. Both are linearised by the lock; the lock-free part (heartbeat against fence) is covered by a loom model: a heartbeat that races a fence never revives a fenced task, and a fenced task's late completion is always refused.
- Remote tasks carry the token and a 64-bit random lease secret; a remote completion must present both, compared in constant time, so an authenticated worker cannot complete another worker's task by guessing tokens.

### 6.7 The task monitor

The monitor is one thread per engine. It sleeps on a condition variable until the earliest deadline in its timer heap (lease lapses, step timeouts, retry backoffs, delays, cron ticks, health checks while busy), or until a command changes the earliest deadline. With an empty heap it waits with no timeout.

On a lease lapse or step timeout it runs a **health scan** on the task's worker:

| Worker | Probe | Verdicts |
|---|---|---|
| local thread | reads the worker's slot: state (idle, running token T since S, exited), its heartbeat and progress atomics | thread ended outside a handler: **crashed**; running T, no heartbeat: **frozen**; running T, heartbeats but no progress for `stall_timeout`: **stalled**; running another token or idle: **lost** |
| remote worker | sends `Probe { token }` on its connection, waits `probe_timeout` (default 2 s) | no answer or connection closed: **dead**; answers busy on T with old progress: **frozen** or **stalled**; answers not holding T: **lost** |
| any | validation history | output or checkpoint rejected by validation, checkpoint sequence going backwards, or N consecutive failures on tasks that later succeed on another worker: **misbehaving** |

Then, in one ledger record, `TaskFenced { verdict }`; then the actions:

| Verdict | Worker action | Task action |
|---|---|---|
| frozen, stalled | local: abandon the thread (it exits when its handler returns; its result is refused), start a replacement; remote: send `Cancel { token }`, mark the worker suspect, stop sending it tasks until it heartbeats cleanly again; supervised process: kill and restart | dispatch again from the last checkpoint |
| crashed | local: start a replacement thread; supervised process: restart | dispatch again from the last checkpoint |
| dead | remote: close the connection, drop the worker; supervised: restart | dispatch again from the last checkpoint |
| lost | none | dispatch again at once |
| misbehaving | quarantine the worker (no tasks for `quarantine_for`, default 10 min); supervised: restart | dispatch again from the last checkpoint |

A replacement does not count as one of the step's retry attempts, since the step did not fail; it counts toward `max_replacements` (FR-18). Abandoned local threads count against a zombie cap (default 16); at the cap the monitor stops starting replacements for that handler, fails its tasks with `StepError::permanent("zombie cap")`, and reports it, so a handler that hangs every thread cannot grow the thread count without limit.

**Component heartbeats** (FR-19): while any work is in flight, a `health_every` entry in the timer heap makes the monitor call `check()` on the dispatcher, each runner, the ledger (last sync result, size), and itself (its own loop counter, which a watchdog in the dispatcher reads to restart a stuck monitor thread). Results go to the monitor's health table and to `watch` sinks.

### 6.8 Dispatch

- A command that makes steps ready (emit, completion, skip, retry timer, delay expiry) returns the ready tasks after the record is durable; the dispatcher sends each to its runner at once. There is no ready-queue scan.
- Each step's handler name resolves at definition time to a route: a local handler, a built-in step, or a remote service. Unresolvable names are refused at definition in single-node mode (`DefineError::UnknownHandler`) and accepted in remote mode only when a route for them is configured.
- Back-pressure: each runner has a bounded queue. When it is full, ready tasks wait in the shard's ready list (bounded by `max_in_flight`, default 100,000 runs); when that is full, `emit` returns `EmitError::Busy`. Nothing grows without a limit.

### 6.9 Runners

```rust
pub trait Runner: Send + Sync + 'static {
    fn submit(&self, task: Task) -> Result<(), RunnerFull>;
    fn probe(&self, worker: WorkerId, token: Token) -> Probe;
    fn retire(&self, worker: WorkerId, verdict: Verdict);
    fn health(&self) -> ComponentHealth;
}
```

- **Local runner** (built in): a fixed set of worker threads (default: available parallelism, at least 2), each with a slot the monitor can read, pulling from a bounded queue and parking when it is empty. Deliberately small (D-007): no self-sizing controller, because that is task-io's job.
- **task-io runner** (feature `task-io`, when task-io is published, G-T1): each task becomes a task-io job; task-io sizes and repairs the pool, events-io keeps the lease, checkpoint and fencing. Becomes the default local runner once its gaps (G-T2) are closed.
- **Inline runner** (Tier 3, tests and simulation): runs tasks on the caller's thread in `Engine::run_until_idle`, deterministically. The crash suite uses it.
- **Remote runner**: section 6.11.

### 6.10 Pipeline files

A pipeline file is a strict subset of TOML, so editors highlight it and people can read it on sight. The subset: comments; `[table]` and `[[array.of.tables]]` headers with bare or quoted keys; `key = value` where a value is a basic string, a literal string, an integer, a boolean, or a one-line array of these. No floats, dates, inline tables or multi-line strings. Duplicate keys and unknown keys are errors with line and column. Limits: 1 MiB per file, 4,096 keys, 256 steps per pipeline, 128 bytes per name.

```toml
[pipeline.listing_published]
on = "listing.published"          # or: cron = "0 3 * * *"
sealed = true                     # payloads sealed at rest

[[pipeline.listing_published.step]]
name = "thumbnails"
run = "media.thumbnails"          # local handler or remote service, by deployment config
timeout = "2m"
attempts = 5
backoff = "1s..10m"
compensate = "media.delete_thumbnails"

[[pipeline.listing_published.step]]
name = "index"
run = "search.index"
after = ["thumbnails"]

[[pipeline.listing_published.step]]
name = "tell_seller"
kind = "email"
after = ["index"]
input = "compose_email"           # the step whose output is the message
effect = "at_most_once"
```

The deployment file (same format) says where handlers live and holds no secrets inline (secrets come from the environment or the application, D-014):

```toml
[node]
mode = "single"                   # or "remote"

[service."media.thumbnails"]
remote = "media-workers"          # this handler runs on the media-workers service
```

### 6.11 Remote mode

- **Transport**: net-io connections. Remote workers dial the engine's listener; the engine pushes tasks over the open connection (fire on touch, no polling).
- **Wire protocol** `EIO/1`: length-prefixed frames, the length checked against `max_frame` (default 1 MiB plus overhead) before reading. Frames: `Hello`, `Welcome`, `Serve { handlers, capacity }`, `Task`, `Heartbeat`, `Checkpoint`, `Subtask`, `Complete`, `Fail`, `Probe`, `ProbeReply`, `Cancel`, `Ack`, `Bye`. Decoder fuzzed (`wire_decode`).
- **Authentication and encryption**: each service has a 32-byte pre-shared key with a key id. The handshake exchanges random nonces; both sides derive per-direction session keys with HKDF-SHA256 over the key and both nonces; every frame after the handshake is sealed with ChaCha20-Poly1305 (crypt-io) with the frame header as associated data and a per-direction counter as the nonce, so frames cannot be replayed, reordered, or moved between connections. A wrong key fails the handshake in constant time. Optional TLS from tls-net underneath for deployments that want certificates (feature `tls`).
- **Supervisor** (Tier 2): starts worker processes from a command line, restarts them when they exit, and kills them when the monitor retires them, so "delete the bad worker and start a new one" is literal for process workers.
- **Standby engine**: a second engine pointed at the same ledger directory on shared storage blocks on the ledger lock; when the first dies, the lock is released by the OS, the standby opens the ledger, writes a new epoch (fencing every task of the old engine), and carries on. Workers reconnect to it (they hold a list of engine addresses).

### 6.12 Single-node mode

The default. Local runner, built-in steps, no listener. `Engine::open(dir)` gives a durable engine; `Engine::memory()` gives a memory one for tests and for work that may be lost. The same pipelines run unchanged in remote mode.

### 6.13 Built-in steps

Built-in steps run on the local runner as handlers the engine provides; they implement the effect policies:

| Step | Seam or crate | Effect | Exactly once when |
|---|---|---|---|
| email | smtp-net (feature `email`) | outbox entry, then send | never strictly: SMTP has no idempotency; `at_least_once` resends after a crash in the window between the server's reply and the record (microseconds to a millisecond); `at_most_once` never resends and dead-letters `EffectUnknown`; `possibly_delivered` from smtp-net is treated the same way; the `Message-ID` comes from the idempotency key, so a resend usually collapses into the first message in the recipient's client |
| notify | `Notifier` trait | call with the idempotency key | the notifier honours the key |
| DB write | `Database` trait | call with the idempotency key | always, by contract (`Applied` / `AlreadyApplied`) |
| HTTP | http-net + tls-net (feature `http`) | request with `Idempotency-Key` | the endpoint honours the header |
| delay | engine timers | none | always |
| wait for cron | engine timers | none | always |

### 6.14 Payload sealing at rest

With the feature `seal` and a key configured, payloads, outputs, checkpoints and outbox entries of pipelines marked `sealed` are sealed with crypt-io's `seal_with_aad` (ChaCha20-Poly1305 by default) before they reach the ledger, with the entry kind, run id and step as associated data, so a sealed value cannot be moved to another entry. The sealed form carries a key id; old keys stay configured for opening until no live entry uses them. A pipeline marked `sealed` without a key configured is refused at definition (fail closed).

### 6.15 Memory strategy

- Run state is a compact struct per run: step states in a fixed-size array indexed by step number (at most 256), outputs held as `Arc<[u8]>` shared with tasks, not copied.
- Tasks carry `Arc`s to the input and the outputs they need; small payloads (up to 64 bytes) inline.
- Shard maps use the standard library's `HashMap` with a per-engine random hasher.
- Timers in a binary heap with lazy deletion (cancelled entries skipped when popped), bounded by the run limit.

---

## 7. API specification

Signatures are the 0.2 design-lock draft; `docs/API.md` carries the full text with examples. Grades per the standard (P0 required to P3 nice to have).

### 7.1 Tier 1

| Item | Grade | Version |
|---|---|---|
| `Engine::open(dir) -> Result<Engine, OpenError>` durable single-node engine | P0 | 0.2 |
| `Engine::memory() -> Engine` in-memory engine | P0 | 0.2 |
| `Engine::on(topic, handler) -> Result<(), DefineError>` one-step pipeline on a topic | P0 | 0.2 |
| `Engine::emit(topic, payload) -> Result<Emitted, EmitError>` | P0 | 0.2 |
| `Engine::shutdown(deadline) -> Result<ShutdownReport, ShutdownError>` | P0 | 0.2 |
| handler: `Fn(&mut Ctx) -> Result<(), StepError> + Send + Sync + 'static` | P0 | 0.2 |
| `Ctx::input`, `topic`, `run_id`, `step`, `attempt`, `idempotency_key`, `set_output`, `output_of` | P0 | 0.2 |
| `StepError::retry`, `retry_after`, `permanent`, `From<E: Error>` | P0 | 0.2 |

```rust
let engine = events_io::Engine::open("data/events")?;
engine.on("user.signed_up", |ctx| send_welcome(ctx.input()))?;
engine.emit("user.signed_up", br#"{"id":42}"#)?;
engine.shutdown(std::time::Duration::from_secs(10))?;
```

### 7.2 Tier 2

| Item | Grade | Version |
|---|---|---|
| `Engine::builder()` with `dir`, `memory`, `workers`, `heartbeat_timeout`, `stall_timeout`, `health_every`, `max_in_flight`, `dedupe_window`, `retention`, `compact_after`, `seal_key`, `notifier`, `database`, `smtp`, `listen`, `routes` | P0 | 0.2 to 0.6 |
| `Engine::handler(name, handler)` | P0 | 0.2 |
| `Engine::pipeline(Pipeline)`; `Pipeline::new(name).on(topic).cron(expr).step(..)` | P0 | 0.2 / 0.4 |
| `Step::new(name).run(handler).after([..]).timeout(d).retries(Retry).compensate(name).when(Condition).effect(Effect)` | P0 | 0.2 / 0.4 |
| `Policy` (timeout, retries, heartbeat and stall timeouts, max replacements, effect) on `Builder::policy`, `Pipeline::policy` and per step; most specific wins (D-019) | P0 | 0.2 / 0.3 / 0.5 |
| `Step::email`, `Step::notify`, `Step::db`, `Step::http`, `Step::delay`, `Step::wait_cron` | P0 | 0.4 / 0.5 |
| `Engine::load(path)` / `Engine::load_str(text)` pipeline and deployment files | P0 | 0.4 |
| `Engine::emit_with(topic, payload).key(k).header(n, v).strict()` | P0 | 0.2 |
| `Ctx::heartbeat`, `progress(n)`, `checkpoint(state)`, `resume()`, `subtask(name, f)`, `emit(topic, payload)`, `is_fenced()` | P0 | 0.3 |
| `Engine::cancel(run)` | P1 | 0.4 |
| `Engine::monitor() -> Monitor`; `snapshot`, `run(id)`, `tasks(filter)`, `watch(sink)`; `Snapshot::write_json` (dead letters through `Engine::dead_letters`) | P0 | 0.3 |
| `DeadLetters::list`, `replay`, `discard` | P0 | 0.2 / 0.3 |
| `Supervisor::new(command).instances(n)` | P1 | 0.6 |
| Remote worker side: an `Engine` built with `Builder::connect` that registers handlers (PLAN-0.6 D-a, D-072) | P0 | 0.6 |

### 7.3 Tier 3

| Item | Grade | Version |
|---|---|---|
| `Builder::ledger_store(impl wal_db::WalStore)` any log store | P0 | 0.2 (the ledger takes any store from 0.1, internally) |
| `Runner` trait; `Builder::runner` | P2 | 0.6 (D-037) |
| `Builder::inline()` and `Engine::run_until_idle()` deterministic driving for tests | P0 | 0.2 |
| `Database`, `Notifier` traits with reference implementations | P0 | 0.5 |
| `Transport` trait under remote mode (net-io default; in-memory for tests) | P1 | 0.6 |
| `MonitorSink` trait for `watch` | P0 | 0.3 |

### 7.4 Errors

Every error enum is `#[non_exhaustive]`, implements `std::error::Error`, and says what to do.

| Type | Variants (draft) |
|---|---|
| `OpenError` | `Locked { dir }` (another engine owns this ledger; stop it or point a standby at it), `Io { context, source }`, `Corrupt { offset, reason }` (damage in the middle of the log, or a record that does not decode; the log is not opened, D-005), `Unsupported { version }` (written by a newer events-io), `Ledger(LedgerError)` (shipped in 0.1) |
| `DefineError` | `InvalidName`, `UnknownHandler { name }`, `Cycle { steps }`, `UnknownStep { name }`, `TooManySteps { limit }`, `SealedWithoutKey`, `UnknownRoute`, `Duplicate`, `File(FileError)` |
| `EmitError` | `InvalidTopic`, `TooLarge { size, limit }`, `NoPipeline` (strict only), `Busy` (the in-flight limit is reached; retry later or raise `max_in_flight`), `ShuttingDown`, `Ledger(LedgerError)` |
| `StepError` | constructed by handlers: `retry`, `retry_after`, `permanent`; carries a reason up to 1 KiB |
| `CtxError` | `Fenced` (this task was given to another worker; return now), `TooLarge`, `Ledger` |
| `LedgerError` | `Io { context, source }`, `Failed` (a sync failed earlier; the engine has stopped, restart the process), `TooLarge { size, limit }`, `EpochsExhausted`, `Closed` (shipped in 0.1) |
| `FileError` | `Syntax { line, column, reason }`, `UnknownKey`, `Duplicate`, `Limit` |
| `ShutdownError` | `FromHandler`, `Ledger` |

---

## 8. Parity matrix

Against the engines people use for this job today. "Yes" means the feature exists and works as described in its documentation; for events-io the column is the plan.

| Feature | events-io | Temporal | Restate | Inngest | BullMQ | Sidekiq | NATS JetStream | apalis (Rust) | underway (Rust) |
|---|---|---|---|---|---|---|---|---|---|
| no external server | yes | no | no | no | no (Redis) | no (Redis) | no | no (Redis/SQL) | no (Postgres) |
| durable before ack | yes | yes | yes | yes | Redis AOF dependent | Redis dependent | yes | backend | yes |
| ordered pipelines | yes | yes (code) | yes (code) | yes (code) | flows | batches (Pro) | no | layers | yes |
| DAG pipelines | yes | yes (code) | yes (code) | partial | flows | no | no | no | no |
| pipelines as config | yes | no | no | no | partial | no | no | no | no |
| sub-task checkpoints | yes | activities, history | journaled steps | step memo | no | no | no | no | no |
| heartbeats | yes | yes | n/a | no | lock renew | no | ack wait | no | no |
| stuck-worker classification | yes (6 verdicts) | timeout only | timeout only | timeout only | stalled check | no | redelivery | no | no |
| worker replacement | yes | no (restart is external) | no | no | no | no | no | no | no |
| sagas with compensation | yes | by hand | by hand | by hand | no | no | no | no | no |
| exactly-once effects (stated contract) | per step, with policy | activity idempotency by hand | journaled side effects | step memo | no | no | dedupe window | no | no |
| fire on touch (no polling) | yes | long poll | push | push (HTTP) | blocking pop | polling | push | polling | LISTEN/NOTIFY |
| single process and remote by config | yes | no | no | no | no | no | no | no | no |
| monitoring API | yes | yes (UI) | yes (UI) | yes (UI) | yes (UI) | yes (UI) | yes | partial | partial |

---

## 9. Security

### 9.1 Threats, defences, tests, costs

| Id | Threat | Defence | Test | Cost |
|---|---|---|---|---|
| T-1 | a corrupt or hostile ledger record makes recovery allocate without bound or panic | wal-db checksum, then a bounded decoder: every length checked before allocation; typed errors | fuzz `ledger_decode`; truncate-at-every-byte and flip-every-bit tests | about 1 ns per byte decoded (estimate) |
| T-2 | a flipped bit in the middle of the log silently drops later entries | `OpenPolicy::Strict`: a bad record in the middle stops the open with `OpenError::Corrupt` rather than cutting acknowledged entries; only a torn tail is cut | corruption suite | none on the hot path |
| T-3 | two engines write one ledger | exclusive OS lock on `LOCK` before open | two-process test | one syscall at open |
| T-4 | a replaced worker's late result overwrites the replacement's | fencing token compared under the shard lock | lease suite, loom model | one compare |
| T-5 | an authenticated remote worker completes another worker's task | token plus 64-bit random lease secret, constant-time compare | attack test | 8 bytes per task |
| T-6 | an unauthenticated peer connects to the listener | PSK handshake with HKDF session keys; nothing but `Hello` decoded before authentication; handshake timeout; connection limit | attack tests: wrong key, no key, slowloris | one HKDF and two AEAD operations per connection (estimate under 10 us) |
| T-7 | frames replayed, reordered or moved between connections | per-direction counters as AEAD nonces; header as associated data; session keys bound to both nonces | replay and splice tests | 16-byte tag per frame |
| T-8 | an oversized frame or payload exhausts memory | length checked against the limit before reading; per-connection buffer cap | fuzz `wire_decode`, oversize tests | none |
| T-9 | personal data readable in the ledger files or backups | `sealed` pipelines seal payloads, outputs, checkpoints and outbox entries with crypt-io AEAD bound to the entry | test that sealed bytes never appear in the files; AAD swap test | about 1 GB/s ChaCha20-Poly1305 (crypt-io's figure, to be measured) |
| T-10 | secrets in logs, errors, events or the dashboard | events and snapshots carry ids, names and reasons only; payloads never; keys never `Debug`; reasons capped at 1 KiB and stripped of control characters | tests over every event and error | none |
| T-11 | a hostile pipeline file (deep nesting, huge strings, cycles) | strict subset parser with limits; DAG checked acyclic; step count capped | fuzz `pipeline_file`; limit tests | none |
| T-12 | a hostile cron expression never fires or loops | parser refuses never-firing expressions; next-tick search bounded (one 400-year Gregorian cycle, in field-sized jumps; D-052) | fuzz `cron` | bounded |
| T-13 | an emit flood or one tenant fills memory | `max_in_flight` and per-tenant quotas checked before the ledger write; `EmitError::Busy` | flood test | one counter check |
| T-14 | a handler that hangs every thread grows threads without limit | zombie cap; poison-task limit | hang test | none |
| T-15 | a poison task crashes every worker it reaches | `max_replacements`, then dead-letter | crash-loop test | none |
| T-16 | an HTTP step is pointed at internal addresses (SSRF) from event data | URLs come from pipeline definitions, not payloads, unless the step allows a template; a deny list for loopback, link-local and private ranges unless the deployment allows them | SSRF tests | one address check per call |
| T-17 | a DLQ replay or cancel by someone without the right | the monitoring API is a Rust API; the application decides who may call it; every operator action is in the audit trail with the actor name the caller passes | audit test | none |

### 9.2 Rules

- Hostile input is the default for every decoder: ledger, wire, pipeline files, cron, email values, HTTP responses.
- Fail closed: a sealed pipeline without a key, an unauthenticated transport, an unknown entry tag, a ledger with corruption in the middle: all refuse.
- No cryptography of our own; crypt-io only.
- One new defence idea per version in section 19.

---

## 10. Performance

### 10.1 Target metrics

Provisional until the 0.7 baselines are measured; the commitment is at least 1.20 times the best measured alternative on each primary metric, and every absolute figure below. Hardware is recorded with every result: R1 is the Windows development machine, R2 a Linux machine, both named in `docs/PERFORMANCE.md`.

| Metric | Target | Measured by |
|---|---|---|
| emit to durable acknowledgement, single emitter | p50 at most the device's flush latency plus 20 us | B-1 |
| emit throughput, durable, 64 emitters | at least 100,000 events/s on NVMe (group commit) | B-2 |
| emit throughput, memory | at least 1,000,000 events/s on 8 cores | B-3 |
| engine overhead per step (dispatch plus completion, handler excluded), memory | p50 at most 2 us, p99 at most 20 us | B-4 |
| engine overhead per step, durable | one flush share, at least 50,000 step completions/s on NVMe | B-5 |
| heartbeat cost | at most 20 ns, no allocation, no lock | B-6 |
| checkpoint | one flush share | B-7 |
| 3-step ordered pipeline, durable, end to end | at least 30,000 runs/s on NVMe | B-8 |
| recovery: open and replay | at most 1 s per 1,000,000 live entries; first task dispatched at most 50 ms after the replay | R-1 |
| stuck detection | verdict at most `heartbeat_timeout` + `probe_timeout` after the last heartbeat (17 s default); replacement started at most 10 ms after the verdict | R-2 |
| resume | zero completed sub-tasks repeated after a replacement or a crash | R-3 |
| lost tasks | 0, in every crash state explored and every seeded fault run | C-1 |
| duplicate effects | 0 with an idempotency-honouring target | C-2 |
| idle | 0 wake-ups per minute with no work and no timers | I-1 |
| memory per run in flight | at most 1 KiB plus payloads and outputs | M-1 |

### 10.2 Alternatives benchmarked

- Rust, in process or library form: apalis (SQLite and Redis), underway (Postgres), fang, effectum (SQLite).
- Servers, each at its documented best configuration: Temporal, Restate, NATS JetStream (as a work queue), BullMQ (Redis), Sidekiq (Redis).
- Apache Kafka, the reference for event distribution (D-078), as [`KAFKA-COMPARISON.md`](./KAFKA-COMPARISON.md) designs it, with a section of its own in `docs/PERFORMANCE.md`.
- The harness lives in `compare/`, its own workspace, never in events-io's dependency graph. Servers run where Docker is available; where it is not, the write-up says which were not run and why. Results are written up honestly, including where events-io loses, in `docs/PERFORMANCE.md` with method, hardware, versions and raw numbers.

---

## 11. Testing plan

### 11.1 Layers

| Layer | What | Where |
|---|---|---|
| unit | every function, every `Ok` and `Err` path | bottom of each file |
| model | the core against a plain reference model under random command sequences; replay at every prefix equals live state | `tests/model.rs` (proptest) |
| crash | outage kit: the engine on a `WalStore` over `outage::fs`, power cut at every operation of a workload covering every step boundary (emit, dispatch, checkpoint, sub-task, complete, fail, retry, compensate, delay, outbox, compaction), recovery run on each state, then run to completion; second crash during recovery on | `tests/crash.rs` under `cfg(outage)` |
| failpoints | `outage::failpoint::hit` at every step boundary in the engine (before and after each ledger write, before and after each effect); armed to fail or to abort the workload | same |
| loom | lease slot protocol (heartbeat, fence, complete), runner queue hand-off and parking, monitor wake-up (no lost wake-ups) | `cfg(loom)` tests |
| fuzz | `ledger_decode`, `pipeline_file`, `cron`, `wire_decode`, `email_decode`, `http_response` | `fuzz/` |
| property | codec round trips; DAG order respects dependencies; saga order is reverse completion order; dedupe never accepts twice in the window | proptest |
| fault | seeded runs with random handler failures, panics, hangs, slow workers, remote disconnects, ledger I/O errors; checks C-1 and C-2 | `tests/fault.rs` |
| integration | email against smtp-net's `TestServer`; HTTP against a local http-net server; remote workers as child processes | `tests/` |
| allocation | counting allocator on emit (memory), heartbeat, dispatch | `tests/alloc.rs` |
| soak | 24 h and 7 d runs with faults, flat memory and threads | 0.8, 0.9 |

### 11.2 The crash invariant, stated exactly

For every crash state: open the engine on it, run until idle with handlers that always succeed, then check:

1. every event whose `emit` returned `Ok` before the crash has all its runs in a terminal state;
2. every step completion recorded is recorded once;
3. the effect sink (a durable keyed store on the same simulated disk) holds each idempotency key at most once, and holds every key whose step completion was acknowledged;
4. every sub-task acknowledged before the crash was not run again after it;
5. every checkpoint acknowledged before the crash is the one a resumed task received (or a later one).

### 11.3 Edge cases (each has a named test)

Empty payload; payload at the limit and one byte over; zero steps (refused); one step; 256 steps and 257; a DAG with a diamond, a wide fan-out (255 parallel steps), a deep chain; a cycle of one, two and 256 steps; a step after itself; unknown `after`; emit during shutdown; shutdown during a checkpoint; checkpoint after fence; completion after fence; heartbeat after completion; two completions racing; a retry timer that fires after the run was cancelled; a delay of zero and of 365 days; a cron expression that never fires; a cron tick during downtime with each catch-up policy; clock steps backwards and forwards during a delay; ledger at exactly the compaction threshold; compaction interrupted at every record; corrupt record at the head, middle and tail; a sealed pipeline with the wrong key; a remote worker that disconnects mid-checkpoint; a remote worker that reconnects with the same id; frames split at every byte.

### 11.4 Known flaky tests

A failure that does not repeat is still a bug until it is found. Each one is listed here with what it printed. If it shows up again, it is investigated then, not rerun past.

| Test | Seen | What it printed | State |
|---|---|---|---|
| `engine::tests::email::test_an_email_step_retries_a_busy_server_and_fails_a_refusal_for_good` | 2026-12-20, local gate (all features, Windows), with five release builds running beside it | Only `FAILED`: the gate then kept pass and fail lines alone. It now keeps each panic and its assertion. | Not reproduced in 26 reruns (5 alone, 6 full suites, 15 full suites three at a time). Open. |
| `engine::tests::email::test_an_email_lost_after_data_is_resent_with_the_same_message_id_or_dead_lettered` | 2026-12-21, local gate (all features, Windows, 1.89), other sessions' builds and tests on the machine | `Error: Error { kind: Io(Uncategorized), stage: None, disposition: Temporary, possibly_delivered: false }`: smtp-net's test server failed to bind `127.0.0.1:0`, before any SMTP. std gives that kind to OS errors it does not map, such as Windows' WSAENOBUFS when ephemeral ports run out. | The test's own logic never ran. Ports were plentiful when checked after (722 TCP sockets in use of 16,384). The 1.89 suite passed on the rerun. Open. |
| `engine::tests::http::test_a_reply_lost_after_the_request_is_resent_with_the_same_key_or_dead_lettered` | 2026-12-20, local (all features, Windows, release), the full suite | `left: Some(DeadLettered)`, `right: Some(Completed)` at the first run's status | The pipeline allows three attempts and the server drops the first two on purpose, so any third failure (a connect or read timeout under load) dead-letters the run. Not reproduced in 8 runs alone and 6 full suites. The assertion now prints the step's attempts and failures and how many requests the server got. 2026-12-21, release gate (all features, stable, other sessions' builds on the machine): it printed the cause. The second attempt failed to connect with `os error 10055` (WSAENOBUFS, Windows out of socket buffers), so the third deliberate drop dead-lettered the run. The engine was right (a connect that fails is retried as nothing was sent); the test assumed the loopback never fails. Fixed: the run gets eight attempts, and the test counts the server's two drops apart from connects the machine failed to open. |
| `remote::process_tests::test_process_a_partitioned_worker_is_fenced_and_the_step_recorded_once` | 2026-12-21, release gate (all features, stable, Windows), in the same run as the HTTP row above | `Error: Os { code: 10055, kind: Uncategorized, ... }`: a socket could not be created (WSAENOBUFS) before the test's logic ran | Same machine-level cause as the two rows above: 650 TCP sockets in use when checked after, so the buffers ran short during the suite's burst of loopback connections, not from a leak. The 1.89 suite passed straight after. Open. |
| `engine::tests::http::test_an_http_step_survives_a_restart_with_its_request` | 2026-12-20 (Ubuntu, 1.89) | `Error: Locked { dir: "/tmp/events-io-http-restart-..." }` on the reopen right after `shutdown` | The directory lock is freed when the last engine handle drops, and a replaced monitor thread can hold one past `shutdown`. Fix to come in its own change, with a test that fails on the old code. Failed once more on 2026-12-21 (Windows, all features, full suite on a loaded machine; its message was not kept), then passed alone and in three full suites. |
| `remote::worker_tests::test_an_at_most_once_handler_waits_for_its_mark` | 2026-12-24, CI (macOS Intel, 1.89), on the suspend-count change | `left: [Dead, Frozen]`: the run was dead-lettered as outcome unknown | Found: a race in the test, not the engine. Its host held every copy's `EffectStarted`, later copies included, so on a slow machine a later copy's lease could lapse while its own mark was held, and once let through, the copy was found running with its start recorded: outcome unknown, correctly dead-lettered. The host now holds only the first copy's mark, and the other order has a test of its own (#77). Closed for 0.7.1. |

### 11.5 What the checks of the compensation walk leave out

- **A compensation failed for good counted as begun, not as stopping the walk** (a fault put into `Run::one_in_flight` on purpose): no test fails, because nothing can be seen. A run with such a compensation is a letter, no step of a letter is dispatched, and the letter's replay makes the failed one wait again.
- **A compensation of a step the run does not count done, kept only when no step in the order is as far along** (the weaker form of the fault): no test fails, because it ties with the step in the order and loses. The stronger form, where it goes first, is caught.
- **Six of the 228 chains of versions are never reached.** They start at the refund of a payment that succeeds after its run was cancelled, written by 0.7.0, 0.7.1 or 0.7.2, compacted or not. Those versions drop such a result, so their run ends with no refund to stop in. The same chains written by this version are reached and checked.

---

## 12. Documentation deliverables

| File | By |
|---|---|
| `README.md` from the template | 0.1 |
| `docs/README.md`, `docs/API.md` (metrics-lib format) | 0.1 draft, 0.2 locked |
| `CHANGELOG.md`, `docs/release/vX.Y.Z.md` | every version |
| `docs/ARCHITECTURE.md` | 0.3 |
| `docs/PIPELINE-FILES.md` (the file format, every key) | 0.4 |
| `docs/SECURITY.md` (threat model, section 9) | 0.6 |
| `docs/PERFORMANCE.md` (method, hardware, results, alternatives) | 0.7 |
| `docs/PLATFORM-NOTES.md` | 0.8 |
| `docs/STABILITY-1.0.md` | 0.9 (draft; 1.0 is out of scope here) |

---

## 13. Version roadmap

Summary; the exit criteria are in [`ROADMAP.md`](./ROADMAP.md). Every version is crash-tested at every step boundary it introduces, fmt and clippy clean on stable and MSRV, and tested locally before it is pushed.

| Version | Name | Delivers |
|---|---|---|
| 0.1.0 | Scaffold and ledger | repository, CI, this plan, API draft; ids; the ledger (codec, epochs, lock, recovery, compaction); crash suite and fuzz target for the ledger |
| 0.2.0 | Design lock and local engine | API approved; the core state machine; ordered and DAG pipelines in code; local and inline runners; emit, on, handlers, outputs, retries, permanent failures, dead letters; dedupe keys; outbox for `Ctx::emit`; crash suite at every step boundary; model test |
| 0.3.0 | Task monitor | leases, heartbeats, progress, checkpoints, sub-tasks; health scans and verdicts; replacement and resume; zombie cap and poison tasks; component heartbeats; the monitoring API with JSON; loom models |
| 0.4.0 | Pipeline files and sagas | the pipeline and deployment file parser; conditions; compensation; cancel; delay; cron triggers and wait-for-cron; pipeline versioning |
| 0.5.0 | Built-in steps and effects | email, notify, DB write, HTTP; effect policies; sealing at rest; tenant quotas; feature complete for single-node |
| 0.6.0 | Remote mode | wire protocol, PSK authentication, net-io transport, remote workers, probes, supervisor, routes, standby engine |
| 0.7.0 | Optimisation and benchmarks | `compare/` harness, baselines, tuning, `docs/PERFORMANCE.md` |
| 0.8.0 | Hardening (alpha) | long fuzz runs, attack tests, chaos, 24 h soak |
| 0.9.0 | Beta | API freeze, audit, 7-day soak, release candidates; stop before 1.0 |

---

## 14. Release routine

As LIBRARY-SPEC-STANDARD section 3. 0.7.1 is the first version published to crates.io (O-1). Per version: finish the roadmap entry; bump the version everywhere; roll the changelog; name the version in the README, in its status line and its release section ("What ships in X.Y.Z", the one before it becoming "What shipped in"); write the release notes; local gate; push to a `feature/` branch and open a pull request; CI green on every platform; squash-merge; tag `vX.Y.Z`; GitHub pre-release with the notes; `cargo publish` from the tagged commit, each publish approved.

---

## 15. Definition of done

As [`DIRECTIVES.md`](./DIRECTIVES.md) section 3.

---

## 16. Gaps in other crates

Raised with each crate; events-io does not edit them.

### task-io

| Id | Gap | API events-io needs | Blocking? |
|---|---|---|---|
| G-T1 | not on crates.io, and portfolio crates depend on published versions only | `task-io` 0.3.0 published (the local pipeline: `Pool`, `register`, `job`, `JobBuilder::key`) | no: events-io ships a small local runner until then (D-007) |
| G-T2 | no way to see running jobs or to repair a worker on outside evidence | `Pool::running() -> Vec<RunningJob { id, handler, worker, started, lease_until }>`; `Pool::abandon(id, reason) -> Result<(), AbandonError>` (fence the job's lease and replace its worker now, as the controller does for a stuck one) | yes, for the task-io runner to replace the local runner |
| G-T3 | the cron parser (`time::cron::Cron`, on task-io's main branch since its PR 44) is crate-private | `task_io::cron::Schedule::parse(&str) -> Result<Schedule, CronError>`; `Schedule::next_after(SystemTime) -> Option<SystemTime>` | no: events-io keeps its own until then, and drops it when this ships |

### event-distro

| Id | Gap | API events-io needs | Blocking? |
|---|---|---|---|
| G-E1 | a placeholder: not published, no implementation, edition 2021, package name differs from the repository's (`event-io`) | a topic matcher: `Pattern::parse(&str) -> Result<Pattern, PatternError>`, `Pattern::matches(&self, topic: &str) -> bool`, ideally a trie `Router<T>` returning every match for a topic | no: events-io has its own matcher (about 150 lines) and will switch if one ships |

### wal-db

| Id | Gap | API events-io needs | Blocking? |
|---|---|---|---|
| G-W1 | no outage seam: dependents cannot crash-test through the real `FileStore` and `SegmentedStore` (outage's own case patches wal-db with a 74-line diff to do it) | under `cfg(outage)`, route `std::fs` through `outage::fs`, as in `outage/cases/wal-db/seam-1.6.1.diff`, refreshed for 1.7 | closed in wal-db 1.8.0 (`--cfg outage`); since events-io 0.2.0 both crash suites run on the real `SegmentedStore` through `Engine::open` and `Ledger::open_dir` (D-031) |
| G-W2 | nothing stops two processes opening one log, which corrupts it | an exclusive lock at open, for example `WalConfig::with_lock(true)` returning `WalError::Locked` | closed in wal-db 1.8.0 (`WalConfig::with_lock`); events-io turns it on for its log directory as well as its own lock (D-031) |
| G-W3 | `MemStore` cannot drop a prefix: `truncate_before` keeps every byte, so a log over it grows for as long as it runs, compaction or not | `MemStore::truncate_before` that frees the bytes below the cut and keeps offsets, as `SegmentedStore` does by whole segments | not blocking: since 0.7.0 a memory engine uses events-io's own `ledger::mem::MemLog`, which does this. `Builder::ledger_store(MemStore::new())` still keeps every record, and its docs say so |

### mod-events

| Id | Gap | Note |
|---|---|---|
| G-M1 | depends on `parking_lot`, a third-party runtime crate | events-io does not use mod-events for that reason. Not blocking. |

---

## 17. Open decisions

| Id | Question | Proposed answer |
|---|---|---|
| O-1 | crates.io name and first publish | **decided 2026-12-24:** the name `events-io`, free on crates.io; first published with 0.7.1, from the release commit once its CI is green on every platform. Public repository since 2026-12-14 |
| O-2 | Default features | `[]` (durable single-node engine with local handlers); WASP turns on `email`, `http`, `seal` |
| O-3 | Replicated ledger for cluster mode | after 1.0, over raft-io, behind `WalStore`; the standby engine covers failover before then |
| O-4 | Whether the task-io runner becomes the default local runner | yes, once G-T1 and G-T2 are closed and the task-io runner passes every suite |
| O-5 | Name of the deployment-file section for remote routes (`service`) | as written |
| O-6 | R2, the Linux machine for published numbers | to be named; 0.7.0's exit needs it |
| O-7 | A readable event log that a subscriber can read again from an offset | **decided 2026-12-21: yes**, built in 0.8.0; the design note (retention, offsets per subscriber, compaction, beside the ledger) is written in 0.7.0 |

---

## 18. Decision log

| Id | Date | Decision | Reason |
|---|---|---|---|
| D-001 | 2026-12-12 | Template as the portfolio: edition 2024, `Apache-2.0 OR MIT`, `dev/` committed, `.dev/` ignored, no committed lockfile, `#![forbid(unsafe_code)]` | portfolio consistency |
| D-002 | 2026-12-12 | events-io is the pipeline and orchestration layer: ledger, core state machine, task monitor, pipelines, sagas, built-in steps, remote mode, monitoring. It reuses wal-db, crypt-io, net-io, smtp-net, http-net, tls-net and (when published) task-io | the plan in the strategy notes: build on what exists |
| D-003 | 2026-12-12 | MSRV 1.89, not 1.85, for `std::fs::File::try_lock` (the ledger's single-writer lock) | two engines on one ledger destroy it; 1.89 gives an OS lock with no unsafe code and no FFI; every dependency supports 1.89 |
| D-004 | 2026-12-12 | No unsafe code in events-io | nothing it does needs an OS call that std and its dependencies lack |
| D-005 | 2026-12-12 | Fail-stop on a failed sync, and strict open: a corrupt record in the middle of the ledger stops the open | wal-db's own rule after a failed sync; cutting acknowledged entries silently would break NFR-1 |
| D-006 | 2026-12-12 | Compaction writes a snapshot into the log and then cuts the head, instead of a separate snapshot file | no rename and no directory sync, which Windows cannot do from std; recovery stays one replay |
| D-007 | 2026-12-12 | Local execution goes through a `Runner` seam. events-io ships a small fixed local runner now; the task-io runner replaces it as the default when task-io is published with G-T2 | task-io is unpublished, and the standard forbids path dependencies; a fixed pool is not a duplicate of task-io's controller, and the seam keeps the switch cheap |
| D-008 | 2026-12-12 | No dependency on mod-events (third-party `parking_lot`) or event-distro (unpublished). events-io has its own trigger matcher | the dependency rules; the matcher is small; switch if event-distro ships one |
| D-009 | 2026-12-12 | `TaskStarted` is appended without waiting for durability | after a crash the step is ready again and is dispatched with a token from a new epoch, so the old attempt is fenced; waiting would add a flush to every dispatch for nothing |
| D-010 | 2026-12-12 | The core is sharded by run id; each shard has a short lock around decide, append and apply; heartbeats are lock-free atomics | appends must be ordered with state changes per run, which a lock gives cheaply; the durable path is bound by flushes anyway; heartbeats are the hottest path and need no lock |
| D-011 | 2026-12-12 | Delivery is at least once; effects are once per idempotency key where the target honours it; email is stated honestly as at least once or at most once by policy, `at_least_once` by default. The email step sets the message's `Message-ID` from the step's idempotency key, so a resend carries the same `Message-ID` | exactly once cannot be promised for effects outside the ledger. For a reset or confirmation mail a rare duplicate is better than a lost message; most mail clients, Gmail among them, collapse messages with the same `Message-ID`, so the duplicate usually never shows |
| D-012 | 2026-12-12 | The HTTP step uses http-net's client codec over std TCP with tls-net; it moves to fetch-net when that exists | there is no first-party HTTP client yet |
| D-013 | 2026-12-12 | Pipeline files are a strict subset of TOML, parsed by events-io | config-lib and noml pull third-party crates; a familiar format with a small fuzzed parser beats a new syntax |
| D-014 | 2026-12-12 | No secrets in pipeline or deployment files: keys and credentials come from the application (environment, key store) through the builder | files get committed and copied |
| D-015 | 2026-12-12 | A worker replacement is not a retry attempt; it counts toward `max_replacements` | the step did not fail; a frozen worker should not use up the step's retries, but a task that breaks every worker must stop |
| D-016 | 2026-12-12 | Remote links authenticate with a pre-shared key per service (HKDF session keys, ChaCha20-Poly1305 frames); TLS is optional underneath | no certificate infrastructure needed for a first deployment; crypt-io provides every primitive; TLS stays available |
| D-017 | 2026-12-12 | The ledger has one committer thread: callers submit encoded entries and wait on a ticket; the committer writes all pending entries as one record and syncs it before writing the next | wal-db's strict open is exact only if no record is written before the one before it is durable; concurrent `append_and_sync` calls would let a torn record sit before an intact one after a crash and make a clean crash look like damage. One thread still gives group commit |
| D-018 | 2026-12-12 | Compaction restates live state as ordinary entries between `SnapshotBegin` and `SnapshotEnd`, and recovery replays from the last complete snapshot's `SnapshotBegin`, skipping what is before it | no second set of entry types to keep in step with the first; a crash after `SnapshotEnd` and before the head is cut recovers the same state as one after; apply is idempotent and ignores entries for unknown runs, so an incomplete snapshot replayed in full is harmless |
| D-019 | 2026-12-12 | The 0.2.0 design lock is approved (`docs/API.md`) with three changes: step settings form a `Policy` settable per engine, per pipeline and per step (most specific wins); `Monitor::watch` pushes changes as they happen and never polls; the guarantee is stated next to Tier 1 | steps in one engine differ (a transcode and an email need different timeouts); fire on touch applies to monitoring too; the guarantee is the reason to use the crate. The guarantee says effects run once per key where the target honours it, not unconditionally, because email cannot (D-011) |
| D-020 | 2026-12-12 | `Engine::memory()` returns `Result<Engine, OpenError>` | it starts the committer and worker threads, and starting a thread can fail; a panic there would be worse than a `?` |
| D-021 | 2026-12-12 | `on` and `handler` take `F: Fn(&mut Ctx) -> Result<(), StepError> + Send + Sync + 'static`, not `H: Handler` | Rust infers a closure's argument types only from an `Fn` bound; with a trait of our own every closure would need `\|ctx: &mut Ctx\|`, which breaks the one-line Tier 1 form |
| D-022 | 2026-12-12 | Step timeouts (`Step::timeout`, `Policy::timeout`) and `Builder::retention` move from 0.2.0 to 0.3.0 | a timeout needs the task monitor to act on it (fence and replace), and retention trims the finished-run history that the monitor's run detail introduces; shipping either without its mechanism would be a setting that does nothing |
| D-023 | 2026-12-12 | A ledger `submit` is one unit, always written in one record: after a crash all of its entries are there or none is. A unit too large for one record is refused with `TooLarge` | the 0.1 committer split a batch between records at any entry, so an emit's event could survive without its runs, or a completion without its follow-ups; the engine's atomicity rests on this rule. Found while designing 0.2; covered by the ledger crash suite's unit checks |
| D-024 | 2026-12-12 | Apply is pure state; acting (dispatch, retry timers, follow-ups, compaction) happens only after the change is durable. With workers, one acknowledger thread waits for durability and acts, so a worker takes its next task at once; inline, the caller waits and acts | the state after a restart must never depend on an act that happened for a change that was lost. Every act is derived again from the recovered state at open, so an act lost at shutdown or in a crash is redone. Moving the wait off the workers took the 3-step durable pipeline (B-8) from 825 runs/s to between 6,000 and 10,000 runs/s across runs on R1 |
| D-025 | 2026-12-12 | Dedupe keys are restated in a snapshot by a `DedupeKept` entry (tag 22: key, event, time, runs); a restated run's event is written without its key | a key must answer with its first runs after a compaction drops the event that set it; writing the key twice would register it under a run list of one |
| D-026 | 2026-12-12 | A snapshot restates each run as one unit. Only the last failure of each step keeps its reason, and an acknowledged follow-up keeps no body. A run too large for one record stops the compaction | `RunStarted` resets a known run, so a restatement cut short by a crash, in a snapshot that never completes and is replayed over the history, would lose what the run had done; one unit is all there or not at all. The trimming keeps a run's unit near its live size, and an incomplete snapshot is harmless |
| D-027 | 2026-12-12 | The registry keeps pipelines in the order they were first defined, restates them in that order, and rebuilds the trigger index in that order on every definition | the order of an emit's runs then stays the same after a redefinition, a compaction and a restart; the model test found it changing (hash order) after a compaction |
| D-028 | 2026-12-12 | loom models run under `--cfg events_io_loom`, not `--cfg loom` | `--cfg loom` reaches every crate in the build, and wal-db hides its segmented store under it, so events-io would not compile |
| D-029 | 2026-12-12 | 0.2.0 measures with plain timing loops (`benches/engine.rs`, B-0 device flush, B-1 to B-4, B-8, R-1); criterion, baselines and the comparison harness stay with 0.7.0 | the 0.2 numbers are a first look at where the engine stands against 10.1, not a baseline to gate on; no third-party dependency is added for them |
| D-030 | 2026-12-12 | `DeadLetter` carries the failed step, its attempt count and the last reason; the history of every attempt comes with the monitor's run detail in 0.3.0 | a snapshot keeps only each step's last reason (D-026), so a full history from the dead-letter list would be true only until the next compaction |
| D-031 | 2026-12-12 | events-io 0.2.0 requires wal-db 1.8. The ledger opens its log with `with_lock(true)` inside its own directory lock, and maps `WalError::Locked` to `OpenError::Locked`. Both crash suites open the real directory ledger, wal-db's `SegmentedStore` on outage's simulated disk, and the stand-in store over `outage::fs` is removed. The suites use the disk model of the code path built: strict on Unix, ordered names on Windows (or `--cfg windows_path`), as wal-db's own suite does. The failed-sync tests count the workload's syncs, fail syncs spread over all of them, and arm the failure for the workload only | 1.8 fixes a Windows durability bug in `truncate_before`, which compaction calls, and a strict-open refusal after a torn cross-segment append; testing through the real store is what finds bugs of that kind, and the stand-in could not. Windows cannot flush a directory, so the strict model there would test a platform that does not exist. A failed sync armed across the checks fired in a checker's committer thread on Windows CI, where fewer syncs happen, and failed the run for the wrong reason |
| D-032 | 2026-12-12 | In the engine's failed-sync crash test, an injected failure can land on a handler's own effect sync, not only the ledger's. The effect target then removes the file and reports the failure, and the suite's policy allows three attempts, so the engine retries the step as it would any handler failure. A sync point a run does not reach is skipped, since the engine's sync count varies with thread timing (the dispatch record is not waited for, D-009) | CI found a crash state where `job.flaky` (which fails its first attempt by design) had its second attempt's effect sync failed, used its last attempt and went to the dead-letter queue, correctly; the check expected its effect. Reproduced locally at sync 65 of 85. Not a durability bug: no acknowledged entry was lost. A second finding, from the same sweep on Linux: the workload ends by executing one task directly, which reports nothing, and then acknowledged every completion its handlers had logged; when that completion's ledger sync failed, the test claimed a completion that was never durable, and recovery rightly ran the step again (reproduced deterministically by failing that sync). The workload now acknowledges only while the ledger has not failed, as `run_until_idle` already reports. With both fixes, failing each of the workload's syncs in turn passes on Windows and Linux |
| D-033 | 2026-12-12 | Completed runs move to an in-memory history per shard, stripped of payload, outputs and outbox bodies, bounded by `Builder::history` (default 10,000 runs) and by `retention` (default 7 days). Compaction restates the history; open rebuilds it | `Monitor::run` must show a finished run's attempts and verdicts after a compaction and a restart, which reading old log segments cannot promise once the head is cut. Stripping keeps a kept run to a few hundred bytes; the count bound keeps memory bounded when runs are many and short (NFR-5) |
| D-034 | 2026-12-12 | `Misbehaving` is judged from evidence across workers: when a step completes, each other worker that failed an attempt of it is marked; at 3 marks the worker is retired and replaced at once. No `TaskFenced` is recorded, since the worker holds no task of that step at that moment. Local threads get no quarantine period; validation of outputs arrives with the built-in steps (0.5.0), and checkpoint sequences are assigned by the engine, so they cannot go backwards | a local thread is cheap to replace and has no state worth keeping, so a quarantine would only hold a thread that will not be trusted again. Remote quarantine comes with remote workers (0.6.0) |
| D-035 | 2026-12-12 | `Lost` is judged by the health check: a step the ledger says runs under a token that no worker slot holds and no queue holds, seen in two checks in a row | a task is briefly in neither place while it passes from the queue to a slot; two checks `health_every` apart rule that out without a lock across the queue and every slot |
| D-036 | 2026-12-12 | A poison task (verdicts in the step's attempt series past `max_replacements`), or a verdict while abandoned threads are at `zombie_cap`, records `TaskFenced`, the step's permanent failure and the run's dead letter in one unit, with every verdict in the reason. `max_replacements(n)` allows n replacements; the verdict after them dead-letters | one unit means a crash cannot leave the step fenced but neither dispatched nor dead-lettered. This is the plan's "fail its tasks with `StepError::permanent`", recorded directly. A replay starts a new attempt series and a new allowance |
| D-037 | 2026-12-12 | The `Runner` seam (`docs/API.md` Tier 3) moves from 0.3.0 to 0.6.0 | its `probe` and `retire` exist for remote workers; until then the only runner is the local one, and freezing the trait before a second implementation exists would freeze guesses |
| D-038 | 2026-12-12 | No timer heap in the monitor: it scans the worker slots (one per worker thread) and sleeps until the earliest deadline among them, or without a timeout when none holds a task. Its wake-up is one atomic holding the planned wake time; a worker taking a task pokes the monitor only if its deadline is earlier. Retry timers stay on the 0.2.0 timer thread; delays and cron arrive in 0.4.0 | the tasks in hand are bounded by the worker count, so a scan is a few dozen atomic loads, and a heap would need a lock on every take. The atomic keeps a steady stream of tasks free of wake-ups; the loom model `loom_a_task_taken_during_a_scan_wakes_the_monitor` checks no wake-up is lost |
| D-039 | 2026-12-12 | A sub-task's first record wins, from any token, while its step is not done; a later record returns the first output. A task that no longer holds its step (fenced while queued, or its run discarded) is dropped without running its handler, and does not start a sub-task; a task whose run went to the dead-letter queue while it waited records a failure without running | a fenced worker still inside `f` and its replacement can both finish the same sub-task, and refusing the second record would fail a step that did its work. The model test found the other two: a fenced task that was still queued ran its handler and ran a sub-task a second time, and a queued task of a run that had just been dead-lettered left a state that replay did not rebuild |
| D-040 | 2026-12-12 | The monitor's watchdog runs when a worker takes a task and when a snapshot is taken, not on a timer of its own. It restarts the monitor if its thread ended, or if it has not marked its loop for twice `health_every` while it should have; a generation counter makes an old monitor thread exit if it ever wakes | a timer thread for the watchdog would need a watchdog itself; work arriving and someone looking are exactly when a dead monitor matters, and an idle engine still makes no wake-ups |
| D-041 | 2026-12-12 | Pipeline spec format 2 adds each step's resolved monitor settings (`timeout`, `heartbeat_timeout`, `stall_timeout`, `max_replacements`). Format 1 (0.2.0) still decodes, with the defaults | a run must keep the settings of the version it started on, as it keeps its steps; a ledger written by 0.2.0 must open in 0.3.0 |
| D-042 | 2026-12-12 | A local worker's verdict is given at its deadline, from its slot, with no probe: no heartbeat for the heartbeat timeout is `Frozen` at once. `probe_timeout` arrives with remote workers (0.6.0) | reading a local thread's slot is the probe: it cannot fail to answer. R-2's bound (`heartbeat_timeout` + `probe_timeout`) holds with room to spare |
| D-043 | 2026-12-12 | The inline runner has no monitor: `run_until_idle` runs steps on the caller's thread, and nothing fences them | inline mode is for tests, which want determinism; a handler that hangs there hangs the test, where it is seen at once |
| D-044 | 2026-12-12 | A fence dispatches the step again without waiting for `TaskFenced` to be durable (a poison task's dead letter still waits, then acts): at once when everything the step rests on is durable, its own last checkpoint or sub-task output included (D-089). R-2's replacement time went from one flush (p50 1.5 ms on R1's USB SSD, outliers to 50 ms) to p50 about 45 us | the reasoning of D-009: the new attempt's `TaskStarted`, and everything it records after, come after `TaskFenced` in the ledger, so none of it is durable unless the fence is; after a crash the step was running and is made ready again with a token from the new epoch, either way. A crash before the fence is durable loses only that verdict's record, so the step's replacement count can be one lower after a crash; the crash suite runs a fence in its workload. What the new attempt reads, its checkpoint and sub-task outputs, is not covered by that reasoning: it waits for the disk, D-089 |
| D-045 | 2026-12-15 | A pipeline file says `attempts = 5`, not `retries = 5`, and `backoff = "1s..10m"`; together they are one retry setting, as `Retry::attempts(n).backoff(min, max)` | `retries = 5` reads as six attempts; the file uses the builder's word for the builder's number |
| D-046 | 2026-12-15 | A pipeline file has no `version` key; the engine numbers versions when a definition changes (FR-11) | a version written by hand either repeats what the engine knows or disagrees with it, and nothing could act on the disagreement |
| D-047 | 2026-12-15 | `Engine::load` checks every pipeline in a file before it defines any, so a file with one mistake defines nothing; `after` and `on` take a string or an array of strings; a file may hold `[node]` next to its pipelines | a half-loaded file is a state nobody wrote; one string for one name is the common case |
| D-048 | 2026-12-15 | A step's condition is checked on a worker, just before its handler would run, and a false one records `StepSkipped` as a unit of its own (with `RunFinished` when it was the last step), not in the unit that made the step ready. A named predicate (`Engine::condition`) that is not registered parks the step, as a missing handler does; one that panics is a temporary failure of its step. A skipped step has no output and satisfies the steps after it | a predicate is application code: run under the shard lock, it would hold every run of the shard while it runs. Ready but not yet checked is a state recovery already handles: the step is dispatched and checked again |
| D-049 | 2026-12-17 | Compensation runs as steps of its own: each step with `compensate` gets a compensation step after the pipeline's steps, derived from the spec (not encoded), with no dependencies, the step's retry policy and monitor settings, the step's output as input and the step's idempotency key. `Compensating` marks the run as ending; from then on no step of the pipeline runs forward, and one compensation at a time is made ready, in the reverse of the order the steps completed, once no step of the pipeline is still running. `Compensating` records the end the run takes (`Compensated` or `Cancelled`) and the reason, and `CompensationDone` its time: neither entry was written before 0.4.0, so their layout changed without a new tag. The run ends once every compensation has run and its follow-ups are sent. A step that fails for good with no completed step to compensate still dead-letters its run, where FR-21 says it ends `Failed`. A compensation cannot send follow-up events | as steps, compensations get leases, heartbeats, checkpoints, fences, retries and recovery from the code every step already runs through, instead of a second state machine beside it. One at a time in completion order is what FR-21 asks; waiting for steps in flight means what they complete is undone too. A run with a pending follow-up cannot go to the history (which drops follow-up bodies), hence the ending state. The dead-letter queue is how 0.2.0 and 0.3.0 report a failed run, and replay needs it there. A follow-up from a compensation would need an outbox on `CompensationDone`; no use for one is known |
| D-050 | 2026-12-17 | `Engine::cancel` records `RunFinished { Cancelled }` at once when there is nothing to compensate and no follow-up pending, and `Compensating { Cancelled }` otherwise. Steps in flight are fenced by the cancel itself: their state no longer holds their token, so their results, checkpoints and sub-tasks are refused; no `TaskFenced` is recorded and the worker thread is not interrupted. Cancelling a run that is already ending changes nothing; a finished or dead-lettered run is refused (`CancelError::Finished`) | a verdict records why the monitor took a task from a worker, and a cancel is not that. A handler that never checkpoints runs on until it returns, then its result is dropped, as for any fenced task. A run that is compensating after a failure has already stopped running forward; cancelling it could only stop its compensation, which would leave completed steps undone |
| D-051 | 2026-12-17 | A `delay` or `wait_cron` step is a timer step: it runs no handler, has no output, and takes no condition, handler or compensation. When it is dispatched it records `TaskStarted` and, the first time, its deadline as the step's checkpoint (eight bytes), in one unit; the deadline is measured from when the step became ready. The timer is armed once that record is durable. A restart re-arms the timer for the recorded deadline, not a new one; if the engine stopped before the record was durable, the wait starts again when the step is dispatched after the restart. When the deadline passes the timer thread records `StepCompleted` (and `RunFinished` if it was the last step). The monitor does not watch a timer step, and an ending run stops waiting: cancelling a run that only waits ends it at once | no new entry kind: the checkpoint already survives restarts and compactions with the step. A delay measured from the restart would let a crash loop postpone it for ever |
| D-052 | 2026-12-17 | Cron triggers. The parser is events-io's own (G-T3): five fields, UTC, to the minute, with the Vixie rule that a day matches either day field when both are restricted (neither starts with `*`). The next-tick search looks one Gregorian cycle ahead (400 years, 146,097 days, a whole number of weeks), not T-12's four years: the calendar repeats over the cycle, so an expression that fires has a tick in every window that long, while two ticks can be decades apart (12 March on a Sunday: 2034, then 2045; the 29th of February on a Sunday: 2088, then 2128). The search jumps to the next allowed month, day of month, hour or minute, so a cycle costs a few thousand steps at most, and finding the last tick in a window is a binary search. A pipeline that gains a cron trigger records `CronTick` at its definition time, and each tick records `CronTick` in the unit that starts its run; a snapshot restates the last one per pipeline. A tick due starts one run, for the latest tick not yet recorded however many passed, both at runtime and at start (`catch_up = "one"`); `"none"` also skips every tick before the engine opened. The run's event has the topic `cron` and the tick's time in milliseconds as decimal digits; it starts only that pipeline, and the in-flight limit does not apply to it | recording the definition time keeps a restart from running ticks from before the pipeline existed. One run for many missed ticks is FR-4's rule, and the same rule after a long pause (a suspended machine) keeps a burst of runs from starting at once. The event is not a subscription: an emit on `cron` starts no cron pipeline |
| D-053 | 2026-12-18 | An at-most-once step records `EffectStarted` under the shard lock, only while the attempt holds the step, and its handler runs once that record is durable. The mark is checked when the step would be dispatched, not when it is applied: a marked step that is ready again (after a restart, or a fence) is never dispatched; its run records `StepFailed` and `RunFinished { EffectUnknown }` in one unit and goes to the dead-letter queue at once. A compaction restates the mark after the step's failures. A recorded result (`StepFailed`, `StepCompleted`) and an operator replay clear it, so a reported failure is retried and a replay runs the step again. Applying `EffectStarted` checks only that the step is not settled, not its token: the entry is written only by the holder, and a compaction may since have restated the step as not running. The model test found that case (a mark after a compaction) | one place decides, and it is the place every path back to running goes through: restart recovery, fences and the monitor all make a step ready and dispatch it. Checking the token at apply would drop a real mark after a compaction and run the effect twice |
| D-054 | 2026-12-18 | An `EffectUnknown` run is dead-lettered at once, with no compensation, and its dead letter says so (`DeadLetterKind`, new). A panic in an at-most-once handler, and `StepError::unknown` (new), end it the same way; in an at-least-once step both are retries. Compensations are always at least once. A timer step takes no effect policy | compensating means acting on a guess about whether the effect happened, which is the decision FR-27 leaves to an operator. A panic may come after the effect. Compensations undo, and an undo that does not run is worse than one that runs twice; their targets get the step's key |
| D-055 | 2026-12-18 | Spec format 4 adds one byte per forward step, the effect policy; formats 1 to 3 decode as at least once, and a decoded timer step that claims at most once is refused | as D-041: a run keeps the policy of the version it started on, and older ledgers open |
| D-056 | 2026-12-18 | Built-in steps are reserved handler names, not a kind byte in the spec (PLAN-0.5 D-d becomes D-j): `Step::db_write` resolves to the handler `@db_write`, a name `name_ok` refuses, so no application can register it, and `Builder::database` registers it when the engine opens. Decoding a spec accepts the reserved names. Defining a built-in step without its seam is refused (`DefineError::NotConfigured`), where a missing handler parks its step; a compensation cannot name a built-in. The `Write` value has a format of its own (a format byte, the operation, then the table, the row key and the bytes with their lengths), with limits checked before allocation; the row bytes are capped at 62 KiB so the largest write fits a step's 64 KiB output | the built-in then runs through the one path every step has (leases, retries, effect policies, fences, the monitor, the context), with no second dispatcher and no spec format change. A seam is configured in code at open; a step that could never run should be refused when it is defined, not wait for a handler that cannot arrive |
| D-057 | 2026-12-18 | The notify step has two targets, set on the builder: the application's `Notifier`, called with the step's key, or a topic of the engine (`notify_topic`), where the step emits the encoded notification through its outbox. The later setting wins. The topic is checked at open (`OpenError::InvalidConfig`, new). FR-29's `TopicNotifier` is that builder setting, not a `Notifier`: a `Notifier` is called outside the step's context, where the outbox is not reachable | the outbox makes the topic target exactly once with no outside party, which a `Notifier` could not be without its own idempotency. A builder setting that cannot work should stop the open, not fail every step later |
| D-058 | 2026-12-18 | The ids sent to third parties (the email `Message-ID` now, the HTTP `Idempotency-Key` next) are keyed BLAKE3 (crypt-io `mac::blake3_keyed`) under a wire key the application supplies (`Builder::wire_key`, 32 bytes, held in `Zeroizing`), over the label `events-io/wire-id/v1`, then the idempotency key's text and the destination (lowercased), each after a 4-byte big-endian length; the id is the 64 hex digits. For email the destination is the `Message-ID` domain given to `Builder::smtp`. A step that sends one is refused at definition without the key; the key is never read from a pipeline file and never generated. A golden test pins one key, idempotency key and destination to their id, checked against BLAKE3 written from its specification. Changing the key changes the ids of runs in flight, so their retries may duplicate at targets that honour the id: an operator step, done with no runs in flight | D-i: the raw key holds the run id, and a plain hash of it could be matched by anyone who sees runs; a key separate from the seal keys stays fixed across seal-key rotation, so in-flight ids do not change; failing closed beats sending raw keys by default |
| D-059 | 2026-12-19 | The HTTP step's outcomes: a 2xx completes it with the body as output, up to the configured cap (at most `MAX_OUTPUT`), and a larger body fails it for good; 408, 425, 429 and 503 retry, after `Retry-After` in seconds (at most an hour); any other 5xx, and a connection lost after the first byte of the request went out, are unknown outcomes (`StepError::unknown`): at least once resends with the same `Idempotency-Key`, at most once dead-letters as `EffectUnknown`; failing to resolve, connect or finish the handshake retries; 3xx (no redirects) and the other 4xx fail for good. One request per connection, with `connection: close`. The plan had every 5xx retry | a 500 or 502 may come after the server applied the request, so it is the same case as a lost reply, and the effect policy is what decides it; the four retried statuses say the server did not act. Pooling would save a handshake per request but adds a stale-connection case in which a request is sent into a half-closed socket, which is a needless unknown outcome; a step's request is rare next to its handshake budget. A body past the cap is not read further |
| D-060 | 2026-12-19 | The destination check is set through `HttpConfig::egress` (default `StandardEgress`), not a separate `Builder::egress_policy`, and an HTTP step is refused at definition without `Builder::security_sink`. The host is resolved once on a helper thread under the request's deadline, the policy picks one of the addresses, and the connection goes to that address; the TLS name is still the URL's host. A refusal is permanent and is reported to the sink and as `MonitorEvent::SecurityRefusal`. `SecurityLog` is a bounded in-memory sink for applications with nothing else yet. A URL host whose last label is all digits must be a dotted-quad address (`0x7f.1`, `127.1` and the like are refused at definition) | the policy is part of how requests are sent, with the timeout and trust anchors, so it lives with them; failing closed on the sink means a refusal is never only a local record (PLAN-0.5 D-h); resolving once closes DNS rebinding; resolvers read short and hex IPv4 forms in ways that differ, and no top-level domain is numeric |
| D-061 | 2026-12-19 | Credentials never go in a definition: `authorization`, `cookie` and `proxy-*` headers are refused in `Http` (and so in pipeline files), since a definition is stored in the ledger and shown in specs. They come from `HttpConfig::credential(host, name, value)`, are held in `Zeroizing`, are added only to requests whose URL host matches, and only over `https` (a plain `http` request that would carry one fails for good). `Debug` shows hosts only | the ledger and pipeline files are not secret stores; a credential bound to a host cannot leak to another destination a definition names; plaintext would put it on the wire in clear |
| D-062 | 2026-12-19 | Sealing happens at the ledger codec: an entry kind with payload fields (`EventAccepted`, `Checkpoint`, `SubtaskDone`, `StepCompleted`, `DedupeKept`) takes a sealed flag, written as bit 0x80 of its tag, and its payload fields become envelopes; any other tag with the bit is refused. Whether an entry is sealed is decided when it is written, from the pipeline's latest definition: a run's entries by its pipeline, an event when any pipeline it starts is sealed or it is a follow-up of a sealed run, and a dedupe key restated by a compaction while any pipeline is sealed. So a pipeline sealed later has its runs sealed by the next compaction, and an unsealed one has them in plaintext. Covered beyond the plan's list: header values and dedupe keys (PLAN-0.5 D-e) and outbox keys. Names, times, counts and failure reasons stay plain. The record format stays 1: a record with no sealed entry is what 0.4 writes, and 0.4 refuses one with a sealed entry as corrupt, never reading it | one place seals and opens, so no path can write a payload field around it; deciding at write time makes compaction the path for sealing, rotation and unsealing alike, with nothing to migrate |
| D-063 | 2026-12-19 | The associated data adds two items to the plan's list: the field's index in its list (a header value, an outbox item) and the sub-task name, each length-prefixed after a domain string and the envelope version. Nonces come from mod-rand's OS source (`tier3`), which crypt-io uses internally but does not export; the cipher, key schedule and wiping are crypt-io's. Replay opens a record by re-encoding its sealed entries in plaintext and decoding that with the ordinary decoder, so one decoder handles every entry; the pass that finds the epoch and the snapshot never opens anything, and needs no key | without the index, two header values or two outbox items of one entry could be swapped and still open; without the name, two sub-task outputs of one step could. One decoder keeps the fuzzed path the only path |
| D-064 | 2026-12-19 | The plan's `DefineError::SealedWithoutKey` becomes `DefineError::Sealing { pipeline, reason }`, which also covers redefining a sealed pipeline unsealed. `Engine::unseal(pipeline)` takes the pipeline as it is to be defined (unsealed), redefines it and compacts. Opening needs every key a live entry names: `OpenError::UnknownSealKey { id }`; a field that does not open under its key is `OpenError::Corrupt`; a seal key id given twice, or a sealed pipeline in the ledger and no key, is `OpenError::InvalidConfig`. A field that cannot be sealed (the random source failed) fails the write with `LedgerError::Io` ("seal an entry"), never a plaintext write | one variant for both refusals, each with a reason that says what to do; unseal is a deliberate act that ends with nothing of the pipeline sealed |
| D-065 | 2026-12-19 | Per-tenant quotas count live runs per `tenant` header in a mutex-guarded map, a leaf lock, with entries removed at zero, rebuilt from the live runs on open. An event without the header, or with an empty one, counts in the bucket `NO_TENANT` (the empty name), whose limit is the default unless `tenant_quota_for(NO_TENANT, n)` sets one. Only an application's emit is checked and can be refused, with `max_in_flight`, before the ledger write; follow-ups, cron ticks and dead-letter replays are counted under their own event's tenant but never refused, as `max_in_flight` treats them. The plan's "`EmitError::Busy` names the tenant" becomes a variant of its own, `EmitError::TenantBusy { tenant, limit }`, so `Busy { limit }` keeps its shape. With quotas on, a tenant header over 128 bytes is refused; `tenant_quota_for` with a name over 128 bytes or given twice fails `build` | a follow-up refused by a quota could not be retried by anyone, which would wedge its run; one map behind one lock is cheap at emit rates (B-15: about 40 ns an emit) and needs no new lock-free protocol, so no new loom model; a separate variant keeps every existing match on `Busy` correct |
| D-066 | 2026-12-20 | The link (PLAN-0.6 section 2, W-36). A peer (a worker, an emitter) reaches the core only through `ToCore`, one method per message of the remote protocol: emit, hold, effect started, checkpoint, sub-task recorded and done, complete, compensated, fail, skip, a monitor event, and the peer's clock. The core hands out tasks only through `ToPeer`. The core implements `ToCore` itself, and the local runner's queue implements `ToPeer`, so a single node is a cluster of one over an in-process link where every call is a function call. Typed methods, not one message enum with a reply enum, so no reply can be of the wrong kind; the network link (0.6.0 items 4 and 5) encodes each method as a request and its reply. Tasks still carry their resolved handler in process; the wire form names it | the path a remote worker takes is then the path every local step takes, as W-36 asks; measured against 0.5.0, nine rounds alternating and pinned: B-3 and B-4 within the spread and inside the 3% budget (completion +0.1%, emit and dispatch 2% faster at the median) |
| D-067 | 2026-12-20 | The `EIO/1` wire format (PLAN-0.6 sections 3 and 4). A frame is a 4-byte big-endian length, then the body. A length of zero or over the cap is refused from the header alone, before any body is read. The cap is 24 MiB, the largest task with every field at its limit (about 23.4 MiB), and a host may set it lower. The hello carries a role byte as well as the version, key id and public key, and is decoded only at its exact size. One message per link call, plus welcome, serve, probe, cancel, not-owner and bye. Messages are tagged, use the ledger codec's bounded reader (shortest-form integers, every count checked against the bytes left) and are canonical: whatever decodes encodes back to the same bytes. A task carries the event's payload and the earlier steps' outputs but not its input, which is one of them as the definition says. A failure's kind is a closed set (retry, retry after a delay, permanent, unknown), so no message can carry a delay with a permanent failure. Sealing (item 3) wraps the message bytes; the format is not frozen until 0.6.0 ships | fuzzed by `wire_decode` and `hello`, both seeded from one of every message; a protocol reference for other implementations is written once sealing and the session rules settle (item 8) |
| D-068 | 2026-12-20 | The secure channel, keys and the door (PLAN-0.6 section 4, approval points 4 and 6). The handshake is crypt-io's `kex::Handshake`, with the context `EIO/1`, the key id and the role, so keys for one never open frames of another. A frame is sealed with AES-256-GCM-SIV under that direction's key. The nonce is the direction's frame counter, kept by both sides and never sent: a frame that is replayed, reordered, dropped, cut or moved from another connection does not open. That is the plan's counter check, folded into the open, so there is no separate counter-out-of-order refusal. The length header is the associated data. A side stops sealing after 2^32 frames or 24 hours and the link is made again. Frame keys exist only in memory, for one connection. `PeerKey::new(name, id, &secret).rights(..)` on the engine (with `serve_only` to limit serving to named handlers) and `RemoteKey::new(id, &secret)` in a connected process, as section 1 shows. Every message from a link is checked against its key, and messages only the engine sends are refused whatever the key's rights. The door is bouncer-io as net-io's `Gate`. A session closes a refused link with one of four kill reasons (handshake, malformed, rights, lease), and the door counts each as a strike: by default 5 in 10 minutes ban the source, enforced. **(changes the 0.5 API)** `SecuritySignal::run` becomes `Option<RunId>` (`None` for a link), and the signal gains `key_id` and `key_name`. A refused link puts its address in `host`, `port` and `addr`. Signal ids 2 to 10 are link refusals. The monitor gets `MonitorEvent::LinkRefusal`. `SecuritySink` and `SecurityLog` are exported with `remote` as well as `http` | R-6, nine rounds pinned, seal and open per frame, medians. 256 B: AES-256-GCM-SIV 973 ns, ChaCha20-Poly1305 with a random nonce 2,222 ns. 4 KiB: 6,707 against 7,209 ns. 64 KiB: 96,194 against 87,776 ns, ChaCha20 9% faster. The link's frames are mostly small control messages, where drawing the random nonce dominates, so AES-256-GCM-SIV stays, as approved; it also needs 12 fewer bytes per frame. Lease secrets (T-5) are checked from item 5, and connection-limit and remote-define signals from item 4 |
| D-069 | 2026-12-20 | Remote mode, the engine's side (PLAN-0.6 item 4, first half). Item 4 lands in two parts: this one, an engine that listens, and next `Builder::connect` with the connected `Engine`, query and operate messages, `EmitError::Unavailable` and `remote_timeout`. **Listening.** `Builder::listen(addr)`, `peer_key(PeerKey)`, `remote_define(bool)` (on by default, approval point 6) and `remote_resend_window(Duration)`, and `Engine::listening()` for the bound addresses. An engine that listens needs at least one key with a unique id and a `security_sink`, or the open fails with `InvalidConfig`. The listener is net-io's server behind the door; it starts after recovery and stops first at shutdown, and it holds the engine weakly. A sans-IO `Line` runs each connection (hello, handshake, sealed frames, rights) behind a net-io session; requests run on a small job pool and their replies go back through the session's completer. A connection may have 1,024 requests in flight. It is closed after four heartbeats of silence, and one that has not finished its hello in 10 s is reported as `remote.hello.slow` (signal 12) and counted as a handshake offence. **Wire additions to `EIO/1`:** `Welcome` carries the engine's default policy, `Define` carries the pipeline's name, `Defined` says whether the version is new, and `Ping` and `Pong` (tags 26 and 27) need no right. A connected process sends a sealed `Ping` straight after the handshake, so a wrong secret is reported by the engine as `handshake.failed`. **Errors** keep their meaning across a link: a code per `EmitError` and `DefineError` kind, plus `NOT_ALLOWED`, `TOO_MANY_REQUESTS` and `BAD_DEFINITION`. A request beyond its key's rights, or a define with remote define off, is answered `NOT_ALLOWED` and reported as `rights.exceeded`, and the connection stays: it is a refusal, not an attack. Any other message beyond the key's rights closes the link with a strike, as in D-068. **Remote define.** The connected side resolves the pipeline under the `Welcome`'s policy and sends the spec's bytes. The engine decodes them as hostile input, checks that each built-in step is configured here and each named condition is registered here (other handlers may be served from elsewhere), and defines it. A new version is recorded with `PipelineDefinedBy { name, version, key_id, key_name }` in the same unit, restated at compaction and replayed, so the ledger says which key made it. Every remote define, new or not, is a security signal (`remote.define`, signal 11) and a `MonitorEvent::RemoteDefine` naming the key. The ledger's record format becomes 2; format 1 records still read, and refuse the new entry. **Resends.** A connected process numbers its requests and, after a lost connection, sends the ones still unanswered again, byte for byte, on the next connection. An emit without an application key gets a generated one (`\xffeio`, a random 8-byte prefix per process, a counter), which the engine keeps for `remote_resend_window` (15 minutes by default) in a queue of its own, so a resend is answered as a duplicate and generated keys cannot push out application keys. **Durability.** A request is answered only once its record is durable. A definition repeated while its first record waits on a sync now waits on that record too, so a repeat after a failed sync is not taken for a success (found by the remote crash suite, and true of local defines as well) | the server keeps every rule of the local engine and adds only what a network needs. Measured against 0.5.0, nine rounds alternating, pinned to two cores, medians: B-3 one emitter 974k against 975k events/s, B-4 emit and dispatch 1.85 against 1.87 us, completion 1.36 against 1.41 us, R-1 replay 196 against 205 ms, all inside the spread and the 3% budget. R-2 over loopback, pinned: a remote emit's round trip 36.5 us (35.0 to 40.9) against 1.1 us local; R-5: a new link with one emit 574 us. The door's default budget (bouncer-io's: 20 new connections a second per address with a burst of 40, and 64 at once) holds a burst of links from one address beyond 40 to that rate; item 5 revisits it for many workers on one host |
| D-070 | 2026-12-20 | Remote mode, the engine's state over a link (PLAN-0.6 item 4b, first half). Item 4b lands in two parts: this one, the engine's answers to queries, operations and watches; next, `Builder::connect` and the connected `Engine` that asks them. **Wire additions to `EIO/1`:** `Query` (a snapshot, a run, the tasks with a pipeline and an age, the dead letters) answered by `Answer`; `Operate` (cancel, replay, discard) answered by `Done`; `Watch` answered by `Done` and then a stream of `Event`, ended by `Unwatch` and its `Done` (tags 28 to 34). Queries and watches need the `MONITOR` right and operations `OPERATE`; a request beyond its key's rights is answered `NOT_ALLOWED`, reported, and the link stays, as in D-069. **Errors** carry a code, a number, a subject and a reason, so the connected side rebuilds the local error with its fields (a `Busy` limit, an unknown condition's name, a run id). Every `EmitError`, `DefineError`, `CancelError` and `DeadLetterError` kind has a code. A code this version does not know, or a kind it cannot rebuild exactly, arrives as the new `Remote { code, reason }`; `Unavailable { after }` and `NotAllowed { reason }` are the other new variants. All four enums are `#[non_exhaustive]`. **Views.** Answers and events are encoded by `remote::view` canonically and decoded as hostile bytes: every count and length is checked against what is left before anything is allocated, and what decodes encodes to the same view (fuzzed through `wire_decode`, with seeds holding real views). A health check's component or a refusal's signal path from a newer engine decodes as "unknown". **Watches.** A connection holds one watch. Its events go into a queue of at most 4,096 events or 8 MiB, so the engine's watch thread never waits on a slow link; events past that are dropped and counted, and the count follows as a `Dropped` event. `Unwatch` sends what is queued, then `Done`, and nothing after. On the connected side a watch is a standing request, sent again on every new connection; the loss and return of the link reach it as `Health` events for the component `link`, since events in between are missed. **Operations are done once per request.** A connected process gives each operation a key of its own and resends it after a lost connection like any request. The engine keeps a table of operations by key, for the resend window (at most 65,536 finished), so whichever copy arrives first does it and every other copy waits for and returns its outcome, refusals included. A copy also carries the ledger epoch of the connection it was first sent on. A copy resent across an engine restart finds no table entry, and counts as done when the run already stands where its first copy would have put it (cancelled, replayed, discarded), once that is durable. Only for such a copy this can be wrong: a replay is done again if the run was replayed, failed and dead-lettered again before the copy arrived, and an operation whose first copy would have been refused (a discard of a run the engine never had) is answered done. This is accepted, as D-069 accepts the duplicate a client crash can cause. **Durability fix.** A cancel of a run that is already ending answered at once, before the record that ended it was durable; after a failed sync it answered `Ok` for a cancel that was lost. It now waits until everything submitted before it is durable (`Inner::settle`, an empty submit's ticket). Found while designing operation resends; true of local cancels too; regression test in the crash suite | a connected engine needs the engine's state and its operations; the table makes a resend safe without a new ledger entry. Local hot paths are not touched |
| D-071 | 2026-12-20 | Remote mode, the connected engine (PLAN-0.6 item 4b, second half). **One type.** `Engine` and `Monitor` hold a side: `Local` (this process owns the ledger) or, with feature `remote`, `Connected` (another process does, reached over a link). A local app goes remote by changing one builder line, `Builder::connect(addrs, key)`, with `remote_timeout` (30 s by default) bounding every call, reconnects included; past it a call fails `Unavailable`. Both stay crate-private until item 5 (below). **What goes over the link.** Emits, after the same local checks (topic, sizes, headers); an emit without a dedupe key gets a generated one, so its resend is a duplicate, not a second event (D-069). `pipeline` resolves under the engine's default policy, sent in the welcome, and the engine checks again what only it can know (built-in steps' seams, named conditions, sealing). `load` and `load_str` first send every pipeline as a `Check` (tag 35, a define that records nothing, under the `DEFINE` right and the host's define switch), then define them, so a file with one bad pipeline defines none, as a local `load` does. Cancels and dead-letter replays and discards are operations (D-070). The monitor's `snapshot`, `run`, `tasks` and the dead-letter list are queries. **What stays with the owner.** Builder calls that configure the engine that owns the ledger (`dir`, `workers`, `listen`, step seams, keys, and the rest) are recorded, and `build` refuses them with `InvalidConfig { what: "connect" }` naming each. `on`, `handler`, `condition` and `unseal` fail `DefineError::NotOwner { call }`, and `run_until_idle` fails `RunError::NotOwner { call }` (D-072 later made `workers`, `on` and `handler` work there, for remote workers): the plan's single `RemoteError::NotOwner` is folded into each call's own error type, so no call gains a second error type. `listening` is empty, and `shutdown` closes the link. **The monitor's calls return `Result`.** `Monitor::snapshot`, `run`, `tasks` and `DeadLetters::list` return `Result<_, MonitorError>` (`#[non_exhaustive]`: `Unavailable { after }`, `NotAllowed { reason }`, `ShuttingDown`, `Remote { code, reason }`), a breaking change made before 1.0 because a caller that cannot tell "no runs" from "unreachable" is worse off than one that must add `?`. A local engine always answers `Ok`; the engine's own answers to links call the infallible `*_of` functions directly. A refusal (`NotAllowed`, the key lacks `MONITOR`) is also a `remote.rights.exceeded` security signal at the engine naming the key, as every refusal is (D-069). `Builder::connect` stays crate-private until item 5, when every `Engine` call works over a link. **Watches.** The first `Monitor::watch` starts one watch on the link and the last handle to drop stops it (`engine::watches`, modeled under loom: a watch added while the last one goes keeps the link's watch, and two going together stop it once). Events reach the sinks on a thread of their own, through a queue of 4,096, so a slow sink never holds up the link. A watch the engine refuses reaches the sinks as a `link` `Down` health event. **Tests.** Over TCP, a connected engine does what the owner does and gets its refusals; the model test and the remote crash workload drive their remote emits, defines and operations through a connected `Engine` over the simulated network's faults | the plan's one-line switch to remote; one type keeps every caller's code the same. **Cost.** All figures are the release profile (fat LTO, one codegen unit; the bench profile inherits it), 9 alternating rounds pinned to two cores, medians. From the first half to this one with remote on, single-emitter B-3 is 6.6% to 7.5% slower (B-4 within 1%). With every function in both trees aligned to 64 bytes it is 0.3% slower. The emit path's code is the same apart from the side match: `EmitBuilder::send` goes from 284 to 290 instructions, and `Inner::accept` is identical. Remote on against remote off in this tree: single-emitter B-3 4.3% faster, B-3 with 8 emitters 1.2% slower, B-4 within 1.8%. Main with only its layout changed (`send` moved, its code byte-identical) moved B-3 with 8 emitters by up to 3.4% and B-4 completion by up to 3.8%. 0.5.0 against this one, default features (remote off, what local users run): single-emitter B-3 4.35% slower, B-3 with 8 emitters 1.8% slower, B-4 emit and dispatch 2.6% faster, completion 0.6% slower. That is over the 3% the release gate below allows on B-3, so the gate has work to do before 0.6.0 ships. **The 3% budget, per item:** judged on function-aligned builds and the instruction count on the emit path, because identical code moves these benchmarks by several percent from layout alone; a per-item gate on the shipped layout would pass or fail items at random. **The release gate is binding:** before 0.6.0 ships, 0.5.0 against 0.6.0 in the release profile, with default features and with remote on, must be within 3% on B-3 and B-4. If it is not, the fix has to hold up by construction (`#[cold]` and `#[inline(never)]` on rarely taken branches near the emit path, the remote branch kept out of the hot function), and a layout perturbation must confirm that the result survives. A lucky layout does not pass it. |
| D-072 | 2026-12-20 | Remote workers, the task exchange (PLAN-0.6 item 5a). **Where a task goes.** A handler this engine registered runs on its own workers; otherwise on the connections that sent `Serve` for it; otherwise its step parks, as a step with no handler does, and is dispatched when a `Serve` for it arrives. One handler's tasks are not split between local threads and remote workers. **Capacity** is per connection: `Serve { capacity }` bounds the tasks a connection holds, and a task goes to the serving connection with the most room (ties: the one that served least recently) or waits in a per-handler queue. A task's lease belongs to its token and secret, not to the connection: a message about it from another connection of the same key moves it there. **Conditions run on the engine**, before the task is sent; the worker's copy of the definition has none. **Lease secrets (T-5).** Each task sent gets a fresh 64-bit secret from mod-rand's tier 3 (the OS's CSPRNG; crypt-io's generator is private), carried by every message about the task and never written to the ledger. A message with the wrong secret is refused and is a `remote.task.forged` security signal (signal 13, severity 70) naming the key. **The engine's lease.** A heartbeat renews it; silence for the step's heartbeat timeout is `Lost` through the health check, and the step's timeout `TimedOut`, as for a local worker. A dropped connection does not fence at once, so a worker that reconnects in time keeps its tasks. A lost task goes out again with a new token and the same attempt number, since losing a worker is not the handler's failure; four replacements make it poison, as locally. The worker sends a heartbeat only when its handler's slot shows one, so a remote handler that stops heartbeating is fenced on the same clock as a local one. **The worker's lease.** Renewed by the engine's answers (a pong to the worker's own pings, which carry the tasks it holds, and every `Recorded`). When the worker has not been able to renew a task for its lease, it fences the task itself: `Ctx::is_fenced` turns true, checkpoints and sub-tasks fail `Fenced`, and the result is not sent. **Answers.** A result is answered `Recorded` once its record is durable; `Already` when this very attempt's result was recorded before (`StepState::Done` now keeps the token that completed it, through compaction too), which holds while the run is live, dead-lettered or in the kept history; `Refused` otherwise, a fenced attempt or a secret from before a restart. An `Already`, and a sub-task output found in memory, wait for a ledger barrier first: the crash suite found one answered under a sync that then failed. The worker sends a result until it is answered, over each new connection, and an engine that could not answer (its ledger failed, or it is stopping) is asked again after a pause until the task's lease lapses here. An at-most-once handler runs only once its `EffectStarted` is answered `Recorded`. **The connected engine** (D-071) may now call `handler` and `on`: their steps run in the connected process, `workers(n)` sets how many at once (it is no longer refused there), and `shutdown` waits for them. `condition` and `unseal` stay `NotOwner`. A local engine that listens accepts pipelines naming a handler that one of its link keys may serve. **Tests.** Over TCP and the simulated network: completes, checkpoints and sub-tasks resumed across attempts, retries, permanent failures, panics, compensation, at-most-once, a forged secret, the `SERVE` right and allow-lists, a silent task lost and its late result refused, a cut at every frame of each exchange, a split that fences the far side, engine restarts answered `Already` or `Refused`, and a mark the engine refuses. The crash suite runs a worker against a dir engine with cuts both ways, a lost task and a stale result, and checks every acknowledged checkpoint, sub-task and completion after every crash. The model test serves a pipeline to the test as its worker. Loom: the serving connection's task queue. The four plants of PLAN-0.6 section 7 each fail a test. **Cost.** Release profile (fat LTO, one codegen unit), every function aligned to 64 bytes as D-071's per-item rule says, 9 alternating rounds pinned to two cores, medians, against main. Default features: single-emitter B-3 1.45% slower (per-round pairs, median 1.66% slower), 8 emitters 2.2% faster, B-4 emit and dispatch 2.0% faster, completion 1.3% slower. Remote on: B-3 1.2% faster, 8 emitters 2.8% slower, B-4 emit and dispatch 1.6% slower, completion 1.7% slower. The emit path (`EmitBuilder::send`, `Inner::accept`) is the same code as main's in both builds. The first version inlined the routing of link-served tasks into `dispatch`, 5,037 instructions against main's 3,493 with remote on. The lookup of a link-served handler is now a cold, never-inlined fallback, and a remote task is told apart in the delivery loop by its stand-in handler and sent by a never-inlined call, so `dispatch` is 3,566 instructions with remote on and 3,495 without. R-3 over loopback (release, high priority on eight cores, nine alternating rounds, medians): one run at a time, 125 us on a remote worker against 36 us on a local one (3.5x); 8 workers with 20,000 runs in flight, 42 us a run against 5.1 us (8.2x). Remote throughput stops growing past two worker threads: one connection carries every task, three sealed frames a run through one reader thread at each end. R-4 measures throughput across more workers and connections | the plan's remote workers, over the same `execute` a local worker runs, so a handler behaves the same on either side. |
| D-073 | 2026-12-20 | Remote workers judged as local ones are (PLAN-0.6 item 5b; 6.7's remote row). **One sweep.** The monitor sweeps the serving table each time it wakes, with the clock passed in (so the table is tested with explicit times): a task past its step's timeout is `TimedOut`; one whose heartbeats arrive but whose reported progress has not moved for the stall timeout is `Stalled`, judged without a probe, since the heartbeats show the worker is alive; one whose lease lapsed is probed. **Probes.** One probe per connection at a time, with a counter nonce; a lease that lapses while a probe is out waits for the next, so an answer never covers a task sent after its probe. The worker answers from the thread that reads the link, listing every task whose handler is still inside it, so a worker whose handlers are all stuck still answers; the worker may already have fenced a stuck task itself (its own lease lapses on the same clock), and the handler is still in it, so it is listed. A task it runs is `Frozen`; one it does not (never started, or queued behind a stuck thread) is `Lost`; an answer counts only for a task probed and not renewed since, and a heartbeat after the answer keeps the task. No answer within `probe_timeout` (default 2 s) is `Dead`, as is a lapsed lease with no open connection to ask; the connection is closed (the line sends `Bye` and ends) and reported `WorkerRetired { Dead }`. Its other tasks keep their leases: the client reconnects by itself, and a live task moves to the new connection with its next heartbeat. **Cancel.** Every task taken away, by a verdict or by the health check, is sent `Cancel { token, secret }` on its open connection (not to a dead one), and so is every task of a run that `cancel` ends; a run that compensates lets its running steps finish, as locally. The worker fences a running task and keeps up to 1,024 tokens cancelled before their task started, under the lock that starts tasks, so a cancel that races a start is never lost (loom model). **Suspicion** lasts one heartbeat window of the judged task, not "until it heartbeats cleanly", since a worker whose only task froze has nothing to heartbeat with. **Quarantine.** A remote worker is a connection, with a worker id whose top bit is set; a step's failures record it, and a success elsewhere marks it, as D-034 marks a local thread. Three marks since its last success quarantine it for `quarantine_for` (default 10 minutes), reported `WorkerRetired { Misbehaving }`; its running tasks finish. A worker that reconnects is a new connection and starts unmarked: the wire has no session id, and keying it on the key or the address would quarantine a whole fleet. **The door.** 256 connections per address at once and 50 new per second, in bursts of 256 (a prefix four and ten times that), configurable by `door_budget`; bouncer-io's defaults (64 and 20) refused a fleet on one host reconnecting after an engine restart. **Public:** `Builder::connect` and `remote_timeout`, with `probe_timeout`, `quarantine_for` and `door_budget`. | 6.7 and 6.11 name a probe on lease lapse and a quarantine but not how a connection, a reconnect or a queued task fit them; these are the choices, each covered by a test that fails without it |
| D-074 | 2026-12-20 | The `Runner` seam (Tier 3) stays crate-private in 0.6.0 and moves to the release that brings the task-io runner, its second implementation outside this crate. Remote workers (D-072, D-073) did not need it: they are a peer on the link, judged by the serving table, and no `Runner` trait exists inside the crate to export. The drafted trait cannot serve them as it stands: its `probe(worker, token) -> Probe` is synchronous, and a remote probe is a message whose answer arrives over the link later, while the monitor must never block on a worker. **When the seam goes public, its probe is asynchronous**: the monitor starts a probe and the runner answers it later (as `Serving::sweep` starts a probe and `probed` delivers the answer, D-073), with `Frozen`, `Lost` or no answer by the probe timeout (`Dead`). The later design starts from that, and from the serving table's sweep as the one place leases are judged. | PLAN-0.6 item 5 named the seam public (D-037); its only other user, task-io, is unpublished, and freezing the trait now would freeze a probe shape remote workers already showed is wrong |
| D-075 | 2026-12-20 | The supervisor for worker processes (PLAN-0.6 item 6; 6.11). **Which process owns a connection.** The supervisor makes a random 64-bit tag when it starts and gives each child `EVENTS_IO_INSTANCE=<tag>-<index>-<generation>`, the generation counting that index's starts. A connected engine reads it once when built and sends it in `Serve` (a new optional field, at most 64 bytes); the engine keeps it with the connection and reports it in `MonitorEvent::RemoteWorkerJoined` and `Snapshot::remote_workers` (both new; `RemoteWorkerLeft` too). The supervisor acts only on an instance with its own tag and the child's current generation, so it never kills a process it did not start (a PID could match one on another host), and never kills a restarted child for its predecessor's verdict. **Watching.** It takes any `Engine` with the right to watch: the owner, or one connected with `MONITOR` on the workers' host. The watch starts before the first child, so no join is missed; after a `Dropped` event it reads the snapshot's `remote_workers` and `retired` to catch up. **Exit without polling.** A child's standard output and error are piped, each to a thread that forwards its lines (prefixed with the program and index) or drops them; both ended means the child exited, and the control thread reaps it with `try_wait`. A thread blocked in `Child::wait` would hold the child so it could not be killed. A child that closed its output but still runs is looked at again after 50 ms, doubling to 2 s. **Restarts** wait 100 ms after a child that stayed up a minute, doubling to 30 s while it keeps exiting sooner (`restart_backoff`); a start that fails is retried the same way and reported in `last_error`. **Stop** kills every child and waits for it; dropping `Supervising` does the same, and so does a control thread that cannot start. A kill is a crash to the engine, already covered by the remote-worker crash workload's cuts at every frame: the supervisor keeps no durable state of its own, so it adds no crash case. Its decisions are a plain state machine, tested against a model by a property test, and end to end with real child processes (this test binary run again with one role). | 6.11 says what the supervisor does but not how it knows which process owns a connection, nor how it learns of an exit with only the standard library |
| D-076 | 2026-12-20 | The standby engine (PLAN-0.6 item 7; 5.3), built on the candidate in 5.3 with four changes. **Terms, not epochs.** Each takeover takes a term, kept apart from the ledger's epoch (which moves for tokens), and each term writes only `log-<term>/`; the 0.5 `log/` is term 0, so a default directory is taken over as it is. **The owner record is appended, not replaced.** `owner` holds one 16-byte checksummed record per takeover, each appended and flushed; the current term is the last record whose check holds, a torn one is read past and cut before the next append. Replacing the file by rename would need the rename durable, which std cannot do on Windows without unsafe code, and a term record that rolls back after a power cut would hand the same term out twice. **The bound goes in a file, not the first entry.** The taker writes `bound-<term>` for each older log once it has measured it (the end of its highest segment: a consistent prefix, since the writer fills segments in order); a log with no valid bound is measured again, which is sound because its engine was fenced by the term record before. **No wal-db change.** A fenced log is replayed through a store wrapper whose length stops at the bound, whose cut (the strict open dropping a torn record at the bound) only lowers the bound in memory, and which allows only wal-db's open writing again, unchanged, bytes below the bound. **The head cut.** A paused engine can wake and finish a head cut on its own log; in standby mode `SnapshotEnd` is acknowledged only after the owner check, so the cut it allows comes from a snapshot inside the bound, and the next replay starts there. Replay scans each fenced log up to three times (the cut writes its head marker before it deletes), and a fenced log that still cannot be read is allowed only before the last complete snapshot. The first head cut after a takeover drops the fenced logs and their bounds, and the engine asks for that compaction as soon as it opens, so a quiet owner does not keep them (and every later takeover replaying them). **Acknowledging.** After every durable write (a batch, or `SnapshotBegin`) and before anyone is told, the committer reads `owner`; another term, a missing file or a read error fails the ledger closed. In standby mode a failed ledger also stops the listener, so links move to the next address. **Assumptions, stated in the docs:** the directory lock arbitrates between running standbys (two live takers never hold it at once; a second taker of the same term is still refused when it finds the log directory made), and the storage shows a flushed write to the next open from any machine (a local disk; NFS under close-to-open; SMB stated, not tested here). **Cost (B-16, Windows, NVMe):** one open and read of `owner` per group commit, about 130 us: a single emitter's durable acknowledgement 414 to 542 us at the median, 64 emitters 85,500 to 72,300 events/s. The file is reopened each time, not held, because NFS close-to-open consistency shows another machine's append only to a new open; the check cannot move before the durable write, which is what makes the taker's measure include it. Tests: the three pauses (before a write, after a durable write, before a head cut) in the crash suite with a cut at every step of both engines, the same on real directories, and the builder through takeovers, a compaction, the lock wait and a fenced listener. | 5.3 left the owner record's format, where the bound lives, and whether wal-db needed a change to be settled before code; the old engine's head cut was a hazard 5.3 did not name |
| D-077 | 2026-12-20 | What PLAN-0.6 and this plan named for 0.6.0 and it does not ship. **Routes go.** `Builder::routes`, the deployment file's `[service."NAME"]` and `DefineError::UnknownRoute` (FR-35, 6.11) are replaced by D-072: a handler runs wherever a process built with `connect` registers it, and the engine sends its tasks to the connections serving it, so there is no route to configure. A `[service]` table is refused, and the message says to register the handler in a connected process. **`[node] mode` becomes a check.** A file is loaded into an engine already built, and keys never go in files (D-014), so a file cannot choose how an engine is built. `mode` is `"single"`, `"engine"` (owns its ledger and listens) or `"connect"`. A file that names one is refused by an engine built another way, at the `mode` key, with the builder call that builds the named mode, or the `mode` value that matches the engine. `listen` and `connect` stay builder calls. The old `"remote"` value is refused with the two that replace it. **The same-host link and TLS under the link move to 0.8.0** (platform notes). Neither is needed for security: every link authenticates with crypt-io's X25519 and pre-shared-key handshake and seals its frames (D-068). **TLS is a compliance item, not a nice-to-have.** Enterprise buyers often require standard TLS on every connection for their audits, whatever the link's own sealing, so the pre-1.0 polish pass revisits it if 0.8.0 has not shipped it. **The `Transport` seam stays crate-private** (the simulated network implements it for the tests) and moves with the `Runner` seam to the release that brings the task-io runner (D-074). | each piece was unbuilt with no entry, and the file reader still said remote mode "arrives in 0.6.0"; routing by serving keeps a local app's change to one builder line, and a file that silently loaded into the wrong kind of engine would hide a deployment mistake |
| D-078 | 2026-12-21 | Apache Kafka joins the alternatives in 10.2, measured as `KAFKA-COMPARISON.md` designs it: workloads W-1 to W-7, durability tiers on every table, sweeps fixed before any run, one load generator for every system | events-io is to carry an event-distribution business, whose reference system is Kafka, not a job queue |
| D-079 | 2026-12-21 | Every performance claim (release notes, `docs/PERFORMANCE.md`, a change's gate) is measured the way the 0.6.0 release gate was (PLAN-0.7 section 3): the two builds alternating in one job, pinned, three repeats, the median of the per-round change; a repeat whose baseline drifts more than 5% from the others or 8% from a quiet machine is void and runs again; a result that may come from code placement is confirmed by moving the code; no fix through the library's own profile; latency measured open-loop | a shared machine moved one build's result by 7% between runs; this method gave the same answer twice, and profile settings do not reach an application that depends on the crate |
| D-080 | 2026-12-22 | A durable wait no longer sleeps on the ledger's one condition variable. A waiter spins briefly, yields a few times, then parks on a list ordered by ticket; a record's publish moves only the waiters it made durable to a hand-off list, unparks one of them for each 8 us the write took (at least two), and each woken waiter unparks two more. After a write long enough to be worth a yield, the committer waits for the threads it released to submit again before it cuts the next record: up to an eighth of the write, and only while units keep coming at most a thirty-second of it apart. Entries are encoded outside the ledger lock | `notify_all` woke every waiter for every record, so 64 emitters made records of 3.6 entries and a fall from 1.7 million events/s at 8 emitters to 0.55 million at 64. Unparking all released waiters from the committer after a memory write held 64 emitters at 530,000 events/s; leaving all but two to a chain after a device flush cut B-2 by a quarter; cutting the next record as soon as the first released waiter was back made 5 entries a record where 8 were waiting. A timed wait was tried for the last and dropped: on Windows it sleeps a millisecond or more |
| D-081 | 2026-12-22 | Submitted units go to stripes, one per available core up to 64, each a buffer under its own lock on its own cache line; a thread keeps one stripe. One counter numbers the units, taken inside the stripe's critical section after the stripe's bit is set in a mask on the counter's cache line. The committer reads the counter, takes the mask, locks only the stripes marked, takes every unit numbered up to what it read, and writes them in number order: the log keeps one order, and the counter's value is the durable mark. When one stripe holds units and all of them are in the cut, its buffer is swapped in whole. The committer sleeps on the mask word (an asleep bit set only when the mask is empty) after spinning ten rounds, and the append that sees the bit unparks it | one lock for every submit made 64 emitters across two dies wait about 270 us per record and fall from 1.98 million events/s at 8 emitters to 1.27 million at 64; with stripes, 64 emitters reach 4.9 million on the whole machine and 5.2 million on one CCD, above the 8-emitter figure on both. Tried and dropped, each measured with one emitter: a flag per stripe in place of the mask (reading every stripe's flag each cut, -8% across two dies), waking the committer through the ledger's state lock (one more cache line per append, -8%), no spin before parking (-12%), merging a single stripe through the general path (+4% on one emitter's emit time on one core) |
| D-084 | 2026-12-24 | Relative waits are due on a wait clock: the monotonic clock plus the suspend seen since the engine opened. On Linux and Android the suspend is the growth of `/proc/uptime` (the boot-time clock) beyond the monotonic clock's; on Windows the monotonic clock counts sleep already; elsewhere none is seen. A wait that begins reads a fresh count, outside any shard lock, so it never ends early; the timer thread looks at least once a second while a relative wait is armed. A wait is checked by a count that reads `/proc/uptime` before the monotonic clock and holds back 30 ms, never more than the suspend less 19 ms; it begins on a count read the other way round with 8 ms held back, never less than the suspend less 19 ms, kept for that wait only. Readings are within 11 ms of the truth, so with nothing suspended a wait is at most 3 ms longer, and after a suspend at most 41 ms late. A wait of nothing is due at once, on any count: the count it begins on may be the larger. An uptime missing, unreadable or behind where it started counts nothing until a restart. Judgments, leases and the linger stay on the plain monotonic clock | std's `Instant` stands still in a suspend on Linux (`CLOCK_MONOTONIC`) and macOS (`CLOCK_UPTIME_RAW`), and the timer thread's condition-variable sleep stands still with it on Linux, so a delay whose time passed in a suspend waited it again. `CLOCK_BOOTTIME` and `mach_continuous_time` need a system call this crate does not make (`forbid(unsafe_code)`, no runtime dependencies); `/proc/uptime` is the same clock through a file. macOS stays without it (ROADMAP v0.8.0) |
| D-085 | 2026-12-24 | Heartbeat, stall and timeout judgments and remote leases are measured on a judging clock: the monotonic clock less every gap, longer than twice the health period and a second, in which nothing in the engine read it. All of the gap but 50 ms is left out (reads within 50 ms of the last note do not note, so the clock may have shown that much), so a judgment can come up to that gap late. A gap no longer than the allowance counts in full: with the default 5 s health period a sleep of up to 11 s still counts in full, so a step given a 2 s heartbeat window can have its task judged on waking. A paused or starved process (a signal, a paused container or virtual machine) has the gap left out on every system. While anything is judged the monitor reads the clock at least once a health period. A read takes the time noted and the time left out as one pair (a sequence count), and one that crosses the gap counts from the latest time noted, so the clock never goes back. The watchdog also judges the monitor on the monotonic clock: late there, the monitor is woken; still on the same wake-up a while later, it is restarted. Delays and retries stay on the wait clock (D-084) | On Windows std's `Instant` (QueryPerformanceCounter) counts sleep and hibernation, so a machine waking up judged every running task frozen or timed out, let every remote lease lapse and had the watchdog restart the monitor. The clock that leaves sleep out there (`QueryUnbiasedInterruptTime`) needs a system call this crate does not make. Every thread of the engine stands still in a sleep, so a gap no thread saw is the sleep, or a pause or starvation of the whole process, which should not count against a task either. A monitor that hangs while workers run keeps the clock moving, so the watchdog still sees it |
| D-086 | 2026-12-24 | A new serving connection is probed before it is given any task: its answer holds a room for each task its worker still runs that the engine took away or does not know, and moves a lease of the same key from a closed connection. A remote task judged `Lost`, `Dead` or `TimedOut` whose worker never asked to hold it is taken back without a fence: the step is made ready in memory, with nothing recorded, and dispatched under a new token, whose `TaskStarted` replaces the old one | A connection that looked empty after a reconnect or engine restart was given tasks that waited behind handlers from before, were judged `Lost`, and counted against the poison limit; a link that kept dropping dead-lettered runs that never ran. `Hold` is the first thing a worker asks, so a lease that never asked never ran a handler; one that recorded an effect mark, checkpoint or sub-task counts as started all the same. Taking it back with no record needs no new entry or verdict, so a 0.7.0 engine can still replay the ledger and a 0.7.0 reader decode every event: `TaskStarted` already replaces a running token, and a replay that stops before it finds the step running, which recovery makes ready again. The old token is never sent again, because its worker may have been told to cancel it. The connection is suspect for a second (or its window, if shorter), so a worker that drops tasks does not take each copy back at once, and a worker with free rooms is not left idle for a whole window. A step taken back more than 4 times in a row (counted in memory, set back to 0 by any granted `Hold`, dropped when its run ends) is judged as before, so a payload that ends its worker before `Hold` still reaches the poison limit; a reconnect or restart takes a task back only when it lands in the few milliseconds between the task being sent and `Hold`; what 4 costs is that a fifth break in a row inside that gap counts as one replacement, and a payload that kills its worker before `Hold` ends 4 workers more than the poison limit does |
| D-087 | 2026-12-24 | While the engine holds a request about a task, the task's heartbeat window stands still, and it runs again in full from the moment the answer is ready. A remote request counts from the moment its connection reads it (the wait for a link thread included): on its connection, by the token and secret it names, until it finds its lease, then on its task. It holds that lease and no other. A probe out or answered while a request is held is forgotten. A local worker's calls to the core count on its slot, and a fence for silence is checked again under the shard lock. On the worker, only an answer renews a task's lease, an error answer included, from its arrival; the lease stands still while a request is out, and a request that gets no answer fences the task as it fails if the lease lapsed. Timeouts, stall timeouts and shutdown keep counting | An at-most-once step's mark waits until it is durable before the handler runs, and a checkpoint or a sub-task waits the same way, but nothing renewed the lease meanwhile: a sync longer than the window had the task judged frozen (dead-lettered with no replacements left), and a remote worker fenced its own task. A slow disk's flush, a compaction holding a shard lock or four busy link threads are the engine's time. A request names its lease, so a waiting one costs a short lock on its connection's list (one per link, kept when the worker serves again), taken by the connection's thread, the job that answers it and the sweep; a local call and a found request are atomics. Holding every lease of a connection with a request waiting left a hung handler beside 64 busy ones unjudged for 20 s, and let a worker keep its leases alive with requests about nothing. A dead worker is judged at most one engine wait and one window late. The worker cannot tell when the engine finished without a change to the protocol (idea X-6), so it renews from the answer's arrival, and its lease ends at most that answer's travel time after the engine's. Renewing on a failed request too let a handler that ignored its errors run on for good. The stall timeout counts the engine's time as well: it is far longer than a window (60 s by default), and a handler that reports progress is not waiting on the engine for that long. A local handler's `Engine::emit` is not counted (idea X-7) |
| D-083 | 2026-12-24 | Relative waits (retries, delays) are due on the engine's monotonic clock, at a time fixed when the wait begins beside its recorded wall-clock deadline; the deadline stays what is recorded and what fires. Cron triggers and cron waits stay on the wall clock, and the timer thread looks at it at least once a second while one is armed. The inline loop reads each clock only when a wait on it is armed | the timer thread slept on the wall clock: set back an hour, every armed delay and retry waited an hour more; set forward, the wake-up for one wait fired every wait due within the hour early, and a cron tick waited out the old sleep. Converting the time left to the monotonic clock when the timer was armed was tried first: a clock change between recording a deadline and arming it, after the flush, still moved the wait |
| D-082 | 2026-12-22 | The committer's wait after a record (D-080) counts threads that come back to a durable wait with a ticket not yet durable, not units submitted. A wait adds to the count only while the committer waits, and only once some write has been long enough to wait after (64 us, where the quiet gap reaches 2 us): until then each wait reads one flag that nothing writes and runs as before, so a memory ledger never reaches the count. The count is boxed on a cache line of its own, apart from the durable mark every wait reads, and the publish a wait may follow is out of line, so a memory ledger's committer decides with one comparison where it used to divide. The wait still ends when every released thread is back, after a quiet gap of a 32nd of the write, or at a cap of an eighth of the write, whichever comes first; a thread released alone causes no wait at all, so a lone emitter waits no longer than before (tested, and the test fails when a lone release may wait). The engine's acknowledger is not counted, in a release or coming back: it waits on every run's records, and while it was counted one emitter with a matching pipeline was two released threads, and the committer waited after 497 of 504 records (corrected before 0.7.0, with a test on a durable engine, matched and unmatched). Neither are the follow-ups a step sends, which the acknowledger emits and waits on, nor the runs the timer thread starts for a cron pipeline: only a caller's emit is counted. The wait never lasts more than 1 ms, however long the write took, and the write is timed alone, without a head cut or an owner check after it: after an 8-second stall an eighth of the write held ready events for another second. B-8 prints the device flush measured in its directory just before and after its run (median and p99), and a round whose flush median is more than 1.5 times a quiet disk's (R1: 340 us) is void and runs again | in a pipeline most units are workers' completions that nobody waits on: counting units ended the wait before the emitters a record released had sent again, so a record released 11 of B-8's 16 emitters on one CCD (68 units) and 14 on the whole machine (88), and each emitter waited about 1.7 flushes. Counting waits, a record releases 16.7 on both (110 units), and B-8 rises from 22,600 to 32,300 runs/s on one CCD beside a 324 us flush (+41.8%) and from 26,800 to 30,800 on the whole machine beside 357 us (+14.2%), 30 alternating rounds each; B-1 and B-2 are unchanged. The same code measured 4,000 runs/s while another program held the disk's flush at 2.2 ms, hence the flush beside every B-8 figure (PLAN-0.7 section 3). **Memory mode.** The first versions read the count's flag beside the durable mark, then on a line of its own inside the waiters, whose alignment moved every field of the ledger state; each moved single-emitter memory figures by 2 to 6% one way or the other from build to build. Boxed and out of line, the emit path's code is main's (448 functions identical; the wait gains one byte load) and every memory figure on one core and one CCD is within 3%, plain and function-aligned, 30 rounds. On the whole machine, single-emitter B-3 read -3.2% aligned in one job and +0.3% in the next, and main against main with a function padded off the path reads -0.4% with repeats from -1.9% to +6.4%; one-at-a-time emit p99 read +4.8% plain (16 of 30 rounds worse, a 0.1 us histogram step) and -6.9% aligned, its mean 1.1% better. Without the flag check, B-3 is no faster |
| D-089 | 2026-12-26 | Every step keeps, in memory and in release builds, the ticket it rests on: the later of the entry that last made it ready or put it in `Retry` (`ready_at`) and its own last checkpoint or sub-task output (`progress_ticket`). A replay gives 0: what it applies is on the disk. The ticket is read from the thread that submitted the entry, which applies it right after, under the shard lock, and set where the step's state changes: an entry stamps only the steps it changes, and a replay of a dead letter every step that goes. `dispatch` sends only the steps whose ticket is durable and hands the others to the acknowledger, which dispatches them once everything submitted so far is. So it holds for every caller: a result, a failure, a timer, a cancel, a replay, a registered handler or condition, a remote worker that serves the step, an old act that names a step ready again for a newer reason, and a fence or a take-back, which do not move their own step's `ready_at` (D-044). `subtask_recorded` waits for the step's progress before it hands back an output another attempt recorded. A test build checks the same thing apart, and a dispatch before the ticket is durable fails the test when its engine is dropped | since 0.3.0 a fenced step's new attempt could read a checkpoint or sub-task output still in the committer; since 0.4.0 a fence dispatched every ready step, and since 0.7.1 a take-back did too: a step started on a result still in the committer, or a compensation on a failure still there; and an act could start a step made ready again by a replay still being written. In each a crash lost the record but not the effect. D-024 then holds for every dispatch, in the one place every path goes through. Costs one atomic load per step dispatched, and a thread-local read per step an entry changes; a step ready from a record on its way waits one flush, as after any result |
| D-088 | 2026-12-25 | A durable engine counts a local step that ends its own process. **The slot file.** `slots` in the ledger directory: a 64-byte header (state, open number, slot count, time lived with no suspect alone for this process and the last, quiet deaths in a row, Linux boot id, check), one 64-byte slot per local worker thread (inline: one; workers: `workers` + `zombie_cap` + 2) and a table of 1,024 suspects (run, step, suspicions, first open). A worker writes its slot before the handler and zeroes it right after, positioned writes with no flush; the open rewrites the file with one flush. Slot writes take no lock; the header lock and the slot lock are leaf locks held for one write. **At open,** after the replay and before `after_recovery`, a file left `running` gives each slot whose step is current under its token a suspicion, and a slot marked `alone` whose step had two counts as `TaskFenced { verdict: Crashed }` through the monitor's fence path and poison check, durable before the rewrite. `stopped`, no file, a damaged file or another boot count nothing; a file that cannot be read or written turns counting off for that open. **Running alone.** A step with two suspicions is held aside at dispatch (one load per local task while no suspect exists) until the process has lived, with no suspect alone, longer than the last one (10 s to 10 minutes); then the queue's gate drains the workers and one takes the suspect, marked `alone` only with no abandoned handler running. Others restart when it returns (losing its suspicions), a verdict fences it, or `Builder::alone_hold` (5 minutes, at least 1 s) passes; the monitor then clears the mark under the slot lock. One suspect alone at a time, a second apart, in the order they became suspects. Health part `local alone`. Memory, custom-store and standby engines keep no file. `shutdown` and drop write `stopped` with a flush | a handler that aborts or exits left no verdict, so such a step ran again at every restart and could take the engine down at every start; counting only deaths while a step with two suspicions ran alone, after the quiet wait and with no abandoned handler, keeps healthy steps and an application that crashes by itself from being charged, and needs `max_replacements` plus 3 deaths for a step that kills every time |

---

## 19. Ideas

New defence and design ideas, one or more per version, each with a hypothesis, a method, and an expected cost.

| Id | Version | Idea | Hypothesis | Method | Expected cost |
|---|---|---|---|---|---|
| X-1 | 0.1 | epoch-fenced tokens with no durable counter | tokens can grow across restarts with one durable write per restart instead of one per task | crash suite: no token ever reused across 10,000 crash states | one record per open |
| X-2 | 0.3 | stall verdict from progress, not only liveness | a worker that heartbeats but makes no progress (a livelock, a retry loop inside a handler) is caught, which heartbeats alone miss | fault test with a spinning handler that heartbeats | one atomic per `progress` call |
| X-3 | 0.3 | misbehaving verdict by cross-worker evidence | a worker whose failures succeed elsewhere is the problem, not the task | fault test with one broken worker among four | a small counter per worker |
| X-4 | 0.6 | lease secret per remote task | an authenticated but compromised worker cannot complete tasks it was not given | attack test | 8 bytes per task |
| X-5 | later (a protocol change, not 0.7.1) | a random id per worker process in `Serve` | the engine tells a reconnect of the same process from a new process, so a task taken back by a reconnect need not count at all, and only a new process (one that may have died on the task) counts toward the take-back limit (D-086) | worker test: many reconnects of one process count nothing; a payload that kills each process before `Hold` still reaches the poison limit | 16 bytes per `Serve` |
| X-6 | later, with the next protocol change | the answer to a task request carries how long the engine held it | the worker renews from its send time plus that, so its lease never outlasts the engine's, where today it may by one answer's travel time (D-087) | a split right after a slow answer: the worker fences no later than the engine judges | 4 bytes per answer |
| X-7 | later (0.8) | a local handler's `Engine::emit` counted as a request the engine holds | a handler that emits on its own engine while the disk is slow is no longer judged frozen for the engine's time, as its `Ctx` calls already are (D-087) | the worker thread marks its slot in a thread-local while a handler runs, and `emit` counts on that slot when it is its own engine's | one thread-local read per emit |

---

## 20. References

- LIBRARY-SPEC-STANDARD and REPS (portfolio standards).
- task-io `dev/PLAN.md` and `docs/API.md` (leases, fencing, controller, failure model).
- wal-db 1.8 `docs/API.md` and `docs/ON_DISK_FORMAT.md`.
- outage 0.9 README and `docs/CRASH-MODEL.md`.
- Garcia-Molina and Salem, "Sagas", SIGMOD 1987.
- Kleppmann, "How to do distributed locking" (fencing tokens), 2016.
- RFC 5869 (HKDF), RFC 8439 (ChaCha20-Poly1305), the IETF draft on the `Idempotency-Key` HTTP header.
- Temporal, Restate, Inngest, BullMQ, Sidekiq, NATS JetStream documentation (parity matrix).
