<h1 align="center">
    <img width="99" alt="Rust logo" src="https://raw.githubusercontent.com/jamesgober/rust-collection/72baabd71f00e14aa9184efcb16fa3deddda3a0a/assets/rust-logo.svg">
    <br>
    <b>events-io</b>
    <br>
    <sub><sup>EVENT AND TASK PIPELINE ENGINE</sup></sub>
</h1>

<div align="center">
    <a href="https://crates.io/crates/events-io"><img alt="Crates.io" src="https://img.shields.io/crates/v/events-io"></a>
    <a href="https://crates.io/crates/events-io"><img alt="Downloads" src="https://img.shields.io/crates/d/events-io?color=%230099ff"></a>
    <a href="https://docs.rs/events-io"><img alt="docs.rs" src="https://img.shields.io/docsrs/events-io"></a>
    <a href="https://github.com/jamesgober/events-io/actions"><img alt="CI" src="https://github.com/jamesgober/events-io/actions/workflows/ci.yml/badge.svg"></a>
    <a href="https://github.com/rust-lang/rfcs/blob/master/text/2495-min-rust-version.md"><img alt="MSRV" src="https://img.shields.io/badge/MSRV-1.89%2B-blue"></a>
</div>

<br>

<div align="left">
    <p>
        <strong>events-io</strong> is the event and task pipeline engine. Something happens (a listing is published, a user signs up, a payment clears, a clock reaches 03:00), the application emits an event, and events-io runs the pipelines that event triggers: ordered or branching series of steps, each one a local handler, a remote service, or a built-in action such as sending an email, raising a notification, writing a database record, calling an HTTP endpoint, or waiting.
    </p>
    <p>
        It keeps four promises. <strong>Nothing is lost:</strong> every event, run, step attempt, checkpoint and result is in a durable ledger before anything depends on it, so a crash, a dead worker or a frozen service never makes a task disappear. <strong>Nothing happens twice for effect:</strong> completions are fenced by tokens and effects carry idempotency keys that stay the same across retries, replacements and restarts. <strong>Fire on touch:</strong> work is pushed the moment it is ready, and an idle engine makes no wake-ups. <strong>One process or many:</strong> the same pipelines run in a single process or on remote workers, by configuration.
    </p>
    <p>
        A task monitor watches every running step. A worker that stops sending heartbeats, stops making progress, crashes, or goes silent is scanned, given a verdict, fenced, and replaced, and its task resumes from its last checkpoint on a healthy worker with every finished sub-task kept.
    </p>
    <br>
    <hr>
    <p>
        <strong>MSRV is 1.89+</strong> (Rust 2024 edition). No async runtime: workers are threads, and remote links run on net-io. No third-party runtime dependencies in events-io's own code; the durable log is wal-db, and every cipher comes from crypt-io.
    </p>
    <blockquote>
        <strong>Status: foundation (<code>0.1.0</code>).</strong> The identifiers, the error types, and the ledger the engine is built on: record format, directory lock, epochs, group commit, recovery and compaction, crash-tested with the outage kit. The engine itself starts in <code>0.2.0</code>. The design is in <a href="./dev/PLAN.md"><code>dev/PLAN.md</code></a>, the schedule in <a href="./dev/ROADMAP.md"><code>dev/ROADMAP.md</code></a>, and the proposed API in <a href="./docs/API.md"><code>docs/API.md</code></a>.
    </blockquote>
</div>

<hr>
<br>

## What it will do

| Area | Planned |
|---|---|
| Events | `emit` returns once the event and the runs it starts are durable; topic patterns with `*` and `#`; dedupe keys; cron triggers that never fire a tick twice |
| Pipelines | ordered or DAG, up to 256 steps; timeouts, retries with backoff and full jitter, conditions; defined in code or in a TOML-subset file; versioned, so runs in flight finish on the version they started on |
| Task monitor | leases and heartbeats (one atomic store each); progress and checkpoints; health scans with verdicts (frozen, stalled, crashed, dead, lost, misbehaving, timed out); fence, replace, resume; poison tasks to the dead-letter queue |
| Sub-tasks | `Ctx::subtask` runs a unit of work once per run and hands its recorded result to later attempts |
| Sagas | compensation in reverse order of completion, with the original step's key and output |
| Effects | outbox written with the step's completion; at least once or at most once per step; idempotency keys passed to every target |
| Built-in steps | email through smtp-net, notify, database write, HTTP with an `Idempotency-Key` header, durable delay, wait for cron |
| Modes | single-node (the default) and remote workers over authenticated, encrypted links; a standby engine takes over through the ledger lock |
| Monitoring | snapshots for the dashboard (runs, tasks, stuck tasks, workers, health, latency), a full audit trail per run, a live event stream, JSON with no dependency |
| Security | bounded decoders everywhere, fuzzed; pre-shared keys per service with session keys and sealed frames; payload sealing at rest; no payload or secret in errors or logs |

<br>

## Planned API

```rust
use std::time::Duration;
use events_io::Engine;

let engine = Engine::open("data/events")?;
engine.on("user.signed_up", |ctx| send_welcome(ctx.input()))?;
engine.emit("user.signed_up", br#"{"id":42}"#)?;
engine.shutdown(Duration::from_secs(10))?;
```

A pipeline with more than one step:

```rust
use events_io::{Pipeline, Step};

engine.pipeline(
    Pipeline::new("listing_published")
        .on("listing.published")
        .step(Step::new("thumbnails").run("media.thumbnails"))
        .step(Step::new("index").run("search.index").after(["thumbnails"]))
        .step(Step::new("tell_seller").run("notify.seller").after(["index"])),
)?;
```

The full draft, with every type and default, is in [`docs/API.md`](./docs/API.md).

<br>

## What ships in 0.1.0

```rust
use events_io::{IdempotencyKey, RunId};

let run: RunId = "000102030405060708090a0b0c0d0e0f".parse()?;
let key = IdempotencyKey::new(run, 2).subtask("upload");
assert_eq!(key.to_string(), "000102030405060708090a0b0c0d0e0f.2.upload");
```

- `RunId`, `EventId`, `Token`, `IdempotencyKey`, `ParseIdError`, `OpenError`, `LedgerError`, `VERSION`.
- The ledger (internal): a bounded, fuzzed record decoder; an exclusive lock on the ledger directory; epochs, so fencing tokens only grow across restarts with one durable write per open; one committer thread that groups concurrent commits into one flush and writes each record only after the one before it is durable, so a damaged record in the middle of the log is always real damage and refuses the open; compaction that writes live state into the log and then cuts its head, with no rename and no second file.
- A crash suite that cuts power at every crash point of a small workload, at a bounded sample of points in a larger one (commits, batches, a compaction), at failed syncs, and again inside the recovery, and checks that nothing acknowledged is lost, nothing unsubmitted appears, and tokens never go back.

<hr>
<br>

## What is not here

- **A pub/sub bus:** in-process callbacks are `mod-events`; a topic bus is `event-distro`. events-io routes events to pipelines, durably.
- **A worker pool library:** generic job dispatch with a self-sizing controller is `task-io`. events-io ships a small fixed local runner and will run on task-io once it is published.
- **A storage engine:** the ledger is `wal-db`.
- **A scripting engine:** step logic is Rust code or another service. Pipeline files describe structure and policy, never code.

<hr>
<br>

## Contributing

See <a href="./dev/DIRECTIVES.md"><code>dev/DIRECTIVES.md</code></a> for engineering standards and the definition of done. Before a PR: `cargo fmt --all`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`, and the crash suite (`RUSTFLAGS="--cfg outage" cargo test --lib crash`) must be clean.

<br>

<div id="license">
    <h2>License</h2>
    <p>Licensed under either of</p>
    <ul>
        <li><b>Apache License, Version 2.0</b>, <a href="./LICENSE-APACHE">LICENSE-APACHE</a></li>
        <li><b>MIT License</b>, <a href="./LICENSE-MIT">LICENSE-MIT</a></li>
    </ul>
    <p>at your option.</p>
</div>

<div align="center">
  <h2></h2>
  <sup>COPYRIGHT <small>&copy;</small> 2026 <strong>James Gober.</strong></sup>
</div>
