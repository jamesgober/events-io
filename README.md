<h1 align="center">
    <img width="99" alt="Rust logo" src="https://raw.githubusercontent.com/jamesgober/rust-collection/72baabd71f00e14aa9184efcb16fa3deddda3a0a/assets/rust-logo.svg">
    <br>
    <b>events-io</b>
    <br>
    <sub><sup>EVENT AND TASK PIPELINE ENGINE</sup></sub>
</h1>

<div align="center">
    <a href="https://crates.io/crates/events-io"><img alt="crates.io" src="https://img.shields.io/crates/v/events-io.svg"></a>
    <a href="https://docs.rs/events-io"><img alt="docs.rs" src="https://docs.rs/events-io/badge.svg"></a>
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
        <strong>Status: optimisation and benchmarks (<code>0.7.5</code>, pre-release).</strong> The local engine (emit, pipelines in code, retries, the outbox, dedupe keys, dead letters), the task monitor (heartbeats, checkpoints and sub-tasks, verdicts, fencing, replacement and resume, the monitoring API), pipeline files, conditions, sagas, cancel, durable delays, cron triggers, effect policies, the built-in steps, sealing at rest and per-tenant quotas, with remote mode: engines that listen, processes that connect to emit or serve handlers, a supervisor for worker processes and a standby engine, and a ledger whose commit path scales with the threads emitting. Hardening comes in <code>0.8.0</code>. The design is in <a href="./dev/PLAN.md"><code>dev/PLAN.md</code></a>, the schedule in <a href="./dev/ROADMAP.md"><code>dev/ROADMAP.md</code></a>, and the API in <a href="./docs/API.md"><code>docs/API.md</code></a>.
    </blockquote>
</div>

<hr>
<br>

## What it does and will do

| Area | Planned |
|---|---|
| Events | `emit` returns once the event and the runs it starts are durable; topic patterns with `*` and `#`; dedupe keys; cron triggers that never fire a tick twice |
| Pipelines | ordered or DAG, up to 256 steps; timeouts, retries with backoff and full jitter, conditions; defined in code or in a TOML-subset file; versioned, so runs in flight finish on the version they started on |
| Task monitor | leases and heartbeats (one atomic store each); progress and checkpoints; health scans with verdicts (frozen, stalled, crashed, dead, lost, misbehaving, timed out); fence, replace, resume; poison tasks to the dead-letter queue |
| Sub-tasks | `Ctx::subtask` runs a unit of work once per run and hands its recorded result to later attempts |
| Sagas | compensation in reverse order of completion, with the original step's key and output |
| Effects | outbox written with the step's completion; at least once or at most once per step; idempotency keys passed to every target |
| Built-in steps | email through smtp-net, notify, database write, HTTP with an `Idempotency-Key` header, durable delay, wait for cron |
| Modes | single-node (the default) and remote workers over authenticated, encrypted links; a standby engine takes over through the ledger lock and fences the engine it replaces |
| Monitoring | snapshots for the dashboard (runs, tasks, stuck tasks, workers, health, latency), a full audit trail per run, a live event stream, JSON with no dependency |
| Security | bounded decoders everywhere, fuzzed; pre-shared keys per service with session keys and sealed frames; payload sealing at rest; no payload or secret in errors or logs |

<br>

## Usage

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

A long step that can resume where a replaced worker left off:

```rust
engine.handler("catalog.migrate", |ctx| {
    let from = ctx.resume().map_or(0, decode_position);
    for batch in from..batches() {
        ctx.subtask(&format!("batch-{batch}"), |key| copy_batch(batch, key))?; // once per run
        ctx.checkpoint(&encode_position(batch + 1))?;                          // durable
    }
    Ok(())
})?;
```

Runnable versions are in [`examples/`](./examples/) (`cargo run --example pipeline`). Every type, default and limit is in [`docs/API.md`](./docs/API.md), with what each later version adds.

<br>

## Building

The default build is pure Rust. The `email` and `http` features bring in TLS (tls-net over aws-lc, with post-quantum key exchange), and aws-lc is C and assembly, so it needs a C compiler. On Windows x86-64 it also needs NASM, unless you turn on `prebuilt-nasm`, which uses aws-lc's prebuilt objects instead:

```toml
[dependencies]
events-io = { version = "0.7", features = ["email", "http", "prebuilt-nasm"] }
```

With no features, `cargo add events-io` is enough. 0.7.1 is the first version on crates.io; earlier versions are release tags in this repository.

| Feature | Default | Adds |
|---|---|---|
| `email` | no | `Step::email`, `Builder::smtp`, `Builder::wire_key` (smtp-net, crypt-io) |
| `http` | no | sending `Step::http` requests: `Builder::http`, `Builder::security_sink`, `Builder::wire_key` (http-net, tls-net, crypt-io) |
| `seal` | no | sealing a pipeline's data in the ledger: `Builder::seal_key`, `Engine::unseal` (crypt-io, AES-256-GCM-SIV; pure Rust) |
| `remote` | no | remote mode: `Builder::listen`, `peer_key`, `connect`, `standby`, `Supervisor`, `PeerKey`, `RemoteKey`, `Rights` (net-io, bouncer-io, crypt-io with X25519 and AES-256-GCM-SIV; pure Rust) |
| `prebuilt-nasm` | no | aws-lc's prebuilt NASM objects on Windows x86-64; turns on nothing else |

CMake is needed only for a FIPS build of aws-lc, which events-io does not use. CI builds and tests `email` and `http` on a Windows runner with CMake and NASM removed.

<br>

## What ships in 0.7.5

- **Three faults of connected engines fixed:** a watch that got no answer in time no longer blocks the next one, `shutdown` no longer waits for a connection being made, and a remote task whose handler never ran no longer counts against its step. See the [0.7.5 release notes](./docs/release/v0.7.5.md).

## What shipped in 0.7.4

- **A handler that hangs past its step's timeout gives its worker back whatever has become of its run:** in the dead letters, discarded or cancelled, not only while it is live. The [0.7.4 release notes](./docs/release/v0.7.4.md) say what works differently.
- **A run whose remote worker was lost while it was in the dead letters** says so in its letter without a restart, and goes on at once when it is replayed.
- **A connected engine goes on reading while its link takes no write,** so large traffic in both directions no longer stands still. A caller whose request could not be sent in time gets `LinkFull`: it had no effect.
- **A watch callback may start and stop watches, drop the engine, and block:** `shutdown` keeps its deadline, and its report counts the events not delivered by then.
- **Remote workers keep all their threads busy** after a new connection or a new handler, and the tasks a stopping worker drops go to another one at once.

## What shipped in 0.7.3

- **A step that ends the engine's own process is counted:** an abort, `std::process::exit` or a fault in native code in a local handler or condition. A durable engine notes each local step in a `slots` file beside its log: two 64-byte writes per task and a header write about once a second while work runs, none flushed. A step running at two unclean ends is a suspect, however soon after its start each death came. In a life that marks, suspects get the alone mark one at a time, each for `crash_window` from its start, and run beside the others; a death while a step holds the mark, a kill from outside included, is recorded as a `Crashed` verdict, and a life without marks follows. A step that ends the process early in its run, every time, reaches the dead letters after twice `max_replacements` plus 3 deaths, instead of running again after every restart. Back up and restore `slots` together with the ledger's `log/`, or delete it.
- **Healthy steps are very rarely worse off than on 0.7.1, and then they can be replayed:** a return or progress clears a suspect, nothing is counted while another durable engine is open in the process or an abandoned handler runs, and a step whose last death came later in its run than the window is never marked.
- **`Builder::crash_window`** (10 s by default) is how long a suspect holds the mark: a crash later in a step's run than about 8 s is not counted, and a larger window catches it. The **`local alone`** health part names a waiting suspect, how long it has waited, and why, and names a suspect too late for the window while it runs. The inline runner counts no such crash.
- **Shut the engine down, or drop it, before the process exits:** an exit without it gives every step still running a suspicion. See the [0.7.3 release notes](./docs/release/v0.7.3.md), which list the known limits.

## What shipped in 0.7.1

- **Remote workers:** a task taken away keeps its room until the worker no longer runs it, a new serving connection is asked first what its worker still runs, and only attempts that may have run count against the poison limit.
- **Time the engine spends on a step's request does not count against the step:** marking an at-most-once effect, recording a checkpoint or a sub-task, or recording the result.
- **Clocks:** delays and retries wait on the monotonic clock plus any suspend the system shows, and heartbeat, stall and timeout judgments leave out any stretch in which the whole engine stood still.
- **The first version on crates.io.** See the [0.7.1 release notes](./docs/release/v0.7.1.md).

## What shipped in 0.7.0

- **A commit path for many threads:** durable waits wake only their own waiters, submitted entries go to stripes with a lock each, and after a long write the committer waits for the threads it released. Eight emitters no longer run slower than one.
- **Fixes:** a memory engine frees what compaction cuts, a reopened directory compacts again, emits that start no run lead to compaction, and an event already synced is reported durable when the ledger fails right after it.
- **The measuring method:** `benches/ab/ab.sh` compares two builds alternately and pinned, voids drifting repeats and slowed-disk rounds, and counts a crashed run. The raw logs of every published figure are in `benches/results/`.
- **Measurements:** see the [0.7.0 release notes](./docs/release/v0.7.0.md), with the conditions beside every figure.

## What shipped in 0.6.0

- **Remote mode** (feature `remote`): an engine that owns its ledger listens with `Builder::listen`, and any other process builds an `Engine` with `Builder::connect(addrs, key)` in place of `dir`. That one builder line is the whole change for a local application: emits, pipelines, the monitor, cancels and dead letters go over the link, each answered once durable, and a resend after a lost connection is answered as a duplicate.
- **Remote workers:** a connected process that registers a handler serves it. The engine pushes that handler's tasks to the connections serving it, judges them as it judges local workers (probes, `Frozen`, `Stalled`, `Lost`, `Dead`), sends a `Cancel` for every task it takes away, and quarantines a worker whose failures keep succeeding elsewhere.
- **Links:** crypt-io's X25519 and pre-shared-key handshake, frames sealed with AES-256-GCM-SIV, a set of rights per key, and a door (bouncer-io) that bans a source after repeated failures. Every refusal is a security signal. The threat model, with the tests that attack each row, is in [`docs/SECURITY.md`](./docs/SECURITY.md).
- **The supervisor:** `Supervisor` starts worker processes, restarts each one that exits, and kills each one the monitor retires as dead or misbehaving.
- **The standby engine:** `Builder::standby(true)` waits for the ledger directory's lock and takes the directory over with a new term, which fences an engine still writing it. The old engine acknowledges nothing after that.
- **Breaking:** `Monitor::snapshot`, `run`, `tasks` and `DeadLetters::list` return `Result<_, MonitorError>`, since a connected engine may get no answer. A local engine always answers `Ok`; add `?`.

## What shipped in 0.5.0

- **Effect policies:** `Step::effect(Effect::AtMostOnce)` records that a step's effect started, durably, before it runs. A step whose result was never recorded is not run again: its run goes to the dead-letter queue as `EffectUnknown` for an operator to settle. It runs again only when an operator replays that letter, or when its handler itself reports a failure.
- **Built-in steps:** `Step::db_write` (through the application's `Database`), `Step::notify` (to a `Notifier`, or as an event on a topic, exactly once), `Step::email` (feature `email`, on smtp-net) and `Step::http` (feature `http`, on http-net). Each sends the step's idempotency key, or a keyed hash of it for outside systems, so a retry is safe on a target that honours it.
- **The destination check:** an HTTP step's host is resolved once and checked before anything is sent: ports 80 and 443, no loopback, private, link-local or other special ranges, including IPv6 forms that carry such an address. A refusal is a security event on the application's sink and the monitor.
- **Sealing at rest** (feature `seal`): `Pipeline::sealed(true)` encrypts the pipeline's data in the ledger with AES-256-GCM-SIV from crypt-io; keys rotate through a compaction.
- **Per-tenant quotas:** `Builder::tenant_quota(n)` caps the runs each tenant (the `tenant` header) has in flight.

## What shipped in 0.4.0

- **Pipeline files:** `Engine::load(path)` and `Engine::load_str(text)` read a strict subset of TOML into the same pipelines the builder makes. Every error names its line and column, and a file with one mistake defines nothing. The format is in [`docs/PIPELINE-FILES.md`](./docs/PIPELINE-FILES.md).
- **Conditions:** `Step::when` with a test on an event header or an earlier step's output, or a named predicate. A false condition skips the step, and the steps after it run as if it had completed.
- **Sagas:** `Step::compensate(handler)`. When a step fails for good, the run's completed steps are undone one at a time, the last one first, each with the step's output and idempotency key. A compensation that fails for good dead-letters the run, and a replay runs what is left.
- **Cancel:** `Engine::cancel(run)` stops a run; with `compensate_on_cancel(true)` its completed steps are undone first.
- **Timers:** `Step::delay` (up to 365 days) and `Step::wait_cron` keep their deadline across restarts and compactions.
- **Cron triggers:** `Pipeline::cron("0 3 * * *")`, in UTC. Each tick is recorded with the run it starts, so a restart never runs a tick twice; `catch_up` says whether ticks missed while the engine was down run once or not at all.

## What shipped in 0.3.0

- **The task monitor:** every worker has a lease slot; a heartbeat is one atomic load and two stores. One monitor thread sleeps until the next deadline and judges each task in hand: timed out, frozen, stalled, crashed, lost, or held by a misbehaving worker. A verdict fences the task (its worker's result, heartbeats and checkpoints are refused from then on), replaces a worker still inside its handler, and dispatches the step again from its last checkpoint, with every finished sub-task kept.
- **Resume:** `ctx.checkpoint(state)` is durable before it returns, and `ctx.resume()` hands it to the next worker; `ctx.subtask(name, f)` runs `f` once per run and gives later attempts its recorded result.
- **Limits on bad work:** step timeouts; a poison task goes to the dead-letter queue after `max_replacements` verdicts; a zombie cap bounds abandoned threads.
- **Monitoring:** `engine.monitor()` gives snapshots (runs, live and stuck tasks, workers, health, per-step latency) with JSON, a run's full detail including finished runs kept for `retention`, and `watch`, which pushes events as they happen. Component health is checked while work is in flight, and a watchdog restarts the monitor itself.

## What shipped in 0.2.0

- **The engine:** `Engine::open` (durable, in a directory) and `Engine::memory`; `on`, `handler`, `pipeline`; `emit` and `emit_with` (dedupe key, headers, strict matching); `dead_letters` (list, replay, discard); `run_until_idle` on the inline runner; `shutdown` with a deadline.
- **Pipelines in code:** ordered or DAG, validated when defined (names, cycles, limits), versioned so runs in flight finish on the version they started on; a step can read another step's output as its input.
- **Steps:** `Ctx` gives a handler its input, ids, attempt number, idempotency key and earlier outputs; `ctx.emit` records follow-up events with the step's completion, so they are sent once and never without it. Retries with exponential backoff and full jitter, `retry_after`, permanent failures, panics caught. A `Policy` sets retries per engine, per pipeline and per step.
- **Recovery:** a restart resumes every run in flight, arms its retry timers and sends any follow-up not yet sent. A compaction restates live runs, pipelines and dedupe keys and cuts the log.
- **Tests:** the outage crash suite at every engine step boundary (power cut at every crash point, a second cut inside recovery, failed syncs); a model test that checks the engine against a reference model and replays the ledger after every operation (10,000 cases in CI); loom models of the ready queue and retry timers; fuzzing of both decoders.

The foundation from 0.1.0 is unchanged: the ids (`RunId`, `EventId`, `Token`, `IdempotencyKey`) and the ledger with its directory lock, epochs, group commit and crash-tested recovery.

<hr>
<br>

## What is not here

- **A pub/sub bus:** in-process callbacks are `mod-events`; a topic bus is `event-distro`. events-io routes events to pipelines, durably.
- **A worker pool library:** generic job dispatch with a self-sizing controller is `task-io`. events-io ships a small fixed local runner and will run on task-io once it is published.
- **Exactly-once effects on targets that cannot honour a key:** every step completion is recorded once, and every step gets an idempotency key that stays the same across retries and restarts. A step that crashes after its effect and before its completion is recorded runs again, and the target must use the key to apply it once; or, with `Effect::AtMostOnce`, it is never run again and an operator settles it. Even then an attempt taken away, such as a remote worker cut off from the engine, can still make the effect after its letter is replayed: only a target that refuses a second request with the key stops that.
- **A storage engine:** the ledger is `wal-db`.
- **A scripting engine:** step logic is Rust code or another service. Pipeline files describe structure and policy, never code.

<hr>
<br>

## Contributing

See <a href="./dev/DIRECTIVES.md"><code>dev/DIRECTIVES.md</code></a> for engineering standards and the definition of done. Before a PR: `cargo fmt --all`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`, and the crash suite (`RUSTFLAGS="--cfg outage" cargo test --features email,http,seal --lib crash`) must be clean.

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
