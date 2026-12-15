# events-io - Engineering Directives

> Engineering law and the definition of done for this project. Read alongside `REPS.md` (root, authoritative), [`PLAN.md`](./PLAN.md) and [`ROADMAP.md`](./ROADMAP.md). If anything here conflicts with `REPS.md`, `REPS.md` wins, except where `PLAN.md` records an approved exception. Approved exception: REPS's tokio rules do not apply; their intent (bounded concurrency, never blocking a shared executor, cancellation) is kept with threads, bounded queues and fencing.

---

## 1. What this is

events-io is the event and task pipeline engine: a durable ledger, a core state machine, a task monitor, pipelines with sagas, built-in steps, remote workers and a monitoring API. It is not a pub/sub bus, a worker pool library, a storage engine or a cryptography library (PLAN section 3).

## 2. Engineering law

- **Every task is accounted for.** A run is in flight or terminal; a step is waiting, ready, running, completed, skipped, failed or compensated. Nothing disappears, after any crash.
- **Durable before acting.** Nothing is acknowledged, dispatched or sent on the strength of a ledger record that is not yet durable (PLAN 6.3).
- **One code path.** Live state changes and recovery go through the same `apply`.
- **Fenced completions.** A result is recorded only with the task's current token.
- **Fire on touch.** No polling loops. Threads park; timers wake only when something is due.
- **Bounded everything.** Every queue, map, buffer and count has a limit checked before memory is committed.
- **Zero third-party runtime dependencies** in events-io's own code; first-party crates by published version; third-party only inside first-party crates (crypt-io, tls-net), recorded in PLAN 5.8.
- **No unsafe code.** `#![forbid(unsafe_code)]`.
- **No home-made cryptography.** crypt-io only.
- **Hostile input everywhere.** Ledger records, wire frames, pipeline files, cron expressions and HTTP responses are untrusted: limits before allocation, fuzzed decoders, typed errors, no reachable panic.
- **Error handling.** `Result` everywhere; error enums `#[non_exhaustive]`, implementing `std::error::Error`, saying what to do.
- **Production-ready.** `#![deny(missing_docs)]`; no `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!`, `dbg!` or printing in library code; every public item documented with a runnable example.
- **Simple API.** Tier 1 is four lines. One way to do each thing.
- **Cross-platform.** Linux, macOS, Windows, stable and MSRV 1.89.

## 3. Definition of done

1. Builds with zero warnings on Linux, macOS and Windows, stable and MSRV 1.89.
2. `cargo fmt --all -- --check`; `cargo clippy --all-targets` with default, all and no default features under `-D warnings`, on stable and MSRV; `cargo test` in the three modes; `cargo doc --no-deps --all-features` under `RUSTDOCFLAGS=-D warnings`.
3. `cargo deny check` and `cargo audit` pass.
4. Every public item: doc comment, runnable example, tests for `Ok` and every `Err` path.
5. Every invariant in section 4 the change touches has a test that fails if it breaks.
6. The crash suite (`RUSTFLAGS="--cfg outage" cargo test --lib crash`) passes for every step boundary the change touches.
7. loom models pass for every concurrency protocol the change touches (`RUSTFLAGS="--cfg events_io_loom" cargo test --release --lib loom`).
8. Every decoder the change touches has a fuzz target, run at least 60 seconds clean before the push.
9. `README.md`, `docs/API.md`, `CHANGELOG.md` updated; release notes before a tag.
10. Every design decision in PLAN section 18 in the same change.

Local build output goes to `D:\build\events-io` with `-j 6`; long jobs stop if C: falls below 50 GB free. Clippy runs locally on the same stable version CI installs (pinned by number, for example `cargo +1.100.1 clippy`), since a newer clippy adds lints.

## 4. Invariants

Each has at least one test named after it.

**Ledger**
- An entry acknowledged as durable survives every crash state.
- A record that fails its checksum in the middle of the log stops the open; a torn tail is cut and never acknowledged.
- Tokens only grow, across restarts.
- No two engines own one ledger directory at once.
- Compaction interrupted at any point leaves a ledger that recovers to the same state.

**Runs and steps**
- Every event acknowledged by `emit` has its runs in the ledger.
- A step runs only after every step it comes after is completed or skipped.
- At most one completion is recorded per step per run.
- A step's follow-up events are recorded with its completion or not at all.
- A run in a terminal state dispatches nothing more.

**Monitor**
- A fenced task's completion, checkpoint and sub-task records are refused.
- A heartbeat never revives a fenced task.
- A replacement resumes from the last durable checkpoint; no acknowledged sub-task runs twice.
- The number of abandoned local threads never exceeds the zombie cap.
- An idle engine makes no wake-ups.

**Sagas**
- Compensations run in reverse order of completion, each once per run with the original step's key and output.

**Security**
- No frame is decoded before its length is checked; nothing but the handshake is decoded before authentication.
- Sealed payloads never appear in plain form in ledger files.
- No payload, key or secret appears in an error, event, snapshot or log line.

## 5. Writing style

- Plain, specific prose. Banned in shipping files: "comprehensive", "robust", "seamless", "leverage", the em dash (U+2014), emoji.
- Numbers carry their unit and how they were measured; estimates are labelled.
- Commits: imperative present tense, descriptive subject.
