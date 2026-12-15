<h1 align="center">
  <img width="90px" height="auto" src="https://raw.githubusercontent.com/jamesgober/jamesgober/main/media/icons/hexagon-3.svg" alt="Triple Hexagon">
  <br><b>CHANGELOG</b>
</h1>
<p>
  All notable changes to <code>events-io</code> will be documented in this file. The format is based on <a href="https://keepachangelog.com/en/1.1.0/">Keep a Changelog</a>,
  and this project adheres to <a href="https://semver.org/spec/v2.0.0.html/">Semantic Versioning</a>.
</p>

---

## [Unreleased]

## [0.2.0] - 2026-12-12

### Added

- `Engine`: `open` (durable, in a directory), `memory`, `builder`; `on`,
  `handler` and `pipeline` to define work; `emit` and `emit_with` (dedupe
  key, headers, strict matching), which return once the event and the runs
  it starts are durable; `dead_letters` to list, replay and discard failed
  runs; `run_until_idle` for the inline runner; `shutdown` with a deadline.
- `Builder`: `dir`, `memory`, `ledger_store` (any `wal_db::WalStore`),
  `workers`, `inline`, `max_in_flight`, `dedupe_window`, `compact_after`,
  `policy`.
- `Pipeline`, `Step`, `Retry` and `Policy`: ordered and DAG pipelines,
  validated when defined (names, triggers, cycles, inputs, limits) and
  versioned, so runs in flight finish on the version they started on. An
  identical definition records nothing. Retry settings at engine, pipeline
  and step level, the most specific winning.
- `Ctx`: a handler's input, topic, headers, ids, attempt, idempotency key,
  outputs of earlier steps, and `emit` for follow-up events, recorded with
  the step's completion and sent once.
- `StepError`: `retry`, `retry_after`, `permanent`; any error converts to a
  retry; a panic in a handler is caught as a retry.
- Retries with exponential backoff and full jitter; a step that runs out of
  attempts, or fails permanently, sends its run to the dead-letter queue. A
  replay starts a new series of attempts for the failed steps.
- Dedupe keys: a repeat inside the window answers with the first emit's runs
  and starts nothing, after a restart and after a compaction too.
- Recovery resumes runs in flight, arms retry timers and sends unsent
  follow-ups. Compaction restates live state and cuts the log.
- Worker threads with an acknowledger thread that waits for durability and
  acts on completions, so workers never wait on a flush; an inline runner
  for tests.
- `Emitted`, `PipelineVersion`, `DeadLetter`, `ShutdownReport`; the errors
  `DefineError`, `EmitError`, `CtxError`, `DeadLetterError`, `RunError`,
  `ShutdownError`; limits as constants (`MAX_PAYLOAD` and the rest).
- Tests: the crash suite at every engine step boundary; a model test against
  a reference model with ledger replay after every operation; loom models of
  the ready queue and the retry timers; the fuzz target `spec_decode`.
- Examples `quickstart` and `pipeline`; first benchmarks in
  `benches/engine.rs`.

### Changed

- Requires wal-db 1.8, which fixes a Windows durability bug in
  `truncate_before` (compaction calls it). The ledger also opens its log
  with wal-db's lock, inside its own directory lock.
- The crash suites run through the real directory ledger on wal-db's
  segmented store, on outage's simulated disk, with the disk model of each
  platform; the stand-in store is removed. The failed-sync tests fail syncs
  spread over every sync the workload makes.
- A ledger submission is now one unit, always written in one record, so
  after a crash all of its entries are present or none is. 0.1.0 could split
  a large batch across records.
- `docs/API.md` describes what shipped; the differences from the approved
  draft are listed in it and in `dev/PLAN.md` (D-020 to D-030). Step
  timeouts and `Builder::retention` move to 0.3.0.

## [0.1.0] - 2026-12-12

### Added

- `RunId` and `EventId`: opaque 16-byte ids made without a clock read or a
  shared write per id, printed and parsed as 32 hexadecimal digits.
- `Token`: a task's fencing token, `(epoch << 32) | counter`, so tokens only
  grow across restarts.
- `IdempotencyKey`: the run id and step number, plus a sub-task name for
  sub-task keys; the same across retries, replacements and restarts.
- `OpenError` and `LedgerError`, each saying what to do.
- The ledger (internal): its record format with a bounded decoder that
  checks every length and count before it allocates; an exclusive lock on
  the ledger directory; epochs; one committer thread that groups concurrent
  commits into one flush and makes each record durable before writing the
  next, so wal-db's strict open refuses only real damage; fail-stop after a
  failed sync; recovery; compaction by writing live state into the log and
  cutting its head.
- A crash suite with the outage kit: a power cut at every crash point of a
  small workload, at a bounded sample of points in a larger one of commits,
  batches and a compaction, a second cut inside the recovery, and failed
  syncs; nothing acknowledged is lost, nothing
  unsubmitted appears, tokens never go back.
- The fuzz target `ledger_decode`: the decoder never panics, and whatever
  decodes encodes back to the same bytes.
- `dev/PLAN.md`, `dev/ROADMAP.md`, `dev/DIRECTIVES.md`, and the API draft in
  `docs/API.md` for the 0.2.0 design lock.
- CI on Linux, macOS and Windows, stable and 1.89; the crash suite; a fuzz
  smoke run; `cargo audit`, `cargo deny`, and a check that every runtime
  dependency is a first-party crate.

[Unreleased]: https://github.com/jamesgober/events-io/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/jamesgober/events-io/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/jamesgober/events-io/releases/tag/v0.1.0
