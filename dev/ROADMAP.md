# events-io - Roadmap

> Path from scaffold to the 0.9 beta. Design and decisions: [`PLAN.md`](./PLAN.md). Standards and definition of done: [`DIRECTIVES.md`](./DIRECTIVES.md). 1.0 is out of scope for now.
>
> **Anti-deferral rule:** no listed task moves to a later version unless this file records the move and the reason.
>
> **Every version also requires:** the DIRECTIVES section 3 definition of done; the crash suite passing at every step boundary the version adds; CHANGELOG, README, `docs/API.md` and `docs/release/vX.Y.Z.md` updated; decisions in PLAN section 18.

## v0.1.0 - Scaffold and ledger
Exit: CI green on Linux, macOS and Windows, stable and MSRV; the ledger survives every crash state of its workload with nothing acknowledged lost; the ledger decoder fuzzed with no finding.
- [x] Repository, manifest, licenses, REPS, CI, deny, clippy, rustfmt, `.gitattributes`, `.editorconfig`.
- [x] `dev/PLAN.md`, this roadmap, `dev/DIRECTIVES.md`; `docs/API.md` draft; `docs/README.md`; README; CHANGELOG.
- [x] Ids: `RunId`, `EventId`, `Token`, `IdempotencyKey`, with display and parse.
- [x] Ledger codec: every entry, bounded decoder, property round trips, fuzz target `ledger_decode`.
- [x] Ledger: open with the directory lock, epochs, append and group-committed sync, recovery with strict open, snapshot compaction with head truncation.
- [x] Crash suite: a `WalStore` over `outage::fs`; workload of appends, syncs and compactions; every crash state, second crash during recovery.
- [x] `docs/release/v0.1.0.md`.

## v0.2.0 - Design lock and local engine
Exit: `docs/API.md` approved; the model test passes 10,000 cases; the crash suite passes at every step boundary of emit, dispatch, completion, failure, retry and dead-letter with zero lost runs and zero double completions.
- [x] Core: decide and apply, run and step state, DAG readiness, shards.
- [x] Pipelines in code: `Pipeline`, `Step`, validation (names, cycles, limits).
- [x] Engine: `open`, `memory`, `builder`, `on`, `handler`, `pipeline`, `emit`, `emit_with` (key, headers, strict), `shutdown`.
- [x] `Ctx`: input, topic, ids, attempt, idempotency key, outputs, `emit` through the outbox.
- [x] Retries with backoff and full jitter, `retry_after`, permanent failures, panics caught; dead-letter queue with list, replay, discard.
- [x] Dedupe window for emit keys.
- [x] Local runner (fixed threads, parking) and inline runner with `run_until_idle`. The ready queue is not bounded by count: `max_in_flight` bounds the runs that can feed it.
- [x] Model test against a reference model, with replay at every prefix.
- [x] Crash suite extended to the engine; failpoints at every step boundary.
- [x] Fuzz target `spec_decode`; `ledger_decode` covers `DedupeKept`.
- [x] loom models of the ready queue hand-off and the retry timer wake-up (from the 0.3.0 list, done early; the lease slot and monitor models stay in 0.3.0).

Moved to 0.3.0 (PLAN D-022): step timeouts (`Step::timeout`, `Policy::timeout`) and `Builder::retention`, which need the task monitor and the run history that arrive there.

## v0.3.0 - Task monitor
Exit: every verdict produced by a fault test; replacement resumes from the last checkpoint with no sub-task repeated; loom models clean; R-2 and R-3 measured.
- [x] Lease table with lock-free heartbeats and progress; fencing on completion.
- [x] `Ctx::heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`, `is_fenced`.
- [x] Monitor thread sleeping until the earliest deadline (no heap: the slots are scanned, PLAN D-038); health scans; verdicts frozen, stalled, crashed, lost, misbehaving, timed out. `Dead` is defined and comes with remote workers in 0.6.0, the only workers that can be dead.
- [x] Replacement and resume; zombie cap; poison tasks (`max_replacements`).
- [x] Component heartbeats while busy; watchdog restart of the monitor.
- [x] Monitoring API: snapshot, run detail, tasks, watch, JSON. Dead letters stay on `Engine::dead_letters` and are counted in the snapshot.
- [x] loom models: lease slot, monitor wake-up, a retiring worker passing its wake-up on (runner hand-off done in 0.2.0).
- [x] Step timeouts (`Step::timeout`, `Policy::timeout`) and `Builder::retention`, moved from 0.2.0 (PLAN D-022); run history (`Builder::history`).
- [x] `docs/ARCHITECTURE.md`.

Moved to 0.6.0 (PLAN D-037): the `Runner` seam, whose `probe` and `retire` exist for remote workers.

## v0.4.0 - Pipeline files and sagas
Exit: the file parser and cron fuzzed clean; saga and cancel suites pass the crash suite.
- [x] Pipeline and deployment file parser (strict TOML subset), fuzz target `pipeline_file`; `Engine::load`, `load_str`.
- [x] Conditions (named predicates, header and output tests).
- [x] Compensation in reverse completion order; `CompensationFailed` dead letters.
- [x] `Engine::cancel`; `compensate_on_cancel`.
- [x] Delay step; cron parser (fuzz target `cron`); cron triggers with catch-up policy; wait-for-cron step.
- [x] Pipeline versions; in-flight runs pinned.
- [x] `docs/PIPELINE-FILES.md`.

## v0.5.0 - Built-in steps and effects (feature complete, single node)
Exit: each built-in step passes its integration suite and the crash suite; C-2 holds for DB write and HTTP with key-honouring targets; email behaviour per policy proven by crash tests.
- [x] Email step on smtp-net, `Email` value codec (fuzzed), `possibly_delivered` handling, `Message-ID` derived from the idempotency key (PLAN D-011; keyed under the wire key, D-058).
- [x] Notify step, `Notifier` trait, in-process notify to a topic.
- [x] DB write step, `Database` trait, reference in-memory database.
- [x] HTTP step on http-net and tls-net; status classification; SSRF deny list (the destination check and security events, D-059 to D-061).
- [x] Effect policies `at_least_once` and `at_most_once`; `EffectUnknown` dead letters.
- [x] Sealing at rest with crypt-io; key ids and rotation.
- [x] Per-tenant in-flight quotas (D-065).

## v0.6.0 - Remote mode
Exit: remote suites pass with worker processes killed, frozen and partitioned; attack tests pass; wire decoder fuzzed clean.
- [ ] `EIO/1` wire protocol, fuzz target `wire_decode`.
- [ ] PSK handshake, HKDF session keys, sealed frames.
- [ ] net-io transport; engine listener; worker side (`events_io::worker`).
- [ ] The `Runner` seam (moved from 0.3.0, PLAN D-037); remote runner: routes, push dispatch, probes, cancel, quarantine; the `Dead` verdict.
- [ ] Supervisor for worker processes.
- [ ] Standby engine on the ledger lock.
- [ ] `docs/SECURITY.md`.

## v0.7.0 - Optimisation and benchmarks
Exit: every target in PLAN 10.1 measured on R1 and R2; the comparison written up honestly.
- [ ] `compare/` harness with the alternatives in PLAN 10.2.
- [ ] Benchmarks B-1 to B-8, R-1 to R-3, I-1, M-1.
- [ ] Profiling and tuning; counting-allocator proofs.
- [ ] `docs/PERFORMANCE.md`.

## v0.8.0 - Hardening (alpha)
Exit: no open finding.
- [ ] Every fuzz target 24 h clean.
- [ ] Chaos run: panics, hangs, slow workers, killed processes, disk full, I/O errors, clock steps, network faults.
- [ ] 24 h soak with flat memory and threads.
- [ ] Adversarial review; every finding fixed test-first.
- [ ] `docs/PLATFORM-NOTES.md`.

## v0.9.0 - Beta
Exit: API frozen; audit recorded; 7-day soak passed. Stop here; 1.0 is my call.
- [ ] API review against the simplicity rule; migration notes for any rename.
- [ ] 7-day soak.
- [ ] `docs/STABILITY-1.0.md` draft.
