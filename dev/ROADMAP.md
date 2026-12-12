# events-io - Roadmap

> Path from scaffold to the 0.9 beta. Design and decisions: [`PLAN.md`](./PLAN.md). Standards and definition of done: [`DIRECTIVES.md`](./DIRECTIVES.md). 1.0 is out of scope for now.
>
> **Anti-deferral rule:** no listed task moves to a later version unless this file records the move and the reason.
>
> **Every version also requires:** the DIRECTIVES section 3 definition of done; the crash suite passing at every step boundary the version adds; CHANGELOG, README, `docs/API.md` and `docs/release/vX.Y.Z.md` updated; decisions in PLAN section 18.

## v0.1.0 - Scaffold and ledger
Exit: CI green on Linux, macOS and Windows, stable and MSRV; the ledger survives every crash state of its workload with nothing acknowledged lost; the ledger decoder fuzzed with no finding.
- [x] Repository (private), manifest, licenses, REPS, CI, deny, clippy, rustfmt, `.gitattributes`, `.editorconfig`.
- [x] `dev/PLAN.md`, this roadmap, `dev/DIRECTIVES.md`; `docs/API.md` draft; `docs/README.md`; README; CHANGELOG.
- [x] Ids: `RunId`, `EventId`, `Token`, `IdempotencyKey`, with display and parse.
- [x] Ledger codec: every entry, bounded decoder, property round trips, fuzz target `ledger_decode`.
- [x] Ledger: open with the directory lock, epochs, append and group-committed sync, recovery with strict open, snapshot compaction with head truncation.
- [x] Crash suite: a `WalStore` over `outage::fs`; workload of appends, syncs and compactions; every crash state, second crash during recovery.
- [x] `docs/release/v0.1.0.md`.

## v0.2.0 - Design lock and local engine
Exit: `docs/API.md` approved; the model test passes 10,000 cases; the crash suite passes at every step boundary of emit, dispatch, completion, failure, retry and dead-letter with zero lost runs and zero double completions.
- [ ] Core: decide and apply, run and step state, DAG readiness, shards.
- [ ] Pipelines in code: `Pipeline`, `Step`, validation (names, cycles, limits).
- [ ] Engine: `open`, `memory`, `builder`, `on`, `handler`, `pipeline`, `emit`, `emit_with` (key, headers, strict), `shutdown`.
- [ ] `Ctx`: input, topic, ids, attempt, idempotency key, outputs, `emit` through the outbox.
- [ ] Retries with backoff and full jitter, `retry_after`, permanent failures, panics caught; dead-letter queue with list, replay, discard.
- [ ] Dedupe window for emit keys.
- [ ] Local runner (fixed threads, bounded queue, parking) and inline runner with `run_until_idle`.
- [ ] Model test against a reference model, with replay at every prefix.
- [ ] Crash suite extended to the engine; failpoints at every step boundary.

## v0.3.0 - Task monitor
Exit: every verdict produced by a fault test; replacement resumes from the last checkpoint with no sub-task repeated; loom models clean; R-2 and R-3 measured.
- [ ] Lease table with lock-free heartbeats and progress; fencing on completion.
- [ ] `Ctx::heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`, `is_fenced`.
- [ ] Monitor thread on a deadline heap; health scans; verdicts frozen, stalled, crashed, dead, lost, misbehaving.
- [ ] Replacement and resume; zombie cap; poison tasks (`max_replacements`).
- [ ] Component heartbeats while busy; watchdog restart of the monitor.
- [ ] Monitoring API: snapshot, run detail, tasks, dead letters, watch, JSON.
- [ ] loom models: lease slot, runner hand-off, monitor wake-up.
- [ ] `docs/ARCHITECTURE.md`.

## v0.4.0 - Pipeline files and sagas
Exit: the file parser and cron fuzzed clean; saga and cancel suites pass the crash suite.
- [ ] Pipeline and deployment file parser (strict TOML subset), fuzz target `pipeline_file`; `Engine::load`, `load_str`.
- [ ] Conditions (named predicates, header and output tests).
- [ ] Compensation in reverse completion order; `CompensationFailed` dead letters.
- [ ] `Engine::cancel`; `compensate_on_cancel`.
- [ ] Delay step; cron parser (fuzz target `cron`); cron triggers with catch-up policy; wait-for-cron step.
- [ ] Pipeline versions; in-flight runs pinned.
- [ ] `docs/PIPELINE-FILES.md`.

## v0.5.0 - Built-in steps and effects (feature complete, single node)
Exit: each built-in step passes its integration suite and the crash suite; C-2 holds for DB write and HTTP with key-honouring targets; email behaviour per policy proven by crash tests.
- [ ] Email step on smtp-net, `Email` value codec (fuzzed), `possibly_delivered` handling.
- [ ] Notify step, `Notifier` trait, in-process notify to a topic.
- [ ] DB write step, `Database` trait, reference in-memory database.
- [ ] HTTP step on http-net and tls-net; status classification; SSRF deny list.
- [ ] Effect policies `at_least_once` and `at_most_once`; `EffectUnknown` dead letters.
- [ ] Sealing at rest with crypt-io; key ids and rotation.
- [ ] Per-tenant in-flight quotas.

## v0.6.0 - Remote mode
Exit: remote suites pass with worker processes killed, frozen and partitioned; attack tests pass; wire decoder fuzzed clean.
- [ ] `EIO/1` wire protocol, fuzz target `wire_decode`.
- [ ] PSK handshake, HKDF session keys, sealed frames.
- [ ] net-io transport; engine listener; worker side (`events_io::worker`).
- [ ] Remote runner: routes, push dispatch, probes, cancel, quarantine.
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
Exit: API frozen; audit recorded; 7-day soak passed. Stop here; 1.0 needs the coordinator's and James's go.
- [ ] API review against the simplicity rule; migration notes for any rename.
- [ ] 7-day soak.
- [ ] `docs/STABILITY-1.0.md` draft.
