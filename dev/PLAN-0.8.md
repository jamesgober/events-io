# events-io 0.8.0 plan: hardening and the readable event log

A plan, for approval before any engine code for the event log. Sources: `ROADMAP.md` v0.8.0; [EVENT-LOG.md](EVENT-LOG.md), the event log's design; `PLAN-0.7.md` (the measuring method, D-079, and O-7); the 0.7.0 release notes. Decisions taken here go into `PLAN.md` section 18 when the work that needs them lands.

## 1. What 0.8.0 delivers

- **The readable event log** ([EVENT-LOG.md](EVENT-LOG.md)): kept topics, offsets, subscribers with committed offsets, retention, compaction that waits for it, standby and restore, remote reading under a scoped `READ` right.
- **Three items left from 0.7.0:**
  - the dedupe window on a monotonic time (section 3, A1);
  - the lone `TaskStarted` flush (A2);
  - winning back B-4's 1.7% (A3).
- **The same-host link and TLS under the link** (moved from 0.6.0, D-077).
- **Hardening, the exit:** every fuzz target 24 h clean, the chaos run, a 24 h soak with flat memory and threads, an adversarial review with every finding fixed test-first, and `docs/PLATFORM-NOTES.md`. Exit: no open finding.

Done for 0.8.0 before this plan:
- delays and retries on the monotonic clock and cron on the wall clock (D-083);
- delays and retries counting a suspend on Linux, Android and Windows (D-084);
- `run_until_idle` with timer steps in a row;
- the frozen-task room fix for remote workers.

## 2. Rules for every PR

Each PR is small and lands on its own, in the order of section 3, with:

- **its test**: one that fails without the change, named in the PR;
- **its crash points**: the cuts the crash suite gains, or "none" with the reason;
- **its benchmark gate**: the PLAN-0.7 section 3 method (same-job A/B, function-aligned builds, D-071) against the build before it. No measured metric gets more than 3% worse unless the row says otherwise. A single-emitter regression is fixed, not explained.
- Shared state gets a loom model first, a new parser a fuzz target, and the model test covers every new behaviour.

## 3. Build order

### A. Before the event log

| # | PR | Test | Crash points | Gate |
|---|---|---|---|---|
| A1 | **Dedupe window on a monotonic time.** A key made in this process carries the engine's monotonic time beside its recorded wall time, and expires by the monotonic time. A key recovered at open has only the recorded time and expires by the wall clock, as today. | With the wall clock set forward an hour (the D-083 test clock), a repeat inside the real window is still a duplicate. Today it starts a second run. | None new: nothing on disk changes. The existing dedupe crash cases run unchanged. | B-3 (1 and 8 emitters) and B-4 within 3%: one more `u64` per key. |
| A2 | **The lone `TaskStarted` flush.** First measure: does a lone durable run wait for the flush of its first step's `TaskStarted`? Measure B-1 and B-8 flushes per run, and run time, on R1's disk and on a store that adds 2 ms to every flush. If the run waits, the entry rides in the next record, or goes alone at the linger limit when nothing follows. | A three-step durable run on its own takes 5 flushes, not 6. Recovery after a crash before the deferred record gives the attempt counts and at-most-once outcomes the model test expects: an at-most-once step's mark is still durable before its handler runs, so a lost `TaskStarted` costs an attempt number, never an effect. | A cut between dispatch and the record that carries the deferred `TaskStarted`, for each effect kind. | B-1 and B-8 within 3%, and their flush count per run reported. If the measurement shows no wait, the PR is the measurement and a ROADMAP note, and nothing changes. |
| A3 | **Win back B-4's completion.** 0.7.0's fixes cost 1.72% on a memory engine's completion (27 of 27 rounds, one core). Profile the completion path on function-aligned builds and find the cost; no moving code to shift placement (D-071). | The tests of the 0.7.0 fixes stay as they are: what they guard still holds. | None: no change on disk. | B-4 completion no slower than before 0.7.0's fixes, by the 0.7.0 gate's method (27 rounds, one core, aligned). |

### B. The event log

Each row names the sections of [EVENT-LOG.md](EVENT-LOG.md) it builds.

| # | PR | Test | Crash points | Gate |
|---|---|---|---|---|
| E1 | **Format 3 entries in the codec** (8): `EventsKept`, `EventsStarted`, `EventsBound`, `SubscriberAt`, `EventsSkipped`, the restated flag on `EventAccepted`, `SnapshotEnd`'s `events_next`. A record is written in format 3 only when it holds one of them. Otherwise it stays format 2. Nothing writes them yet. | Round trips. A format 2 record decodes as before. A ledger with no format 3 record opens in 0.7.0, checked against the 0.7.0 tag in CI. The codec fuzz target covers the new tags. | None: nothing writes them yet. | None on engine paths; the codec fuzz target 1 h clean. |
| E2 | **The event-log store** (2, 3): the `events/` wal-db log, its record (ledger position, topic numbers, events), `TopicNamed`, the segment's first record with the log id and the dictionary entries its events use, and room reserved for a per-event key hash (9). Not wired to the engine. | Round trips. A segment restates the names its events use. A torn tail is cut by wal-db's open. New fuzz target `events_decode`. | A torn record at the tail of `events/`. | `events_decode` 1 h clean. |
| E3 | **The tailer and `keep_events`** (2, 3): derivation from durable ledger positions, `EventsKept` and `EventsStarted`, dense offsets, the restated flag skipped, the lost tail derived again at open. `keep_events(patterns, max_age, max_bytes)`. | Section 2's test: events served past the synced point, a crash, a reopen with another kept set, and every served offset names the same event. The model test gains kept topics: the log holds exactly the kept accepted events, in ledger order. | A cut at every tailer append and sync. | No kept topic: B-1 to B-4 and B-8 within 3% (no tailer runs). Every topic kept: new bench B-17, with B-1, B-2 and B-8 within 3% of no kept topic. |
| E4 | **Compaction and retention** (3, 5): `events_next` in `SnapshotEnd`, compaction waiting for the tailer and one sync before its cut, segments dropped by age and size, `Gone`. | The model test with compactions and retention cuts. A snapshot replay knows the next offset without the events before it. | Cuts during compaction's wait, between the event-log sync and the head cut, and during a segment drop. | R-1 within 5%. Loom: compaction's wait against the tailer. |
| E5 | **Local subscribers** (4): `subscriber(name).topics().start().open()`, `poll`, `commit`, `commit_later`, `seek`. `SubscriberAt` in one slot per subscriber per group commit. Readers park on their own waiter list. The anchor rules: `OtherLog`, `Diverged`, `PastEnd`. | The model test: subscribers read their topics once each from their committed offsets, across restarts and compactions. A fetch past the end returns `PastEnd` at once. A wrong anchor returns `Diverged`. | A cut at every commit, durable and `commit_later`. | B-3 and B-4 within 3% (commits stay out of the stripes). B-17 reports a commit's cost. Loom: commit slots against the committer; the tailer's mark against parking readers. |
| E6 | **A stalled tailer** (5): `events.behind`; `max_behind` with `EventsBehind`; `max_ledger` with `ledger.full`, `LedgerFull` and `ledger_reserve`, with writes that wait in the reserve; `skip_events` with `EventsSkipped` and `Skipped`. | A failing `events/` store drives each stage in turn: the signal, kept emits refused, every emit refused with runs finishing in the reserve, recovery when it heals, and a skip that a reader meets as `Skipped`. | The ledger at `max_ledger` with runs finishing in the reserve; a cut at `skip_events`. | B-3 and B-4 within 3%: the limits are one comparison on the emit path. |
| E7 | **Standby and restore** (6): per-term `events-<t>/`, `EventsBound`, the catch-up, `NotReady`. On open after a restore: records past the ledger's end cut, missing events derived again, `EventsSkipped` for a gap that cannot be derived. | The model test with takeovers, including the old owner paused between its owner check and its append. Restore tests: a backup taken across a compaction, and one with the event log copied first. | The paused old owner across a takeover; a cut at every step of the catch-up and of the restore's open. | B-16 within 3%. |
| E8 | **Remote reading** (4): `Subscribe` and `Fetch` on the link; the `READ` grant with patterns and `read_sealed`; patterns resolved on the engine inside the grant; one `NotAllowed` whether or not the topic exists; every refusal a security signal. | A captured link shows a remote reader receiving only its events, with names, and no `TopicNamed`, numbers or topic sets. The same refusal for an existing topic and a missing one outside the grant. | A link cut at every frame of a fetch (the simulated network). | R-2 within 3%. The wire fuzz target covers the new messages. |
| E9 | **Docs and the comparison's replay**: `docs/API.md` and `docs/ARCHITECTURE.md`, the PLAN.md changes in EVENT-LOG.md section 12, B-17's results. W-5 in `compare/` is measured once the Kafka downloads are approved. Until then it reports events-io alone. | Doc tests. | None. | None. |

### C. The link

| # | PR | Test | Crash points | Gate |
|---|---|---|---|---|
| L1 | **The same-host link** (net-io `local`). | The worker and emit suites over the local transport, cut at every frame. | None new: the link holds no state on disk. | R-2 and R-3 over `local` reported beside loopback TCP. |
| L2 | **TLS under the link** (tls-net). The link's own sealing stays on top. | The suites over TLS; a wrong certificate refused and reported as a security signal. | None new. | R-2 over TLS reported beside plain TCP. |

### D. Hardening, the exit

The 24 h fuzz runs, the chaos run (panics, hangs, slow workers, killed processes, disk full, I/O errors, clock steps, suspends, network faults), the 24 h soak, the adversarial review, and `docs/PLATFORM-NOTES.md`. A finding becomes its own PR with its test, in this same form.

## 4. What changes on disk, and what 0.7.0 does with it

| Change | Written when | 0.7.0 opening that directory |
|---|---|---|
| Format 3 ledger records (the five new entries, the restated flag, `events_next`) | only in a record that holds one: from the first kept topic, subscriber commit, bound or skip | Refuses it: `OpenError::Unsupported { version: 3 }`, "the ledger uses format version 3, newer than this events-io reads; upgrade events-io". Nothing is cut or rewritten. The end-to-end test is in 0.7.0. |
| A ledger with no format 3 record (a 0.8.0 engine that never kept a topic) | always | Opens it as its own: every record is format 2. |
| `events/` and `events-<t>/` | with a kept topic | Never looks at them. With a kept topic the ledger holds format 3 records too, so 0.7.0 refuses the directory before it matters. |
| A1's monotonic key time | in memory only | Nothing to open. |
| A2's deferred `TaskStarted` | the same entry, in a later record | Opens it as before. |
| L1 and L2 | nothing on disk | Nothing to open. |

0.8.0 opens 0.7.0 directories as they are. The event log starts at the end of an older ledger, without backfill.

## 5. Not in 0.8.0

- **Keyed compaction** (EVENT-LOG.md section 7): rewriting the middle of a log is a decision of its own.
- **Several readers sharing one subscriber**, and per-key partitions (EVENT-LOG.md section 9). The format reserves the field; the feature comes later.
- **Backfill** of events accepted before the event log started.
- **Exactly-once delivery to a subscriber.** Delivery is at least once; exactly-once is the reader committing its offset with its output.
- **Delays and retries counting sleep on macOS.** The clock that counts it there (`mach_continuous_time`) needs a system call, and this crate makes none (`forbid(unsafe_code)`, no runtime dependencies). It stays documented in ARCHITECTURE, "When the wall clock changes", unless std gains such a clock.
- **The history of finished runs on a monotonic time.** Only the dedupe window moves (A1). The monitor's history kept an hour longer or shorter after a clock change does no harm.
- **Fan-out pub/sub without a durable log**: that stays in `event-distro`.
- **Published comparison figures and the other PLAN 10.2 systems.** `compare/` and its rules are built (PLAN-0.7 section 6), but Kafka's downloads and any published figure wait for approval.
