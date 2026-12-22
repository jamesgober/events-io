# events-io 0.7.0 plan: optimisation and benchmarks

A design note. **Approved on 2026-12-21**, with the decisions recorded in section 10; build in the order of section 7. Sources: `ROADMAP.md` v0.7.0; `PLAN.md` 5.2, 10.1, 10.2, 11; the 0.6.0 release notes (the release gate and the emit-loop placement finding); [`KAFKA-COMPARISON.md`](./KAFKA-COMPARISON.md). Decisions taken here go into `PLAN.md` section 18 as D-078 onward when the work that needs them lands. Departures from `PLAN.md` are marked **(changes the plan)**.

## 1. Where 0.6.0 stands against the targets

R1 (Windows 11, AMD Ryzen 9 9950X3D, NVMe), fat-LTO release builds, pinned, medians. "Old" figures are from the release that last measured them.

| Metric (PLAN 10.1) | Target | Measured | Gap |
|---|---|---|---|
| B-1 emit to durable acknowledgement, 1 emitter | p50 at most flush + 20 us | 414 us p50 (B-16, standby off, 0.6.0) | flush on R1 not measured beside it; B-0 to be run in the same job |
| B-2 emit, durable, 64 emitters | 100,000 events/s | 85,500 events/s (B-16, standby off, 0.6.0) | 15% short |
| B-3 emit, memory, 1 emitter | (no separate target) | 1,030,000 events/s (0.6.0 gate) | |
| B-3 emit, memory, 8 emitters | 1,000,000 events/s on 8 cores | 1,730,000 events/s on 8 cores of one CCD; 590,000 on 16 cores across both CCDs (0.6.0 build, measured 2026-12-21) | **met inside one CCD; 40% short across both, and the rate falls as emitters pass the core count** |
| B-4 engine overhead per step, memory | p50 at most 2 us | 1.8 us emit and dispatch, 1.4 us completion | met at the median; p99 not measured |
| B-5 durable completions | 50,000/s | not measured | |
| B-6 heartbeat | at most 20 ns, no allocation, no lock | measured in 0.3.0 | allocation not proven |
| B-7 checkpoint | one flush share | measured in 0.3.0 | |
| B-8 3-step pipeline, durable | 30,000 runs/s | 10,005 runs/s (0.3.0) | three times short, and stale |
| R-1 open and replay | at most 1 s per 1,000,000 entries; first task within 50 ms | 226 ms for 100,000 runs (0.5.0) | first-task time not measured |
| R-2, R-3, C-1, C-2 | as PLAN 10.1 | measured in 0.3.0 to 0.6.0 | |
| I-1 idle wake-ups | 0 per minute | not measured | |
| M-1 memory per run in flight | at most 1 KiB plus data | not measured | |

Eight emitters run six times slower than one. That is contention in the emit path, and it is the first thing 0.7.0 is for: an event-distribution system has many producers, and it is where Kafka is strongest.

## 2. What 0.7.0 delivers

From `ROADMAP.md`, plus two items the 0.6.0 release added:

1. **One measuring method for every performance claim** (section 3), in the repository, not in a scratch script.
2. **Every PLAN 10.1 metric measured** on R1 and R2, including the ones never measured (B-5, I-1, M-1, the first-task part of R-1, B-4's p99), with counting-allocator proofs for the paths that promise no allocation.
3. **Profiling and tuning**, in the order of section 4, each change gated as in section 5.
4. **Emit-loop placement** (from the 0.6.0 gate): with every function aligned, 0.5.0's B-3 one-emitter rate rises 4 to 5% (to about 1.07 million events/s) and 0.6.0's does not.
5. **The `compare/` harness** with the PLAN 10.2 alternatives, **and Apache Kafka** **(changes the plan, D-078)**, designed in [`KAFKA-COMPARISON.md`](./KAFKA-COMPARISON.md).
6. **`docs/PERFORMANCE.md`**: method, hardware, versions, raw numbers, and where events-io loses.

## 3. The measuring method (D-079)

What the 0.6.0 release gate settled on becomes the standard for every comparison in 0.7.0 and after:

- **Same-job A/B.** The two builds alternate in one job, nine rounds, the order rotating each round, each process at High priority (Linux: `nice -n -10`) pinned to the same cores. A case with more threads than the pin set has cores measures the pin set, not the code: the 0.6.0 gate pinned to one core (0x3) and read B-3 at 8 emitters as about 160,000 events/s, where 8 cores give 1.7 million. Multi-threaded cases are measured on 8 cores of one CCD (R1: 0x5555) and on the whole machine, and reported for both. Three repeats; the figure is the median of the per-round change, with its quartiles and how many rounds the new build lost.
- **The baseline rule.** The old build's own rate is recorded per repeat; a repeat whose baseline differs from the others by more than 5%, or from a quiet machine's figure by more than 8%, is void and runs again, at most twice. The load at each repeat's start is written down. A shared machine cannot decide a result either way.
- **Layout is checked, not assumed.** A result that may come from code placement is confirmed by moving the code (padding a function off the path) and showing how far the baseline itself swings. A fix may not rely on the library's own profile settings (alignment flags, codegen units): they do not reach an application that depends on the crate.
- **Latency is open-loop.** Requests go out on a schedule, and each latency is measured from when it should have been sent, so a stall is not hidden (coordinated omission). Histograms keep p50, p99, p99.9 and the maximum.
- The script lives in `benches/ab/` (a shell script and a small analysis program in Rust, no Python), run by hand; CI keeps running the bench smoke test only.

## 4. Tuning, in order

Each item starts with a profile (Windows: the `perf`-equivalent ETW sampling through `wpr`; Linux: `perf record` on R2), finds the cause, and changes code. No item ships a speed-up it cannot explain.

1. **Multi-emitter emit (B-3 at 8 and 64 emitters, memory).** Inside one CCD the 8-core target is met (1.73 million events/s at 8 emitters, 2.2 million at 4). The rate peaks at 4 emitters and falls after: 1.4 million at 16, 0.55 million at 64. Across both CCDs it is 0.59 million at 8. So the cost is a shared line that moves between cores, worst between CCDs, not a slow path. Find it: the ledger's state lock and its wake-ups, the registry read lock, the id and in-flight counters, the dedupe table, the shard locks. Target: 1,000,000 events/s at 8 emitters on the whole machine, and no fall past the peak. Likely shapes, to be confirmed by the profile: shard what is per-topic or per-key, batch emits that meet at the same lock, move work out of the critical section.
2. **Durable throughput (B-2, B-5, B-8).** Group commit already shares the flush; measure how full each batch is and how long a writer waits for the next. Target the PLAN figures on NVMe on both machines.
3. **Emit-loop placement** (section 2, item 4). Compare where `EmitBuilder::send`, `accept` and the committer's hot loop land in the aligned and plain builds; try cold paths for the rare branches (the connected side, errors, quota refusals), `#[inline]` choices, and taking the local-or-connected check out of the per-event path. Done when the plain build reaches what the aligned 0.5.0 build reached, or the reason it cannot is written down.
4. **The remote link (R-2, B-16).** Many requests in flight on one connection, replies batched, frames coalesced under load. A connected producer with 64 emitters should approach the local durable rate.
5. **Memory and idle (M-1, I-1).** Measure first; change only what misses.

## 5. The gate for every change

- The section 3 method against the build before the change, on B-3 (1 and 8 emitters), B-4 and the metric the change targets. No measured metric gets more than 3% worse.
- The crash suite, model test, loom models, process suites and fuzz targets as they stand; a change to shared state gets a loom model first.
- A path that promises no allocation is proven by the counting allocator in a test that fails if it allocates.

## 6. The comparison harness

- `compare/` is its own workspace, never in events-io's dependency graph (PLAN 10.2), and may use third-party crates (`hdrhistogram`, Kafka's client). Nothing in it ships.
- One load generator drives every system through a small adapter per system (produce, consume, ack, replay), so every system sees the same schedule, payloads and keys.
- The servers (Kafka and the PLAN 10.2 servers) run on Linux. On R1 that means a WSL2 distro of its own; published numbers come from R2.
- **What needs downloading is listed in `KAFKA-COMPARISON.md` section 8 and nothing is downloaded until it is approved.** The PLAN 10.2 servers (Temporal, Restate, NATS JetStream, BullMQ, Sidekiq) need their own list, written once the Kafka run is working.

## 7. Build order

1. Section 3's script and analysis program; B-0 beside B-1 in the same job.
2. The unmeasured metrics (section 1), on R1.
3. Section 4 item 1, the multi-emitter path.
4. Section 4 items 2 and 3.
5. `compare/` with the Kafka adapter and events-io's, on R1's Linux distro (after the downloads are approved).
6. Section 4 item 4, the link, measured against Kafka's remote producers.
7. R2: every metric and the Kafka comparison again.
8. The PLAN 10.2 alternatives, then `docs/PERFORMANCE.md`.

## 8. Decisions proposed

- **D-078** Apache Kafka joins the PLAN 10.2 alternatives, measured as `KAFKA-COMPARISON.md` sets out. Reason: the crate is to carry an event-distribution business, whose reference system is Kafka, not a job queue.
- **D-079** The section 3 method is the standard for every performance claim, in release notes and in `docs/PERFORMANCE.md`.
- **O-6 (open)** R2, the Linux machine: which machine, its CPU, memory, disk and kernel. 0.7.0's exit needs it.
- **O-7 (decided, section 10)** events-io keeps a readable event log that a subscriber can read again from an offset (Kafka's replay, `KAFKA-COMPARISON.md` W-5), built in 0.8.0; its design note is written during 0.7.0.

## 9. Questions for review

Answered in section 10.

## 10. Approval (2026-12-21)

1. D-078 (Kafka joins the alternatives) and D-079 (the section 3 method for every performance claim): accepted.
2. Section 4's order, the multi-emitter path first: approved. Six times short at 8 emitters is the gap that matters most against Kafka.
3. Kafka gets its own section in `docs/PERFORMANCE.md`, with the losses shown as plainly as the wins.
4. O-7 decided: events-io keeps a readable event log that a subscriber can read again from an offset, built in 0.8.0. A short design note (retention, offsets per subscriber, compaction, how it sits beside the ledger) is written during 0.7.0 for review. Until it ships, the comparison reports replay as not supported.
5. Every comparison table keeps its durability tier, so events-io (always flushed) is never shown against Kafka's default without saying so.
6. JDK 21 for Kafka, once the downloads are approved.
7. O-6 (R2) and the downloads in `KAFKA-COMPARISON.md` section 8 wait for my decision. Until then, section 7's steps 1 to 4 are built on R1 with nothing downloaded.
