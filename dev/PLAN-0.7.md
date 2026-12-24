# events-io 0.7.0 plan: optimisation and benchmarks

A design note. **Approved on 2026-12-21**, with the decisions recorded in section 10; build in the order of section 7. Sources: `ROADMAP.md` v0.7.0; `PLAN.md` 5.2, 10.1, 10.2, 11; the 0.6.0 release notes (the release gate and the emit-loop placement finding); [`KAFKA-COMPARISON.md`](./KAFKA-COMPARISON.md). Decisions taken here go into `PLAN.md` section 18 as D-078 onward when the work that needs them lands. Departures from `PLAN.md` are marked **(changes the plan)**.

## 1. Where 0.6.0 stands against the targets

R1 (Windows 11, AMD Ryzen 9 9950X3D, NVMe), fat-LTO release builds, pinned, medians. "Old" figures are from the release that last measured them.

| Metric (PLAN 10.1) | Target | Measured | Gap |
|---|---|---|---|
| B-1 emit to durable acknowledgement, 1 emitter | p50 at most flush + 20 us | 394 us p50 beside a 378 us flush on the whole machine; 366 us beside 354 us on one CCD (2026-12-22) | met: 15 to 16 us above the flush |
| B-2 emit, durable, 64 emitters | 100,000 events/s | 107,000 events/s on the whole machine, 120,000 on one CCD; at 8 emitters 16,800 and 17,500 (2026-12-22) | met |
| B-3 in-process emit overhead, no subscriber, not durable, 1 emitter | (no separate target) | 1,270,000 events/s on the whole machine, 1,191,000 on one CCD, 1,679,000 on one core (2026-12-22, striped submission; runs of 0.05 to 0.13 s, measured again for 10 s after a warm-up before 0.7.0) | |
| B-3 in-process emit overhead, no subscriber, not durable, 8 emitters | 1,000,000 events/s on 8 cores | 3,709,000 events/s on the whole machine; 4,690,000 on 8 cores of one CCD (2026-12-22). Before: 590,000 and 1,730,000 (0.6.0 build) | **met on both, and no fall past the peak: at 64 emitters 4,886,000 on the whole machine and 5,174,000 on one CCD** |
| B-4 engine overhead per step, memory | p50 at most 2 us | one at a time, p50 1.2 to 1.5 us emit and dispatch, 1.2 to 1.7 us completion; p99 2.1 to 3.3 us and 1.6 to 2.9 us (one core to the whole machine, 2026-12-22) | met |
| B-5 durable completions | 50,000/s | 739,000/s (2026-12-21) | met |
| B-6 heartbeat | at most 20 ns, no allocation, no lock | measured in 0.3.0 | allocation not proven |
| B-7 checkpoint | one flush share | measured in 0.3.0 | |
| B-8 3-step pipeline runs, durable | 30,000 runs/s | 30,800 runs/s on the whole machine beside a 357 us flush, 32,300 on one CCD beside 324 us (2026-12-22, D-082; runs of about 0.6 s with the clock stopped when the last handler ran, void rounds not recorded; measured again for 10 s after a warm-up, the clock stopped when the last completion is durable, before 0.7.0); 16 emitters waiting each for its run, so the rate follows the flush | met on both |
| R-1 open and replay | at most 1 s per 1,000,000 entries; first task within 50 ms | 865 ms for 333,334 runs (about 1,000,000 entries), first task 33 to 98 us after the open (2026-12-21) | met |
| R-2, R-3, C-1, C-2 | as PLAN 10.1 | measured in 0.3.0 to 0.6.0 | |
| I-1 idle wake-ups | 0 per minute | 0 per minute over 8 engine threads, memory and durable (Linux CI; a control thread sleeping 100 ms reads 588 of 600) | met |
| M-1 memory per run in flight | at most 1 KiB plus data | 1,052 bytes a run besides an 8-byte payload; 2,377 besides a 1 KiB payload (2026-12-21) | 28 bytes over with a small payload; with 1 KiB about one more copy of the payload |

When this plan was written, on 0.6.0, eight emitters ran six times slower than one. That was contention in the emit path, and it was the first thing 0.7.0 was for: an event-distribution system has many producers, and it is where Kafka is strongest. Striped submission (D-081) removed it; the table has the figures since.

B-3 measures the in-process cost of an emit: nothing is delivered, handled or made durable. It appears only under that name, never as a headline and never beside a broker's figure. Event rates lead with the durable figure and its flush.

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
- **A durable rate is read beside its disk.** A durable figure whose emitters wait for their acknowledgement follows the device's flush, and a shared machine's disk slows for minutes at a time when another program writes: B-8 measured 22,000 runs/s at a 330 us flush and 4,000 at 2.2 ms, the same code. So B-8 prints the flush measured in its directory just before and just after its run (median and p99), and a run whose flush median is more than 1.5 times a quiet disk's flush (R1: 340 us) is void: its round runs again and replaces it, never averaged in, at most twice, and a job where more than half the rounds are void does not count (`benches/ab`, `FLUSH`, `FLUSH_QUIET`). The reference is fixed because a disk slowed for a whole job moves any median taken from it: one gate ran every round at 2 ms. `docs/PERFORMANCE.md` gives the flush next to every durable result, so a reader can see what the disk set.
- **Layout is checked, not assumed.** A result that may come from code placement is confirmed by moving the code (padding a function off the path) and showing how far the baseline itself swings. A fix may not rely on the library's own profile settings (alignment flags, codegen units): they do not reach an application that depends on the crate. The pad goes where it moves the hot path: one added inside the library lands after `EmitBuilder::send` and moves none of it, while one in the bench binary moves every library function, since the bench's own code is placed first.
- **One emitter's rate moves with placement alone.** The same code, placed 16 bytes differently against a 64-byte line, gives a single-emitter B-3 rate several percent apart (section 4 item 3). `docs/PERFORMANCE.md` says so beside every single-emitter figure: a difference of that size there is neither a win nor a loss.
- **Latency is open-loop.** Requests go out on a schedule, and each latency is measured from when it should have been sent, so a stall is not hidden (coordinated omission). Histograms keep p50, p99, p99.9 and the maximum.
- **Long enough to mean something.** B-1 to B-4 and B-8 run for a time, not a count: a warm-up of 2 s whose figures are dropped, then at least 10 s counted (`EVENTS_IO_BENCH_SECS`, `EVENTS_IO_BENCH_WARMUP_SECS`). A figure for publication runs 300 s. The 0.6.0 and early 0.7.0 runs lasted 0.05 to 0.6 s, with no warm-up, on a new ledger that never compacted; their figures are measured again.
- **Both builds run the same bench source.** In an A/B the old build's tree gets the new `benches/engine.rs`, which uses only the public API, so a change to the measurement never reads as a change to the engine.
- **Nothing is dropped quietly.** A run that exits with an error, or that passes the memory cap (`MEMCAP_GB`, 16 GiB by default) and is killed, is marked in its log, and a metric that one build printed and the other did not is counted: either makes the result not count (`ab.sh` exits 4). The report states how many rounds were void and ran again. Builds before 0.7.0 keep every event of a memory engine, so against them B-3 runs short: at 10 s it holds a few GB, and at 300 s its three cases would hold more than this machine has.
- **What a figure is called.** B-3 is the in-process cost of an emit, with no subscriber and nothing durable: it appears only under that name, never as a headline and never beside a broker's figure. B-8 counts 3-step pipeline runs, its clock stopped when the last completion is durable; its whole-machine figure comes first, with its flush and its void rounds.
- **The raw logs are kept.** Every published figure has its `ab.sh` logs and report committed under `benches/results/`, so a reader can check it.
- The script lives in `benches/ab/` (a shell script and a small analysis program in Rust, no Python), run by hand; CI keeps running the bench smoke test only.

## 4. Tuning, in order

Each item starts with a profile (Windows: the `perf`-equivalent ETW sampling through `wpr`; Linux: `perf record` on R2), finds the cause, and changes code. No item ships a speed-up it cannot explain.

1. **Multi-emitter emit (B-3 at 8 and 64 emitters, memory).** Inside one CCD the 8-core target is met (1.73 million events/s at 8 emitters, 2.2 million at 4). The rate peaks at 4 emitters and falls after: 1.4 million at 16, 0.55 million at 64. Across both CCDs it is 0.59 million at 8. So the cost is a shared line that moves between cores, worst between CCDs, not a slow path. Find it: the ledger's state lock and its wake-ups, the registry read lock, the id and in-flight counters, the dedupe table, the shard locks. Target: 1,000,000 events/s at 8 emitters on the whole machine, and no fall past the peak. Likely shapes, to be confirmed by the profile: shard what is per-topic or per-key, batch emits that meet at the same lock, move work out of the critical section.
2. **Durable throughput (B-2, B-5, B-8).** Group commit already shares the flush; measure how full each batch is and how long a writer waits for the next. Target the PLAN figures on NVMe on both machines.
3. **Emit-loop placement** (section 2, item 4). Compare where `EmitBuilder::send`, `accept` and the committer's hot loop land in the aligned and plain builds; try cold paths for the rare branches (the connected side, errors, quota refusals), `#[inline]` choices, and taking the local-or-connected check out of the per-event path. Done when the plain build reaches what the aligned 0.5.0 build reached, or the reason it cannot is written down.

   **Status (2026-12-22): the reason is written down; counted run pending.** The 57 functions on B-3's one-emitter path have the same instructions in four builds of main: the plain build, the function-aligned build, and two with an unused function added to the bench binary, which move every library function 32 and 16 bytes against a 64-byte line. Only where they start differs. The connected side has been cold and out of line since 0.6 (D-071). Measured on a busy machine, the rate moves several percent between these builds, and the 16-byte move gains more than full alignment does. That is placement, not code: an edit nowhere near the path can move it either way. Stable Rust cannot align a function or a loop from the source (`fn_align` is unstable), and the alignment flag does not reach an application that depends on the crate. So no change in events-io can hold a placement by construction, and none is attempted (D-071). The counted run, on a quiet machine, compares the plain build with both padded builds and the aligned one, and with the aligned 0.5.0 build for this item's target. Its figures go here.

4. **The remote link (R-2, B-16).** Many requests in flight on one connection, replies batched, frames coalesced under load. A connected producer with 64 emitters should approach the local durable rate.
5. **Memory and idle (M-1, I-1).** Measure first; change only what misses.

## 5. The gate for every change

- The section 3 method against the build before the change, on B-3 (1 and 8 emitters), B-4 and the metric the change targets. No measured metric gets more than 3% worse.
- The crash suite, model test, loom models, process suites and fuzz targets as they stand; a change to shared state gets a loom model first.
- A path that promises no allocation is proven by the counting allocator in a test that fails if it allocates.

## 6. The comparison harness

- `compare/` is its own workspace, never in events-io's dependency graph (PLAN 10.2), and may use third-party crates (`hdrhistogram`, Kafka's client). Nothing in it ships.
- One load generator drives every system through a small adapter per system (produce, consume, ack, replay), so every system sees the same schedule, payloads and keys.
- Every system is measured as a server reached over the network. For events-io that is the connected adapter; the embedded adapter's figures are reported apart, labelled embedded.
- The servers (Kafka and the PLAN 10.2 servers) run on Linux. On R1 that means a WSL2 distro of its own; published numbers come from R2.
- **What needs downloading is listed in `KAFKA-COMPARISON.md` section 8 and nothing is downloaded until it is approved.** The PLAN 10.2 servers (Temporal, Restate, NATS JetStream, BullMQ, Sidekiq) need their own list, written once the Kafka run is working.

## 7. Build order

1. Section 3's script and analysis program; B-0 beside B-1 in the same job.
2. The unmeasured metrics (section 1), on R1.
3. Section 4 item 1, the multi-emitter path.
4. Section 4 items 2 and 3.
5. `compare/` with the Kafka adapter and events-io's, on R1's Linux distro (after the downloads are approved). events-io's adapter so far is the embedded one. A connected adapter must come first: the engine in a process of its own, listening, and the load generator reaching it over its link (`compare/RULES.md`). No events-io figure stands beside Kafka's until that adapter exists. Embedded figures go only in their own column.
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
