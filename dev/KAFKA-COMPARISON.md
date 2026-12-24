# events-io against Apache Kafka: benchmark design

A design, **approved on 2026-12-21** ([`PLAN-0.7.md`](./PLAN-0.7.md) section 10). **Nothing has been downloaded or run;** the downloads in section 8 wait for approval. It belongs to 0.7.0 ([`PLAN-0.7.md`](./PLAN-0.7.md), D-078), and its results go into a section of their own in `docs/PERFORMANCE.md`, with the losses shown as plainly as the wins, and with the method, hardware, versions, configurations and raw numbers, including every case events-io loses.

The aim is for events-io to beat Kafka on the jobs an event-distribution system runs on. This design says which jobs those are, how each is measured on both systems so neither is handicapped, and what we expect today.

## 1. What is being compared

The two systems are built differently, so the comparison maps jobs, not vocabulary.

- **Kafka** is a partitioned, replicated log. Producers append; consumer groups each read the whole log at their own offsets and commit them; data stays for the retention period and can be read again from any offset.
- **events-io** is an embedded durable event engine. An emit is matched to pipelines; each match is a run whose steps run on workers under leases, with retries, stuck-task detection, sagas and effect policies; each step's completion is recorded once. A process built with `connect` reaches the engine over an authenticated, sealed link, and can both emit and serve handlers.

| Job | Kafka | events-io |
|---|---|---|
| publish an event | `send` to a topic (idempotent producer, the 4.x default) | `emit` (embedded) or a connected engine's `emit` (over the link) |
| a group of subscribers that each get every event | a consumer group | a pipeline on the topic (one step per subscriber, its handler is the work) |
| the members sharing a group's work | the group's consumers, one partition each | the workers (local threads, or connected processes serving the handler) |
| "this event is handled" | an offset commit (usually per batch) | the step's completion, recorded durably (group commit) |
| read history again from a point | seek to an offset | **not built**: there is no readable event log (section 2, W-5) |
| survive a node | replication (RF 3, `min.insync.replicas` 2) | the standby engine on shared storage (0.6.0); a replicated ledger is after 1.0 (PLAN O-3) |

Things only one side does are stated, not measured as if comparable: Kafka's partitions, key compaction and retention-based replay; events-io's multi-step pipelines, per-step retries, leases and fencing, sagas, at-most-once effects and dedupe keys.

## 2. Workloads

Payloads of 100 bytes and 1 KiB in every workload; 16 KiB in W-1 and W-6. Keys from 10,000 values, uniform; the same key sequence for both systems. Each point runs one minute to warm up and five minutes measured, three repeats.

**W-1 One producer.** Throughput, and per-event latency to the acknowledgement.
- Kafka: synchronous (`send` then wait) and asynchronous (`send` with a callback, batching), 1 and 8 partitions.
- events-io: embedded `emit`; connected `emit` one at a time; connected with many emits in flight from one process.
- Embedded events-io has no network hop. It is reported in its own column as what embedding saves, never as like-for-like.

**W-2 Many producers.** 8, 64 and 256 producers, each a thread in the load generator, all over loopback for both (events-io connected, so both pay a network hop). Throughput and acknowledgement latency, at each durability tier (section 4).

**W-3 Fan-out.** One topic, 1, 4 and 16 consumer groups, each with 1 and 8 members. Produce at a fixed 50% of W-2's best rate; measure each group's delivered rate, whether any group falls behind, and end-to-end latency per group. events-io: one pipeline per group, workers per pipeline to match members.

**W-4 Durable acknowledgements.** One producer and 64 producers; the acknowledgement means "on disk" (tier T-2). Latency p50, p99, p99.9 and maximum, and throughput. This is the like-for-like durability case on one machine.

**W-5 Replay from an offset.** Write 10 million events, then one consumer group reads them all from offset 0; measure the read rate and the time to the first event.
- events-io has no readable event log, so it cannot do this today. It is reported as not supported, not as a slow result.
- The nearest it has (recovery replay, R-1; dead-letter replay) is not the same job and is not put in the table.
- events-io will keep a readable event log that a subscriber can read again from an offset (PLAN-0.7 O-7, decided), built in 0.8.0. Until then this workload is reported as not supported.

**W-6 End-to-end latency at fixed rates.** From the moment an event is scheduled to be produced to the moment a subscriber's handler starts, at 1,000, 10,000, 50,000, 100,000 and 250,000 events/s, and beyond until either system cannot keep up.
- Open-loop: each send has a scheduled time, and its latency counts from that time, so a stall cannot hide (coordinated omission).
- p50, p99, p99.9 and maximum from HDR histograms, with one clock because both ends run on one host.
- A rate a system cannot sustain is reported as its ceiling, not as a latency.

**W-7 Recovery after a crash.** Load at 50% of each system's best W-2 rate. Kill the process with `SIGKILL`, then measure:
- the time until producers' acknowledgements resume;
- the time until subscribers receive events again;
- events acknowledged but never delivered (must be 0 for both);
- events delivered twice.

Run in four variants:
- (a) **One node, restarted.** Kafka single broker; events-io single engine.
- (b) **Failover.** Kafka three brokers, RF 3, the leader killed; events-io engine and standby on one shared directory, the owner killed.
- (c) **A subscriber killed.** Kafka group rebalance; events-io lease verdict and redispatch. Kafka's `session.timeout.ms` and events-io's `heartbeat_timeout` plus `probe_timeout` are set equal, so detection is not what is compared.
- (d) **Cold start with 1, 10 and 100 million events on disk.** Time to accept writes and to deliver the first event.

## 3. Hardware and environment

- **R1**, the development machine: AMD Ryzen 9 9950X3D (16 cores, 32 threads, two CCDs, one with 3D V-Cache), 128 GB, two 4 TB NVMe SSDs (T-FORCE TM8FPZ004T, SanDisk Extreme), Windows 11.
- **Kafka does not support Windows**, so both systems run on Linux:
  - **On R1, a WSL2 Ubuntu distro of its own**, so other projects' distros are not disturbed. WSL2 adds a virtual disk (ext4 in a VHDX) and a virtual network, and both systems pay them. R1 numbers are for development only.
  - **Published numbers come from R2**, a bare-metal Linux machine (PLAN-0.7 O-6), with one NVMe drive given to the test, ext4 with `noatime`, and the same filesystem for Kafka's `log.dirs` and events-io's directory.
- **Cores:** the server (broker or engine) on one set, the load generator on another, never shared. On R2 the server gets one CCD and the generator the other, recorded with each result. The device's flush latency (B-0) is measured at the start of every session.
- **Multi-node variants** (W-7b with three brokers) run on one host over loopback until there are three machines and a network. The write-up says so, and network numbers wait for real machines.
- **Quiet machine:** nothing else benchmarks during a run, and the baseline rule from PLAN-0.7 section 3 applies (a repeat whose baseline drifts is void and runs again).

## 4. Fair tuning

### 4.1 Durability tiers

Every result names its tier. Where the two systems cannot be put in the same tier, the table says what each one survives.

| Tier | Survives | Kafka | events-io |
|---|---|---|---|
| T-0 memory | nothing | `log.dirs` on tmpfs, `acks=1` | memory engine |
| T-1 Kafka's default | a process crash, not a power cut | one broker, `acks=all`, no forced flush (the default `log.flush.*`) | no such mode: events-io always flushes before it acknowledges. It runs at T-2, and the table says so |
| T-2 flushed | a power cut | `log.flush.interval.messages=1`, or the topic's `flush.messages=1` (a flush per append; Kafka batches records per append, so this is a flush per batch, not per record) | durable engine (group commit) |
| T-3 replicated | losing a node | three brokers, RF 3, `min.insync.replicas=2`, `acks=all`, no forced flush | standby engine on shared storage. It survives losing the engine's machine, not the storage: a different model, stated |

### 4.2 Configuration

- **Same resources:** the same cores, disk and filesystem for both. Kafka's JVM gets a 6 GB heap (G1, Kafka's documented starting point); the rest of memory is page cache for both. Resident memory is recorded for both.
- **Sweeps fixed before any run:** each system has a configuration grid written into the harness, swept for every workload, and the best point is reported with the whole sweep published.
  - Kafka: partitions {1, 8, 32}; `linger.ms` {0, 5, 20} (the 4.x default is 5); `batch.size` {16 KiB, 64 KiB, 256 KiB}; compression {none, lz4}; `num.io.threads` {8, 16}; `num.network.threads` {3, 8}; consumer `fetch.min.bytes` {1, 64 KiB} and `max.poll.records` {500, 5,000}.
  - events-io: `workers` {8, 16, 32}; `max_in_flight` {1,024, 16,384}; in-flight emits per connection {1, 64, 1,024}.
- **Defaults on unless a workload says otherwise:** Kafka's idempotent producer (the 4.x default); events-io's dedupe window. Kafka 4.4's consumers still default to the `classic` group protocol, and the 4.x `consumer` protocol is opt-in, so both are swept.
- **Commits:** Kafka consumers commit synchronously after each polled batch, its usual at-least-once practice, and once more with auto-commit to show the difference. events-io records each step's completion, as it always does.
- **Clients:** one load generator in Rust drives both. For Kafka it uses librdkafka (through the `rdkafka` crate), Kafka's fastest client outside the JVM.
  - Kafka's own Java tools (`kafka-producer-perf-test`, `kafka-consumer-perf-test`, `EndToEndLatency`) are run beside it on W-1, W-2 and W-6. If they beat the generator, the generator is fixed before any Kafka number is published.
- **Equal effort:** each system gets one tuning pass of the same length. A configuration found later is applied to the system it helps, and every published table is rerun.
- **Versions** of everything (Kafka, JDK, librdkafka, kernel, events-io commit) are recorded with every result.

## 5. Measurement

- The load generator and adapters live in `compare/`, its own workspace (PLAN 10.2), never in events-io's dependency graph. The rules every run follows are fixed in [`compare/RULES.md`](../compare/RULES.md), which takes precedence over this design where they differ.
- HDR histograms with 3 significant digits; raw histograms are kept with the results.
- Three repeats per point; the median, with the range.
- A run where a system reported an error, lost an acknowledged event, or fell behind its schedule is marked, never averaged in.

## 6. What we expect today, and why

Expectations from what events-io measured (0.6.0, updated for 0.7.0 where its figures moved; Windows NVMe) and what Kafka is designed for. The first run replaces this table.

| Workload | Expected | Why |
|---|---|---|
| W-1 one producer, embedded | not compared | events-io's in-process emit overhead (B-3: no subscriber, not durable) is the cost of a call, not an event rate; not like-for-like, so reported apart and never beside a broker's figure |
| W-1 one producer, over the network, synchronous | events-io ahead | a remote emit's round trip is 36.5 us (R-2); a synchronous Kafka send waits for a produce request's full round trip and append |
| W-1 one producer, asynchronous / many in flight | **Kafka ahead, likely by ten times or more** | Kafka's producer batches records per request; events-io's link sends one request per emit, with no batching (PLAN-0.7 section 4 item 4) |
| W-2 many producers | **Kafka ahead** | durable, 64 emitters reach 107,000 events/s on the whole machine (B-2, 2026-12-22); a single Kafka broker takes several hundred thousand to millions of small records per second, batched. The 0.6.0 contention in the emit path is gone (D-081): the flush is now the limit |
| W-3 fan-out | **Kafka ahead, more so as groups grow** | Kafka's groups read one log; events-io writes a run per pipeline per event, so writes grow with the number of groups |
| W-4 durable acknowledgement, one producer | close; events-io may lead | both wait for one flush; events-io's path to it is shorter (no request parsing, no JVM) |
| W-4 durable, 64 producers | Kafka ahead | both fill each flush with a group; Kafka's records are batched before they reach the broker, events-io's emitters each wait for their own acknowledgement |
| W-5 replay from an offset | **Kafka; events-io cannot** | no readable event log |
| W-6 end-to-end latency, rates events-io sustains | events-io ahead at p50 and p99 | handler start follows the durable record directly, with no polling. Kafka's consumer fetches in rounds, and its producer waits up to `linger.ms` |
| W-6 above events-io's ceiling | Kafka | events-io falls behind first: each emitter waits for its flush, where Kafka's producers batch |
| W-6 p99.9 and maximum | unknown | JVM pauses against events-io's flushes and lock waits under load; measured, not guessed |
| W-7a one node restarted | events-io likely ahead | recovery replays the ledger (226 ms for 100,000 runs in 0.5.0; target at most 1 s per million entries). Kafka recovers unflushed segments and rebuilds indexes after an unclean stop |
| W-7b failover | unknown | Kafka elects a new leader in place; events-io's standby takes the directory lock and replays the fenced log. The takeover time has not been measured |
| W-7c subscriber killed | close by construction | detection timeouts set equal; what remains is redistribution, which both do quickly |

In short: today events-io should win on latency at moderate rates, on embedded use, on single-node durable latency and probably on single-node recovery. It should lose clearly on throughput with many producers, on fan-out and on replay. The first two are 0.7.0's tuning work; replay is the readable event log, built in 0.8.0.

## 7. What the result has to show

events-io "beats Kafka" on a workload only when, at the same tier and on the same hardware, it reaches at least 1.20 times Kafka's best measured result (the PLAN 10.1 commitment), on the median of three repeats, and wins or ties at p99.9. Every workload is published whatever its result.

## 8. What needs downloading

Nothing below has been downloaded. Sizes are from the mirrors' `Content-Length` and package listings, read on 2026-12-21.

| Item | Version | File | Size | Why |
|---|---|---|---|---|
| Apache Kafka, binary (Scala 2.13) | 4.4.0, released 2026-10-06, the newest on downloads.apache.org | `kafka_2.13-4.4.0.tgz`, with its `.sha512` and `.asc` | 135,295,923 bytes (129 MiB) | the broker (KRaft, no ZooKeeper), and Kafka's own perf tools for the cross-check |
| JDK for the broker (Kafka 4.x needs Java 17 or newer) | Eclipse Temurin 21.0.13 LTS, Linux x64 | `OpenJDK21U-jdk_x64_linux_hotspot_21.0.13.1_2.tar.gz` | 207,869,899 bytes (198 MiB) | runs Kafka; 21 is the LTS release most used with Kafka in production (chosen, PLAN-0.7 section 10) |
| Kafka client for the load generator | `rdkafka` 0.40.0 with `rdkafka-sys` 4.11.1, which bundles librdkafka 2.16.0 and builds it from source | crates.io | `rdkafka-sys` is 5,364,213 bytes; `rdkafka`'s other dependencies are a few MB more from crates.io | the client the generator uses for Kafka |
| Histograms | `hdrhistogram` (latest 7.x) | crates.io | under 1 MB | latency recording |
| Rust in the Linux distro | 1.100.1, minimal profile | rustc, cargo, rust-std for `x86_64-unknown-linux-gnu` | 84,930,740 + 10,932,160 + 31,378,852 bytes (121 MiB) | builds events-io and the generator on Linux |
| C build tools in the distro | Ubuntu 24.04 packages `build-essential`, `pkg-config`, `zlib1g-dev` | apt | roughly 70 to 80 MB to download (apt shows the exact figure before installing) | librdkafka's build |
| A Linux distro on R1 | Ubuntu 24.04 under WSL2, installed with `wsl --install Ubuntu-24.04` | Microsoft's distribution store | a few hundred MB (the installer shows it) | Kafka does not run on Windows. Alternative: reuse the existing `Ubuntu` distro, no download, if that distro is free to use |

Total for the first R1 run: about 0.6 GB plus the distro. Later (not now): the PLAN 10.2 servers, listed once the Kafka run works; a second Kafka-compatible broker such as Redpanda only if James wants one.

## 9. Order of work

1. Approval of this design and the downloads.
2. The distro on R1, the toolchains, Kafka and the JDK, each checked against its published checksum.
3. `compare/` with the generator and the events-io and Kafka adapters; W-1 and W-6 first, with the Java tools cross-check.
4. W-2 to W-7 on R1, as development numbers.
5. PLAN-0.7's tuning (multi-emitter path, link batching), rerunning W-1, W-2, W-3 and W-6 after each.
6. Everything again on R2, for `docs/PERFORMANCE.md`.
