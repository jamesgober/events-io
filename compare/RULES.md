# Rules for a fair comparison

Fixed before any number exists. The design is [`dev/KAFKA-COMPARISON.md`](../dev/KAFKA-COMPARISON.md); these are the rules every run follows. A run that breaks one is void, whatever it shows. A rule changes only in a commit of its own, before the runs it governs, and every published table names the commit of this file it followed.

No result has been published, and nothing has been downloaded for Kafka or Java.

## 1. The same machine

- **Both are servers, reached over the network.** Kafka's broker runs in its own process, and its clients reach it over TCP. events-io is measured the same way: the engine runs in its own process and listens (`listen`), and the load generator reaches it as a connected engine over its link. An engine embedded in the load generator's process skips the network and the second process: its figures are reported in a column of their own, labelled embedded, never beside Kafka's.
- Both servers (Kafka's broker, or the events-io engine) run on the same host, one after the other, never at once. They use the same disk, the same filesystem and the same mount options.
- The server gets one set of cores and the load generator another, never shared. The sets are the same for both systems and are recorded with each result.
- Nothing else benchmarks on the machine during a run. The device's flush latency (B-0) is measured at the start of every session and recorded with it. A repeat whose baseline drifts is void and runs again (PLAN-0.7 section 3).
- Versions of everything are recorded with every result: kernel, filesystem, Kafka, JDK, librdkafka, and the events-io commit.

## 2. The same durability

The headline comparison is tier T-2: **an acknowledgement means the event is flushed to disk on that machine**, on both sides.

- **events-io:** a durable engine. It flushes before it acknowledges, always (group commit: one flush covers every emit waiting for it).
- **Kafka:** one broker, `acks=all`, and the topic's `flush.messages=1`. Kafka's docs give `flush.messages` as the number of messages after which the log is forced to disk; set to 1, the broker syncs after every append before it answers ([topic configs](https://kafka.apache.org/44/configuration/topic-configs/#topicconfigs_flush.messages)). An append carries a producer's batch, so a flush covers a batch, as events-io's covers a group. Each system's own batching is allowed: it is how each one meets the same guarantee.
- **Kafka recommends replication instead of fsync.** Its docs say "we recommend you not set this and use replication for durability" (same page), and the operations guide calls replication's guarantee stronger than a local sync ([hardware and OS](https://kafka.apache.org/44/operations/hardware-and-os/)). That is a different guarantee: surviving the loss of a node, not a power cut on one. It is measured as tier T-3 (three brokers, RF 3, `min.insync.replicas=2`, no forced flush) and reported in its own column, never in T-2's.
- **Kafka's default** (no forced flush, tier T-1) is reported too, always labelled "not flushed", and never beside a flushed figure without that label. events-io has no such mode.

## 3. The same messages

- **Payloads** of 100 bytes, 1 KiB and 16 KiB, as each workload says. The bytes come from one seeded generator, are the same for both systems, and do not compress (so compression neither helps nor hurts).
- **Keys** come from 10,000 values, uniform, in one seeded sequence, the same for both.
  - In Kafka the key is the record key.
  - In events-io it travels in a header named `key`. events-io's own event key is a dedupe key, and using it would drop repeats.
- One topic name for both, and no other headers.
- **Every acknowledged event is checked on delivery** where the workload delivers. An acknowledged event that never arrives voids the run and is reported as a loss.

## 4. Latency from the intended send time

The load is open-loop, so a stall cannot hide (coordinated omission).

- Event i of a run at rate R has an intended time t0 + i/R, fixed before the run starts.
- **Latency is counted from the intended time**, not from when the call was made:
  - to the acknowledgement for a producer workload;
  - to the moment the subscriber's handler starts for an end-to-end workload.
- A sender behind its schedule sends the next event at once and skips none. Its lateness counts in every latency after it.
- A run where the generator ends more than 1% of the run's length behind its schedule could not sustain the rate. It is reported as that system's ceiling, not as a latency.
- One clock: both ends run on one host and read the same monotonic clock.
- **The generator proves itself first.** A fake system with a known delay and a known stall must come out with exactly those numbers: every latency, its maximum, and the count of events the stall delayed (`compare/gen` tests). A generator change that breaks that test publishes nothing.

## 5. Kafka's settings, from Kafka's documentation

Defaults are those of Kafka 4.4's documentation. Swept values are fixed here, before any run. The best point is reported, and the whole sweep is published beside it.

| Setting | Value | Why |
|---|---|---|
| `acks` (producer) | `all`, the default | the producer's durability control; idempotence requires `all` ([producer configs](https://kafka.apache.org/44/configuration/producer-configs/#producerconfigs_acks)) |
| `enable.idempotence` | `true`, the default | one copy of each record per send, even when retried (same page) |
| `max.in.flight.requests.per.connection` | 5, the default | the most idempotence allows |
| `linger.ms` | swept: 0, 5 (the default since 4.0), 20 | batching trades latency for throughput; both ends are shown |
| `batch.size` | swept: 16384 (the default), 65536, 262144 | as above |
| `compression.type` | swept: `none` (the default), `lz4` | the payloads do not compress; swept so no one has to wonder |
| `flush.messages` (topic) | 1 at T-2; the default (never) at T-1 and T-3 | section 2 |
| replication | T-3 only: 3 brokers, RF 3, `min.insync.replicas=2`, `unclean.leader.election.enable=false` (the default) | the durability Kafka's docs recommend |
| `num.io.threads`, `num.network.threads` (broker) | swept: 8 (default) and 16; 3 (default) and 8 | the broker's request threads |
| `group.protocol` (consumer) | swept: `classic` (the 4.4 default) and `consumer` | the 4.x protocol is opt-in in 4.4 |
| `enable.auto.commit` | `false`, committing synchronously after each polled batch; one run with the default `true`, reported apart | at least once, as events-io records each completion |
| `fetch.min.bytes`, `max.poll.records` | swept: 1 (default) and 65536; 500 (default) and 5000 | the consumer's batching |
| failure detection (W-7c) | `session.timeout.ms` (classic) or the broker's `group.consumer.session.timeout.ms` (consumer) equal to events-io's `heartbeat_timeout` plus `probe_timeout` | so detection is not what is compared |
| JVM | `-Xmx6g -Xms6g` and G1 with the "typical arguments" of Kafka's [Java version page](https://kafka.apache.org/44/operations/java-version/); the rest of memory is page cache for both | Kafka's documented starting point |

## 6. events-io's settings

A durable engine, with the dedupe window at its default (no event carries a dedupe key). Swept: `workers` 8, 16, 32; `max_in_flight` 1,024 and 16,384; in-flight emits per connection 1, 64 and 1,024.

## 7. Equal effort, and what voids a run

- Each system gets one tuning pass of the same length. A setting found later is applied to the system it helps, and every published table is run again.
- Three repeats per point; the median is reported, with the range. Each run is one minute of warm-up, then five minutes measured.
- **A run is void and is marked, never averaged in, if:**
  - a system reported an error;
  - an acknowledged event was lost;
  - the generator fell behind (section 4);
  - the baseline drifted (section 1).
- events-io "beats" Kafka on a workload only at the same tier on the same hardware: at least 1.20 times Kafka's best result on the median of three repeats, and a win or tie at p99.9. Every workload is published whatever its result.
