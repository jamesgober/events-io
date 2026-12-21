# events-io 0.6.0 plan: remote mode

A design note. **Approved on 2026-12-20**, with the conditions recorded in section 10; build in the order of section 8. Sources: `ROADMAP.md` v0.6.0; `PLAN.md` 6.8, 6.9, 6.11, 6.12, 4.3, T-4 to T-8, D-009, D-016, D-037, O-3; WASP W-36. Decisions taken here go into `PLAN.md` section 18 as D-066 onward when the code that needs them lands. Departures from `PLAN.md` 6.11 and `docs/API.md` are marked **(changes the plan)**.

## 1. What an application sees

One `Engine` type, one build. Where the ledger lives is the only thing an application chooses:

```rust
// Single node, as today: this process owns the ledger.
let engine = Engine::builder().dir("data/events").build()?;

// The engine host: the same, plus a listener and the keys it accepts.
let engine = Engine::builder()
    .dir("data/events")
    .listen("0.0.0.0:7400")
    .peer_key(PeerKey::new("web", 1, &web_key).rights(Rights::EMIT | Rights::DEFINE | Rights::SERVE))
    .build()?;

// Any other process (an app, a worker): `dir` becomes `connect`. Nothing else changes.
let engine = Engine::builder()
    .connect(["events-1:7400", "events-2:7400"], RemoteKey::new(1, &web_key))
    .build()?;

engine.on("listing.published", publish)?;              // defined on the engine, served from here
engine.emit_with("listing.published", &body).key(&id).send()?;
```

- In a connected process, `emit`, `on`, `handler`, `pipeline`, `load`, `monitor`, `dead_letters` and `cancel` work on the engine's state over the link, each checked against the key's rights. A handler registered in a connected process is served from it: the engine sends that handler's tasks to this process, and its `Ctx` behaves as it does locally (checkpoints are durable before `checkpoint` returns, sub-tasks run once).
- Calls that belong to the ledger's owner (`compact`, `unseal`, seal keys, `ledger_store`) are refused in a connected process with `OpenError::InvalidConfig` at build, or a typed `RemoteError::NotOwner` at call time.
- The deployment file says the same thing without code: `[node] mode = "single" | "engine" | "connect"`, `listen = "..."`, `connect = ["...", "..."]`. Keys never go in files (D-014); they come from the application.
- **(changes the plan)** `docs/API.md` drafted a separate `events_io::worker::connect(..).handler(..).serve()`. It goes: a worker is an `Engine` built with `connect` that registers handlers. One type, one way to register a handler, and a local app goes remote by changing one builder line.

## 2. One build: a cluster of one (W-36)

W-36: single-node and cluster are the same code; single-node runs as a cluster of one over an in-process link, so the cluster path runs on every site; no cluster listeners or background work start unless configured.

events-io meets it like this:

- **One message set.** Everything that crosses between the engine core and the outside is one set of messages: emit, define, serve, task, heartbeat, effect started, checkpoint, sub-task, complete, compensated, fail, skip, ack, probe, cancel, query, `NotOwner`, bye. Built (item 1, D-066) as typed methods on a `ToCore` trait, one per request and its reply, and a `ToPeer` trait that hands out tasks, rather than one enum with a reply enum, so no reply can be of the wrong kind.
- **One seam, two links.** The in-process link is the core itself: every message is a function call, with no encoding, no copy of payloads (they are `Arc`), and no thread hop that the local path does not already have. The network link encodes each message as an `EIO/1` frame over net-io.
- **The local runner is a peer on the in-process link.** Its workers receive `Task`, send `Heartbeat`, `Checkpoint`, `Complete`, and wait for `Ack`, through the same dispatch, lease, fencing and completion code a remote worker uses. Local emits go through the same `Emit` path. So every single-node test, the crash suite and the model test exercise the remote code path, as W-36 asks.
- **Nothing starts unless configured.** With no `listen`, no listener, no accept thread, no handshake code runs. With no `connect`, no client thread runs.
- **Data formats are the same** in both modes: the ledger is the engine's, whichever process emitted or ran the step. Going from one process to several needs no conversion.
- **Cost budget.** The in-process link must not make single-node slower. Gate for item 1: B-3 (emit) and B-4 (one-step run) within 3% of 0.5.0 at the median, measured alternately and pinned as in the 0.5.0 notes. If it misses, the link is reworked before it merges; it does not ship slower.
- **CI, as W-36 asks:** every suite runs single-node, and the remote suites run an engine, two worker processes and an emitter with injected faults (section 7).

## 3. Transport

All published, all first-party, all already in events-io's dependency tree or one step from it.

| Piece | Crate | Why |
|---|---|---|
| connections, listener, limits, drain | `net-io` 0.8.12 (pin `>=0.8.12, <0.9`; 0.8.13 is not published) | threads, no async runtime, no third-party deps; server push through a `Session` per connection; `Gate` before any byte is read; `Limits` for connections per source, handshake timeout, minimum rate, output budget; drain with a deadline; fuzzed, fault-injected and soaked. Already in events-io's lockfile through tls-net |
| optional TLS underneath | `tls-net` 0.13 (feature `tls`) | already used by the HTTP step; mutual TLS (`ClientAuth::required`) for deployments that want certificates |
| same-host link | `net-io` `local` (Unix socket, Windows named pipe) | `listen_local` / `connect_local`, for an engine and workers on one machine |
| framing | events-io's own `EIO/1` codec | a 4-byte length checked against `max_frame` before reading; about 40 lines, fuzzed. `wire-codec` would do it, but its published state is unconfirmed, and `rpc-io` is JSON and does not sit on net-io without its sans-IO path |

How it is driven:

- **Engine side:** a net-io `Server`. Each connection has a `Session` that owns a bounded queue of outgoing messages. The dispatcher pushes a task onto the queue and posts a wake through the `Completer` (net-io may merge wakes, so the queue, not the wake, is the source of truth). A full queue is back-pressure: the task stays ready in its shard, as it does when the local runner is full (6.8). `Step::Park` keeps an idle worker link open without reads timing it out.
- **Client side:** `TcpConnection::connect_retry` with backoff over the address list. net-io client connections cannot be split for duplex use, so one thread per connection interleaves reads (short read timeout) with heartbeats and outgoing frames.
- **Timeouts:** net-io's blocking idle timeout defaults to 5 s; events-io sets it above three heartbeat intervals and sends a heartbeat or a frame at least every interval (default 1 s), so a quiet link is never cut by the transport.
- **Gaps owned by events-io:** framing and the message schema, the per-connection queue, reconnect and lease recovery above net-io's socket reconnect.

## 4. Authentication, encryption and the door

**(changes the plan: D-016)** The plan's handshake (random nonces, HKDF over the pre-shared key) is replaced by crypt-io's own `kex::Handshake`, published in 1.12: X25519 ephemeral keys plus the pre-shared key, through HKDF-SHA256, with a domain label, both public keys and a context. Same job, no cryptography of ours, and it adds forward secrecy: a key stolen later does not open recorded traffic.

- **Keys:** each peer key has a key id, a 32-byte secret (crypt-io's minimum), a name for the audit trail, and rights. The engine accepts several ids at once, so keys rotate without downtime. Held in crypt-io's wiping types. An application that keeps keys in `key-vault` passes them in; events-io does not depend on it (it brings third-party crates outside crypt-io).
- **Handshake:** `Hello { version, key_id, x25519_public }` is the only frame decoded before authentication, with a handshake timeout. The context bound into the keys is `EIO/1`, the key id and the role. There is no separate confirmation message: the first sealed frame (`Welcome`) failing to open is a failed handshake, as crypt-io's KEX notes describe.
- **Frames:** sealed with AES-256-GCM-SIV (crypt-io, the feature `seal` already uses), one key per direction, the nonce a per-direction counter, the frame header as associated data. The receiver requires the counter to be exactly one more than the last, so frames cannot be replayed, reordered, dropped silently or moved between connections (T-7). Frame keys come only from the handshake: each connection has its own, and they are never reused across connections or written anywhere. A connection rekeys by reconnecting after 2^32 frames or 24 hours, whichever comes first: the counter is 64 bits, so that is 2^32 times short of its limit, and well inside AES-GCM-SIV's bounds for one key. crypt-io's ChaCha20-Poly1305 takes no caller nonce, so it would need a random nonce and 12 more bytes per frame; benchmark R-6 measures both and the choice is recorded.
- **Rights:** `EMIT`, `DEFINE`, `SERVE` (optionally limited to named handlers), `MONITOR`, `OPERATE` (dead letters, cancel). Checked on the engine for every frame; a frame beyond the key's rights is refused and reported.
- **Remote define:** any key with `DEFINE` may define and redefine pipelines. Every define and redefine from a link is an audit record and a security signal (`remote.define`), both naming the key id and its name. The host can turn remote define off (`Builder::remote_define(false)`, or `remote_define = false` in the deployment file); a define from a link is then refused and reported.
- **Workers are not trusted with tasks they were not given (T-5):** every `Task` carries the token and a 64-bit random lease secret; `Complete`, `Fail`, `Checkpoint` and `Heartbeat` must present both, compared in constant time (crypt-io's tag compare).
- **The door:** net-io's `Gate` admits or refuses a connection before any byte is read, and its `Limits` bound connections per source, handshake time and minimum rate (slowloris, T-6). `bouncer-io` 0.12 (published, feature `net-io`) implements that `Gate` with strikes and bans: a failed handshake, a malformed frame or a slow peer is a strike, and repeated strikes ban the source. This adds `bouncer-io`, `better-bucket`, `clock-lib` and `rate-net` (all first-party and published) to the dependency allowlist under feature `remote`; their trees are checked by the allowlist script before the item merges.

**Security objects join the bridge, never isolated.** The bridge (dispatch-io in a process, relay-io across processes) and the `sec-signals` record are designed but not built, and on hold. Until they exist:

- Every refusal is a `SecuritySignal` to the application's `SecuritySink` and a `MonitorEvent::SecurityRefusal` on the monitor, never a silent drop: unknown key id, failed handshake, frame failed to open, counter out of order, oversize frame, rights exceeded, lease secret wrong, banned source, connection limit.
- bouncer-io's and net-io's own events are forwarded into the same sink, so the application wires one sink and sees everything.
- `SecuritySignal` grows optional `peer` (address), `key_id` and `connection` fields; its HTTP fields (`run`, `pipeline`, `step`, `host`, `port`) become optional, since a handshake failure has none. Pre-1.0, so this is allowed; it is in the changelog.
- When the bridge ships, events-io adds a sink that forwards to it; nothing else changes.

## 5. Failure behaviour and the order of writes

The rule from 0.1.0 stands: the engine's ledger is the only durable state, and nothing is acknowledged before the record that it acknowledges is durable. The network adds no durability and no acknowledgement of its own.

### 5.1 A remote emit

| # | Who | What | Durable? |
|---|---|---|---|
| 1 | client | the emit has a key: the application's, or one the client generates for this call | no |
| 2 | client | sends `Emit { key, topic, headers, payload }` | no |
| 3 | engine | dedupe lookup; quotas; `EventAccepted` (with the key and its runs) submitted to the ledger | written |
| 4 | engine | applies it in memory under the shard locks (a repeat of the key now waits on this record), then waits for the record to be durable; nothing leaves the engine, reply or dispatch, before that | **yes** |
| 5 | engine | sends `Emitted { event, runs, duplicate }` | |
| 6 | client | returns `Ok(Emitted)` | |

| What fails | What happens |
|---|---|
| the link drops before 3 | the client resends with the same key on a new connection; the event is recorded once |
| the engine crashes during 3, before the record is durable | nothing was recorded (wal-db's strict open cuts only a torn tail); the resend records it |
| the engine crashes, or the link splits, after 4 and before 6 | the resend carries the same key; the dedupe entry is part of the durable `EventAccepted` and is rebuilt on replay, so the reply is `duplicate: true` with the first emit's runs. Exactly once per key |
| the client crashes after 2 | with an application key, the application's own retry dedupes as above. With a generated key the key is lost, and a retry may record the event twice. Documented: give a key when an event must be recorded once |
| a split lasts longer than `remote_timeout` (default 30 s) | `emit` returns `EmitError::Unavailable { after }`; nothing is buffered on the client in 0.6 |

- A resend must arrive inside the dedupe window. Generated keys are kept for a shorter window of their own (`remote_resend_window`, default 15 minutes), so unkeyed remote emits do not fill the dedupe table for 24 hours.
- A client-side ledger (store and forward while the engine is unreachable) is not in 0.6. It would be a second durable store with its own crash semantics; it is recorded in section 19 of `PLAN.md` as an idea.

### 5.2 A step on a remote worker

| # | Who | What | Durable? |
|---|---|---|---|
| 1 | engine | the record that made the step ready is durable (as today) | yes |
| 2 | engine | `TaskStarted { token }` appended, not awaited (D-009) | no |
| 3 | engine | sends `Task { run, step, token, lease_secret, input, key, attempt, checkpoint, subtasks }` | |
| 4 | worker | at most once only: sends `EffectStarted`; the engine makes it durable and sends `Ack`; only then does the handler run | **yes** |
| 5 | worker | heartbeats while the handler runs; a `Checkpoint` or `Subtask` is durable on the engine before its `Ack` returns to the handler | yes, each |
| 6 | worker | sends `Complete { token, lease_secret, output, emits }` | |
| 7 | engine | checks the token and secret under the shard lock; `StepCompleted` and the outbox written | written |
| 8 | engine | waits for durability, then sends `Ack { Recorded }` | **yes** |
| 9 | worker | drops its copy of the result | |

| What fails | What happens |
|---|---|
| the worker crashes before 6 | heartbeats stop; the monitor's verdict (`Lost`, or `Dead` once probes fail) fences the token (`TaskFenced`) and the step is dispatched again with a new token and the same idempotency key. At most once: if step 4 is durable, the run dead-letters as `EffectUnknown` instead |
| the worker crashes after 6, before 8 | if 8 happened the step is done; if not, as above. The step's record is written once either way |
| the engine crashes after 8's record is durable, before the `Ack` is sent | the worker keeps the result, reconnects through its address list (to the restarted engine or the standby), and resends `Complete`. The step is already completed, so the reply is `Ack { Already }` and the worker drops it |
| the engine crashes before 7's record is durable | after recovery the step is ready again and is dispatched with a token from the new epoch. The worker's resend carries the old token and gets `Ack { Refused }`; it drops the result. The effect may run twice; the idempotency key makes that safe on targets that honour it (as since 0.2.0) |
| the link splits | engine side: the same as a frozen worker. Heartbeats stop reaching it, the verdict fences the token, and the step runs elsewhere. Worker side: the task came with its lease length; when the worker cannot renew for that long, it marks the task fenced (`Ctx::is_fenced` turns true, as when the engine fences a local task), stops sending, and drops the result. A late `Complete` from the far side of the split is refused by its token (T-4, T-5) |
| a worker sends a result for a task it was not given | refused by the lease secret; a security signal |
| the link drops and the worker reconnects within the heartbeat timeout | a lease belongs to its token and secret, not to the connection: the worker resumes heartbeats on the new connection and keeps its tasks. Rekeying (section 4) works the same way |

### 5.3 The engine itself

- **Standby engine (conditional).** A lock on shared storage is not fencing by itself: NFS and SMB locks can be lost silently, and an old engine that was paused (a long stall, a frozen VM) can wake and write after the standby took over. So item 7 is built only once this section says how an old engine is stopped from writing and acknowledging, and a crash-suite test freezes the old engine across a takeover and passes. If that cannot be made sound on shared storage, 0.6.0 ships without the standby, failover is left to cluster mode on raft-io, and `NotOwner` stays reserved either way. Clients and workers keep their address list in both cases.
- **The candidate, to be proven before item 7:**
  - Each epoch writes only to segment files of its own; no file is ever written by two engines. An old engine that wakes can only append to its own old files.
  - Taking over: the standby makes a new owner record durable (the epoch, in a small file it alone writes), then measures how long the old engine's last segment is, and records that length in its first entry. Every replay reads the old epoch's files only up to that recorded length, so anything an old engine appends later is never read.
  - Acknowledging: after a group commit is durable and before anything it holds is acknowledged, the committer reads the owner record. A newer epoch means it fails closed: nothing is acknowledged and the engine stops.
  - Why that is enough: the old engine acknowledges a record only if it read the owner record after the record was durable and found itself still the owner. The standby measures the old files only after its owner record is durable. So any record that was acknowledged was durable before the takeover, and lies inside the measured length. A record durable after the takeover is never acknowledged, and a client's resend with the same key records it again under the new engine.
  - What it needs: the owner record must be visible to another host once it is durable (NFS close-to-open consistency gives this to a reader that opens the file afresh; SMB is to be checked), and the ledger must keep segments per epoch, which may need a wal-db change (to be raised as a gap). It costs one small read per group commit, measured before item 7.
- **Built (D-076).** The candidate holds, with terms apart from epochs, an append-only owner file, the bound in a file of its own, no wal-db change, and one hazard added: a paused engine's late head cut, covered by acknowledging `SnapshotEnd` only after the owner check. The crash suite freezes the old engine before a write, after a durable write and before a head cut, with a cut at every step of both engines.
- **The ledger's durability and dedupe** do not change: the group commit, strict open, epochs and compaction are the 0.5.0 ones. Remote mode is a new way in, not a new store.

## 6. The dist suite

| Crate | State | In 0.6.0 |
|---|---|---|
| raft-io 1.4.1 | published, sans-IO, a cluster of one by `RaftConfig::single` | **not yet.** A replicated ledger needs a record-level ledger interface and a way to fence an old leader in place of the OS lock; events-io has neither. `wal_db::WalStore` is a byte-file trait (`write_at`, `sync`, `truncate_before`), so O-3's "over raft-io, behind WalStore" is the wrong layer and is corrected (below) |
| pulse-dist 0.1.0 (membership; it was called swarm-dist, a name now used by the bulk-delivery crate) | unpublished, held for the patent decision | **not yet.** Workers are clients of one engine, so their presence comes from their connections and probes |
| topo-dist, sim-dist, quota-dist | unpublished | **not yet.** quota-dist's escrow counters fit per-tenant quotas across several engines, later |
| enterprise-io | a plan only | W-36's cluster mode waits on it |

So 0.6.0 depends on none of them, and says why in `PLAN.md`. What it does now is shape three internal seams so cluster mode slots in without changing the public API:

1. **Ledger ownership:** acquire, held, epoch, lost. The 0.6.0 implementation is the file lock; a Raft leadership lease later. The standby engine becomes "wait for ownership".
2. **A record-level ledger** above `WalStore`: append a batch, a durable position, replay from a position, a snapshot hook. Shaped like raft-io's `Propose` and `Apply { index }`, so a replicated ledger can implement it. `WalStore` stays the local backend.
3. **Worker presence:** `Up`, `Suspect`, `Dead`, `Left`, pulse-dist's vocabulary, fed in 0.6.0 by connections, heartbeats and probes, and later by membership.

They stay crate-private until a second implementation exists (as the `Runner` seam waited for one, D-037). O-3 in `PLAN.md` is rewritten to name the record-level seam and ownership fencing instead of `WalStore`.

## 7. Tests

- **A simulated network.** A test transport under the network link that runs the network link's code over memory, with a fault script: drop a frame, cut the connection after a given frame, delay, duplicate a reconnect, split one way or both ways. Deterministic, seeded, and fast enough for the crash suite.
- **Crash suite in remote mode** (outage kit): the engine on the simulated disk, an emitter and two workers on the simulated network. The engine crashes at every crash point, and the network is cut at every frame boundary of every exchange in section 5. Checks, in every state: every acknowledged emit is recorded exactly once per key; every step's completion is recorded once; no acknowledged completion, checkpoint or sub-task is lost; at-most-once steps never run twice; C-2 holds against a key-honouring target; a split never lets a fenced worker's result in.
- **Process suites** (the ROADMAP exit): real worker processes killed, frozen (suspended) and partitioned (through a proxy that drops traffic), and a standby engine taking over from a killed one. On Windows locally and on Linux in CI, at one node and at engine plus two workers.
- **Model test:** new operations (connect, disconnect, split, heal, resend) on the client side; the live state must still equal a replay after every operation.
- **Attack tests** for T-5 to T-8 and the new refusals: wrong key, unknown key id, replayed, reordered and spliced frames, oversize frames, slowloris, a worker completing another worker's task, rights exceeded, a banned source. Each test checks the refusal and that the security signal reached the sink and the monitor.
- **Fuzz:** `wire_decode` (frames before and after authentication), `hello` (the one frame read before authentication).
- **loom:** the per-connection queue with merged wakes; the worker's lease renewal against its expiry.
- **Plants** (a bug planted on purpose; the named test must fail, or the test is not good enough):

| Plant | Must be caught by |
|---|---|
| send `Emitted` before the record is durable | crash suite (an acknowledged emit lost) |
| generate a new key on resend instead of reusing it | crash suite with a cut after `Emit` (a duplicate event) |
| accept `Complete` without checking the token | split test and attack test |
| skip the counter check on frames | replay and reorder attack tests |
| reply `Refused` where `Already` is due | engine-crash-after-write test (a worker would report a failure for a recorded step) |
| a worker that ignores its lease after a split | split test (a late effect after fencing) |
| drop the security signal on a failed handshake | signal assertion in the attack test |
| run an at-most-once handler before `EffectStarted` is acknowledged | crash suite (an effect without its mark) |

- **Benchmarks**, next to the local numbers, pinned and alternated as in 0.5.0:

| Case | What |
|---|---|
| R-1 (A/B) | B-3 and B-4 against 0.5.0: the in-process link's cost, budget 3% |
| R-2 | remote emit round trip over loopback, plain and TLS, against local emit (B-3 per event) |
| R-3 | a one-step run on a remote worker, dispatch to `Ack`, against B-4 |
| R-4 | throughput with 1, 8 and 64 emitters and workers |
| R-5 | the handshake (X25519 and HKDF) |
| R-6 | sealing a frame: AES-256-GCM-SIV with a counter nonce against ChaCha20-Poly1305 with a random one, at 256 B, 4 KiB and 64 KiB |

## 8. Build order

One PR per item, merged when green, as in 0.5.0; 0.6.0 ships at the last.

1. The message set (`ToCore`, `ToPeer`) and the in-process link; the local runner and local emits through it. The 3% gate (R-1).
2. The `EIO/1` codec, `wire_decode` and `hello` fuzz targets.
3. The handshake, sealed frames, rights, the door (net-io `Gate`, `Limits`, bouncer-io) and the security signals.
4. `listen` and `connect`: remote emit, define, monitor and operate. The simulated network and the remote crash suite start here.
5. Remote workers: `Serve`, task push, heartbeats, checkpoints, sub-tasks, `Complete` and `Ack`; the `Runner` seam made public (D-037; moved to the task-io release by D-074); probes, cancel, quarantine and the `Dead` verdict.
6. The `Supervisor` for worker processes (D-075).
7. The standby engine (D-076) and address lists; `NotOwner` stays reserved.
8. The process suites, `docs/SECURITY.md`, the docs, release notes and 0.6.0.

## 9. Decisions proposed (D-066 onward)

- **D-a** One `Engine` type for every role; `Builder::connect` replaces the drafted `worker::connect`.
- **D-b** One message set (`ToCore`, `ToPeer`; D-066); single-node is a cluster of one over an in-process link, within a 3% budget (W-36).
- **D-c** net-io 0.8.12 for transport, tls-net optional underneath, an events-io framing codec.
- **D-d** crypt-io's `kex::Handshake` replaces D-016's handshake (forward secrecy); frames sealed with AES-256-GCM-SIV under counter nonces, unless R-6 shows ChaCha20-Poly1305 with a random nonce is cheaper overall.
- **D-e** bouncer-io and net-io's `Gate` and `Limits` at the door; four first-party crates join the allowlist under `remote`.
- **D-f** Every refusal is a security signal on the sink and the monitor; `SecuritySignal` gains peer fields and its HTTP fields become optional.
- **D-g** Generated keys for unkeyed remote emits, with their own short window; no client-side buffering in 0.6.
- **D-h** `Complete` is answered `Recorded`, `Already` or `Refused`, so a worker can resend after an engine crash without guessing.
- **D-i** No dist-suite dependency in 0.6.0; three crate-private seams (ownership, record-level ledger, presence); O-3 corrected.

## 10. Approval (2026-12-20)

1. `connect` in place of `dir`, `worker::connect` dropped: approved.
2. The 3% budget, with no merge on a miss: approved; measured alternately and pinned, as for 0.5.0.
3. bouncer-io, better-bucket, clock-lib and rate-net under feature `remote`: approved.
4. AES-256-GCM-SIV with per-direction counter nonces: approved, with R-6 deciding it against ChaCha20-Poly1305. Keys only from the handshake, never reused across connections, rekeyed far short of the counter's limit (section 4).
5. Path strings for signal ids until `sec-signals` assigns a generator id: approved.
6. Any key with `DEFINE` may define pipelines: approved, provided every define and redefine is an audit record and a security signal naming the key, and the host can turn remote define off (section 4).
7. The standby engine (item 7) is conditional on a written and tested fencing design (section 5.3); otherwise it is left to cluster mode, with `NotOwner` reserved.
8. The duplicate a client crash can cause with a generated key is accepted as documented.
