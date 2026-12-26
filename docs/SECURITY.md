# events-io security

> As of `0.6.0`. The threat table below is the one events-io is built against. Each row names its defence, its cost, and the tests that attack it. `0.6.0` added remote mode: T-5 to T-8 are built, and T-18 to T-24 are new.

## Reporting a vulnerability

Email `me@jamesgober.com` with "events-io security" in the subject. Please do not open a public issue for a vulnerability. Expect an answer within a few days; fixes are released as patch versions with a note in `CHANGELOG.md`.

## Threat model

events-io is an engine embedded in the application. What it protects:

- the ledger, and the promise that an acknowledged write is never lost or recorded twice;
- the exactly-once and at-most-once guarantees of steps;
- payloads and the keys that seal them;
- the host's memory and threads.

Attackers and hostile input:

- **In every mode:** whatever the files and data hold. That covers a damaged or hostile ledger, a hostile pipeline file or cron expression, and event data that tries to steer an HTTP step.
- **In remote mode:** anyone who can reach the listener, a key holder acting beyond its rights, and a remote worker that lies about tasks it was not given.

Owned elsewhere:

- the transport, connection caps and timeouts (net-io);
- bans and rates at the door (bouncer-io, as net-io's gate);
- every cryptographic primitive (crypt-io; events-io has no cryptography of its own);
- who may call the Rust monitoring API in the same process (the application);
- where keys come from and how they are rotated (the application's secret store).

## Threats, defences, tests

A cost marked `[est.]` is an estimate; the rest are measured with the benchmarks in `benches/`. Test names are `<file>::<name>`. Fuzz targets are in `fuzz/fuzz_targets`.

| # | Threat | Defence | Cost | Test |
|---|---|---|---|---|
| T-1 | a corrupt or hostile ledger record makes recovery allocate without bound or panic | wal-db checksum, then a bounded decoder: every length checked before allocation; typed errors | about 1 ns per byte decoded [est.] | `src/ledger/codec.rs::test_codec_truncated_record_never_decodes_whole`; fuzz `ledger_decode` |
| T-2 | a flipped bit in the middle of the log silently drops later entries | strict open: a bad record in the middle stops the open with `OpenError::Corrupt`; only a torn tail is cut | none on the hot path | `src/ledger/tests.rs::test_ledger_malformed_record_is_refused_as_corrupt` |
| T-3 | two engines write one ledger | an exclusive OS lock on `LOCK` before open; with `standby(true)`, also a term per takeover and an owner check after every durable write (T-24) | one system call at open | `src/ledger/tests.rs::test_ledger_dir_second_engine_is_refused_while_first_holds_it`, `src/engine/tests.rs::test_a_second_engine_cannot_open_a_held_directory` |
| T-4 | a replaced worker's late result overwrites the replacement's | a fencing token per attempt, compared under the shard lock | one compare | `src/engine/tests.rs::test_a_stale_attempt_is_fenced`, `src/engine/monitor_tests.rs::test_a_frozen_worker_is_fenced_replaced_and_its_step_resumes`; with worker processes, `src/remote/process_tests.rs::test_process_a_partitioned_worker_is_fenced_and_the_step_recorded_once`, `test_process_a_frozen_worker_is_judged_dead_and_its_late_result_refused` (Unix), `test_process_workers_killed_mid_task_lose_no_run_and_run_no_effect_twice` |
| T-5 | an authenticated remote worker completes, fails or heartbeats another worker's task | each task carries its token and a fresh 64-bit random secret; every message about it must present both, compared in constant time; a wrong secret is `remote.task.forged` and a strike | 8 bytes per task | `src/remote/worker_tests.rs::test_a_result_with_another_secret_is_refused_and_reported` |
| T-6 | an unauthenticated peer connects to the listener | crypt-io's X25519 and pre-shared-key handshake, bound to `EIO/1`, the key id and the role; nothing but the hello is decoded before a sealed frame from the peer has opened; a 10 s hello deadline; the door's caps and bans (T-20) | one handshake per connection | `src/remote/tests.rs::test_a_wrong_secret_fails_the_handshake_and_is_reported_to_sink_and_monitor`, `test_an_unknown_key_id_is_reported`, `test_slowloris_is_cut_at_the_hello_deadline_and_reported`, `src/remote/channel.rs::test_a_wrong_key_fails_at_the_first_sealed_frame`; fuzz `hello` |
| T-7 | frames replayed, reordered, dropped or moved between connections | AES-256-GCM-SIV with one key per direction and connection; the nonce is the direction's frame counter, never sent, so frame n opens only as frame n; the length header is associated data | a 16-byte tag per frame; R-6 measures the cipher | `src/remote/channel.rs::test_replayed_reordered_dropped_cut_and_moved_frames_do_not_open`, `src/remote/line.rs::test_a_replayed_frame_is_refused_and_reported`, `test_reordered_frames_are_refused_and_reported`, `test_a_frame_spliced_from_another_link_is_refused_and_reported`, `test_a_flipped_bit_is_refused_and_reported` |
| T-8 | an oversized frame or message exhausts memory | the 4-byte length is checked against the 24 MiB frame limit before the body is read; every count and length in a message is checked against its limit and the bytes left before allocation | none | `src/remote/line.rs::test_an_oversize_frame_is_refused_from_its_header_and_reported`, `src/remote/wire.rs::test_a_hostile_count_costs_nothing`, `test_limits_hold_both_ways`; fuzz `wire_decode`, `spec_decode` |
| T-9 | personal data readable in the ledger files or backups | `sealed` pipelines seal payloads, outputs, checkpoints, sub-task outputs and outbox entries with AES-256-GCM-SIV, bound to where each field sits | 33 bytes per sealed field | `src/ledger/codec.rs::test_sealed_entries_hide_every_payload_field_and_open_to_the_plaintext`, `test_a_sealed_field_does_not_open_in_another_place`, `src/engine/tests.rs::test_a_sealed_pipeline_keeps_its_data_out_of_the_ledger_across_compaction_and_restart`, `src/engine/crash_tests.rs::test_crash_seal_never_writes_plaintext_and_recovery_opens_everything`; fuzz `sealed_envelope` |
| T-10 | secrets in logs, errors, events or the monitor | events and snapshots carry ids, names and reasons only, never payloads; keys never print in `Debug` and are wiped on drop; reasons are capped at 1 KiB on a character boundary | none | `src/engine/ctx.rs::test_reasons_are_cut_to_the_limit_on_a_char_boundary`, `src/remote/keys.rs::test_keys_are_checked_and_never_printed` |
| T-11 | a hostile pipeline file (deep nesting, huge strings, cycles) | a strict subset parser with limits; the DAG checked acyclic; at most 256 steps | none | `src/pipeline/file.rs::test_what_the_subset_leaves_out_is_refused_with_a_reason`, `test_the_limits_hold`, `src/pipeline/mod.rs::test_resolve_refuses_each_invalid_definition`; fuzz `pipeline_file` |
| T-12 | a hostile cron expression never fires or loops | expressions that never fire are refused; the next-tick search is bounded (one 400-year cycle, in field-sized jumps) | bounded | `src/pipeline/cron.rs::test_bad_expressions_are_refused_with_a_reason`; fuzz `cron` |
| T-13 | an emit flood, or one tenant, fills memory | `max_in_flight` and per-tenant quotas are checked before the ledger write (`EmitError::Busy`); in remote mode, at most 1,024 requests in flight per connection | one counter check | `src/engine/tests.rs::test_emit_refusals`, `test_each_tenant_has_its_own_limit_and_a_finished_run_frees_its_place`, `src/remote/line.rs::test_requests_past_the_in_flight_limit_are_answered_at_once` |
| T-14 | a handler that hangs every thread grows threads without limit | the zombie cap; past it, a fenced step is dead-lettered, not replaced | none | `src/engine/monitor_tests.rs::test_past_the_zombie_cap_a_fenced_step_is_dead_lettered_not_replaced` |
| T-15 | a poison task crashes every worker it reaches | `max_replacements`, then the dead-letter queue; a handler that ends the engine's own process is counted from the slot file while it holds the alone mark as a suspect (D-088) | a step that ends the process later in its run than `crash_window` less 2 s, under a standby or memory engine, or while another durable engine is open in the process, is not counted; a kill from outside while a suspect holds the mark is counted, so a step that causes its own memory shortage can be dead-lettered (`max_replacements` is the control, and a dead letter can be replayed); on Windows and macOS a power cut or system crash while a suspect holds the mark can count it once | `src/engine/monitor_tests.rs::test_a_poison_task_goes_to_the_dead_letter_queue_with_its_verdicts`, `src/engine/process_tests.rs::test_process_a_step_that_aborts_its_process_is_dead_lettered` |
| T-16 | event data points an HTTP step at internal addresses (SSRF) | URLs come from pipeline definitions; the host is resolved once and checked before anything is sent: ports 80 and 443, no loopback, private, link-local or other special ranges; a refusal is a security signal | one address check per call | `src/engine/tests.rs::test_refused_destinations_are_reported_and_never_contacted`; fuzz `http_url` |
| T-17 | a dead-letter replay or a cancel by someone without the right | in the same process, the monitoring API is a Rust API and the application decides who calls it; over a link, only a key with `Rights::OPERATE` | none | `src/remote/keys.rs::test_each_message_needs_its_right`, `src/remote/tests.rs::test_a_connected_engine_gets_the_owners_refusals_for_its_rights` |
| T-18 | a key holder acts beyond its rights | the engine checks every message against the key's rights (`EMIT`, `DEFINE`, `SERVE`, `MONITOR`, `OPERATE`; `serve_only` names the handlers). A request beyond them is answered `NOT_ALLOWED` and reported as `remote.rights.exceeded`, and the link stays. A message only the engine sends closes the link, with a strike | one bit test per message | `src/remote/keys.rs::test_each_message_needs_its_right`, `test_engine_messages_from_a_peer_are_refused_even_with_every_right`, `test_serve_only_limits_the_handlers`, `src/remote/tests.rs::test_a_request_beyond_the_keys_rights_is_refused_reported_and_the_link_stays`, `src/remote/worker_tests.rs::test_task_messages_need_the_serve_right_and_the_keys_handlers` |
| T-19 | a key that may define changes pipelines unseen | every remote define is a `remote.define` signal and a monitor event naming the key, and the ledger records which key made each version; the host can turn remote define off (`remote_define(false)`); each step and condition a define names must already be configured on the engine | one signal per define | `src/remote/tests.rs::test_remote_define_is_recorded_with_its_key_reported_and_replayed`, `test_remote_define_off_refuses_a_define_from_a_key_that_may_define`, `test_a_define_is_checked_against_the_engines_seams` |
| T-20 | one source guesses keys or floods the listener | the door (bouncer-io as net-io's gate) asks before any byte is read. Each address may hold 256 connections and open 50 a second (`door_budget`). A failed handshake, a frame that does not open, a message beyond the rights or a forged task is a strike; 5 strikes in 10 minutes ban the source | one gate call per connection | `src/remote/door.rs::test_each_offence_strikes_and_enough_ban_the_source`, `test_a_ban_from_outside_is_refused_and_reported`, `src/remote/tests.rs::test_repeated_failed_handshakes_ban_the_source_at_the_door` |
| T-21 | a remote worker cut off by a split sends its result after the step ran elsewhere | the engine fences the attempt (T-4), and the worker fences itself once it cannot renew for a heartbeat timeout, so `Ctx::is_fenced` turns true and the result is dropped | none | `src/remote/worker_tests.rs::test_a_split_fences_the_far_side_and_its_late_result_is_dropped`, `test_a_silent_remote_task_is_judged_dead_and_its_late_result_refused` |
| T-22 | a watcher that never reads holds the engine | each connection's watch holds at most 4,096 events or 8 MiB unsent; the rest are dropped and counted in a `Dropped` event; the engine never waits for a link | none | `src/remote/line.rs::test_a_slow_watcher_loses_events_counted_not_the_engine_time` |
| T-23 | one connection's keys used too long | the keys exist only in memory, for one connection; after 2^32 frames or 24 hours a side stops sealing, and the connection is made again with fresh keys | one reconnect a day | `src/remote/channel.rs::test_keys_are_used_up_by_count_and_by_age`, `test_each_connection_has_its_own_keys` |
| T-24 | a standby's predecessor, paused while it lost the lock on shared storage, wakes and writes | each takeover appends a term to `owner` before it measures the old logs, and replays them only to that bound; after every durable write, and before anyone is told, the committer reads the term back, and a newer one fails the ledger closed and stops the listener | one small file read per group commit, in standby mode only (B-16) | `src/ledger/standby_tests.rs::test_standby_an_owner_paused_before_its_write_is_not_replayed_after_it_wakes`, `test_standby_an_owner_paused_after_a_durable_write_acknowledges_nothing`, `test_standby_a_head_cut_made_late_by_a_paused_owner_leaves_the_replay_whole`; the crash suite's `standby` workloads; `src/remote/process_tests.rs::test_process_a_standby_takes_over_from_a_killed_owner_and_keeps_every_acked_emit` |

## Security signals

Every refusal reaches the application's `SecuritySink` as a `SecuritySignal` and the monitor as an event, never as a silent drop. `listen` needs a sink.

| Id | Path | When |
|---|---|---|
| 1 | `egress.destination.refused` | an HTTP step's destination was refused (T-16) |
| 2 | `remote.hello.malformed` | a hello that did not decode |
| 3 | `remote.key.unknown` | a hello naming a key id the engine does not have |
| 4 | `remote.handshake.failed` | a refused public key, or a first sealed frame that did not open |
| 5 | `remote.frame.refused` | a frame that did not open after the handshake |
| 6 | `remote.frame.oversize` | a frame whose length is over the limit |
| 7 | `remote.message.refused` | a message only the engine sends, or one that did not decode |
| 8 | `remote.rights.exceeded` | a request beyond the key's rights, or a define with remote define off |
| 9 | `remote.source.refused` | the door refused a connection (over the budget, or banned) |
| 10 | `remote.source.banned` | a source banned after repeated strikes |
| 11 | `remote.define` | a pipeline defined over a link (an audit signal, not a refusal) |
| 12 | `remote.hello.slow` | no hello within the deadline |
| 13 | `remote.task.forged` | a task message with the wrong secret |

## What events-io does not cover

- **A duplicate after a client crash.** An emit sent without the application's own key gets a generated one, which the client keeps in memory. If the client crashes after sending and before the answer, it cannot resend with the same key, so the restarted client's emit is a new event. Give emits that must not repeat a key of your own.
- **Who may call the monitoring API in the same process.** It is a Rust API; the application decides.
- **Key distribution and rotation.** Peer keys and seal keys come from the application's secret store, never from pipeline files. Adding or removing a peer key takes an engine restart.
- **Traffic analysis.** Frame lengths and timing are visible on the network.
- **Workers that share a key.** When a serving connection closes, the first probe answer of a new connection with the same key moves the leases it lists there, by token alone, without their secrets. Any holder of that key can claim them: it gets their rooms and their probes, so it can hold those rooms for as long as it keeps listing the tasks, and the tasks are judged and run again as they would be for the real worker. Results, heartbeats and failures still need each task's secret (T-5). Give workers that must not stand in for each other different keys.
- **Shared storage that does not show a flushed write to the next open.** The standby relies on it. It holds for a local disk and for NFS with close-to-open consistency. SMB is expected to behave the same but is not tested here.

## Hardening checklist for deployments

- Give each connecting service its own `PeerKey` with only the rights it needs, and `serve_only` for workers.
- Turn remote define off (`remote_define(false)`) unless a service has to define pipelines over the link.
- Feed the `SecuritySink` into your alerting; a steady `remote.source.banned` or `remote.task.forged` is an attack or a broken deployment.
- Seal pipelines that carry personal data (`sealed(true)`), and keep the seal keys out of the ledger directory's backups.
- Listen on an internal interface, and keep the ledger directory readable only by the engine's user.
