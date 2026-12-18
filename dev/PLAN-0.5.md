# events-io 0.5.0 plan: built-in steps and effects

Feature complete for a single node. Sources: `ROADMAP.md` v0.5.0; `PLAN.md` FR-27 to FR-31, 6.13, 6.14, T-9, T-13, T-16, D-011, D-012, O-2. Decisions taken here go into `PLAN.md` section 18 as D-053 onward when the code that needs them lands.

## Scope, in build order

1. **Effect policies** (FR-27). `Step::effect(Effect::AtMostOnce)`, or `effect = "at_most_once"` in a file; the default is `AtLeastOnce`. An at-most-once step records `EffectStarted` (an entry since 0.1.0) and waits for it to be durable before its handler or built-in runs. A step that has `EffectStarted` but no result is never run again: after a restart, or when its worker is replaced, its run goes to the dead-letter queue as `EffectUnknown`, for an operator to settle by replaying or discarding it. The policy applies to every step kind, handlers included.
2. **DB write** (FR-30). A tier 3 seam, `Database`: `apply(&Write, &IdempotencyKey) -> Result<Applied, DbError>`, where `Applied` is `New` or `Already`, and `DbError` is temporary or permanent. `Write { table, key, op, bytes }`, where `op` is insert, upsert or delete. A reference `MemoryDatabase` honours keys. It comes first among the built-ins because it proves C-2 on the simplest step.
3. **Notify** (FR-29). A seam, `Notifier`: `notify(&Notification, &IdempotencyKey)`, with `Notification { channel, recipient, title, body, data }`. The built-in `TopicNotifier` sends the notification as a follow-up event through the outbox, so it is exactly once with no outside target.
4. **Email** (FR-28, D-011). Feature `email`, on smtp-net. The input is an `Email` value, the previous step's output. Its `Message-ID` is derived from the idempotency key and a configured domain. Temporary failures retry and permanent ones fail the step. `possibly_delivered` follows the effect policy: at least once retries with the same `Message-ID`, and at most once dead-letters as `EffectUnknown`. The server and credentials come from the application (`Builder::smtp`), never from a pipeline file (D-014).
5. **HTTP** (FR-31, D-012, T-16). Feature `http`, on http-net 0.10 over std TCP, with TLS through tls-net.
   - The method, URL and fixed headers come from the definition; the body comes from the input. `Idempotency-Key` is always sent.
   - 408, 425, 429, 5xx and network errors retry. Other 4xx responses are permanent. A 2xx completes the step, with the response body (size-capped) as its output.
   - Redirects are not followed.
   - The destination check (SSRF) is below.
6. **Sealing at rest** (6.14, T-9). Feature `seal`, on crypt-io: AES-256-GCM-SIV, as nex-db seals its audit records.
   - Configuration: `Builder::seal_key(id, key)` (several ids may be set; the newest seals, and all of them open), `Pipeline::sealed(true)`, or `sealed = true` in a file. A sealed pipeline without a key is refused when it is defined (fail closed).
   - What is sealed: event payloads (in `EventAccepted`, when any pipeline the event starts is sealed), outputs, checkpoints, sub-task outputs and outbox bodies. See D-e for headers and dedupe keys.
   - Envelope, versioned: version byte, key id (u32), nonce (12 bytes), ciphertext, tag (16 bytes). The associated data is a domain string, the envelope version, the entry kind, the run or event id, the step and the field. A golden file in `tests/fixtures` (a known key, a known nonce, known bytes) fails the build if the format drifts.
   - Nonce: random, from the operating system through crypt-io. GCM-SIV keeps a repeated nonce from exposing anything but the equality of two identical values (see D-g).
   - Compaction restates entries sealed with the newest key, which is the rotation path: an old key can be dropped once a compaction has finished.
   - Memory holds plaintext; only the ledger is sealed. No new cryptography: crypt-io only.
7. **Per-tenant quotas** (T-13). The tenant is the `tenant` header. `Builder::tenant_quota(n)` sets the default and `tenant_quota_for(name, n)` overrides it for one tenant. The check runs with `max_in_flight`, before the ledger write, and `EmitError::Busy` names the tenant. Counts are rebuilt on replay. The tenant map is bounded: names are capped at 128 bytes, and an entry is removed when its count reaches zero.

## The HTTP destination check (SSRF) and security events

The security suite has no egress guard yet:
- shield-sec's outbound allowlist (its PLAN 5.3, roadmap v0.4.0) is planned, but the crate is a placeholder at 0.1.0.
- The coms bridge (`dispatch-io`) and the signal vocabulary (`sec-signals`, `SECURITY-SIGNALS.md`) are designed but not built.

So events-io writes no guard of its own beyond what the HTTP step cannot do without, and keeps both ends as seams that the security suite plugs into:

- **`EgressPolicy`** (tier 3 seam): `check(host, &[SocketAddr], port) -> Result<SocketAddr, Refusal>`.
  - The default denies loopback, link-local, private, CGNAT, unique-local, multicast, unspecified and IPv4-mapped forms of these. `Builder::egress_policy` replaces it, and shield-sec's allowlist becomes one implementation when it ships.
  - The host is resolved once, and the connection goes to the address the policy returned, so DNS rebinding cannot swap it.
- **`SecuritySink`** (tier 3 seam): a refusal is reported as a security event, never dropped silently:
  - It goes to the sink, as a record shaped after `SECURITY-SIGNALS.md`: generator `events-io`, a signal id, severity, confidence, the run, the step and the refused destination, with no payload bytes.
  - It also goes to the monitor, as `MonitorEvent::SecurityRefusal`.
  - The step fails for good, with the refusal as its reason.
  - Until `dispatch-io` exists, the application wires the sink to whatever it has. When it ships, a `DispatchSink` connects it in process, so security objects are never isolated.

Reviewed and approved (2026-12-18): the seam is built now, without waiting for shield-sec or `dispatch-io`. The default `EgressPolicy` also:
- denies the IPv6 forms that embed an IPv4 address (NAT64 `64:ff9b::/96` and `64:ff9b:1::/48`, 6to4 `2002::/16`, Teredo `2001::/32`, IPv4-compatible `::/96`), checking the embedded address against the same list;
- denies `0.0.0.0/8`, `100.64.0.0/10`, `192.0.0.0/24`, `198.18.0.0/15`, `240.0.0.0/4` and the broadcast address;
- allows ports 80 and 443 only, configurable through the policy;
- never reads `HTTP_PROXY`, `HTTPS_PROXY` or any other proxy variable;
- and every HTTP request has a total timeout (connect plus response), a required setting with a default.
Each of these has a test.

## TLS (decided)

One stack: tls-net 0.13 with aws-lc, the portfolio default (tls-net D-004, post-quantum key exchange on). ring stays out.
- events-io passes tls-net's `prebuilt-nasm` feature through as its own feature, and the README build section says so for Windows builders.
- CMake is needed only for `fips`, which events-io does not turn on. This is to be checked on a clean Windows CI job without CMake before the docs say it.
- smtp-net 0.9.0 is on tls-net 0.13 (aws-lc, webpki-roots, net-io), so the tree has one tls-net. Use `smtp-net = "0.9"`; its `prebuilt-nasm` feature goes through events-io's. Both crates take net-io `>= 0.7.2, < 0.9`: if a build reports `ClientSession: TlsSession` unsatisfied, two net-io copies got in (`cargo update -p net-io`). A job worker follows smtp-net's API guide: one shared pool, `Timeouts::total` under the lease, its outcome mapping.

## Decisions (D-053 onward; proposals unless marked)

- **D-a TLS:** decided, as above.
- **D-b Value encoding.** `Email`, `Notification`, `Write` and the HTTP body are built by the previous step's handler. Each type gets `encode()` and a strict `decode()` in a small length-prefixed binary format, with no JSON parser (zero dependencies) and limits checked before allocation. Each decoder is fuzzed.
- **D-c HTTP URLs come only from definitions.** No templates from payloads in 0.5.
- **D-d Built-in steps are kinds.** `Step::email(name)`, `Step::notify(name)`, `Step::db_write(name)`, `Step::http(name, Http::post(url))`, or `kind = "..."` in files. Item 1 already took spec format 4 for the effect byte (D-055), so the kind byte joins format 4 if nothing is released between them, or takes format 5; older formats still decode.
- **D-e What sealing covers.** The PLAN's list, plus header values and the dedupe key, since either can hold personal data (an email address used as a dedupe key). An HTTP response body kept as a step's output is sealed like any other output. Topic, pipeline and step names stay plain: they are definitions, and the monitor needs them.
- **Sealing, as reviewed.** An unknown key id on open is a specific error, never a fall back to plaintext. Keys are held in crypt-io's wiping types. A pipeline that becomes sealed has its old plaintext entries sealed at the next compaction (documented). Going from sealed back to unsealed is refused unless an explicit `unseal` is run (tested). The associated data is stable across a compaction's restatement: a test seals, compacts, reopens and opens everything.
- **Quotas, as reviewed.** An event with no `tenant` header counts against a default tenant bucket (documented and tested).
- **D-f at most once on a handler step** costs one flush before the handler runs. Documented and measured.
- **D-g Sealing nonces.** Random, not derived as nex-db derives them from a record id: an events-io entry has no stable id across a compaction's restatement, and GCM-SIV keeps an accidental repeat harmless beyond equality.
- **D-h** The SSRF seam and the security sink, above. Approved, with the additions listed there.
- **D-i Keys sent to third parties.** The email `Message-ID` and the HTTP `Idempotency-Key` never carry the raw idempotency key, which can hold a run id or personal data. Each is a keyed hash (crypt-io) of the key and the destination (the SMTP domain, the HTTP host): stable across retries, opaque, and not linkable across destinations. A test checks the raw key never appears on the wire.
- **D-j Built-in steps are reserved handler names.** In place of D-d's kind byte, a built-in step resolves to a handler name no application can register (it starts with `@`, which `name_ok` refuses), and the engine registers it when the seam is configured (`Builder::database` registers `@db_write`). A built-in then runs through the same path as a handler: leases, retries, effect policies, the monitor, the context. A built-in step whose seam is not configured is refused when it is defined. The spec format does not change for it; the HTTP step adds its definition (method, URL, headers) to format 4.

## Tests and fuzzing

- **Crash suite** (outage kit):
  - A DB write workload against a `MemoryDatabase` kept outside the simulated disk (the outside world), counting applied keys: zero duplicates (C-2) in every crash state.
  - An at-most-once step: in every crash state it is either completed or `EffectUnknown`, never run twice.
  - Email against an in-process fake SMTP server that can fail after DATA: at least once resends with the same `Message-ID`, and at most once dead-letters.
  - A sealed pipeline: plaintext marker bytes never appear in any ledger file in any crash state, and recovery opens everything.
- **Model test:**
  - At-most-once steps with crashes between the mark and the result.
  - Quotas: the counts must equal a replay's.
  - Sealed pipelines: the live state must equal a replay through sealing and opening.
- **Integration suites, one per built-in step:**
  - A fake SMTP server: temporary, permanent, possibly delivered, a dropped connection.
  - An in-process HTTP server on http-net: status classes, oversized bodies, slow responses, key honouring for C-2.
  - SSRF tests for every denied range and for a DNS name that resolves to a denied address, each checking that the security event reached the sink.
  - A `Notifier` and a `Database` that fail on demand.
- **Fuzz targets** for the new decoders: `email_value`, `notification_value`, `db_write_value`, `sealed_envelope`, and `http_response` (our handling of what http-net parses: the status, headers and body cap). `spec_decode` and `pipeline_file` get seeds for the new kinds. All of them run in the CI fuzz job, plus a local run.
- **loom:** the quota counters if they are lock-free; otherwise no new protocol.
- **Benchmarks:** the cost of at most once (one flush), sealing and opening per KiB, the DB write step's overhead against `MemoryDatabase`, an HTTP step against a local server, and the quota check.

## Delivery

One PR per item, each with its D-entries and its model and crash coverage, merged when green. No pre-release per item: 0.5.0 ships at item 8. Item 8 is the version bump, the docs and the release notes.

Exit (ROADMAP): each built-in step passes its integration suite and the crash suite; C-2 holds for DB write and HTTP with key-honouring targets; email behaviour per policy is proven by crash tests.
