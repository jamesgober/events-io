# The readable event log (0.8.0)

A log of accepted events that applications can read again from an offset, beside the ledger: retention, an offset kept per subscriber, and compaction that never loses what a reader can still ask for. This is the design; [PLAN-0.8.md](PLAN-0.8.md) is the order it is built in.

## 1. What the ledger already gives, and why it is not the event log

Every accepted event is already written once, durably, as `EventAccepted` in the ledger. That holds for an event no pipeline matched too (`strict` is the only way to refuse one). The ledger still cannot be read as an event log:

- **Compaction cuts the head.** A snapshot restates live state and `truncate_before` drops everything older, including a finished run's event, whatever a reader still wants.
- **It holds state, not only events.** Keeping a week of events in the ledger would keep a week of run state with them and stop compaction.
- **Snapshots restate events.** A live run's event is written again in every snapshot (`Run::restate`). Compaction runs alongside traffic, so a restated event can share a record with new ones.

## 2. A second log, derived from the ledger

- **`events/`, a second wal-db log** beside the ledger's, holding only the kept topics' `EventAccepted` entries, in ledger order.
- **The ledger is the only source of truth.** An emit is acknowledged when its ledger record is durable, as today. The event log adds no write and no sync to the emit path.
- **A tailer thread derives it.** It reads ledger records back by position once they are durable, keeps the entries of kept topics, numbers them, and appends them. The committer is not touched. With no kept topic there is no tailer.
- **Derivation depends only on the ledger.** Which topics are kept is itself a ledger entry, `EventsKept { patterns, max_age, max_bytes }`, written whenever the set changes (at open, or by a call). The tailer applies the set in force at each ledger position, not the set the engine was opened with. So offsets are a function of the ledger alone. Suppose a crash loses the event log's unsynced tail and the engine reopens with a different set: the lost tail is derived again under the old set, and the new set applies only from its own entry on. A test serves events past the synced point, crashes, and reopens with another set; every offset served before the crash names the same event after it.
- **Restated events are marked.** A snapshot's `EventAccepted` gets a flag (a new tag, as D-062 marks sealing), and the tailer skips it.
- **The event log syncs off the hot path:** every second or every 8 MiB, and always before the ledger cuts its head (section 5). Until it syncs, every event in it is still in the ledger, which is why a reader may be served events not yet synced in `events/`.
- **Memory mode** keeps it in a `MemStore`, bounded by size, lost on restart like the rest.

## 3. Offsets, the log's identity, and topics

- **Offsets are dense.** Offset n is the n-th kept event in ledger order. Each event-log record carries the ledger position it came from, so a tail lost in a crash is derived again from that position, with the same numbers.
- **Snapshots carry the offset.** `SnapshotEnd` gains `events_next`: the offset the tailer had reached at the snapshot's `SnapshotBegin`. Compaction already waits for the tailer to pass `begin` (section 5), so the number is known when `SnapshotEnd` is written. A ledger replayed from a snapshot knows the next offset at `begin` without the events before it.
- **The log has an identity.** At creation it gets a random 128-bit id, written in the ledger (`EventsStarted { id }`, restated in snapshots) and in each segment's first record. A fetch names three things:
  - the log id;
  - the offset it wants;
  - its anchor: the event id of the event just before that offset (the last one it received).

  Only a fetch from offset 0, or one that resolves `Earliest`, has no anchor. `Latest`, `Since` and a committed offset are resolved by the engine, which returns the anchor with the offset. Two refusals follow:
  - A different log id is refused (`ReadError::OtherLog`), so an offset from another engine is never read as this one's.
  - An event id that does not match the event at that offset is refused (`ReadError::Diverged { at }`). This history is not the one the reader was following (a restore from backup, section 6), and `at` is where it can restart.
- **A fetch past the end is refused at once.** A fetch for an offset beyond the log's next offset is refused with `ReadError::PastEnd { next }`, never left waiting, and so is a fetch at or past the end without an anchor. After a restore, that is exactly the reader that would otherwise wait for offsets the older history has not reached, then read different events under them. Only a fetch at the next offset, with an anchor that matches the last event, waits for new events.
- **A topic dictionary, for patterns.** The first time a kept topic appears, the tailer writes `TopicNamed { no, name }` into the event log, and later events carry the number, not the name.
  - Each segment restates, in its first record, the dictionary entries of the topics its events use, so retention never drops a name a retained event needs.
  - A local reader resolves its patterns (`orders.*`) against the dictionary when it opens. It checks each new `TopicNamed` while tailing, so a matching topic that appears later is picked up.
  - A remote reader never sees the dictionary: section 4 says what it gets.
  - Each record also carries the numbers of the topics in it, so a reader skips any record holding none of its topics without decoding the events.

## 4. Subscribers and their offsets

A subscriber is a name with a position, not a pipeline. Pipelines stay the way events-io acts on events. A subscriber is the way an application reads them: audit, projections, search indexes, rebuilds.

```rust
let mut audit = engine
    .subscriber("audit")             // durable name; the offset is kept under it
    .topics("orders.*")
    .start(Start::Committed)         // or Earliest, Latest, At(offset), Since(time)
    .open()?;
loop {
    let batch = audit.poll(512, Duration::from_millis(100))?;
    for e in &batch {
        index(e.offset(), e.topic(), e.payload());
    }
    audit.commit(batch.next_offset())?;
}
```

- **Committed offsets live in the ledger**, as `SubscriberAt { name, offset }`, restated in snapshots, so they survive compaction, restarts, a takeover and links. A commit is acknowledged durable by default; `commit_later` does not wait.
- **Only the latest commit per subscriber goes into a group commit.** Commits do not go through the stripes. Each subscriber has one slot, a later commit replaces an earlier one still waiting, and the committer writes each slot's latest offset once per record. Every caller whose offset is covered is woken.
- **Delivery is at least once** from the committed offset, in offset order. Exactly-once processing commits the offset with the reader's own output and starts from it with `seek`.
- **One offset space per engine**: one ledger, one order. That limits how many readers can share one subscriber's work (section 9). Many separate subscribers read in parallel, each with its own read handle on the segments, without a lock and never past the tailer's published mark.
- **Tailing:** a reader at the end parks on a waiter list of its own, woken by the tailer, never by the committer.
- **Remote:** `Subscribe` and `Fetch` over the link. A fetch reads from the event log, not the engine's state.
- **Patterns resolve on the engine, inside the key's grant.**
  - A remote reader sends its patterns. The engine intersects them with the key's `READ` grant and resolves them against the dictionary itself, including topics that appear later.
  - The reader receives only its events, each with its topic's name. It never receives `TopicNamed` entries, numbers, or record topic sets, so it learns of no topic outside its grant.
  - A subscribe or fetch naming a topic or pattern outside the grant is refused with the same `ReadError::NotAllowed`, at the same point, whether or not such a topic exists.
  - A pattern inside the grant that matches nothing is an empty stream, the same as one whose topics have not appeared yet.
- **The `READ` right names what it covers.**
  - A key's `READ` grant lists topics or patterns (`read(["orders.*"])`). A key has none by default, and `READ` with an empty list reads nothing.
  - Sealed topics (D-062) are not covered by a pattern: each must be named in a separate `read_sealed` list.
  - A reader allowed a sealed topic gets its plaintext over the encrypted link, because the engine unseals it. So a grant to a sealed topic is a grant to its plaintext, and the docs say so.
  - Every refused fetch is a security signal, as every refusal is (D-069).

## 5. Retention, and the ledger's compaction

- **The caller sets the size limit.** `Builder::keep_events(patterns, max_age, max_bytes)` takes both limits, with no default for `max_bytes`, because an age limit alone can fill a disk. Whole segments drop from the head when either limit is passed.
- **Offsets are never reused.** An offset that has fallen off the head is refused with `ReadError::Gone { earliest }`, and the reader chooses: start from `earliest`, or stop.
- **Retention does not wait for slow subscribers.** Each subscriber's lag is in `Monitor::snapshot`, and one within 10% of the head raises a monitor signal.
- **The ledger never cuts what the event log has not synced.** Compaction waits for the tailer to pass `begin` and the event log to sync, writes `SnapshotEnd { begin, events_next }`, and only then cuts.
- **A stalled tailer is bounded, never silent.** A tailer that stops, or an `events/` folder that fails, holds back the ledger's head cut, so the ledger grows. What happens then comes in four stages:
  1. **Signal.** When the tailer is more than 64 MiB or 10 seconds behind the ledger's durable end, the monitor raises `events.behind`, with the cause: a failed write or sync, with its error, or no progress.
  2. **Limit.** `keep_events` takes `max_behind` (default 1 GiB of ledger). Past it, emits that would add a kept event are refused with `EmitError::EventsBehind { behind }`.
     - Other emits, step completions and everything else continue, so the ledger keeps working for runs in flight. The refusal stops the growth that only kept topics cause.
     - Emits recover by themselves when the tailer catches up.
  3. **A limit on the whole ledger.** A tailer that fails for days still blocks the head cut for all traffic, so `max_behind` alone does not protect the disk. `Builder::max_ledger` (default 4 GiB with a kept topic, and never below twice `compact_after`) bounds the ledger's total size.
     - At 80% the monitor raises `ledger.full`, with the reason the head cannot be cut: the event log, or anything later that holds it.
     - Past the limit, every new emit is refused with `EmitError::LedgerFull`, whatever its topic, and cron ticks wait.
     - Runs already in flight keep going. Completions, failures, retries, timers, compensations, outbox acknowledgements and subscriber commits write into a reserve above the limit (`ledger_reserve`, default 256 MiB). At open it is checked to be at least the record size times the runs in flight it could have to finish.
     - If even the reserve fills, a write waits rather than fails. A worker holds its result and sends it again, as a remote worker does when the engine cannot answer, so nothing is lost and nothing is acknowledged that is not durable.
     - Emits recover by themselves once the head can be cut again.
  4. **Giving up is an operator call.** `Engine::skip_events(reason)` (and an operate message, under `OPERATE`) records `EventsSkipped { from_pos, to_pos, first, count, reason }` in the ledger.
     - The tailer counts the kept events in the skipped range, so the offsets after it stay as derivation gives them, and moves on.
     - A reader reaching the range gets `ReadError::Skipped { first, count, reason }`, never a silent jump.
     - Nothing drops events without that call.
- **The two retentions stay separate.** The ledger's `retention` keeps finished runs for the monitor, and `keep_events` keeps events for readers.

## 6. Standby, and restore from backup

- **A standby shares the directory** (D-076, its storage assumptions unchanged), so `events/` is already there when it takes over. Like the ledger, the event log is written per term: term t writes `events-<t>/`, and a log of an earlier term is never appended to again.
- **The old owner's last append.** A paused old owner that wakes is already fenced from the ledger by the owner check. Its tailer runs the same check before each event-log append, but a check before an append is not atomic with it: the old owner can pause between the two and append after the taker has read the old log's end.
  - So the taker does not trust the old log's end as it finds it. It measures it and records it in its own ledger, durably and before anything else reads the old log: `EventsBound { term, next, pos }`, the old term's next offset and the ledger position it matches, restated in snapshots.
  - Readers never read the old term's log past `next`. An append the paused owner makes later lands past the bound, is never served, and goes when the old log is dropped.
  - The catch-up then starts exactly at `next`, so no event is served from both logs.
  - The model test and the crash suite both run this pause: the old owner stopped between its check and its append, the taker records its bound and catches up, the old owner appends, and every reader sees each event once.
- **What the taker does.** It replays the ledger up to the old term's bound, as today. That gives it the kept set, the log id and the exact next offset at the bound.
  - The old term's event log counts up to its last record whose ledger position is inside the bound, and that is the `next` its `EventsBound` records.
  - Any events the old tailer had not yet written are derived from the ledger into `events-<t>/` first, with the same offsets. Then the new tailer continues.
  - Readers read across terms in order, and older terms' logs drop by retention like any segment.
- **If an event's ledger record is gone and its event-log copy too:** this can happen only when the old owner's head cut dropped ledger records whose event-log copy was not synced. Section 5's ordering forbids that. If it is found anyway (damaged storage), the taker records `EventsSkipped` with reason `lost at takeover` and raises the signal, rather than guess.
- **Ready to replay.** A taker serves readers once the catch-up into `events-<t>/` is done. Before that, `poll` and `fetch` wait up to their timeout and then return `ReadError::NotReady`, and the monitor shows the catch-up's progress. Emits do not wait for it.
- **Restore from backup.** A backup copies the whole engine directory: ledger logs, event logs, owner and bound files. The supported way is a copy taken while the engine is stopped, or with the event logs copied after the ledger.
  - On open, any event-log record whose ledger position is past the restored ledger's end is cut, because the restored ledger never saw it. Events the ledger has but the event log lacks are derived again.
  - A restore is an older history, so offsets past its end will name different events than before. Readers that followed the original get `ReadError::Diverged` (section 3), not a misread.
  - If the backup's event log ends before the ledger's head (copied first, across a compaction), the missing events cannot be derived. The open records `EventsSkipped` with reason `restored without these events` for exactly that range.

## 7. Keyed compaction

Not in 0.8.0. Keep-latest-per-key means rewriting the middle of the log, wal-db drops only the head, and events-io has avoided renames since D-006. If it is wanted, it is a decision of its own, built as copy-forward into new segments.

## 8. Formats and versions

- 0.8.0 writes ledger records in format 3 (the new entries above) and a new event-log format.
- **0.7.0 opening a 0.8.0 ledger refuses it clearly.**
  - 0.7.0's codec rejects a record format newer than its own (`DecodeError::Unsupported`), and the ledger's open maps that to `OpenError::Unsupported { version }`: "the ledger uses format version 3, newer than this events-io reads; upgrade events-io".
  - 0.7.0 has an end-to-end test for it (#38): a ledger directory whose records include format 3 opens to `Unsupported`, twice, and no record is cut or rewritten.
  - The only file that changes is wal-db's `synced` mark, which wal-db's own open rewrites before any record is read.
- 0.8.0 opens 0.7.0 ledgers as today. The event log starts at the end of an older ledger, without backfill.

## 9. Parallel reading of one subscriber, later

One offset space means one subscriber is one ordered stream. Several readers can share a subscriber's work later without a format change, by key:

- Each record already carries its events' topic numbers. Adding a per-event hash of a chosen key (the dedupe key, or a header) is a new optional field in the event-log record, which the format reserves room for now.
- A subscriber group of n readers would give reader i the events whose hash mod n is i.
  - Each reader keeps its own committed offset (`SubscriberAt` keyed by name and i).
  - It reads the whole stream, and skips the events that are not its own using the per-record hashes.
  - Order per key holds, and nothing else changes in the ledger or the log.
- The cost is that every reader scans the whole stream's record headers. That is cheap next to decoding. If it is not cheap enough, per-key partitions are the later step, and they would need a format change.

## 10. Cost and gates

| | Cost | Gate in 0.8.0 |
|---|---|---|
| Emit path, no kept topic | nothing: no tailer | B-1 to B-4 and B-8 within 3% of 0.7.0 |
| Emit path, topics kept | no extra write or sync on the path; the tailer's CPU on another core; kept bytes written a second time, synced lazily | B-1, B-2, B-8 within 3% with every topic kept (new bench B-17) |
| Compaction | waits for the tailer and one event-log sync before its cut | R-1 within 5% |
| A commit | one small ledger entry per subscriber per group commit | reported in B-17 |
| Reading | sequential segment reads, decoded in batches | W-5 in [KAFKA-COMPARISON.md](KAFKA-COMPARISON.md) (10 million events from offset 0): faster than Kafka's measured consumer rate on the same machine and settings, with time to the first event reported beside it. 2 million events/s is a floor for development, not the target. |

## 11. Tests

- **Model test:** subscribers read exactly the kept events of their topics, in ledger order, once each, from their committed offsets. That holds across restarts, compactions, retention cuts, changes of the kept set, takeovers and skips. A `Gone`, `Skipped` or `Diverged` comes only where the model says.
- **Crash suite:**
  - the old owner paused between its owner check and its event-log append across a takeover (as in the model test);
  - the ledger at `max_ledger`, with runs finishing in the reserve;
  - a cut at every operation of: the tailer, its sync, retention, a commit, compaction's wait before its cut, `skip_events`, a takeover's catch-up, and a restore's open.

  After recovery the event log is exactly the acknowledged kept events, with the same offsets, and no gap except a recorded one.
- **Fuzz:** `events_decode`, for the event-log record decoder and the dictionary.
- **Loom:** the tailer's mark against parking readers, compaction's wait against the tailer, and commit slots against the committer.
- **Benchmarks:** B-17, and W-5 in the Kafka comparison, which then stops reporting replay as not supported.

## 12. Changes to PLAN.md when 0.8.0 starts

- 3.2: fan-out pub/sub without a durable log stays in `event-distro`; replay of accepted events moves to events-io (PLAN-0.7 O-7).
- 6.4 gains the event log.
- 6.5 gains `EventsKept`, `EventsStarted`, `EventsBound`, `SubscriberAt`, `EventsSkipped`, the restated flag and `SnapshotEnd`'s `events_next`.
- 6.12 gains the per-term event log.
- 7.2 gains `subscriber` and `keep_events`.
- 9.1 gains the scoped `READ` right.
