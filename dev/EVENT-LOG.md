# The readable event log (0.8.0)

A log of accepted events that applications can read again from a position, beside the ledger: retention, a position kept per subscriber, and compaction that never loses what a reader can still ask for. This is the design; [PLAN-0.8.md](PLAN-0.8.md) is the order it is built in.

## 1. What the ledger already gives, and why it is not the event log

Every accepted event is already written once, durably, as `EventAccepted` in the ledger. That holds for an event no pipeline matched too (`strict` is the only way to refuse one). The ledger still cannot be read as an event log:

- **Compaction cuts the head.** A snapshot restates live state and `truncate_before` drops everything older, including a finished run's event, whatever a reader still wants.
- **It holds state, not only events.** Keeping a week of events in the ledger would keep a week of run state with them and stop compaction.
- **Snapshots restate events.** A live run's event is written again in every snapshot (`Run::restate`). Compaction runs alongside traffic, so a restated event can share a record with new ones.

## 2. A second log, derived from the ledger

- **The event log is a series of chunks** beside the ledger, holding only the kept topics' `EventAccepted` entries, in ledger order (section 3 gives the layout).
- **The ledger is the only source of truth.** An emit is acknowledged when its ledger record is durable, as today. The event log adds no write and no sync to the emit path.
- **A tailer thread derives it.** It reads ledger records back by position once they are durable, keeps the entries of kept topics, numbers them, and appends them. The committer is not touched.
- **Every ledger position carries its term.** Each term's ledger is a log of its own that starts at position 0, and the event log can hold events from two terms' ledgers (section 7). So wherever the event log or a ledger entry names a ledger position, it is the pair (term, position): in event-log records, in `EventsBound`, in `EventsSkipped` and in `EventsErased`.
- **Derivation depends only on the ledger.** Which topics are kept is itself a ledger entry, `EventsKept { patterns, max_age, max_bytes, erase_by }`, written whenever the set changes (at open, or by a call). The tailer applies the set in force at each ledger position, not the set the engine was opened with. So the numbering is a function of the ledger alone. Suppose a crash loses the event log's unsynced tail and the engine reopens with a different set: the lost tail is derived again under the old set, and the new set applies only from its own entry on. A test serves events past the synced point, crashes, and reopens with another set; every position served before the crash names the same event after it.
- **Turning a topic on is ordered against compaction.** Restated events are flagged only once a topic is kept (otherwise the ledger would stop being format 2). The first `EventsKept` is written while holding the compaction lock, so no snapshot is half written without flags when the first topic is kept.
- **Turning topics off does not lose the tail.** With no kept topic the tailer has no work, but it does not stop until it has passed the `EventsKept` entry that ended the last kept set, and the event log has synced. Only then does compaction stop waiting for it. Events retained before the set changed stay readable until retention takes them.
- **Restated events are marked.** A snapshot's `EventAccepted` gets a flag (a new tag, as D-062 marks sealing), and the tailer skips it.
- **The event log syncs off the hot path:** every second or every 8 MiB, and always before the ledger cuts its head (section 6). Until it syncs, every event in it is still in the ledger, which is why a reader may be served events not yet synced in the event log.
- **Memory mode** keeps each chunk in a `MemLog` (the store 0.7.0 gave the memory ledger, which frees what is cut). Retention drops whole chunks, so memory is freed in chunk-sized steps. It is bounded by `max_bytes` and lost on restart like the rest.

## 3. Chunks: the layout on disk

The event log is not one wal-db log. It is a series of chunks, each a wal-db log of its own, plus a small list of them. This keeps opening fast whatever is retained, and lets retention remove files without cutting a log anyone reads.

- **A chunk is a single-file wal-db log**, `events-<t>/<first position>.<generation>.log`, written by term t. The first position is zero-padded so names sort in order. The generation starts at 0 and changes only when a chunk is rewritten to erase events (section 9).
- **Its first record is a header:** the log id, the term, the chunk's first position, the anchor of the event before it (section 4), and the seal key ids it may use.
- **Event records follow.** Each carries its first position and the (term, position) of its first event's ledger entry, then the events: each event's ledger position as a delta, its flags, an optional subject digest (section 9), room for a key hash (section 11), and the `EventAccepted` entry as the ledger encoded it. The entry already holds the topic's name, so there is no topic dictionary to restate or retain. A record also carries a small set of hashes of the topics in it, so a reader skips a record holding none of its topics without decoding the events. A hash collision only costs a decode, never a wrong event.
- **A closed chunk ends with a footer:** its last position, the lowest and highest event time in it, the set of hashes of its topics, and the seal key ids it used.
- **A chunk closes** at `chunk_bytes` (64 MiB by default, always above the largest record), or once it has been open for `max_age / 8`, so that age limits can act on closed chunks (section 6).
- **The chunk list**, `events-<t>/chunks/`, is a small wal-db log the tailer alone writes. It holds one entry per change: `Closed { first, generation, footer }`, `Removed { first }` and `Rewritten { first, generation }`. It is read in full at open, and the engine keeps it in memory. It grows by one entry for every 64 MiB of events. When it grows past 1 MiB it is cut from the head, after its live entries are restated at its end: no reader iterates it, so the cut needs no other quiescing.
- **Only the newest chunk is written to, and only it is opened at start.** Opening reads the chunk list and the newest chunk, so it takes the time of one chunk (64 MiB by default) whatever `max_bytes` is. The gate is an open under 1 s on R1 with `max_bytes` at 100 GB.
- **Closed chunks are opened when a reader needs one**, without wal-db's lock (as the ledger measures an old term's log today), and shared: one handle per chunk, held by an `Arc`. At most `max_open_chunks` (64 by default) are open at once; a reader that needs one more waits for one to be released. Opening a closed chunk runs wal-db's scan of that chunk once. A reader that reads the chunk reads it all anyway, and a seek into it costs one chunk's scan.
- **No log is ever cut from the head.** wal-db forbids reading while `truncate_before` runs. Chunks are never truncated: retention removes whole files, and only once no reader holds them. A reader whose chunk is gone gets `ReadError::Gone`, never a clean end of log.
- **Windows refuses to remove a file that is open.** The engine drops its own handle before removing a chunk. If another process (a backup tool, an indexer) holds the file, the removal fails; the chunk stays on a list of files to remove and is tried again at each retention pass. It is already marked removed, so no reader is served from it. A file that stays for an hour raises a monitor signal naming it.

What a crash leaves, at each step:

| Step | Order | A crash in the middle leaves | What open does |
|---|---|---|---|
| Create a chunk | the file and its header, sync, then the directory flushed | no file, an empty one, or a header that is torn | removes a newest chunk without an intact header. It held nothing durable: the ledger keeps every event the event log has not synced (section 6) |
| Close a chunk | the footer, sync; then `Closed` in the chunk list, sync; only then is the next chunk created | a footer without its list entry | adds the list entry from the footer. The next chunk is never created before the entry, so at most one chunk is ever open |
| Remove a chunk | `Removed` in the list, sync; wait until no reader holds it; drop the handle; remove the file; flush the directory | a listed removal whose file is still there | removes the file again. Removal is idempotent |
| Rewrite a chunk (section 9) | the new generation in full, its footer, sync, the directory flushed; then `Rewritten`, sync; then the old generation is removed as above | a new generation not in the list, or an old one still on disk | removes whichever generation the list does not name |

wal-db makes no promise about many logs open in one process beyond what it makes for each: each is independent, and the only shared resource is file handles. The engine bounds them: the newest chunk, the chunk list, and at most `max_open_chunks` closed chunks.

## 4. Positions, the log's identity, and topics

- **A reader sees one opaque position.** Inside it are the log id, the term, the event's number in the log, and the anchor: the id of the event just before it. A reader never sees the number: dense numbers would show how many events other people's topics carry between two of its own.
  - In the process, `Position` is a type with no public fields, ordered, and encoded with `to_bytes` and `from_bytes`.
  - Over the link, a position is sealed (AES-GCM-SIV, through crypt-io) under a key derived from the wire key with keyed BLAKE3, so a remote reader cannot open it. The same position always seals to the same bytes. After the wire key changes, old positions are refused with `ReadError::BadPosition`, and the reader resumes from its committed position, which the engine holds.
  - Positions are dense inside the engine. Position n is the n-th kept event in ledger order. Each record carries the ledger position it came from, so a tail lost in a crash is derived again from that position, with the same numbers.
- **Snapshots carry the next number and the kept set.** `SnapshotEnd` gains `events_next`, the number the tailer had reached at the snapshot's `SnapshotBegin`, and the kept set in force at `begin`. Compaction already waits for the tailer to pass `begin` (section 6), so both are known when `SnapshotEnd` is written. A ledger replayed from a snapshot knows the next number and the set to derive under at `begin` without the entries before it. Without the set, an event accepted after `begin` under a set that changed before `SnapshotEnd` could be lost from the event log's unsynced tail and never derived again.
- **The log has an identity.** At creation it gets a random 128-bit id, written in the ledger (`EventsStarted { id }`, restated in snapshots) and in each chunk's header. A fetch carries a position, which names the log and the anchor. Only a fetch from the very start, or one that resolves `Earliest`, has no anchor. `Latest`, `Since` and a committed position are resolved by the engine, which returns a position. Two refusals follow:
  - A position from another log is refused (`ReadError::OtherLog`), so a position from another engine is never read as this one's.
  - An anchor that does not match the event before that position is refused (`ReadError::Diverged { at }`). This history is not the one the reader was following (a restore from backup, section 7), and `at` is where it can restart. A reader exactly at the earliest retained event still has its anchor: each chunk's header holds the anchor of the event before its first, so retention never drops it.
- **A fetch past the end is refused at once** with `ReadError::PastEnd { next }`, never left waiting, and so is a fetch at or past the end without an anchor. After a restore, that is exactly the reader that would otherwise wait for numbers the older history has not reached, then read different events under them. Only a fetch at the next position, with an anchor that matches the last event, waits for new events.
- **`Since(time)` has a defined meaning.** Event times come from the wall clock before the order is fixed, so they are not in order, and a clock set back repeats a period. `Since(t)` is the first position whose event time is at or after t. It is found from the chunk list's lowest and highest times per chunk, then by scanning the first chunk that can hold it. An event before that position may have a later time; the docs say so.
- **Topics are matched by name.** Each event carries its topic's name (it is in the `EventAccepted` entry), and a reader matches its patterns against names, caching the result per name. A topic that appears later is matched like any other. There is no dictionary in the log.

## 5. Subscribers and their positions

A subscriber is a name with a position, not a pipeline. Pipelines stay the way events-io acts on events. A subscriber is the way an application reads them: audit, projections, search indexes, rebuilds.

```rust
let mut audit = engine
    .subscriber("audit")             // durable name; the position is kept under it
    .topics("orders.*")
    .start(Start::Committed)         // or Earliest, Latest, At(position), Since(time)
    .open()?;
loop {
    let batch = audit.poll(512, Duration::from_millis(100))?;
    for e in &batch {
        index(e.topic(), e.payload());
    }
    audit.commit(batch.next())?;
}
```

- **Committed positions live in the ledger**, as `SubscriberAt { scope, name, reader, position }`, restated in snapshots, so they survive compaction, restarts, a takeover and links.
  - The scope is `Local` for the engine's own process, or the id of the key a remote reader uses. Names are per scope: a key cannot read, move or remove another key's subscriber, or a local one.
  - `reader` is the reader's index within the subscriber: always 0 in 0.8.0, reserved for section 11 so that sharing comes later without a format change.
  - `SubscriberRemoved { scope, name }` removes one, and the snapshot stops restating it. `Engine::remove_subscriber` and an operate message do it.
  - A key may hold at most `max_subscribers` (16 by default) at once. A new name past that is refused with `ReadError::TooManySubscribers`.
  - A commit past the log's end is refused (`ReadError::PastEnd`), so no position names an event that does not exist yet.
  - A commit is acknowledged durable by default; `commit_later` does not wait.
- **Only the latest commit per subscriber goes into a group commit.** Commits do not go through the stripes. Each subscriber has one slot, a later commit replaces an earlier one still waiting, and the committer writes each slot's latest position once per record. Every caller whose position is covered is woken.
- **Delivery is at least once** from the committed position, in log order. Exactly-once processing stores the position with the reader's own output and starts from it with `seek`.
- **One log order per engine**: one ledger, one order. That limits how many readers can share one subscriber's work (section 11). Many separate subscribers read in parallel through the engine's shared chunk handles, never past the tailer's published mark.
- **Tailing:** a reader at the end registers on a waiter list of its own, woken by the tailer, never by the committer.

## 6. Retention, compaction, and the limits

### Retention

- **The caller sets the size limit.** `Builder::keep_events(patterns, max_age, max_bytes)` takes both limits, with no default for `max_bytes`, because an age limit alone can fill a disk. Whole closed chunks are removed from the oldest end when either limit is passed.
- **Positions are never reused.** A position that has fallen off is refused with `ReadError::Gone { earliest }`, and the reader chooses: start from `earliest`, or stop.
- **Retention does not wait for slow subscribers.** It waits only for readers to release a chunk's handle, which they do between batches. Each subscriber's lag is in its own monitor query (section 8), and one within 10% of the oldest retained event raises a monitor signal.
- **Age is measured on the monotonic clock.** A chunk's age is how long it has been closed. A wall clock set forward by a week must not remove a week of events, and one set back must not keep them: 0.7 moved delays off the wall clock for the same reason (D-083).
  - A chunk closed in this process is timed from its close on the monotonic clock.
  - A chunk from before the open has only the wall time in its list entry. At open, its age is turned into monotonic time once: the wall age, kept between zero and `max_age`.
  - Chunks that this makes older than `max_age` are not removed at once. They wait one hour on the monotonic clock, with a monitor signal naming how many would go and why: a long stop, or a wall clock set forward. An operator who sees a wrong clock has that hour to stop the engine.
  - While the engine runs, a wall clock that moves against the monotonic one by more than a minute raises a signal, and changes no age.
  - Tests set the wall clock forward and back, at open and while running, and no chunk goes early.
- **`max_age` is not a promise that events are gone.** It is when they stop being served. The newest chunk goes only once it is closed and old enough, so events can stay up to `max_age` and a chunk's open time past their own. Files another process holds stay until they can be removed. Backups and the ledger's own copies (section 9) are beyond it. Erasing one person's events is a call of its own (section 9). The docs of `keep_events` say all of this.

### Compaction waits for the event log

- **The ledger never cuts what the event log has not synced.** Compaction waits for the tailer to pass `begin` and the event log to sync, writes `SnapshotEnd { begin, events_next, kept }`, and only then cuts.
- **Before a takeover's first cut**, the old term's event log is flushed up to its bound (section 7). The old owner synced lazily, and the old ledger is dropped after that cut.

### The limits

Space is bounded by three rules above the others:

1. **Whatever frees space never waits for space.** Snapshot writes, `skip_events`, `EventsErased` and chunk list entries ignore every limit.
2. **Nothing waits for space while holding a lock.** A writer asks for room before it takes a shard's lock or any other. Completions, emits and cancels today call `submit` inside a shard's lock, and the snapshot takes every shard's lock: a writer waiting there would block the compaction that frees it.
3. **Nothing waits on the timer thread.** Compaction moves to a thread of its own. It begins only when the tailer is within 64 MiB of the ledger's durable end, and waits for it there, so retries, delays and cron ticks keep firing. A compaction never writes a snapshot it then has to abandon for the tailer.

What happens when the tailer stalls, in four stages:

1. **Signal.** When the tailer is more than 64 MiB or 10 seconds behind the ledger's durable end, the monitor raises `events.behind`, with the cause: a failed write or sync, with its error, or no progress.
2. **Limit on kept emits.** `keep_events` takes `max_behind` (default 1 GiB of ledger). Past it, emits that would add a kept event are refused with `EmitError::EventsBehind { behind }`.
   - Other emits, step completions and everything else continue, so the ledger keeps working for runs in flight. The refusal stops the growth that only kept topics cause.
   - Emits recover by themselves when the tailer catches up.
3. **Limit on the whole ledger.** A tailer that fails for days still blocks the head cut for all traffic, so `max_behind` alone does not protect the disk. `Builder::max_ledger` (default 4 GiB with a kept topic, and never below twice `compact_after`) bounds the ledger's total size.
   - Compaction is due at the lower of its usual threshold and 80% of `max_ledger`, and reaching the limit starts one. The usual threshold is twice what the last compaction left; without this cap, a compaction that leaves more than half the limit is never due again before emits stop at the limit.
   - At 80% the monitor raises `ledger.full`, with the reason the head cannot be cut: the event log, or anything later that holds it.
   - Past the limit, every new emit is refused with `EmitError::LedgerFull`, whatever its topic. A cron tick refused this way is tried again as soon as the limit clears, not at its next tick.
   - Work already in flight keeps going in a reserve above the limit (`ledger_reserve`, default 256 MiB): completions, failures, retries, timers, compensations, subscriber commits, and a step's follow-ups. A follow-up is part of the step that made it, so it counts as work in flight. It is bounded by the step's own limits (256 follow-ups, 4 MiB in all), and the engine retries a refused follow-up itself, so the run does not stay live until a restart. The same holds for any passing error, `EventsBehind` included.
   - If even the reserve fills, a writer waits, with no lock held, rather than fail. A worker holds its result and sends it again, as a remote worker does when the engine cannot answer, so nothing is lost and nothing is acknowledged that is not durable. A signal says writers are waiting.
   - Emits recover by themselves once the head can be cut again.
4. **Giving up is an operator call.** `Engine::skip_events(reason)` (and an operate message, under `OPERATE`) records `EventsSkipped { from, to, first, count, reason }` in the ledger.
   - The skipped range starts at the event log's last synced position, not at what the tailer last appended.
   - A recorded skip lets the ledger's head cut go without the event-log sync that was failing.
   - The tailer counts the kept events in the skipped range, so the numbers after it stay as derivation gives them. It reopens the event log to try again: wal-db makes a failed sync permanent for its handle.
   - For a disk that will not come back, `skip_events` can also stop keeping (an `EventsKept` with no topic, written with the skip).
   - A reader reaching the range gets `ReadError::Skipped { reason, resume }`, never a silent jump. It learns no count, which would show other topics' volume.
   - Nothing drops events without that call.

The docs of `max_ledger` and `ledger_reserve` say what each stage does, what an operator sees, and what to do.

- **The two retentions stay separate.** The ledger's `retention` keeps finished runs for the monitor, and `keep_events` keeps events for readers.

## 7. Standby, and restore from backup

- **A standby shares the directory** (D-076, its storage assumptions unchanged), so the event log is already there when it takes over. Like the ledger, the event log is written per term: term t writes `events-<t>/`, and a chunk of an earlier term is never appended to again.
- **The old owner's last append.** A paused old owner that wakes is already fenced from the ledger by the owner check. Its tailer runs the same check before each event-log append, but a check before an append is not atomic with it: the old owner can pause between the two and append after the taker has read the old log's end.
  - So the taker does not trust the old log's end as it finds it. It measures it, flushes it up to there, and records it in its own ledger, durably and before anything else reads the old log: `EventsBound { term, end }`, restated in snapshots. `end` is the old term's next number and the ledger position it matches, or `None` when that term wrote no event log.
  - **Every earlier term gets a bound**, `None` included, and a term whose bound is recorded is never measured again. Otherwise an old owner that paused before creating its first chunk could create one after a later taker found nothing, and a still later taker would find an event log with no bound. The ledger's `bound-<t>` files already work this way.
  - Readers never read an old term's log past its bound. An append the paused owner makes later lands past the bound, is never served, and goes when the old log is dropped.
  - The catch-up then starts exactly at the bound, so no event is served from both logs.
  - The model test and the crash suite both run this pause: the old owner stopped between its check and its append, the taker records its bound and catches up, the old owner appends, and every reader sees each event once. They also run two takers in a row, the first dying halfway through its catch-up.
- **What the taker does.** It replays the ledger up to the old term's bound, as today. That gives it the kept set, the log id and the exact next number at the bound.
  - The old term's event log counts up to its last record whose ledger position is inside the bound, and that is the `end` its `EventsBound` records.
  - Any events the old tailer had not yet written are derived from the ledger into `events-<t>/` first, with the same numbers. Then the new tailer continues.
  - Readers read across terms in order, and older terms' chunks go by retention like any chunk.
- **If an event's ledger record is gone and its event-log copy too:** this can happen only when the old owner's head cut dropped ledger records whose event-log copy was not synced. Section 6's ordering forbids that. If it is found anyway (damaged storage), the taker records `EventsSkipped` with reason `lost at takeover` and raises the signal, rather than guess.
- **Ready to replay.** A taker serves readers once the catch-up is done. Before that, `poll` and `fetch` return `ReadError::NotReady` within their timeout, and the monitor shows the catch-up's progress. Emits do not wait for it.
- **Standbys of mixed versions.** A 0.7.0 standby cannot take over a directory whose ledger holds format 3 records. Worse, it appends its term to `owner`, writes `bound-<t>` and creates `log-<t>/` before it reads a record and refuses, so a supervisor that restarts it uses up a term each time. A 0.8.0 engine cannot see a 0.7.0 standby, so it cannot stop this.
  - The docs of `keep_events` say: run every standby on 0.8.0 before keeping a topic.
  - Each 0.8.0 standby writes `standby-<instance>` in the directory when it starts: its version and a checksum, in a file of its own. 0.8.0 only writes these. A later version that changes the format reads them and refuses, with the instance named, a change an older standby could not follow.
- **Restore from backup.** A backup copies the whole engine directory: ledger logs, event logs, owner, bound and standby files.
  - **The supported backup is a copy taken while the engine is stopped,** or one taken under `Engine::hold_for_backup()`. The guard holds head cuts, chunk removals and rewrites, and the writing of wal-db's `synced` marks while it lives. Without it, a mark copied after the segments can promise bytes the copy lacks, and a cut during the copy can remove a chunk half copied. The guard has a time limit, and a held cut counts against `max_ledger` like any other.
  - On open, any event-log record whose ledger position is past the restored ledger's end is cut, because the restored ledger never saw it. Events the ledger has but the event log lacks are derived again.
  - A restore is an older history, so positions past its end will name different events than before. Readers that followed the original get `ReadError::Diverged` (section 4), not a misread.
  - If the backup's event log ends before the ledger's head (copied first, across a compaction), the missing events cannot be derived. The open records `EventsSkipped` with reason `restored without these events` for exactly that range, counted from `events_next`.

## 8. Readers, rights and the link

### Readers on other machines

No reader opens the event log's files. A reader in the engine's process reads through the engine's shared handles; every other reader reads over the link. So a reader needs no access to the directory, and one on another machine reads exactly as one beside the engine does. Only a standby shares the storage (D-076), and it reads nothing until it takes over.

### Remote reading

- **`Subscribe` and `Fetch` over the link.** A fetch reads from the event log, not the engine's state.
- **A waiting fetch is not a thread.** Link requests run on 32 shared threads. A fetch at the end registers with the tailer, which answers it when events come or its timeout passes; the thread goes back at once. The same holds for `NotReady`. A test parks 100 readers and checks that R-2 does not move.
- **Limits from the first version:**
  - one fetch in flight per subscription;
  - a byte limit per fetch (1 MiB by default, the reader can ask for less), and 8 MiB of replies unread per connection, as watch events have;
  - at most 64 patterns per subscription and 64 per grant;
  - at most `max_topics` kept topics (10,000 by default), enforced at emit with `EmitError::TooManyTopics`. Enforced in the tailer, it would stall the tailer and then the ledger. The engine counts the distinct topic hashes in the retained chunks, so a topic stops counting when its last chunk goes.
- **Patterns resolve on the engine, inside the key's grant.**
  - A remote reader sends its patterns. The engine intersects them with the key's `READ` grant and matches them itself, including topics that appear later.
  - The reader receives only its events, each with its topic's name, and never a record's topic set, so it learns of no topic outside its grant.
  - A subscribe or fetch naming a topic or pattern outside the grant is refused with the same `ReadError::NotAllowed`, at the same point, whether or not such a topic exists.
  - A pattern inside the grant that matches nothing is an empty stream, the same as one whose topics have not appeared yet.
- **Lag is for operators.** A subscriber's lag in events would show other topics' volume, so it is answered only to the engine's own process and to keys with `OPERATE`.

### The `READ` right

- A key's `READ` grant lists topics or patterns (`read(["orders.*"])`). A key has none by default, and `READ` with an empty list reads nothing.
- **Sealing belongs to events, not topics.** An event is sealed when a pipeline it starts is sealed, or when it follows from a sealed run (D-062). One topic can hold both kinds, so no list of sealed topics is complete. The check is per event, at delivery: a sealed event goes to a reader only if the key also has `read_sealed` for its topic. Otherwise it is withheld, and the reader gets a `Withheld` marker at its position, with no topic, key, headers or payload: it learns that something was withheld there, not what.
- A reader allowed a sealed event gets its plaintext over the encrypted link, because the engine unseals it. So `read_sealed` is a grant to plaintext, and the docs say so.
- **A sealed event outlives its key in the event log.** The docs of `seal_key` say an older key can be dropped after a compaction; that stays true of the ledger, not of retained events. Each chunk records the seal key ids it uses, and the engine refuses to open without a key that a retained chunk still needs, naming the key and the chunks. The docs of `seal_key` say so where they promise otherwise.
- Every refused fetch is a security signal, as every refusal is (D-069).

### Versions on the link

A 0.7.0 engine counts a message it cannot decode as a strike against the address, which can end in a ban that also hits that host's workers and emitters. So a 0.8.0 client never sends a new message to an engine that may not know it. The version is settled before the first new message, with a message 0.7.0 already answers:

- Before its first `Subscribe`, a 0.8.0 client sends `Ping` with a fixed nonce that asks for features. A 0.7.0 engine echoes the nonce unchanged, as it echoes every ping (and allows a ping from any key). A 0.8.0 engine answers with the nonce's feature bits set.
- On an echo, the client refuses locally with `ReadError::Unsupported { engine }` and sends nothing new. The answer is kept for the connection, and asked again after a reconnect.
- A 0.7.0 client never sends that nonce (its nonces count up from 0), so it sees no change.
- **A 0.7.0 client on a 0.8.0 engine.** An unknown monitor event ends a 0.7.0 client's link, and a snapshot with a field it does not know cannot be decoded. So the snapshot does not change: the new signals are `Health` parts, which 0.7.0 shows as unknown parts with their health and text, and subscriber lag is a query of its own that only a 0.8.0 client sends.

## 9. Erasing one person's events

An event log that keeps events for weeks has to be able to forget one person on request. Rewriting the middle of a log is otherwise avoided (section 12), so erasure is narrow and explicit.

- **The subject is named by a header.** `keep_events(..).erase_by("subject")` names the header that identifies a person. The tailer stores a digest of that header's value with each event (keyed BLAKE3 under a key derived from the log id, through crypt-io), so matching events are found without decoding them.
- **`Engine::erase_events(value)`** (and an operate message, under `OPERATE`) records `EventsErased { digest, upto }` in the ledger. `upto` is the (term, position) of the call. The ledger keeps the digest, never the value.
- **From then on no reader gets those events.** A matching event at or before `upto` is delivered as an `Erased` marker at its position, like `Withheld`. The tailer applies the entry when it derives again after a crash, so an erased event is never derived back.
- **The bytes go by rewriting chunks.** Each chunk that holds a match is copied forward into its next generation with the matching events' key, headers and payload replaced by the marker, then the old generation is removed (section 3's rewrite). The newest chunk is closed first. Positions do not change.
- **The ledger's copies go at compaction.** A finished run's event goes at the next compaction, which the call starts. A live run's event stays until the run ends: it is needed to run it. A dead letter keeps its event until it is discarded.
- **The call returns a report** that says what still holds the person's events: chunks not yet rewritten, live runs, and dead letters. Erasure is complete when the report is empty. Backups are beyond it, and the docs say so.
- `EventsErased` is restated in snapshots until every chunk at or before its `upto` has been rewritten and the ledger no longer holds a matching event.

## 10. Formats and versions

- 0.8.0 writes ledger records in format 3 (the new entries above) and a new event-log format. A record is written in format 3 only when it holds a new entry; otherwise it stays format 2.
- **The format 3 entries, all fixed in the first step:**
  - `EventsKept { patterns, max_age, max_bytes, erase_by }`;
  - `EventsStarted { id }`;
  - `EventsBound { term, end }`, where `end` is the next number with its (term, position), or `None` when the term wrote no event log;
  - `SubscriberAt { scope, name, reader, position }`, and `SubscriberRemoved { scope, name }`;
  - `EventsSkipped { from, to, first, count, reason }`;
  - `EventsErased { digest, upto }`;
  - the restated flag on `EventAccepted`;
  - `SnapshotEnd`'s `events_next` and the kept set in force at `begin`.
- **0.7.0 opening a 0.8.0 ledger refuses it clearly** in plain mode.
  - 0.7.0's codec rejects a record format newer than its own (`DecodeError::Unsupported`), and the ledger's open maps that to `OpenError::Unsupported { version }`: "the ledger uses format version 3, newer than this events-io reads; upgrade events-io".
  - 0.7.0 has an end-to-end test for it (#38): a ledger directory whose records include format 3 opens to `Unsupported`, twice, and no record is cut or rewritten.
  - The only file that changes is wal-db's `synced` mark, which wal-db's own open rewrites before any record is read.
  - In standby mode it refuses too, but only after taking a term (section 7).
- 0.8.0 opens 0.7.0 ledgers as today. The event log starts at the end of an older ledger, without backfill.
- 0.7.0 needs wal-db 1.9 (its `Cargo.toml` asked for 1.8 until 0.7.1). The event log uses nothing newer.

## 11. Parallel reading of one subscriber, later

One log order means one subscriber is one ordered stream. Several readers can share a subscriber's work later without a format change, by key:

- Each record already carries its events' topic hashes. A per-event hash of a chosen key (the dedupe key, or a header) has room reserved in the event-log record now.
- A subscriber group of n readers would give reader i the events whose hash mod n is i.
  - Each reader keeps its own committed position: `SubscriberAt` already carries the reader's index.
  - It reads the whole stream, and skips the events that are not its own using the per-record hashes.
  - Order per key holds, and nothing else changes in the ledger or the log.
- The cost is that every reader scans the whole stream's record headers. That is cheap next to decoding. If it is not cheap enough, per-key partitions are the later step, and they would need a format change.

## 12. Keyed compaction

Not in 0.8.0. Keep-latest-per-key means rewriting the middle of the log, and events-io has avoided renames since D-006. Chunk generations (section 3) give it a way without renames, as copy-forward into a new generation, but it is a decision of its own.

## 13. Cost and gates

| | Cost | Gate in 0.8.0 |
|---|---|---|
| Emit path, no kept topic | nothing: the tailer has no work | B-1 to B-4 and B-8 within 3% of 0.7.0 |
| Choosing a record's format | the committer checks whether a record holds a format 3 entry | B-1 to B-4 within 3% |
| Emit path, topics kept | no extra write or sync on the path; the tailer's CPU on another core; kept bytes written a second time, synced lazily | B-1, B-2, B-8 within 3% with every topic kept (new bench B-17) |
| Compaction | waits for the tailer and one event-log sync before its cut, on its own thread | R-1 within 5% |
| Opening | the chunk list and the newest chunk, whatever is retained | under 1 s on R1 with `max_bytes` at 100 GB |
| A commit | one small ledger entry per subscriber per group commit | reported in B-17 |
| Reading | sequential chunk reads, decoded in batches | W-5 in [KAFKA-COMPARISON.md](KAFKA-COMPARISON.md) (10 million events from the start): faster than Kafka's measured consumer rate on the same machine and settings, with time to the first event reported beside it. 2 million events/s is a floor for development, not the target. |

## 14. Tests

- **Model test:** subscribers read exactly the kept events of their topics, in log order, once each, from their committed positions. That holds across restarts, compactions, retention, changes of the kept set (the set changing during a compaction included), takeovers (two in a row included), skips and erasures. A `Gone`, `Skipped`, `Withheld`, `Erased` or `Diverged` comes only where the model says.
- **Crash suite:**
  - the old owner paused between its owner check and its event-log append across a takeover (as in the model test);
  - the ledger at `max_ledger`, with runs finishing in the reserve, and the reserve full with writers waiting;
  - the kept set changed after a compaction's `begin`, with a crash before the event log synced;
  - a cut at every operation of: the tailer, its sync, creating, closing, removing and rewriting a chunk, the chunk list, a commit, compaction's wait before its cut, `skip_events`, `erase_events`, a takeover's catch-up, and a restore's open.

  After recovery the event log is exactly the acknowledged kept events, with the same positions, and no gap except a recorded one.
- **Fuzz:** `events_decode`, for the event-log record, header, footer and chunk list decoders.
- **Loom:** the tailer's mark against registered readers, compaction's wait against the tailer, commit slots against the committer, and a chunk's removal against the readers holding it.
- **Benchmarks:** B-17, the open time at 100 GB, and W-5 in the Kafka comparison, which then stops reporting replay as not supported.

## 15. Changes to PLAN.md when 0.8.0 starts

- 3.2: fan-out pub/sub without a durable log stays in `event-distro`; replay of accepted events moves to events-io (PLAN-0.7 O-7).
- 6.4 gains the event log and its chunks.
- 6.5 gains the format 3 entries of section 10.
- 6.12 gains the per-term event log, `EventsBound` for every term, and the standby version files.
- 7.2 gains `subscriber`, `keep_events`, `max_ledger`, `ledger_reserve`, `skip_events`, `erase_events` and `hold_for_backup`.
- 9.1 gains the scoped `READ` right, `read_sealed` per event, and the link's feature ping.
