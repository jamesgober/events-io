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
- **A tailer thread derives it.** It reads ledger records back by position once they are durable, keeps the entries of kept topics, numbers them, and appends them. The committer is not touched. The tailer stops for the moment of a ledger head cut, because wal-db forbids reading a log while its head is cut (section 6).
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
- **Every record starts with a format byte**, in a chunk and in the chunk list, as ledger records do. 0.8.0 writes format 1. A reader refuses a format newer than its own, naming the file, and cuts nothing.
- **A chunk's first record is a header:** the log id, the term, the chunk's first position, the anchor of the event before it (section 4), the wall time the chunk was created, the name of the header its subject digests use (section 9; none without `erase_by`), and the seal key ids it may use.
- **Event records follow.** Each carries its first position and the (term, position) of its first event's ledger entry, then the events: each event's ledger position as a delta, its flags, an optional subject digest (section 9), room for a key hash (section 11), and the `EventAccepted` entry as the ledger encoded it. The entry already holds the topic's name, so there is no topic dictionary to restate or retain. A record also carries a small set of hashes of the topics in it, so a reader skips a record holding none of its topics without decoding the events. A hash collision only costs a decode, never a wrong event.
- **A closed chunk ends with a footer:** its last position, the lowest and highest event time in it, the set of hashes of its topics, the seal key ids it used, and an index of positions: the position and file offset of the record that starts each 64 KiB or so of the chunk, about 1,000 entries for 64 MiB. A seek finds its record in the index and reads from there.
- **A chunk closes** at `chunk_bytes` (64 MiB by default, always above the largest record), once it has been open for `max_age / 8`, so that age limits can act on closed chunks (section 6), or when the kept set changes `erase_by` (section 9).
  - An empty chunk never closes, and no chunk closes for age within a minute of its creation.
  - After a restart, the newest chunk's age comes from the creation time in its header, turned into monotonic time once, as section 6 does for closed chunks. So an engine that restarts often still closes its chunks by age.
- **The chunk list**, `events-<t>/chunks/`, is a small wal-db log that term t's tailer alone writes. It is read in full at open, and the engine keeps it in memory.
  - It names every chunk that term t manages, of its own term or an earlier one (section 7), so each entry carries the chunk's term: `Closed { term, first, generation, summary }`, `Removed { term, first, generation }`, `Rewritten { term, first, generation }`, and `Held { upto, elapsed }` for the age hold (section 6).
  - A summary is the footer without its index. A topic set of more than 64 hashes is left out of it and stays in the footer only, so an entry stays small whatever the number of topics.
  - **A removal is restated until its file is gone.** A file another program still holds stays named in the list, so no later open mistakes it for a chunk to add back.
  - **The list is cut at twice its live size.** Once it holds twice the bytes of its live entries, and at least 1 MiB, the live entries and the removals still pending are restated at its end, and then its head is cut. No reader iterates it, so the cut needs no other quiescing.
- **Only the newest chunk is written to, and only it is opened at start.** Opening reads the chunk list and the newest chunk, so it takes the time of one chunk (64 MiB by default) whatever `max_bytes` is. The gate is an open under 1 s on R1 with `max_bytes` at 100 GB.
- **Closed chunks are read through a read-only store of the engine's own.** It is like the store the ledger uses to read an old term's log, but stricter: it never writes, cuts or creates a file. wal-db's own file store would not do for a closed chunk. A single file has no synced mark, so that store writes the whole chunk again at each open. It creates an empty file for a chunk that is gone, which reads as an empty log. And a bad byte makes it cut everything after it.
  - The store shows wal-db only the part of the chunk a reader needs, found from the footer's index. A seek reads from its indexed record, not the whole chunk, and a small remote fetch costs a small read.
  - A chunk whose file is gone is `ReadError::Gone`, never an empty log.
  - A record that fails its check is never cut. The reader gets `ReadError::Damaged { resume }`, where `resume` is the next position the index reaches, and the monitor raises a signal naming the chunk and the position.
  - Handles are shared: one per chunk, held by an `Arc`. At most `max_open_chunks` (64 by default) are open at once; a reader that needs one more waits for one to be released.
- **No chunk is ever cut from the head.** wal-db forbids reading while `truncate_before` runs. Chunks are never truncated: retention removes whole files, and only once no reader holds them. A reader whose chunk is gone gets `ReadError::Gone`, never a clean end of log. The ledger is cut from the head, and the tailer reads it; section 6 keeps the two apart.
- **Removing a file this process holds open works on Windows.** The engine opens chunks sharing deletion, and on Windows 11 a removed file's open handle stays readable. The engine still waits until no reader holds a chunk, and drops its own handle, before it removes the file. Only another program that opens the file without sharing deletion (some backup tools and indexers) makes the removal fail. The chunk then stays on a list of files to remove, `Removed` stays in the chunk list, and the removal is tried again at each retention pass. No reader is served from it. A file that stays for an hour raises a monitor signal naming it.

What a crash leaves, at each step:

| Step | Order | A crash in the middle leaves | What open does |
|---|---|---|---|
| Create a chunk | the file and its header, sync, then the directory flushed | no file, an empty one, or a header that is torn | removes a newest chunk without an intact header. It held nothing durable: the ledger keeps every event the event log has not synced (section 6) |
| Close a chunk | the footer, sync; then `Closed` in the chunk list, sync; only then is the next chunk created | a footer without its list entry | adds the list entry from the footer, but only if the chunk directly follows the last one listed. The next chunk is never created before the entry, so at most one chunk is ever open. Any other chunk with no entry is a file the list forgot: it is never served, it goes on the list of files to remove, and a signal names it |
| Remove a chunk | `Removed` in the list, sync; wait until no reader holds it; drop the handle; remove the file; flush the directory | a listed removal whose file is still there | removes the file again. Removal is idempotent, and `Removed` stays in the list until the file is gone |
| Rewrite a chunk (section 9) | the new generation in full, its footer, sync, the directory flushed; then `Rewritten`, sync; then the old generation is removed as above | a new generation not in the list, or an old one still on disk | removes whichever generation the list does not name |
| Cut the chunk list | the live entries and pending removals restated at its end, sync; then its head cut | the restated entries once or twice, the old ones still before them | reads the latest entry for each chunk. Restating is idempotent |

wal-db makes no promise about many logs open in one process beyond what it makes for each: each is independent, and the only shared resource is file handles. The engine bounds them: the newest chunk, the chunk list, and at most `max_open_chunks` closed chunks.

## 4. Positions, the log's identity, and topics

- **A reader sees one opaque position.** Inside it are the log id, the term, the event's number in the log, and the anchor: the id of the event just before it. A reader never sees the number: dense numbers would show how many events other people's topics carry between two of its own.
  - In the process, `Position` is a type with no public fields, ordered within the process, and encoded with `to_bytes` and `from_bytes`.
  - **The encoding is fixed:** a version byte, then fields of fixed width, so every position has the same length. Applications store positions, so the encoding is final before the API is public, and every later version reads it.
  - Over the link, a position is sealed (AES-GCM-SIV, through crypt-io) under a key derived with keyed BLAKE3 from the log's secret (`EventsStarted`, below), with the reader's key id as associated data. A remote reader cannot open it, and a position given to one key does not open for another. The nonce is fixed, which AES-GCM-SIV allows: the same position always seals to the same bytes. Every sealed position has the same length, so the length says nothing about the number inside.
  - A sealed position does not depend on the wire key, so it still opens after the wire key changes, and after a restore. Bytes that do not open, from another key or another log, are refused with `ReadError::BadPosition`.
  - A remote reader can only tell whether two positions are equal. No order is promised between them.
  - Positions are dense inside the engine. Position n is the n-th kept event in ledger order. Each record carries the ledger position it came from, so a tail lost in a crash is derived again from that position, with the same numbers.
- **Snapshots carry the next position and the kept set.** `SnapshotEnd` gains `events_next`, the position the tailer had reached at the snapshot's `SnapshotBegin` (its term, its number and its anchor), and the kept set in force at `begin`. Compaction already waits for the tailer to pass `begin` (section 6), so both are known when `SnapshotEnd` is written. A ledger replayed from a snapshot knows the next position and the set to derive under at `begin` without the entries before it. Without the set, an event accepted after `begin` under a set that changed before `SnapshotEnd` could be lost from the event log's unsynced tail and never derived again.
  - The anchor is there for when the ledger is all there is: a restore whose event log ends before the ledger's head (section 7), a skip followed by a head cut and a crash before the next chunk is durable, or a chunk directory that was lost. The next chunk's header needs the id of the event before it (section 3), and so do a `resume` position and the check of a reader at that position. A bare number would leave the engine knowing where the log goes on, but not how to tell a reader that followed this history from one that followed another.
- **The log has an identity and a secret.** At creation it gets a random 128-bit id and a random 256-bit secret, written in the ledger (`EventsStarted { id, secret }`, restated in snapshots). The id is also in each chunk's header; the secret is only in the ledger. The secret keys sealed positions, and the subject digests of events that are not sealed (section 9). Section 10 says what a copy of the files gives with it, and that it cannot be replaced in 0.8.0. A fetch carries a position, which names the log and the anchor. Only a fetch from the very start, or one that resolves `Earliest`, has no anchor. `Latest`, `Since` and a committed position are resolved by the engine, which returns a position. Two refusals follow:
  - A position from another log is refused (`ReadError::OtherLog`; over the link it does not open, so it is `BadPosition`), so a position from another engine is never read as this one's.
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
  - **Commits are held back once the ledger is past `max_ledger`** (section 6). Each slot keeps its latest position, the committer writes no slot until the limit clears, and a durable `commit` is refused at once with `ReadError::LedgerFull`. A lost commit costs only a repeat: delivery is at least once.
- **Only the latest commit per subscriber goes into a group commit.** Commits do not go through the stripes. Each subscriber has one slot, a later commit replaces an earlier one still waiting, and the committer writes each slot's latest position once per record. Every caller whose position is covered is woken.
- **An empty poll returns the position it was given.** A position that moved on would tell the reader that events it may not see had arrived.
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
  - **Chunks that this makes older than `max_age` are held,** not removed at once. They wait for `age_hold` (`keep_events(..).age_hold(d)`, 24 hours by default), with a monitor signal naming how many would go and why: a long stop, or a wall clock set forward. An operator who sees a wrong clock has that time to stop the engine. A short hold does not help when nobody is watching, and a long one costs little: `max_bytes` still bounds the disk, and `max_age` is not a promise (below).
  - **The hold is not started again at each open.** It counts the engine's running time on the monotonic clock, and it is kept in the chunk list: `Held { upto, elapsed }`, written when it starts and at each retention pass. A later open continues it, and chunks that open finds old join it. A hold that started again at every open would keep old chunks for ever on an engine that restarts often.
  - While the engine runs, a wall clock that moves against the monotonic one by more than a minute raises a signal, and changes no age.
  - Tests set the wall clock forward and back, at open and while running, and no chunk goes early. Restarts every few minutes with a wall clock set forward neither restart the hold nor end it early.
- **`max_age` is not a promise that events are gone.** It is when they stop being served. The newest chunk goes only once it is closed and old enough, so events can stay up to `max_age` and a chunk's open time past their own. Files another process holds stay until they can be removed. Backups and the ledger's own bytes (section 9) are beyond it. Erasing one person's events is a call of its own (section 9). The docs of `keep_events` say all of this.

### Compaction waits for the event log

- **The ledger never cuts what the event log has not synced.** Compaction waits for the tailer to pass `begin` and the event log to sync, writes `SnapshotEnd { begin, events_next, kept }`, and only then cuts.
- **The tailer stops for the moment of the head cut.** wal-db forbids reading a log while `truncate_before` runs, and the tailer reads the ledger. So the head cut and the tailer's reads take one lock that nothing else takes: the tailer holds it while it reads a batch of records, and the cut holds it for the cut alone. Emits, the committer and the event log's readers never take it.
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
   - **A compaction starts only when it can free at least a quarter of the ledger:** when the last snapshot's size is at most three quarters of the ledger's size now. With a live state above 80% of the limit, every compaction would leave the ledger due again, and compaction would run without a break, rewriting gigabytes. Instead the monitor raises `ledger.full` with the reason "the live state does not fit `max_ledger`", and compaction waits until the rule holds.
   - At 80% the monitor raises `ledger.full`, with the reason the head cannot be cut: the event log, or anything later that holds it.
   - Past the limit, every new emit is refused with `EmitError::LedgerFull`, whatever its topic. A cron tick refused this way is tried again as soon as the limit clears, not at its next tick.
   - Work already in flight keeps going in a reserve above the limit (`ledger_reserve`, default 256 MiB): completions, failures, retries, timers, compensations, and a step's follow-ups. A follow-up is part of the step that made it, so it counts as work in flight. It is bounded by the step's own limits (256 follow-ups, 4 MiB in all), and the engine retries a refused follow-up itself, so the run does not stay live until a restart. The same holds for any passing error, `EventsBehind` included. Subscriber commits are not in the reserve: they are held back past the limit (section 5).
   - If even the reserve fills, a writer waits, with no lock held, rather than fail. A worker holds its result and sends it again, as a remote worker does when the engine cannot answer, so nothing is lost and nothing is acknowledged that is not durable. A signal says writers are waiting.
   - Emits recover by themselves once the head can be cut again.
4. **Giving up is an operator call.** `Engine::skip_events(reason)` (and an operate message, under `OPERATE`) records `EventsSkipped { from, to, first, count, anchor, reason, actor, at_ms }` in the ledger, with who gave the events up and when. With nothing to skip, when the event log has synced everything the ledger holds, it returns without writing an entry.
   - The skipped range starts at the event log's last synced position, not at what the tailer last appended.
   - A recorded skip lets the ledger's head cut go without the event-log sync that was failing.
   - The tailer counts the kept events in the skipped range, so the numbers after it stay as derivation gives them. It reopens the event log to try again: wal-db makes a failed sync permanent for its handle.
   - For a disk that will not come back, `skip_events` can also stop keeping (an `EventsKept` with no topic, written with the skip).
   - A reader reaching the range gets `ReadError::Skipped { reason, resume }`, never a silent jump. It learns no count, which would show other topics' volume.
   - `EventsSkipped` is restated in snapshots until retention has passed the end of its range, so a reader reaching the gap after a compaction still learns why.
   - Nothing drops events without that call.

The docs of `max_ledger` and `ledger_reserve` say what each stage does, what an operator sees, and what to do.

- **The two retentions stay separate.** The ledger's `retention` keeps finished runs for the monitor, and `keep_events` keeps events for readers.

## 7. Standby, and restore from backup

- **A standby shares the directory** (D-076, its storage assumptions unchanged), so the event log is already there when it takes over. Like the ledger, the event log is written per term: term t writes `events-<t>/`, and a chunk of an earlier term is never appended to again.
- **The old owner's last append.** A paused old owner that wakes is already fenced from the ledger by the owner check. Its tailer runs the same check before each event-log append, but a check before an append is not atomic with it: the old owner can pause between the two and append after the taker has read the old log's end.
  - So the taker does not trust the old log's end as it finds it. It measures it, flushes it up to there, and records it in its own ledger, durably and before anything else reads the old log: `EventsBound { term, end }`, restated in snapshots. `end` is the old term's next position (term, number and the anchor of the event before it) and the ledger position it matches, or `None` when that term wrote no event log.
  - **Every earlier term gets a bound**, `None` included, and a term whose bound is recorded is never measured again. Otherwise an old owner that paused before creating its first chunk could create one after a later taker found nothing, and a still later taker would find an event log with no bound. The ledger's `bound-<t>` files already work this way.
  - Readers never read an old term's log past its bound. An append the paused owner makes later lands past the bound, is never served, and goes when the old log is dropped.
  - The catch-up then starts exactly at the bound, so no event is served from both logs.
  - The model test and the crash suite both run this pause: the old owner stopped between its check and its append, the taker records its bound and catches up, the old owner appends, and every reader sees each event once. They also run two takers in a row, the first dying halfway through its catch-up.
- **What the taker does.** It replays the ledger up to the old term's bound, as today. That gives it the kept set, the log id and secret, and the exact next number at the bound.
  - The old term's event log counts up to its last record whose ledger position is inside the bound, and that is the `end` its `EventsBound` records.
  - Any events the old tailer had not yet written are derived from the ledger into `events-<t>/` first, with the same numbers. Then the new tailer continues.
  - **The taker never writes an older term's chunk list,** which a paused old owner may still be writing. It restates the old term's chunks, up to the bound, in its own list, each with its term (section 3), and from then on closes, removes and rewrites them through its own list only.
  - Readers read across terms in order, and older terms' chunks go by retention like any chunk.
- **If an event's ledger record is gone and its event-log copy too:** this can happen only when the old owner's head cut dropped ledger records whose event-log copy was not synced. Section 6's ordering forbids that. If it is found anyway (damaged storage), the taker records `EventsSkipped` with reason `lost at takeover` and raises the signal, rather than guess.
- **Ready to replay.** A taker serves readers once the catch-up is done. Before that, `poll` and `fetch` return `ReadError::NotReady` within their timeout, and the monitor shows the catch-up's progress. Emits do not wait for it.
- **Standbys of mixed versions.** A 0.7.0 standby cannot take over a directory whose ledger holds format 3 records. Worse, it appends its term to `owner`, writes `bound-<t>` and creates `log-<t>/` before it reads a record and refuses, so a supervisor that restarts it uses up a term each time. A 0.8.0 engine cannot see a 0.7.0 standby, so it cannot stop this.
  - The docs of `keep_events` say: run every standby on 0.8.0 before keeping a topic.
  - Each 0.8.0 standby writes `standby-<instance>` in the directory when it starts: its version, the time it started, and a checksum, in a file of its own, written again at each start. 0.8.0 only writes these. A later version that changes the format reads them and refuses, with the instance named, a change an older standby could not follow.
  - A machine that is gone leaves its file behind, and the file would block such an upgrade for ever. The monitor lists the files with their times, and `Engine::remove_standby(instance)` (and an operate message, under `OPERATE`) removes one.
- **Restore from backup.** A backup copies the whole engine directory: ledger logs, event logs, owner, bound and standby files.
  - **The supported backup is a copy taken while the engine is stopped,** and the docs say so. A copy of a running engine's files does not give a directory that opens: a segment copied while it is written, and the next one copied after the log has moved on, are refused at open as intact data after a damaged record. A half-copied chunk and its successor look like two open chunks.
  - **`Engine::hold_for_backup()` is how a running engine will be copied.** It returns a guard and a list of files with their lengths, all taken at one moment, each length a point its log was synced to. The backup copies each listed file up to its length, and nothing else, so the copy is a directory that a crash could have left. While the guard lives, head cuts, chunk removals and rewrites, and the writing of wal-db's `synced` marks are held, so every listed byte stays in place and no copied mark promises more than the copy holds. The guard has a time limit, and a held cut counts against `max_ledger` like any other.
  - Until the guard is built and tested (a copy made from its list while the engine runs under load opens, and holds every event acknowledged before the guard was taken), a stopped copy is the only supported backup.
  - On open, any event-log record whose ledger position is past the restored ledger's end is cut, because the restored ledger never saw it. Events the ledger has but the event log lacks are derived again.
  - A restore is an older history, so positions past its end will name different events than before. Readers that followed the original get `ReadError::Diverged` (section 4), not a misread.
  - If a copy's event log ends before the ledger's head (copied first, across a compaction), the missing events cannot be derived. The open records `EventsSkipped` with reason `restored without these events` for exactly that range, counted from `events_next`, whose anchor lets the first chunk after the gap name the event before it.

## 8. Readers, rights and the link

### Readers on other machines

No reader opens the event log's files. A reader in the engine's process reads through the engine's shared handles; every other reader reads over the link. So a reader needs no access to the directory, and one on another machine reads exactly as one beside the engine does. Only a standby shares the storage (D-076), and it reads nothing until it takes over.

### Remote reading

- **`Subscribe` and `Fetch` over the link.** A fetch reads from the event log, not the engine's state.
- **A waiting fetch is not a thread.** Link requests run on 32 shared threads. A fetch at the end registers with the tailer, which answers it when events come or its timeout passes; the thread goes back at once. The same holds for `NotReady`. A test parks 100 readers and checks that R-2 does not move.
- **Limits from the first version:**
  - one fetch in flight per subscription;
  - a byte limit per fetch (1 MiB by default, the reader can ask for less), and 8 MiB of replies unread per connection, as watch events have. A fetch always returns at least one event, even one larger than its limit: an event may carry 1 MiB of payload and its headers, and a reader must never be stuck behind it;
  - at most 64 patterns per subscription and 64 per grant;
  - at most `max_topics` kept topics (10,000 by default), enforced at emit with `EmitError::TooManyTopics`. Enforced in the tailer, it would stall the tailer and then the ledger. The engine counts the distinct topic hashes in the retained chunks, so a topic stops counting when its last chunk goes. At open the count is rebuilt from the chunk list, and from the footers of chunks whose topic set is only there, after the open returns;
  - a step's follow-up passes `max_topics`. A full count can stay full until chunks expire, so `TooManyTopics` is not a passing error the engine could retry, and a follow-up is part of work in flight (section 6);
  - a key's remote emitters may bring at most `max_topics_per_key` new kept topics (1,000 by default), so one emitter cannot fill the topics for everyone. Past it, that key gets `TooManyTopics` and other keys do not. The count per key is kept in memory from the open, and `max_topics` still bounds the total.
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
- **A pipeline sealed later** has its runs sealed by the next compaction, but its events already in the event log stay in plain text in their chunks until retention removes them, or erasure rewrites them (section 9). The docs of sealing say so.
- **A sealed event outlives its key in the event log.** The docs of `seal_key` say an older key can be dropped after a compaction; that stays true of the ledger, not of retained events. Each chunk records the seal key ids it uses, and the engine refuses to open without a key that a retained chunk still needs, naming the key and the chunks. The docs of `seal_key` say so where they promise otherwise.
  - Refusing stops the whole engine over retained events, so `keep_events(..).drop_unreadable()` opens anyway. The chunks that need a missing key are removed at open, with `EventsSkipped` (reason `seal key missing`) for their range, so a reader meets `Skipped`, never a silent jump. Every event in those chunks goes, sealed or not, and a signal names the key and the number of chunks.
- Every refused fetch is a security signal, as every refusal is (D-069).

### Versions on the link

A 0.7.0 engine counts a message it cannot decode, and an operation it does not know, as a strike against the address, which can end in a ban that also hits that host's workers and emitters. So a 0.8.0 client never sends a new message or a new operation to an engine that may not know it. The version is settled on each connection, before anything new, with a message 0.7.0 already answers:

- **After every connect,** a 0.8.0 client sends `Ping` with a fixed nonce that asks for features. A 0.7.0 engine echoes the nonce unchanged, as it echoes every ping (and allows a ping from any key). A 0.8.0 engine answers with the nonce's feature bits set.
- **Until that answer comes, the client holds back everything new:** `Subscribe`, `Fetch`, the new operations (removing a subscriber, `skip_events`, `erase_events`, removing a standby file) and the lag query. A client sends its pending requests again as soon as it reconnects. Those that 0.7.0 knows still go at once, as today; the new ones wait for the answer, in their order. So a pending `Fetch` never reaches a 0.7.0 engine that is the next address in the client's list.
- On an echo, the held requests fail locally with `ReadError::Unsupported { engine }`, and nothing new is sent. The answer is kept for the connection and asked again after every reconnect, so engines of both versions behind one address are each asked.
- **The nonce has its top bit clear.** A 0.7.0 client's keep-alive nonces count up from 0, and its workers' pings set the top bit, so neither ever sends it. The ping with nonce 0 that proves the key at connect is unchanged.
- **A 0.7.0 client on a 0.8.0 engine.** An unknown monitor event ends a 0.7.0 client's link, and a snapshot with a field it does not know cannot be decoded. So the snapshot does not change: the new signals are `Health` parts, which 0.7.0 shows as unknown parts with their health and text, and subscriber lag is a query of its own that only a 0.8.0 client sends.

## 9. Erasing one person's events

An event log that keeps events for weeks has to be able to forget one person on request. Rewriting the middle of a log is otherwise avoided (section 12), so erasure is narrow and explicit, and it claims no more than the bytes show.

- **The subject is named by a header.** `keep_events(..).erase_by("subject")` names the header that identifies a person. The tailer stores a digest of that header's value with each event (keyed BLAKE3, through crypt-io), so matching events are found without decoding them.
  - A sealed event's digest is keyed from its seal key. Its header values are sealed (D-062), and a digest under a key stored beside it would let anyone with a copy of the files test a list of e-mail addresses or phone numbers against it.
  - Any other event's digest is keyed from the log's secret (section 4). Its headers are in plain text in the same record, so the digest gives away nothing the event does not.
  - Each chunk's header names the header its digests use, and the tailer closes the chunk when `erase_by` changes, so a chunk has one.
- **Follow-ups inherit the subject.** A step's follow-up events are emitted without headers. With `erase_by` set, a follow-up gets the subject header of the event its run started from, unless the step gives it one, so the events a step emits about a person are found with that person's.
- **`erase_by` is a feature of its own,** `erase`, which turns on crypt-io.
  - A build without it still respects erasures already recorded: finding a match compares stored digests and needs no hashing.
  - It refuses to keep events while `erase_by` is set: an open whose kept set names one is refused, naming the feature, because it could not digest new events.
- **`Engine::erase_events(value)`** (and an operate message, under `OPERATE`) records `EventsErased { header, digests, upto, actor, at_ms }` in the ledger. `header` is the header's name. `digests` holds one digest of the value per key that may have digested it: the log's secret, and each seal key a retained chunk names, since after a key rotation one person has several digests. `upto` is the (term, position) of the call. The ledger keeps digests, never the value. A digest under the log's secret can still be checked against a guessed value by anyone with a copy of the files, because the secret is in the ledger too (section 10); a digest under a seal key cannot.
- **From then on no reader gets those events.** A matching event at or before `upto` is delivered as an `Erased` marker at its position, like `Withheld`, with no topic, key, headers, payload or digest. The tailer applies the entry when it derives again after a crash, so an erased event is never derived back.
- **Every build that serves the event log respects this.** Markers, chunk generations and `EventsErased` are read from the first build that reads the event log, before the API is public (E3 and E6 in the plan). So no 0.8.0 engine that opens a directory where events were erased serves them again. Only the call and the rewriting below come later.
- **The bytes go by rewriting chunks.** Each chunk that holds a match is copied forward into its next generation with the matching events' key, headers, payload and digest replaced by the marker, then the old generation is removed (section 3's rewrite). The newest chunk is closed first. Positions do not change.
- **The ledger's records go at compaction; their bytes go with their segment.** A finished run's event leaves the ledger at the next compaction, which the call starts. A head cut drops records, not bytes: wal-db keeps the segment that holds the new head, up to 64 MiB, with the older records still in it, until a later cut passes the whole segment. The engine does not wipe them. They stay until their segment goes, and the report says so. A live run's event stays until the run ends: it is needed to run it. A dead letter keeps its event until it is discarded.
- **The call returns a report** of what may still hold the person's data:
  - chunks not yet rewritten, and old generations not yet removed (a file another program holds);
  - chunks without digests, which the call cannot search: kept before `erase_by` was set, or under another header name. They go only by retention;
  - ledger segments that still hold the bytes of cut records;
  - live runs, and dead letters;
  - the dedupe keys of the matching events, kept for the dedupe window: an emitter that built a key from the person's data made it personal data too. The report says when the window ends.

  Erasure is complete when the report is empty. Backups are beyond it, and the docs say so.
- `EventsErased` is restated in snapshots until every chunk at or before its `upto` has been rewritten or removed, and the ledger no longer holds a matching event.

## 10. Formats and versions

- 0.8.0 writes ledger records in format 3 (the new entries above) and a new event-log format. A record is written in format 3 only when it holds a new entry; otherwise it stays format 2. An engine that never keeps a topic writes no format 3 record.
- **The format 3 entries, all fixed in the first step** (E1 in the plan). Their names and fields are final, with the layouts and limits below:
  - `EventsKept { patterns, max_age, max_bytes, erase_by }`;
  - `EventsStarted { id, secret }`: the log's 128-bit id and 256-bit secret;
  - `EventsBound { term, end }`, where `end` is the old term's next position (term, number and anchor) with the ledger position it matches, or `None` when the term wrote no event log;
  - `SubscriberAt { scope, name, reader, position }`, where `position` is the term, the number and the anchor, and `SubscriberRemoved { scope, name }`;
  - `EventsSkipped { from, to, first, count, reason, actor, at_ms }`;
  - `EventsErased { header, digests, upto, actor, at_ms }`: the header's name, a list of digests with one per key, the (term, position) of the call, who made it and when;
  - the restated flag on `EventAccepted`;
  - `SnapshotEnd`'s `events_next`, a full position (term, number and anchor), and the kept set in force at `begin`.
- **What snapshots restate:** `EventsStarted` and every `EventsBound` always; each `SubscriberAt` until its `SubscriberRemoved`; `EventsSkipped` until retention has passed its range; `EventsErased` until section 9's condition holds. The kept set is in `SnapshotEnd`.
- **Counting a step that kills the engine's process needs no ledger entry.** It is a side file of its own, written without a flush (PROCESS-CRASHES.md, its own design), and it lands in its own PR after 0.7.1, before A2's deferral. Nothing in the format 3 entries depends on it.
- **The event log's formats have versions.** Every chunk record and chunk list record starts with a format byte (section 3), and a position's encoding starts with a version byte (section 4). A reader refuses a version newer than its own, naming the file, and cuts nothing.
- **0.7.0 opening a 0.8.0 ledger refuses it clearly** in plain mode.
  - 0.7.0's codec rejects a record format newer than its own (`DecodeError::Unsupported`), and the ledger's open maps that to `OpenError::Unsupported { version }`: "the ledger uses format version 3, newer than this events-io reads; upgrade events-io".
  - 0.7.0 has an end-to-end test for it (#38): a ledger directory whose records include format 3 opens to `Unsupported`, twice, and no record is cut or rewritten.
  - The only file that changes is wal-db's `synced` mark, which wal-db's own open rewrites before any record is read.
  - In standby mode it refuses too, but only after taking a term (section 7).
- **Until the engine keeps an entry, it refuses the ledger.** A build between E1 and the step that keeps and restates a format 3 entry decodes it, but its replay refuses the ledger with `OpenError::Unsupported { version: 3 }`, the error 0.7 gives, and cuts nothing. In standby mode it refuses too, but as with 0.7 only after it has appended its term to `owner` and created its log, so a supervised standby that keeps restarting uses up a term each time. Opening it anyway would let the next compaction drop the entry: the log's id and secret, the kept set, committed positions, bounds, skips and erasures. Each step lifts the refusal for the entries it keeps, in the PR where compaction restates them.
- 0.8.0 opens 0.7.0 ledgers as today. The event log starts at the end of an older ledger, without backfill.
- 0.7.0 needs wal-db 1.9 (its `Cargo.toml` asked for 1.8 until 0.7.1). The event log uses nothing newer.

### Byte layouts and limits

The format 3 entries follow the codec's rules, as formats 1 and 2 do. An entry is a tag byte and its fields, in the order of the tables below. Integers and lengths are LEB128 in their shortest form. Text and byte strings are a length, then the bytes. An optional field is a presence byte (0 or 1), then the field. Ids, secrets and digests have a fixed width and are written as their bytes, with no length. A code is one byte. Every count and length is checked against its limit, and a count also against the bytes left in the record, before anything is read or allocated. The encoder refuses what the decoder would refuse, so nothing written can fail to read back.

| Tag | Entry |
|---|---|
| 24 | `EventsKept` |
| 25 | `EventsStarted` |
| 26 | `EventsBound` |
| 27 | `SubscriberAt` |
| 28 | `SubscriberRemoved` |
| 29 | `EventsSkipped` |
| 30 | `EventsErased` |
| 31 | `EventAccepted`, restated: the fields and limits of tag 3, and the sealed bit (D-062) as tag 3 takes it |
| 32 | `SnapshotEnd` with the event log: `begin`, the position `events_next` and the kept set |

- **A new tag is refused in a record of format 2 or 1,** as format 1 refuses `PipelineDefinedBy`. A format 3 record may also hold every older entry.
- **Tag 21 stays.** A `SnapshotEnd` in a ledger with no `EventsStarted` is still tag 21 with `begin` alone, so a 0.8.0 engine that never kept a topic writes only format 2 records, and 0.7.0 still opens its ledger.
- **A ledger position** is (term, position): the term and the position as two varints, each up to 64 bits (a term is 64-bit in the `owner` file).
- **A position** in an entry is (term, number, anchor): the term and the number as varints up to 64 bits, then the anchor as 16 bytes, the id of the event just before that number.
  - Number 0 has no event before it. Its anchor is 16 zero bytes, and any other anchor with number 0 is refused, so every position has one form.
  - Every other number has an anchor that is not all zeros, and an anchor of zeros past number 0 is refused too. The engine never makes the all-zero id (its id source gives an all-zero prefix a 1 in its last byte), so such an anchor names no event, and it never stands for "not known": wherever the ledger names a position it knows the anchor, `SnapshotEnd` included.
  - The log id is not repeated in a position. The ledger names it once, in `EventsStarted`, and one ledger holds one log.
  - This is the ledger's own encoding of a position, not `Position::to_bytes` (section 4), so E1 does not wait for E6 to fix that encoding.
  - `SubscriberAt.position` holds the anchor because `Start::Committed` resolves to it, and section 4 promises `Diverged` for an anchor that does not match. Without the anchor, a committed position after a restore could not be told apart from the same number in another history.
  - `EventsBound.end` holds it so that the position at the bound is exact in the ledger alone: the taker's first chunk header needs the anchor of the event before it (section 3), and a reader at the bound is checked against it, whatever later happens to the old term's chunks.
  - `SnapshotEnd`'s `events_next` holds it for the same reason, at the snapshot's `begin` (section 4). It costs at most 26 bytes per snapshot over a bare number.
- **A scope** is a presence byte: 0 for `Local`, or 1 then the key id as a varint up to 32 bits (key ids are 32-bit, as in `PipelineDefinedBy`).

**`EventsKept`** (tag 24)

| Field | Encoding | Limit |
|---|---|---|
| `patterns` | a count, then each pattern as text | at most 256 patterns, each at most 128 bytes |
| `max_age` | varint, in milliseconds | 64 bits |
| `max_bytes` | varint, in bytes | 64 bits |
| `erase_by` | presence byte, then the header's name as text | 128 bytes |

- An empty list of patterns stops keeping (sections 2 and 6).
- 128 bytes is the longest topic or pattern the topic rules allow, and the codec's limit for a header name on an event. A longer pattern matches no topic, and a longer name names no header.
- 256 patterns is four times what one subscription or one grant may hold (64, section 8). The kept set serves every reader at once, but a pattern stands for many topics (`orders.#`), and `max_topics` bounds the topics themselves. `keep_events` refuses more, naming the limit. At its limits the entry is about 33 KiB, and it is restated in each `SnapshotEnd`.

**`EventsStarted`** (tag 25)

| Field | Encoding | Limit |
|---|---|---|
| `id` | 16 bytes | fixed |
| `secret` | 32 bytes | fixed |

**`EventsBound`** (tag 26)

| Field | Encoding | Limit |
|---|---|---|
| `term` | varint | 64 bits |
| `end` | presence byte; then the position (term, number, anchor) the old term's next event would have, then the ledger position (term, position) it matches | fixed fields |

- The position `next` is in `term`, the old term's, and a bound whose `next` names another term is refused. The ledger position may be in `term` or an earlier term, never a later one: a term that died halfway through its catch-up still had its next event coming from an earlier term's ledger, so the bound that the following taker writes for it names that earlier ledger.

**`SubscriberAt`** (tag 27)

| Field | Encoding | Limit |
|---|---|---|
| `scope` | a scope | key id up to 32 bits |
| `name` | text | 128 bytes |
| `reader` | varint | 16 bits; 0.8.0 writes 0 |
| `position` | a position (term, number, anchor) | fixed fields |

- 128 bytes is the codec's limit for names, as pipeline and key names have. A scope holds at most `max_subscribers` names (16 by default), so the limit is for readable names, not for room.
- The reader index is read up to 16 bits now, so section 11 needs no format change.

**`SubscriberRemoved`** (tag 28)

| Field | Encoding | Limit |
|---|---|---|
| `scope` | a scope | key id up to 32 bits |
| `name` | text | 128 bytes |

**`EventsSkipped`** (tag 29)

| Field | Encoding | Limit |
|---|---|---|
| `from` | a ledger position: the first in the range | fixed fields |
| `to` | a ledger position: the first past the range | fixed fields |
| `first` | varint: the first event number in the range | 64 bits |
| `count` | varint: the kept events in the range | 64 bits |
| `anchor` | 16 bytes: the anchor of position `first + count`, the id of the event just before it | fixed |
| `reason` | a code byte, then a note as text | note at most 1024 bytes |
| `actor` | text: `operator` for a local call, the key's name for a remote one, empty for the engine's own codes | 128 bytes |
| `at_ms` | varint: the wall time of the skip, in milliseconds | 64 bits |

- **`first` and `count` decide which events are gone; `from` and `to` only locate them in the ledger.** Several events can share one ledger position, since a record holds many, and a removed chunk can begin and end inside one record (a chunk closes where `erase_by` changes, say). So `from` is the ledger position of the first event given up, or where the range begins when there is none, and `to` is the position where the events after the range resume, which may be `from` itself. `from` after `to` is refused, and so is `from` equal to `to` with a `count` of 0, which names nothing. So is a skip whose `first + count`, the number after the range, passes 64 bits.
- **`anchor` makes the position after the range exact from the entry alone,** as `EventsBound.end` and `SnapshotEnd`'s `events_next` are. A reader that meets the range gets `Skipped { reason, resume }`, and `resume` needs it long after the skip: by then `events_next` has moved on, and a chunk header that starts there may not exist (two skips in a row have no chunk between them, and the tailer may go on in the same chunk after a skip). It follows the rule of every anchor: all zeros exactly when `first + count` is 0. With a `count` of 0 it is the anchor of `first` itself, the one form there is.
- **Every kind of skip knows that id when it writes the entry.** The code that writes skips comes with E3, E7 and E8; each must take it from here:

| Skip | Where the id of the last event given up comes from |
|---|---|
| `skip_events` (E7) | the skipped events themselves: the tailer reads them from the ledger to count them, and the ledger cannot be cut before the entry is written |
| lost at takeover (E8) | `events_next` of the snapshot the ledger now begins with: the missing range runs from the end of the old term's event log up to that position, so its anchor is the id of the last event lost |
| restored without these events (E8) | `events_next` of the snapshot the copy's ledger begins with, where the range counted from the copy's event log ends |
| seal key missing (E3, `drop_unreadable`) | the last event of the removed chunks, read before the files go: ids are never sealed. It is also the header anchor of the chunk after them, or `events_next` when none follows |

- The codes are numbers: 1 for `skip_events`, whose note is the operator's reason; 2 for `lost at takeover` (section 7); 3 for `restored without these events` (section 7); 4 for `seal key missing` (section 8). The engine's own codes have an empty note.
- **Any other code decodes as other, keeping its number,** and is written back as it was read. So a later version can add a reason without a new record format, and a 0.8.0 engine still opens that ledger and gives the reader the number. This is the one code in the ledger read that way: an unknown outbox kind, verdict or run end is still refused. The encoder writes other only with a number this version does not know, so every value has one form.
- 1024 bytes is the codec's limit for failure and finish reasons.

**`EventsErased`** (tag 30)

| Field | Encoding | Limit |
|---|---|---|
| `header` | text | 128 bytes |
| `digests` | a count, then each digest as 32 bytes | at most 256 digests |
| `upto` | a ledger position | fixed fields |
| `actor` | text: `operator` for a local call, the key's name for a remote one | 128 bytes |
| `at_ms` | varint: the wall time of the call, in milliseconds | 64 bits |

- At least one digest: an erasure with none is refused. Entries that split one call share its `actor` and `at_ms`.

- A digest is 32 bytes: keyed BLAKE3's full output, the same length as the digests in chunks (section 3). A shorter one would let one person's erasure match other people's events.
- 256 digests is one for the log's secret and one for each seal key a retained chunk names. 255 seal keys inside one retention window is beyond any rotation schedule (weekly for almost five years). A call that needs more writes several entries with the same `header` and `upto`. Their digests apply together, so this needs no other entry. At its limit the entry is about 8 KiB.
- 128 bytes is the codec's limit for a header name, as in `EventsKept`.

**`EventAccepted`, restated** (tag 31): the fields, encodings and limits of `EventAccepted` (tag 3), sealed or not.

**`SnapshotEnd` with the event log** (tag 32)

| Field | Encoding | Limit |
|---|---|---|
| `begin` | varint | 64 bits |
| `events_next` | a position (term, number, anchor): where the next event goes, at `begin` | fixed fields |
| the kept set in force at `begin` | the four fields of `EventsKept`, in its order | `EventsKept`'s limits |

### Decided with the format

- **Positions and ranges that mean nothing are refused** by the encoder and the decoder, so later steps can use the numbers unchecked: an anchor of zeros past number 0 (also a skip's), a skip range that ends before it begins, a skip of no events at one ledger position, skip numbers past 64 bits, a bound whose `next` is in another term or whose ledger position is in a later one, and an erasure with no digests (the tables above). The ledger reports such an entry as `LedgerError::Invalid`, never as `TooLarge`: it is a fault in events-io, not a size.
- **A second `EventsStarted` with another id or secret is refused at replay,** as damage (`OpenError::Corrupt`). One ledger holds one log, and its secret cannot be replaced (below). The same entry again, as each snapshot restates it, is accepted.
- **A new tag needs a new format number.** A reader that knows a record's format but meets a tag it does not know reads it as damage (`Corrupt`), not as a newer version, and asks nobody to upgrade. So a new entry, or a new field in an entry, always comes with a new record format, used only by the records that hold it, as format 3 is now. The one value read the other way is `EventsSkipped`'s reason code (above).
- **Keeping a topic is for good.** Once `EventsStarted` is in the ledger, every snapshot restates it and every `SnapshotEnd` is tag 32, so every compaction writes format 3 records, also after keeping stops (an `EventsKept` with no pattern). From the first kept topic on, 0.7 never opens that directory again. 0.8.0 has no way back; a later version can add one as an entry of its own. The docs of `keep_events` say so when it becomes public (E8), and so do the upgrade notes.
- **Groups of readers (section 11) need no format change on two conditions:** the number of readers in a group is the number of its `SubscriberAt` entries, one index for each reader, counted from 0 with none missing, and a resize writes the `SubscriberRemoved` and every new `SubscriberAt` in one unit, so no replay sees readers of the old size beside readers of the new.
- **Who and when.** `EventsSkipped` and `EventsErased` name their actor and their wall time, as `DeadLetterDiscarded` names its actor, so an audit of the ledger shows who gave events up or erased a person's, and when.

### The log's secret

- **`EventsStarted` holds the secret in plain text.** Sealing (D-062) covers the payload fields of five entries (`EventAccepted`, `Checkpoint`, `SubtaskDone`, `StepCompleted` and `DedupeKept`), never this one. So the secret is in the clear in every ledger, with seal keys or without, and in every copy of the directory. The docs of `keep_events` say so.
- **What a copy of the files gives with it.** Whoever holds a copy holds the secret, and with it can:
  - open any sealed position, and see the term, number and anchor inside;
  - make a sealed position for any key id. A made position reads only what that key's `READ` grant allows, and only over that key's own connection, as any position does;
  - compute the digest of a value under the log's secret, and so check a guessed value against the digests of events that are not sealed, in chunks and in `EventsErased`.
- **Nothing more.** The seal keys are not in the files, so sealed events, their header values and their digests stay closed (section 9). The link's keys are not derived from the secret, so it lets no one connect, read or emit. For someone who already holds the files, an opened position shows nothing they cannot count in the chunks, and a chunk's digest shows nothing the event beside it does not (section 9).
  - The one exception: an `EventsErased` digest under the log's secret outlives the events it erased. With the secret, a guessed value (an e-mail address) can be checked against it, so the copy shows that this person's events were erased. That lasts while the entry is restated and while its bytes stay in a ledger segment (section 9).
- **If the secret leaks** to someone without the files (a remote reader, say), they can open the positions they are given and learn what section 4 hides from them: how many kept events other topics carry between two of their own. A position they make still reads only inside their own grant.
- **The secret cannot be replaced in 0.8.0.** Replacing it would need each sealed position to name the secret it was sealed under, each chunk header to name the secret of its digests, and snapshots to restate every secret still in use. That changes `EventsStarted` and two other formats, so it is not in E1's entries.
  - So positions handed out stay valid under a leaked secret for the life of the log, and digests under it stay checkable.
  - The only way to a new secret is a new log, which means a new engine directory. Every stored position is then refused (`OtherLog`, or `BadPosition` over the link), and readers start again from `Earliest` or `Since`.
  - A later version can add replacement as an entry of its own, in a newer format.

### Bytes every later version reads

- **The format 3 bytes are pinned in a file.** `tests/fixtures/ledger-format-3.bin`, beside the seal envelope's `sealed-v1.bin`, holds one format 3 record with at least one of each entry above: every new tag, `EventsBound` with `None` and with an end, `EventsErased` with several digests, `EventsSkipped` with a code this version does not know, a restated `EventAccepted` sealed and one plain, and `SnapshotEnd` with the event log.
  - A test in the codec's tests builds the same entries from fixed values, and checks that they encode to the file byte for byte and that the file decodes to them.
  - Every later version keeps the file and the test as they are. A change to either means ledgers already written no longer read.
- **Every new decoder is fuzzed from the PR that adds it.** The fuzz target `ledger_decode` reaches each new tag's decoder, seeded with one record per new entry and with the pinned file. Its check, that whatever decodes encodes back to the same bytes, covers an unknown reason code kept with its number.

## 11. Parallel reading of one subscriber, later

One log order means one subscriber is one ordered stream. Several readers can share a subscriber's work later without a format change, by key:

- Each record already carries its events' topic hashes. A per-event hash of a chosen key (the dedupe key, or a header) has room reserved in the event-log record now.
- A subscriber group of n readers would give reader i the events whose hash mod n is i.
  - Each reader keeps its own committed position: `SubscriberAt` already carries the reader's index. A group of n readers has exactly n entries, indexes counted from 0 with none missing, and a resize writes `SubscriberRemoved` and all the new entries in one unit (section 10).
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
| Emit path, topics kept | no extra write or sync on the path; the tailer's CPU on another core; kept bytes written a second time, synced lazily | B-1, B-2, B-8 within 3% with every topic kept (new bench B-18) |
| Compaction | waits for the tailer and one event-log sync before its cut, on its own thread | R-1 within 5% |
| Opening | the chunk list and the newest chunk, whatever is retained | under 1 s on R1 with `max_bytes` at 100 GB |
| A seek into a closed chunk | the footer's index, then a read from the indexed record; nothing written | reported in B-18 |
| A commit | one small ledger entry per subscriber per group commit | reported in B-18 |
| Reading | sequential chunk reads, decoded in batches | W-5 in [KAFKA-COMPARISON.md](KAFKA-COMPARISON.md) (10 million events from the start): faster than Kafka's measured consumer rate on the same machine and settings, with time to the first event reported beside it. 2 million events/s is a floor for development, not the target. |

## 14. Tests

- **Model test:** subscribers read exactly the kept events of their topics, in log order, once each, from their committed positions. That holds across restarts, compactions, retention, changes of the kept set (the set changing during a compaction included), takeovers (two in a row included), skips and erasures. A `Gone`, `Skipped`, `Withheld`, `Erased`, `Damaged` or `Diverged` comes only where the model says.
- **Crash suite:**
  - the old owner paused between its owner check and its event-log append across a takeover (as in the model test);
  - the ledger at `max_ledger`, with runs finishing in the reserve, and the reserve full with writers waiting;
  - the kept set changed after a compaction's `begin`, with a crash before the event log synced;
  - a chunk removed while another program holds its file, across a cut of the chunk list and a reopen: it is never served again;
  - a cut at every operation of: the tailer, its sync, creating, closing, removing and rewriting a chunk, the chunk list and its cut, the age hold's entry, a commit, compaction's wait before its cut, `skip_events`, `erase_events`, a takeover's catch-up, and a restore's open.

  After recovery the event log is exactly the acknowledged kept events, with the same positions, and no gap except a recorded one.
- **Fuzz:** `ledger_decode` reaches every format 3 tag, seeded with one record per entry (in E1's PR). `events_decode`, for the event-log record, header, footer and chunk list decoders, and the position's decoder, in the process and sealed.
- **Loom:** the tailer's mark against registered readers, the tailer's reads against the ledger's head cut, compaction's wait against the tailer, commit slots against the committer, and a chunk's removal against the readers holding it.
- **Benchmarks:** B-18, the open time at 100 GB, and W-5 in the Kafka comparison, which then stops reporting replay as not supported.

## 15. Changes to PLAN.md when 0.8.0 starts

- 3.2: fan-out pub/sub without a durable log stays in `event-distro`; replay of accepted events moves to events-io (PLAN-0.7 O-7).
- 6.4 gains the event log and its chunks.
- 6.5 gains the format 3 entries of section 10, and the event log's format bytes.
- 6.12 gains the per-term event log and chunk list, `EventsBound` for every term, and the standby version files with their removal.
- 7.2 gains `subscriber`, `keep_events` with `age_hold`, `erase_by` and `drop_unreadable`, `max_ledger`, `ledger_reserve`, `max_topics_per_key`, `skip_events`, `erase_events`, `remove_standby` and `hold_for_backup`, and the `erase` feature.
- 9.1 gains the scoped `READ` right, `read_sealed` per event, sealed positions, and the link's feature ping.
