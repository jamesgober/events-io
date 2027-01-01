# events-io - Architecture

How the engine is built, as of `0.6.0`. The full design, with what later versions add, is [`../dev/PLAN.md`](../dev/PLAN.md); decisions are in its section 18 and quoted here by number (D-xxx).

## Contents

- [The shape of it](#the-shape-of-it)
- [The ledger](#the-ledger)
- [The core: shards, decide and apply](#the-core-shards-decide-and-apply)
- [The path of a step](#the-path-of-a-step)
- [Fencing tokens](#fencing-tokens)
- [The task monitor](#the-task-monitor)
- [Checkpoints and sub-tasks](#checkpoints-and-sub-tasks)
- [Recovery and compaction](#recovery-and-compaction)
- [Sagas, timers and cron](#sagas-timers-and-cron)
- [Monitoring](#monitoring)
- [Remote mode](#remote-mode)
- [Threads](#threads)
- [How it is tested](#how-it-is-tested)

---

## The shape of it

```text
 emit ──▶ registry (topic → pipelines) ──▶ core shard: decide, submit, apply
                                                │            │
                                                │            ▼
                                                │      ledger (wal-db, one committer)
                                                ▼
                       ready queue ──▶ worker threads ──▶ handler (Ctx)
                            ▲                │
                            │                ├─ heartbeat / progress: lease slot atomics
                            │                ├─ checkpoint / subtask: core shard + ledger
                            │                ▼
                            └──── acknowledger: waits for durability, then acts
                                              │
               monitor thread ◀── lease slots ┘    (verdicts, fence, replace)
```

| Module | What it holds |
|---|---|
| `ledger/` | the entry codec (bounded, fuzzed), the directory lock, epochs, the committer thread, recovery, compaction |
| `core.rs` | run and step state, `apply` for every entry, DAG readiness, the shards, run history |
| `pipeline/mod.rs` | `Pipeline`, `Step`, `Policy`, conditions, validation, the resolved `Spec` and its codec |
| `pipeline/file.rs` | the pipeline file parser (a strict TOML subset, bounded, fuzzed) |
| `pipeline/cron.rs` | cron expressions: the parser and the bounded next-tick search (fuzzed) |
| `topic.rs` | topic names and the trigger matcher (`*`, `#`) |
| `engine/mod.rs` | `Engine`, `Builder`, emit, dispatch, completion, failure, compensation, cancel, timers, cron triggers, the outbox, dead letters, shutdown |
| `engine/ctx.rs` | `Ctx` and `StepError` |
| `engine/link.rs` | the link between the core and its peers: `ToCore` (what a worker or an emitter may ask of the core, one method per message of the remote protocol), `ToPeer` (how the core hands out tasks), and the worker side of running a task (D-066) |
| `remote/wire.rs` | feature `remote`: the `EIO/1` wire format: length-prefixed frames under a cap, the hello and its reply read before authentication, and one message for each link call (D-067; fuzzed) |
| `remote/channel.rs` | the secure channel, sans-IO: crypt-io's X25519 and pre-shared-key handshake bound to `EIO/1`, the key id and the role; frames sealed with AES-256-GCM-SIV, one key per direction, the never-sent frame counter as the nonce and the length header as associated data; used up after 2^32 frames or 24 hours (D-068) |
| `remote/keys.rs` | `PeerKey`, `RemoteKey` and `Rights`, and the check of every message from a link against its key's rights (D-068) |
| `remote/host.rs` | what a connection asks of the engine: the jobs a request becomes, the error reply, and the `Host` trait the engine implements (D-069, D-070) |
| `remote/errors.rs` | errors across a link: a code, a number, a subject and a reason for every `EmitError`, `DefineError`, `CancelError` and `DeadLetterError` kind, and the local error rebuilt from them (D-070) |
| `remote/view.rs` | the engine's state on a link: snapshots, runs, task lists, dead letters and monitor events in one canonical encoding, decoded as hostile bytes (D-070; fuzzed) |
| `remote/line.rs` | one connection, sans-IO: the hello and handshake, sealed frames in both directions, the check of every message against its key, the in-flight limit, the reply queue the job pool fills, and the connection's watch with its bounded event queue (D-069, D-070; loom-checked) |
| `remote/listen.rs` | the listener: net-io's server behind the door, the session that drives a `Line`, the job pool, the engine as a `Host`, and the table that does every copy of an operation once (D-069, D-070) |
| `remote/client.rs` | the connected side of a link: dial, handshake, the proving ping, request numbers, heartbeats, and resending unanswered requests after a lost connection; generated dedupe keys, operation keys, and the standing watch (D-069, D-070) |
| `remote/outbox.rs` | what the connected side has yet to write, in order, whose turn it is to write, and the room for requests not written yet |
| `remote/sim.rs` | tests only: the simulated network, which cuts, holds, fills or refuses a connection |
| `engine/remote.rs` | the engine's side of a link request: emit, define and check as the core runs them for a link (D-069, D-071) |
| `engine/connected.rs` | feature `remote`: the connected engine, an `Engine` whose core is another process: each call one request on the link, the monitor's queries, and the sinks' delivery thread (D-071) |
| `engine/sinks.rs` | the callbacks of an engine's watches and their delivery: called with no lock held but the callback's own, so one may start and end watches or drop the engine (loom) |
| `engine/rounds.rs` | what the heartbeat thread of a connected engine's worker sleeps on between its rounds, so that a task that starts meanwhile is seen (loom) |
| `engine/watches.rs` | a connected engine's watches: the first sink starts the link's watch and the last one stops it (D-071; loom) |
| `remote/door.rs` | the door: bouncer-io as net-io's gate, the link's offences turned into strikes and bans, and every refusal as a security signal and a monitor event (D-068) |
| `engine/queue.rs` | the ready queue and the timer heap (retries, timer steps, the next cron tick) |
| `engine/lease.rs` | the lease slot protocol and the monitor's wake-up |
| `engine/monitor.rs` | the monitor thread, verdicts, fencing, worker replacement, the watchdog, `Monitor` and `watch` |

## The ledger

Every change is a ledger entry, written before anything depends on it. Callers submit encoded entries and wait on a ticket; one committer thread writes every pending submission as one wal-db record and syncs it before it writes the next (D-017). A submission is one unit: it is in one record, so after a crash all of it is there or none of it (D-023). A failed sync stops the ledger for good (fail-stop, D-005); the engine then refuses new work and the next open recovers.

The log is wal-db's segmented store in the engine's directory, under a directory lock and wal-db's own lock, so two engines can never open one ledger (D-031).

## The core: shards, decide and apply

Runs live in 16 shards, chosen by run id, each behind a short mutex (D-010). Every operation follows one path:

1. lock the run's shard;
2. **decide** what changes, from the current state;
3. **submit** the entries to the ledger;
4. **apply** them to the shard's state (pure: no I/O, no threads);
5. unlock;
6. wait for the entries to be durable;
7. **act**: dispatch ready steps, arm retry timers, send follow-ups.

Apply only changes state; acting happens after durability, so the state after a restart never depends on an act whose change was lost (D-024). Every act is derived again from the recovered state at open.

## The path of a step

Everything that crosses between the core and a peer (a worker thread, an emitter) goes through the link in `engine/link.rs`: the peer reaches the core only through `ToCore`, and the core hands out tasks only through `ToPeer`. In a single node both sides are in one process and every call is a plain function call, a cluster of one over an in-process link; remote workers and emitters (0.6.0) use the same calls over the network (D-066).

1. `emit` matches the topic to pipelines and records `EventAccepted` and one `RunStarted` per pipeline in one unit, then waits for it to be durable. The runs' first steps are dispatched.
2. Dispatch marks each ready step `Running { token }` with a fresh token, records `TaskStarted` (not waited for, D-009), and puts the task on the ready queue.
3. A worker takes the task, fills its lease slot, asks the core (`hold`) whether the step still runs under the task's token, and calls the handler with a `Ctx`. An at-most-once step first records its effect (`effect_started`) and waits for it to be durable.
4. The handler's result is recorded under the shard lock, only if the step still runs under the task's token: `StepCompleted` with the step's output and outbox, or `StepFailed` with the reason and the time of the next attempt.
5. The worker hands the durability wait to the acknowledger thread and takes its next task at once. The acknowledger waits, then acts: the next steps are dispatched, a retry timer is armed, follow-up events are emitted and marked sent.

A run whose step fails for good, or runs out of attempts, goes to the dead-letter queue, where it waits for `replay` or `discard`.

## Fencing tokens

A token is an epoch (raised at every open) and a counter, so tokens only grow, across restarts too. A step's state names the token it runs under. Everything an attempt records (completion, failure, checkpoint) is checked against it under the shard lock: an attempt whose token is no longer the step's is refused. After a crash, a step that was running is ready again and gets a token from the new epoch, so a worker from before the crash can never complete it.

## The task monitor

### Lease slots

Each worker thread has a lease slot: atomics for the token it holds, its last heartbeat, its progress and when progress last moved, its last checkpoint sequence, and flags for a retired, abandoned or ended worker. The monotonic clock is milliseconds since the engine opened.

- **Taking a task** stores the token (sequentially consistent), the heartbeat and the deadlines, then tells the monitor's wake-up the task's earliest deadline.
- **A heartbeat** (`Ctx::heartbeat`) loads the token, checks it is still the task's, and stores the time: one load and two relaxed stores, no lock, nothing on disk.
- **Progress** (`Ctx::progress`) is a heartbeat that also stores the number and, if it moved, the time.
- **A fence** compares and swaps the token to idle. It is done under the shard lock, after checking that the step still runs under that token, so a fence and a completion are ordered by the lock. A heartbeat that races a fence never revives the task, which the loom model `loom_fence_heartbeat_and_completion_are_ordered` checks.
- **`done` is paid once.** The ready queue counts tasks in hand; whichever of the worker and the monitor swaps the slot's "owes done" flag first pays it.

### The monitor thread

One thread per engine (worker mode only: the inline runner has none). It loops:

1. **Scan** every slot and judge the task it holds:

   | Verdict | When |
   |---|---|
   | `TimedOut` | the task has run longer than the step's timeout (default 5 min), heartbeats or not |
   | `Frozen` | no heartbeat for the step's heartbeat timeout (default 15 s) |
   | `Stalled` | the task reports progress, and it has not moved for the step's stall timeout (default 60 s) |
   | `Crashed` | the worker's thread ended outside its handler while it held the task |

   The scan also records the earliest deadline still ahead.

   **Requests the engine holds.** A worker's call to the core (to hold its task, mark an at-most-once effect, record a checkpoint or a sub-task, look a sub-task up, or record its result) counts on its slot from before the call until it returns. While one is held, the task's heartbeat window stands still: the time is the engine's (a durable wait, a shard lock a compaction holds), not the handler's. The window runs again in full from the moment the last call returned. The step's timeout and stall timeout keep counting, and so does shutdown. A fence for silence is checked again under the task's shard lock, which every such call takes to check that the task still holds its step, so either the call sees the fence and records nothing, or the fence sees the call and is refused (D-087). The inline runner has no monitor, so its calls are not counted. A handler that calls its engine's own `Engine::emit`, rather than `Ctx::emit` (whose follow-ups are recorded with its result), waits for that event's durable write uncounted: a sync longer than the window can have its task judged frozen.

2. **Health check**, every `health_every` (default 5 s) while work is in flight: a step the ledger says is running under a token that no slot holds and no queue has, seen in two checks in a row, is **`Lost`**. The health of the ledger, the workers, the acknowledger and the monitor itself is refreshed, and changes are pushed to watchers.

3. **Sleep** until the earliest deadline, or with no timeout when nothing is in hand. A worker taking a task with an earlier deadline pokes it awake; so does a worker thread ending, and shutdown.

The wake-up is an atomic holding the time the monitor plans to wake, with two reserved values for "scanning" and "asleep with no timeout". A worker pokes only when its deadline is earlier than that time, so a steady stream of tasks costs the monitor nothing. The loom model `loom_a_task_taken_during_a_scan_wakes_the_monitor` checks that no wake-up is lost when a task is taken during a scan.

**`Misbehaving`** is judged from evidence across workers: when a step succeeds, every other worker that failed an attempt of it is marked, and a worker marked three times is retired and replaced. Its task is not taken away (it has none at that moment), so no `TaskFenced` is recorded (D-034).

`Dead` is the verdict for a remote worker that does not answer a probe (see [Remote mode](#remote-mode)); a local worker's slot is read directly, so a local worker never gets it.

### Fence, replace, resume

A verdict on a task:

1. records `TaskFenced { verdict }`, which makes the step ready again;
2. if the step's verdicts since its last attempt series now exceed `max_replacements` (default 3), or the zombie cap is reached, the same unit also records the step's permanent failure and the run goes to the dead-letter queue with every verdict in its reason: a poison task stops there instead of breaking more workers (D-015, D-036);
3. abandons the worker if it is still inside the handler (`Frozen`, `Stalled`, `TimedOut`): its slot is marked retired and abandoned, it counts as a zombie until its handler returns, and its result, heartbeats and checkpoints are refused from then on;
4. dispatches the step again (a new token) without waiting for the fence to be durable: everything the new attempt records comes after the fence in the ledger, so none of it can be durable without it (D-044). It goes at once when its own last checkpoint or sub-task output is durable, and otherwise once that is, since the new attempt reads it. Any other ready step of the run, or in an ending run the next compensation, goes once the record that made it ready is durable, as after any result (D-089); and tops the pool back up to its size with a new worker thread, unless the zombie count has reached `zombie_cap` (default 16).

**A run that is not live (0.7.4).** The ledger's side of a verdict (1, 2 and 4) and the worker's side (3, and topping up the pool) are decided one by one, under the lock of the run's shard:

| The run | The ledger | The worker |
|---|---|---|
| Live, the step running under the token | 1, then 2 or 4 | 3 |
| In the dead letters, the step running under the token | `TaskFenced` alone: the run has its end already, nothing goes again before a replay, and a replay starts the count of verdicts over | 3 |
| Cancelled or ended by intent, an at-most-once step past its effect record | `TaskFenced`, so its letter says that it may have run | 3 |
| Cancelled, ended or discarded, any other step | nothing | 3, if its thread is still in the step's condition or handler |

The last row needs to know where the thread is, since the ledger no longer does: a worker's slot holds the token of the task whose condition or handler its thread is in. It is set right before either is called, and cleared when it returns or panics, before the effect record is flushed and before a result is recorded. A result is recorded under the same shard lock, so a slot that still names the task there means that no result of it is recorded. A worker that came out of the handler and waits for the ledger is left alone: it is about to be free.

A replay that brings a run back with a step running wakes the monitor, so that a step nobody holds is found by the health check on an engine where nothing else happens.

### A step that ends the process

A handler or a `when` condition that ends the engine's own process (an abort, `std::process::exit`, a fault in native code) leaves no verdict behind, so a durable engine keeps a small file beside its log, `slots` (D-088):

- A 64-byte header: running or stopped, whether this life marks suspects, whether one got the mark and whether one waits, the open's number, how many processes in a row died while a suspect waited and none was marked, the free lives owed and how many marking lives in a row left a suspect waiting, how long this process has lived, the last four lives that ended uncleanly, and on Linux and Android the boot id. It is rewritten about once a second while local work runs, and at once when a flag changes.
- One 64-byte slot per local worker thread (the inline runner has one): the run, step and token of the condition or handler it runs, how long the process had lived when it started, and an `alone` flag. A worker writes its slot before the condition and zeroes it as soon as the handler returns, the condition skips the step or panics, or an at-most-once step is refused. An at-most-once step's worker also zeroes it while the step's effect record is written to the disk, and writes it again before the handler. Both are positioned writes with no flush: the page cache outlives the process, whatever ends it.
- A table of up to 1,024 suspects: run, step, suspicions, the open it became a suspect at, how far into its run its last death came, and the open it was last marked in.

At open, after the replay and before steps are readied, the file's length is checked first: one longer than the largest valid file is damaged. A file left `running` judges, per step, the slot with the newest token written under its open number. If the replayed ledger holds no end for that attempt (no result, failure or fence under its token, and no newer attempt), its run is live and not ending (or the step is a compensation), its step not settled, and its token's epoch older than the open's, the step gains a suspicion (`rules::ran_unended`). A slot of an epoch older than the last life's counts only if the ledger has the step running under its token. Its `TaskStarted` need not be there: `dispatch` does not wait for it, so a handler can end the process before it is written. Each step keeps in memory the newest token of any entry about it, never restated. The open notes the death's age in the step's run: the header's age less the slot's start, at least 0. A slot marked `alone` whose step had two suspicions already is counted: the open records `TaskFenced { verdict: Crashed }` through the monitor's fence path, with its poison check, and waits for it to be durable. The open then decides from the header whether this life marks (`rules::next_life`): a life that marked is followed by one free life if it ended uncleanly, by two if nobody got the mark, and two marking lives in a row that each left a suspect waiting by one; a life with no suspect is free. The file is then rewritten with one flush. A file left `stopped` counts nothing. A damaged record is ignored, a damaged file is treated as none, and a file that cannot be read or written turns counting off for that open; none is an open error. On Linux and Android a file from another boot counts nothing: the system went down.

A step with two suspicions is a suspect. A return, or progress (a checkpoint with new data, or a sub-task recorded for the first time), takes all its suspicions away in any life, written in place with no flush. In a free life suspects run at once, unmarked. In a marking life their tasks are held aside. After an unclean end they wait until the process has lived longer than the last four unclean lives (the longest, plus a tenth, plus 2 s; at least 10 s, at most 10 minutes); after a clean stop of a life at least 2 s longer than the longest of those four (their saved ages can be a second short, or more on a busy machine) they wait for nothing (`rules::waives_wait`), and a shorter clean life keeps the wait. Nothing else waits. Then the monitor marks one suspect at a time: among those whose last death came no later than `crash_window` less 2 s into their run and that were not marked in this open, the least recently marked (`rules::next_marked`). It moves that task to the front of the queue, and the next free worker runs it beside the others. The worker marks its slot `alone` only if no abandoned handler runs (which might be what ends the process), no other durable engine is open in the process, its worker has a slot, and `shutdown` has not begun; whenever no mark is possible, the suspects held aside start at once. The mark comes off when the suspect returns, makes progress, a verdict fences it, `crash_window` passes from its handler's start on the monotonic clock, another engine opens in the process, or `shutdown` begins: the monitor or the stopping thread clears the flag under the slot's lock, the lock the worker takes for its own clear. The next suspect is then marked; once none is left, the rest start together, unmarked. The inline runner marks no one: it has no monitor to end a window, and its header does not move while a step runs, so its lives are free. A short clean life that marked nobody and left nobody waiting, such as a check, changes nothing: it uses up no free life owed and does not restart the row of lives that left a suspect waiting. While a suspect too late for the window waits or runs, the `local alone` health part names it with the age of its last death. The decisions are pure functions in `engine::rules`, which a model in the tests drives too.

The poison check counts a step's verdicts in its attempt series as before, less the app crashes before its last progress. An app crash is a `crashed` fence that the open recorded, told apart at replay by its token: tokens carry the ledger's epoch in their high 32 bits, each open records a new epoch, and a `crashed` fence of an older epoch's token, recorded before anything else in that open, is one. No format changes. A step that ends the process early in its run, every time, is dead-lettered after twice `max_replacements` plus 3 deaths. A memory engine and a standby engine keep no file and count nothing.

The open durable engines of a process are listed under one mutex, taken before any engine's lock: an engine that opens beside another ends the other's hold under it, and the decision to mark a suspect is taken under it too.

A replacement is not a retry attempt: the step did not fail (D-015). A worker that ends abandoned leaves without joining anything; shutdown does not wait for it.

### Watchdog

The monitor marks its own loop; a worker taking a task and every snapshot check it. If the monitor thread has ended, or has not been seen for twice `health_every` while it should have been, a new monitor thread starts. A generation counter makes the old one exit if it ever wakes.

## Checkpoints and sub-tasks

- **`Ctx::checkpoint(state)`** records `Checkpoint { seq, state }` under the shard lock, fenced by the task's token, and returns once it is durable. The sequence only grows. It is also a heartbeat and counts as progress.
- **`Ctx::resume()`** gives an attempt the last checkpoint recorded for its step: by an earlier attempt, a worker it replaced, or before a restart.
- **`Ctx::subtask(name, f)`** returns the recorded output if the sub-task was finished before, by any attempt of the step. Otherwise it runs `f` with the sub-task's idempotency key and records `SubtaskDone`. The first record for a name wins; a later one is ignored, and its caller gets the first output. A task that no longer holds its step does not start a sub-task.

Both are kept only until the step completes, and are restated by compaction while the step is live.

## Recovery and compaction

Opening the engine replays the ledger from the last complete snapshot into the shards, resets steps that were running to ready, and then acts: dispatches every ready step (a timer step re-arms its recorded deadline), arms retry timers, sends every unsent follow-up, and starts a run for each cron tick missed while the engine was down, as its `catch_up` says.

Compaction, once the log passes `compact_after`, writes a snapshot into the log: `SnapshotBegin` with every pipeline version in the same record, so no run started meanwhile comes between them, then every cron position, dedupe key and live or dead run restated as ordinary entries (with each step's checkpoint, sub-tasks and verdicts), and `SnapshotEnd`; then the head of the log before it is cut (D-006, D-018, D-026).

**Run history.** A completed run moves from the live set into a per-shard history, stripped of its payload, outputs and outbox bodies. The history keeps the newest `history` runs (default 10,000) for at most `retention` (default 7 days); it is restated by compaction and rebuilt at open, so `Monitor::run` can show a finished run's attempts and verdicts after a restart (D-033).

## Sagas, timers and cron

**Compensation** steps are hidden steps appended after a pipeline's own, one per step with `compensate`, with no dependencies. When a step fails for good (or a run is cancelled with `compensate_on_cancel`), `Compensating` marks the run as ending: nothing runs forward any more, and once no step of it is running, its completed steps' compensations become ready one at a time, in reverse completion order. Each records `CompensationDone`; the last one records `RunFinished` (D-049, D-050).

**Timer steps** (`delay`, `wait_cron`) run no handler. Dispatching one records `TaskStarted` and its deadline as the step's checkpoint in one unit; once that is durable the deadline goes on the timer heap. When it is due the timer thread records `StepCompleted` (D-051).

**Cron triggers** keep one position per pipeline: the last tick recorded, or the definition time. The timer heap holds the earliest next tick of all of them. When it is due, the timer thread starts one run for the latest tick not yet recorded, with `CronTick` in the same unit as the run's `RunStarted`, so a tick is started once or not at all (D-052).

**When the wall clock changes.** Recorded times are wall-clock milliseconds, so they mean the same after a restart: a delay's or a retry's deadline, a cron position, a dedupe key's time, a finished run's end. In a running engine, waits use two clocks (D-083):
- **Delays and retries** are relative waits. Each is due on the engine's wait clock at a time fixed when the wait began, beside its recorded deadline. A wall clock set back or forward does not move them: a delay of 5 minutes ends 5 minutes after it began.
- **The wait clock** is the monotonic clock plus the time the machine spent suspended, where the system shows it (D-084). While a relative wait is armed, the timer thread looks at it at least once a second, because the thread's own sleep stands still through a suspend on most systems. A delay whose time passed while the machine slept ends within a second of waking; one with time left waits only what is left.
  - Linux and Android: the monotonic clock stands still in a suspend; the suspend is read from `/proc/uptime`, which counts on the boot-time clock. Only its change since the engine opened counts, so a container's own uptime serves too. Two counts are kept apart: one to begin a wait on, and one to check it by. Uptime steps in hundredths and the monotonic clock in milliseconds, so a reading is within 11 ms of the truth. A check reads uptime first and holds back 30 ms, so it counts at most 19 ms less than the suspend; a wait begins on a count read the other way round with 8 ms held back, at least 19 ms less than the suspend, and kept for that wait only. A thread held up between the two reads makes a check smaller and a begin larger, so it can make a wait late, never early. A suspend that falls exactly between a begin's two reads counts in full for that one wait, which ends late by the whole suspend. With nothing suspended a wait is at most 3 ms longer; after a suspend it can end up to 41 ms late. Uptime is read when a relative wait begins and, while one is armed, once a second, and never under a shard lock. The file is opened once and read from its start each time; a read costs a few microseconds, and more with more cores, since the kernel sums every core's idle time for the file's second field. An uptime that is missing, unreadable or goes back counts nothing from then on, until the engine restarts, because a wait begun on a failed read could otherwise end early later. The file is opened when the first engine of the process opens and stays open, and a later engine uses the same file, so only a shortage of file descriptors at that open turns suspend counting off; one later does not matter. What it cannot see: a virtual machine paused by its host, whose boot-time clock may stand still too, so a wait there stands still with it; and an uptime that jumps forward without a suspend, as when a container is restored on another machine, is counted as one.
  - Windows: the monotonic clock counts sleep and hibernation already.
  - macOS and other systems: no suspend is seen, so a wait stands still while the machine sleeps and ends that much later. (0.7.0 waited on the wall clock there, so a delay ended on waking, and also moved with every clock change.)
- **Cron triggers and `wait_cron`** are anchored to the wall clock by meaning. While one is armed, the timer thread looks at the wall clock at least once a second.
  - Set forward past a tick, it fires within that second: one run for the latest tick, as after downtime.
  - Set back, it waits for the wall clock to reach the tick again, and a tick already recorded is not run twice.
- **Heartbeat, stall and timeout judgments and remote leases** run on the judging clock (D-085): the monotonic clock less any stretch in which nothing in the engine read it for longer than twice the health period and a second. While anything is judged, the monitor reads it at least once a health period, so only a stretch in which the whole engine stood still is left out.
  - Linux, Android and macOS: the monotonic clock already stands still in a suspend, so a suspend changes nothing.
  - Windows: the monotonic clock runs on through sleep and hibernation. The judging clock leaves the sleep out, so a machine waking up does not judge every running task frozen or timed out, let every remote lease lapse, or have the watchdog restart the monitor. A judgment that fell due during the sleep comes after waking, up to that stretch late.
  - On every system, a process that is paused (stopped by a signal, or in a container or virtual machine that is paused) or starved for longer than the gap has that stretch left out too: its tasks are not judged for it.
  - Limit: a stretch no longer than the gap is not seen and counts in full, as it does on the monotonic clock. With the default 5 s health period the gap is 11 s, so on Windows a sleep of up to 11 s still counts in full: a step given a 2 s heartbeat window can have its task judged on waking. Of a longer stretch, up to 50 ms may still count.
  - Bound: a task that falls silent is judged within its window on the judging clock. Each stretch left out delays that by its own length, so as long as some thread of the engine runs at least once a gap, a dead worker is judged within its window plus the stretches in which the whole engine stood still.
  - The watchdog also looks at the monotonic clock itself. A monitor that hangs beside silent handlers, read less often than the gap, leaves every stretch out of the judging clock and so never looks late on it. When the monotonic clock says the monitor is late, the watchdog wakes it. If it is still on the same wake-up two health periods (and at least a second) later on the monotonic clock, the watchdog wakes it once more, since the machine may have slept again before the monitor ran; if it is still on it as long after that, it is restarted. The watchdog looks only when something calls it: every read of the monitor (a snapshot, a run, the task list, the dead letters) and every task a local worker takes. A hung monitor is therefore restarted at the third such call that finds it late. An engine that no one reads, and whose local workers take no task, is never looked at, so a hung monitor there stays hung until something reads the monitor.
  - A remote worker fences itself after a sleep of its own machine, as before: its lease may have lapsed while it slept. On one machine that sleeps, the engine does not judge the task, the worker stops it, and the step runs once more a lease after waking.
  - A read of the judging clock takes the time noted and the time left out as one pair, so it never goes back.
- **The ledger's linger** runs on the monotonic clock.
- **Across a restart**, a relative wait resumes with the time left on the wall clock, so a clock changed while the engine was stopped moves it by that change.
- **The dedupe window and the history of finished runs** are measured on the wall clock:
  - Set forward, a key can expire up to the change early, and a repeat inside the real window then starts a run.
  - Set back, keys and history are kept that much longer.

## Monitoring

`Engine::monitor()` returns a `Monitor`, a cheap handle that only reads:

- `snapshot()`: runs in flight by pipeline, live tasks with their worker, age, heartbeat, progress and checkpoint, stuck tasks with their verdicts, workers and retired workers, the dead-letter count, the ledger, component health and per-step latency (a log histogram with four buckets per power of two). It takes each shard lock briefly, one at a time.
- `run(id)`: one run's steps, attempts, failures, checkpoint and sub-tasks, and verdicts, from the live set, the dead letters or the history.
- `tasks(filter)`: the live tasks, by pipeline and age.
- `watch(sink)`: events pushed as they happen. Publishing is one atomic load while nobody watches. With watchers, events go into a bounded queue (65,536) that one delivery thread drains, so a slow sink never slows a worker; on overflow, events are dropped and the sink is told how many with `Dropped`. A sink that panics is removed.
- `Snapshot::write_json`: a snapshot as JSON, written by events-io's own small writer.

## Remote mode

Feature `remote` (0.6.0). One `Engine` type plays every role; only the builder changes: `dir` owns the ledger, `dir` with `listen` also serves other processes, and `connect` makes an engine whose core is another process (D-071).

**One message set.** Workers and emits reach the core through one internal link, the same calls remote mode carries over the network (D-066). A single-node engine is a cluster of one over an in-process link, held within 3% of 0.5.0 on B-3 and B-4 by keeping the remote branches out of the hot functions.

**The wire and the channel.** `EIO/1` frames carry a 4-byte length checked against the 24 MiB limit before the body is read, and every count and length in a message is checked against what is left before anything is allocated (D-067). A link starts with crypt-io's X25519 and pre-shared-key handshake, which gives forward secrecy, and seals every frame with AES-256-GCM-SIV under a key per direction and a nonce that is the frame counter, so a replayed, reordered or moved frame does not open (D-068). Each key has rights (`EMIT`, `DEFINE`, `MONITOR`, `OPERATE`, `SERVE`), checked on every message.

**The door.** bouncer-io sits in front of net-io's server as its gate: a failed handshake, a frame that does not open, or a message only the engine sends counts as a strike against the source, and repeated strikes ban it. Every refusal is a `SecuritySignal` on the application's sink and a `MonitorEvent::LinkRefusal`. `docs/SECURITY.md` has the threat table.

**The listening engine.** Each connection is a net-io session. Its requests run on a pool of link threads (32), because each waits for its record to be durable before it is answered (D-069). A resent request is answered as a duplicate: by the application's dedupe key, by a key generated once for an emit without one, or by an operation's own key (D-070). A watch per connection drops what it has no room for and says how many, so a slow link never holds up the engine.

**The connected engine.** One reader thread per link dials the address list in turn, runs the handshake and reads replies. It never waits for a write (0.7.4): messages are queued under the client's one lock and written without it, by a thread each connection has, or by the caller when its request is small and nothing is before it. So a link full in both directions goes on, since each side is read. At most 64 MiB of requests wait to be written; a caller past that waits for room, first come first served. What a worker says of its running tasks goes before the requests that wait, though not before a `Serve` that is first in line: heartbeats, the ping whose answer renews the worker's own leases, always behind the heartbeats it is about, and the answers to probes. Such an answer may pass a result, since a task counts as running until its result is answered. So a heartbeat waits only for the write under way, and for what the operating system's send buffer still holds, whose size events-io does not set and which can be megabytes. A handler that waits for the engine cannot beat, and its request may still wait to be sent, so the worker beats for it. A write of which the engine takes nothing for three heartbeats ends the link, as three heartbeats of silence do; a large write that moves counts as a sign of life. Every request stays pending until its reply comes, is sent again byte for byte after a reconnect, and fails as unavailable after `remote_timeout`; nothing is buffered past it.

**Remote workers.** A connected engine that registers handlers sends `Serve` on every new connection, and the engine adds the connection to its serving table (D-072). A task whose handler the engine runs itself goes to its own workers; otherwise it goes to the serving connection with the most room, carrying a fresh random secret that every message about it must return. The engine judges remote leases from the serving table's sweep: a lapsed lease starts a probe, and the answer says `Frozen` (the worker holds the task) or `Lost` (it does not); no answer by `probe_timeout` is `Dead` and closes the connection (D-073). A task taken away while its worker may still run it (frozen, stalled, timed out, fenced or cancelled) keeps its room on the connection until a probe's answer no longer lists it: a task sent to that room would wait silently behind the old handler and be judged `Lost`. The connection is asked about such tasks within a second of their being taken away, and again every second (sooner when the heartbeat window is shorter), so a handler that returns gives its room back within about a second. A probe that goes unanswered judges every lapsed lease of the connection `Dead`. A connection asked only about tasks taken away is closed as `Dead` once it has answered nothing for a whole heartbeat window of those tasks, unless one of its leases is still live: as patient as a lease, so a short pause is not a dead worker, and a worker that stops answering is judged dead whatever it held. An answer adds tasks it lists that the engine does not know (an old handler after a reconnect or restart) only up to the worker's capacity of tasks taken away; the rooms of tasks the same answer shows were never started do not stop it. A new serving connection is probed at once and given no task until it answers or `probe_timeout` passes: tasks its worker still runs from an earlier connection, or from before the engine restarted, hold rooms first, and a lease of the same key on a closed connection moves to it, so no task is sent to wait behind them. A worker asks to hold each task before it runs the handler, and the lease notes it; a task that records anything (an effect mark, a checkpoint, a sub-task) is noted as started too, asked or not. A task judged `Lost`, `Dead`, `TimedOut` or `Frozen` whose worker never asked never ran: it is sent again under a new token (never the old one, which its worker may have been told to cancel) and does not count against the poison limit; the connection that lost it gets no task for a second (or its heartbeat window, if shorter), so the next copy goes elsewhere first without idling a worker that has free rooms (D-086). The engine counts, in memory, how many times in a row each step was taken back this way, and any task of the step its worker asks to hold sets the count back to 0. Past 4, each take is judged as before: a counted `Lost` or `Dead` with its fence, so a payload that ends its worker before the worker asks (while decoding it, say) reaches the poison limit instead of going round the workers for ever. A reconnect or engine restart takes a task back only when it lands between the task being sent and its worker asking, a few milliseconds on a working link. What 4 costs: a fifth break in a row inside that gap counts as one replacement, and a payload that kills its worker before the worker asks ends 4 workers more than the poison limit does. From 2 takes in a row the `remote rooms` health part turns `Slow` and names up to 8 such steps; a run that ends (completed, cancelled or dead-lettered) drops its counts, so health is `Ok` again. A restart starts every count over. A lease moves to a new connection whose first answer lists its token when its own connection is closed and both connections use the same key: the answer carries no task secret, so any holder of that key can claim such a lease by its token. It gains only the room and the probes: a result, heartbeat or failure still needs the secret. Keys are the unit of trust, so a worker that may serve under a key is trusted with that key's leases. The worker fences its own task when it cannot reach the engine for a heartbeat timeout, so after a split both sides agree the attempt is over. A task request counts from the moment its connection reads it until its answer is ready, the wait for a link thread included, and still when its worker registers another handler meanwhile (D-087). While one is held, the task's lease stands still, a probe already out about it or answered is forgotten, and the lease runs a whole window again from the answer. A request holds only the lease it names by token and secret, on whichever connection it arrives: the other tasks of a busy connection are judged as on an idle one, and a request naming no lease of the engine holds nothing. A request about a lease already judged is refused. The step's timeout and stall timeout keep counting, so a handler that reported progress and then waits for a checkpoint longer than its stall timeout is judged `Stalled`. The cost: a worker that dies while the engine holds its request is judged at most one engine wait and one heartbeat window later than it would have been, plus the probe, as for any lapse. On the worker, only an answer renews a task's lease, an error answer included, from the moment the answer arrives. The lease stands still while a request about the task is out, and a request that gets no answer within `remote_timeout` fences the task as it fails if the lease lapsed meanwhile; a result being resent is given up the same way. The engine ran its lease again from the moment the answer was ready, so the worker's lease ends at most one answer's travel time after the engine's. That bounds the handler's own code, which waits in its request until the answer: a thread the handler started itself is not stopped by the request, and can run on unfenced until the request fails, up to `remote_timeout` after the engine judged the task. Results are answered `Recorded`, `Already` or `Refused` once durable, and resent until answered.
- **A worker that pauses.** A worker whose process stands still for longer than `probe_timeout` (2 s by default) just after a handler's window lapsed is judged `Dead` though alive, and a supervisor kills it. On slow or overcommitted machines, raise `probe_timeout` well above the longest pause the workers see. A short break in the network is judged by the window instead: a worker gives up on a silent link after 3 heartbeats (3 s by default) and dials again, and a lease that lapses while its connection is closed is judged `Dead` without a probe, so a step whose window is shorter than about 3 link heartbeats plus a reconnect is judged `Dead` by such a break, whatever `probe_timeout` is.
- **A handler no connection serves.** Tasks for a handler that no open connection serves wait, and count in the snapshot's `queued`, but health stays `Ok` for them: the `remote rooms` part looks only at connections that serve the handler. Watch `queued` (or the waiting count in the `remote rooms` detail) to see them. Turning health `Slow` for them is planned for 0.8.
- **A handler that never returns** holds its room for as long as its worker runs: the engine cannot stop a handler in another process. When tasks for its handler wait while rooms are held by tasks taken away that an answer has listed since (a handler that returns at once raises nothing), the `remote rooms` health part turns `Slow` and names up to 16 workers, how many of each one's rooms such tasks hold, and how many tasks wait; the waiting tasks count in the snapshot's `queued`. If it lasts, the operator restarts that worker (a supervised worker is restarted with its process); its rooms are freed when its connection closes.

**The supervisor.** `Supervisor` starts worker processes, tags each with `EVENTS_IO_INSTANCE`, restarts each that exits, and watches the monitor: a connection retired as `Dead` or `Misbehaving` gets its process killed, if the process is the supervisor's own and still the generation that opened the connection (D-075).

**Standby.** With `standby(true)`, `build` waits for the directory's lock and then takes a new term: it appends the term to `owner`, measures each older term's log only after its own term is durable, and writes that bound. Its committer reads `owner` back after every durable write and before waking anyone, so an engine that lost its lock while paused acknowledges nothing more and fails closed (D-076). A plain engine's committer is compiled without the check.

## Threads

| Thread | Count | Job |
|---|---|---|
| committer | 1 | writes and syncs ledger records |
| workers | `workers` (default: available parallelism, at least 2) | run handlers |
| acknowledger | 1 | waits for durability and acts on completions and failures |
| timer | 1 | moves retries that are due to the ready queue, completes timer steps whose wait is over, starts runs for cron ticks, and compacts |
| monitor | 1 | scans leases, gives verdicts, fences, replaces, checks health |
| watch delivery | 0 or 1 | started by the first `watch` |
| link pool | 32, with `listen` | runs requests from links, each waiting for durability |
| link reader | 1 per link, with `connect` | dials, reads replies, keeps the link alive |
| remote workers | `workers`, in a connected engine that serves handlers | run served tasks |
| supervisor | 1, and 2 per child (its standard output and error) | starts, restarts and kills worker processes; a child's exit is seen when its output ends |

With `Builder::inline()` only the committer runs; `run_until_idle` runs steps on the caller's thread and there is no monitor.

An idle engine makes no wake-ups: the queue's workers park, the timer and the monitor sleep without a timeout, and the health check runs only while work is in flight.

## How it is tested

- **Crash suite** (outage kit): a power cut at every crash point of an engine workload, a second cut inside recovery, the ordered-names disk model, and failed syncs spread over every sync. The workload covers every step boundary, with sub-tasks and checkpoints, a saga, a cancel, a cron tick and delays: an acknowledged sub-task never runs again, a step that runs again resumes from its last acknowledged checkpoint or a later one, a cancelled run never runs forward and its completed steps are undone, a tick never starts two runs, and a waiting step keeps its acknowledged deadline.
- **Fault tests** (`engine/monitor_tests.rs`): every verdict produced for real (a frozen, a stalled, a timed-out, a crashed, a lost and a misbehaving worker), poison tasks, the zombie cap, the watchdog, watch order, the snapshot, history across a restart.
- **Model test**: random operations against a reference model with ledger replay after every one, with monitor fences, cancels, cron ticks on the test's own clock and delay steps; no step completes twice, no sub-task runs twice, every attempt resumes from the last acknowledged checkpoint, compensations undo exactly the completed steps in reverse order, and each tick due starts one run.
- **loom**: the lease slot (heartbeat, fence and completion), the monitor's wake-up, the ready queue's hand-off (including a retired worker passing its wake-up on) and the retry timers.
- **Remote** (0.6.0): a simulated network that cuts links at every frame, splits and restarts engines, in the crash suite and the model test; attack tests for every row of the threat table; loom models of the reply queue, the event queue, the task queue and a cancel racing a task's start; and process suites with worker processes killed, frozen and partitioned, and a standby taking over from a killed owner process.
- **Fuzzing**: the ledger and pipeline spec decoders, the pipeline file parser, the cron parser, and from 0.5.0 and 0.6.0 every new decoder, the wire format and the hello included.

<sub>Copyright &copy; 2026 <strong>James Gober</strong>. Licensed under Apache-2.0 OR MIT.</sub>
