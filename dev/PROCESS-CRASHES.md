# Counting a step that kills the engine's process

A design, for review before any code. The code lands in its own PR after 0.7.1, as 0.7.3, before the deferral of the lone `TaskStarted` flush (A2 in the 0.8 plan). When it lands, its decision goes into `PLAN.md` section 18.

## 1. The problem

`max_replacements` stops a step that keeps breaking its worker: one verdict more than the limit sends the run to the dead letters as a poison task. Only verdicts count (`Step::replacements` counts the step's `TaskFenced` entries in the current attempt series).

A local handler that ends the engine's own process leaves no verdict:
- an abort, `std::process::exit`, a fault in native code;
- a stack overflow;
- the system killing the process for its memory.

The process dies before anything is recorded. At the next open, `after_recovery` sets every running step back to ready without a verdict, and the step runs again. Such a step kills the engine at every start, without limit: with `max_replacements(1)` a step ended the process eight times in a row, and its run was still live, with no verdict and no dead letter. 0.7.1 says so in its known limits. A remote worker whose process dies this way is already counted: the engine judges the lost connection.

Counting every running step at every open would be wrong. The death may not be the step's fault: a bad deploy, the system out of memory, a power loss, or another handler. And `TaskStarted` is written at dispatch, before a worker takes the task, so counting it would charge every queued run for every crash. After four crashes for any reason, everything in flight, up to `max_in_flight` healthy runs, would be dead-lettered.

## 2. What survives the death of a process

Bytes written to a file but not flushed are in the system's page cache. They survive the death of the process that wrote them, whatever killed it. Only a power loss or a crash of the system itself loses them. Neither of those is a step's fault.

So a small file, written without a flush, tells the next open what the dead process was running, at no flush cost. When the system itself went down, the file may be out of date, and it says too little, never too much (section 8, "Power loss").

## 3. The slot file

A durable engine keeps `slots` in its ledger directory, beside `log/`. A memory engine keeps none: its runs end with its process, so there is nothing to run again.

- **A header** of 64 bytes, at offset 0:
  - a magic;
  - a version;
  - the state: `running` or `stopped`;
  - an open number, raised at every open;
  - the slot count;
  - `lived_ms`: how long this process has lived since its open (section 12.1), rewritten about once a second while local work runs, with no flush;
  - `lives`: the last four lives that ended uncleanly, newest first, set at open (section 12.1);
  - `quiet_deaths`: how many processes in a row died while a suspect waited and none ran alone;
  - a check.
- **One slot of 64 bytes per local worker thread**, from offset 64, each 64-byte aligned, so no write crosses a sector or a cache line. A slot holds:
  - the run id (16 bytes), the step (2) and the token (8);
  - flags: `alone` (section 6);
  - the open number it was written under;
  - a check over all of it.

  An empty slot is all zeros. Abandoned workers whose handler still runs keep their slot, so the file has `workers + zombie_cap` slots, and the inline runner has slot 0.
- **The suspect table** after the slots: up to 1,024 entries of `(run, step, suspicions)`, each with its check. When it is full, the entry with the fewest suspicions goes first.

Writes are positioned (`FileExt::write_at` on Unix, `seek_write` on Windows) on one handle shared by the workers. Each worker writes only its own slot, so they take no lock. There are two exceptions, each with its own small lock:
- The monitor clears the `alone` flag of a suspect whose hold ran out (section 6). The suspect's worker and the monitor then take that slot's lock. Only a worker running a suspect alone takes it, so other tasks never do.
- The header is written at open, by the monitor's tick, and by `shutdown`. These take the header's lock.
- **Both are leaf locks.** Nothing else is taken while one is held: no other lock of the engine's, not the other of these two, and no wait for the ledger. Each is held for one positioned write and nothing more. So neither can be part of a deadlock, and a worker holding a slot's lock never waits on the monitor.

## 4. The worker's path

1. **Before the handler starts:** the worker writes its slot (run, step, token, flags, open number, check), with no flush.
2. **As soon as the handler returns or panics:** it writes the slot back to zeros, before it records the result. A suspect that ran alone also clears its entry in the suspect table (section 6), with no flush.
3. **An at-most-once step** writes its slot before its condition, zeroes it before it waits for its effect record to reach the disk, and writes it again before its handler. The step keeps its suspicions through that wait, and a marked step its mark, but its window stands still and starts again with the handler. A death in the wait, when the handler has not run, finds no step in the slot. Two more writes for such a step, with no flush.

So a death after the handler returned, while the result is recorded or anywhere else in the engine, finds no step in the slot. No ledger entry, no flush and no format change: E1 does not depend on any of it.

## 5. At open

The open reads `slots` after replaying the ledger, and before `after_recovery`.

- **The state is `stopped`, or there is no file:** nothing was running, and nothing is counted. `last_lived_ms` is kept as it was (0 with no file), and `quiet_deaths` goes back to 0.
- **The state is `running`:** the last process died, or was stopped without `shutdown` or a drop. Its `lived_ms` becomes `last_lived_ms`. For each slot whose check holds and whose open number is the header's:
  - **The slot is the evidence that its attempt ran; the ledger only says whether that attempt has ended** (section 5.1). Per step, only the slot with the newest token is read. It counts if the step's run is live, the step is not done, skipped or failed for good, the token's epoch is older than this open's, and either the ledger has the step running under that token or the token is newer than every token the ledger holds for the step. So a slot whose `TaskStarted` never reached the file counts, and a slot whose attempt the ledger shows ended (a result, a failure, a fence, or a newer attempt) is ignored.
  - **A step a slot shows is a suspect, not guilty.** Its suspicion count in the table goes up by one.
  - **A slot marked `alone`, whose step had two suspicions or more when it started,** is counted. The open records `TaskFenced` with that token and the verdict `crashed`, through the same path as the monitor's fences (`crashed` exists, for a worker thread that ended outside its handler; its doc widens to a process that ended while the handler ran), so the poison check is the existing one: one more than `max_replacements` dead-letters the run, with the reason naming the crashes.
  - **No slot marked `alone`, while a live step had two suspicions or more:** the process died while a suspect waited (section 6), or while it ran without the flag. Nothing is counted for it, and `quiet_deaths` goes up by one. With a slot marked `alone`, `quiet_deaths` goes back to 0.
- **Then the open rewrites the file**, with one flush, the only one per open:
  - the state `running` and the next open number;
  - `lived_ms` at 0, `last_lived_ms` and `quiet_deaths` as above;
  - every slot zeroed;
  - the table without runs that are no longer live.
- **Queued runs are never touched.** Only a step in a slot can be a suspect.


### 5.1 Deaths the ledger did not see

`dispatch` submits a step's `TaskStarted` without waiting for it (D-009), and the worker writes its slot as soon as it takes the task. A handler that ends the process at once can do so before the committer writes that record. An earlier draft of this design required the replayed ledger to have the step running under the slot's token. It found such a step not running, ignored the slot, and the death left no trace: the step could end the program at every start, for ever. CI's job "A step dead-lettered for aborting" showed it on a slow runner; with 20 ms added before each committer write, ten quick deaths in a row were never counted, where three is the bound. So a crash is seen however quickly it comes after the step's start.

**Decided: the slot is the evidence that the attempt ran.** The ledger is asked only whether that attempt has ended. Waiting for `TaskStarted` before the handler runs is not an option: it would put a flush on every local step's path.

#### The change

`rules.rs` gains the rule as a pure function, beside `counted`:

```rust
/// What the replayed ledger holds for the step a slot names.
pub(crate) struct Seen {
    /// Its run is live: not finished, not in the dead letters.
    pub(crate) live: bool,
    /// The step can run again: its run is not ending, or it is a
    /// compensation.
    pub(crate) again: bool,
    /// The step is done, skipped or failed for good.
    pub(crate) settled: bool,
    /// The token the ledger has it running under, if any.
    pub(crate) running: Option<u64>,
    /// The newest token of any entry for the step; 0 if none.
    pub(crate) newest: u64,
}

/// Whether a slot written under `token` shows an attempt that ran and has
/// no recorded end, at an open of epoch `epoch`.
pub(crate) fn ran_unended(token: u64, epoch: u32, s: &Seen) -> bool {
    let of = u32::try_from(token >> 32).unwrap_or(u32::MAX);
    s.live
        && s.again
        && !s.settled
        && of != 0
        && of < epoch
        && (s.running == Some(token) || (token > s.newest && of + 1 == epoch))
}
```

Two conditions narrow "the slot ran and nothing ended it":

- **`again`: a step that cannot run again is not counted.** A run that is cancelled, or in which another step failed for good, is ending: its forward steps will not be dispatched again, and its compensations run instead. A count there would put the run in the dead letters, and its compensations would wait for a replay. A compensation of an ending run can run again, so it is counted as any step.
- **`of + 1 == epoch`: "newer than every token" is evidence only for the life just before this open.** A snapshot forgets the tokens of starts, fences, checkpoints and sub-tasks. A slot file that outlived a stretch in which a version that keeps none ran the directory (0.7.1, after a rollback) still names an older attempt, and after a snapshot that attempt's token can be newer than any the ledger kept for the step, though the step moved on. For a slot of an older epoch the ledger must have the step running under the slot's token, as in the earlier draft.

  The cost: an open that dies after its `Epoch` is durable and before it rewrites the slot file leaves the last life's slots two epochs back, and the next open does not count a death whose `TaskStarted` never landed or was dropped by a snapshot. Each such open can lose one death. The count is one lower for each, never higher: the step is dead-lettered one life later for each, or two after a marked death, since a marking life that ends with no count is followed by a free one. With `max_replacements(0)` the step ends the process three times and the fourth start finds it in the dead letters; after one such early death it ends the process four times, or five if the lost death was the marked one, and the dead letter is found at the sixth or seventh start, counting the start that died early. Each further early open adds up to two deaths and three starts: after two, up to seven deaths, found by the tenth start. Comparing with the newest epoch replayed before this open would close the gap, but a gap in the epochs can also come from a restored slot file or from a version that handles slots differently, and the rule cannot tell those apart. A wrong count can dead-letter a healthy step; a missed one costs one more try.

- `core.rs`: `StepRun` gains `newest: Token`, in memory only like `failed_on`, never restated. `apply` raises it to the entry's token for every entry about the step that carries one (`TaskStarted`, `EffectStarted`, `Checkpoint`, `SubtaskDone`, `StepCompleted`, `StepFailed`, `TaskFenced`, `CompensationDone`), whether or not the entry changes the step's state. An entry the attempt makes while it runs (`Checkpoint`, `SubtaskDone`, `EffectStarted`), newer than any for a step that is `Ready`, also puts the step at `Running` under its token: a snapshot restates no start, so without this a checkpoint written after a snapshot made the step's newest token the slot's own, and the death left no suspicion.
- `alone::open_slots`: the `current` closure builds `Seen` from the shard (`settled` is `Done`, `Skipped` or `Failed`) and calls `rules::ran_unended` with `ledger.epoch()`, this open's. The recheck before a count uses the same call instead of `state == Running { token }`.
- `slots::judge`: before the loop, the slots that pass the open number check are grouped by `(run, step)`, and only the one with the newest token is judged. One death gives one suspicion, however many workers named the step (an abandoned handler beside the attempt that replaced it).
- Nothing else changes: the boot check, the open number, `death_age`, `counted`, `quiet_deaths`, the table and its file format.

#### 1. A record before the slot's step that never landed

**From the code, the previous result is always on the disk before the next step starts.** `complete`, `skip`, `fail` and `compensated` hand the steps that became ready to `after`; the acknowledger waits for the result's ticket (`wait_uncounted`) before `act` dispatches them, and the inline runner's `after` waits too. A retry's timer is armed the same way, after its failure is durable. `cancel` waits before it dispatches compensations, and a dead-letter replay waits for `DeadLetterReplayed` before it dispatches. So "step 1 completes, step 2 kills the process before step 1's `StepCompleted` is in the file" cannot happen. What can be missing at the open is the slot's own `TaskStarted`:

| The slot's step | At the open the ledger has it | Rule 1 |
|---|---|---|
| a later step, its predecessor's result on the disk | `Ready` | the token is newer than any for the step: a suspicion |
| a retry, its failure on the disk | `Retry`, with the failure's older token | newer token: a suspicion |
| a compensation, `Compensating` on the disk | `Ready` | a suspicion; a count ends the run `CompensationFailed`, as today |
| a step of a replayed dead letter, the replay on the disk | `Ready` | a suspicion. Fences before the replay are another series and are not counted, as today |
| a sub-task or a fan-out | sub-tasks run inside their step's handler, under its slot; their records are progress, and `ctx.subtask` and `checkpoint` wait for them, so progress is never lost. Steps that become ready together (a fan-out) each have their own slot and are judged each on its own | as for any step |

**Two cases are different, and the rule covers both.**
- **A fence.** The monitor dispatches the new attempt at once, without waiting for `TaskFenced` (D-044). If neither is written, the ledger has the step running under the old token. The new attempt's slot has the newer token, so it is the one judged, and the old attempt's slot, if its abandoned handler still ran, is not judged as well.
- **A compaction.** A snapshot restates no `TaskStarted`, so a step running when the snapshot was taken is replayed as not running, and the earlier draft ignored its slot too. Its token is newer than any the restated step carries, so rule 1 counts it.

**The suspicion stays until the run gets there.** It belongs to `(run, step)` whatever state the ledger gives the step, as long as the run is live and the step is not settled; the table keeps an entry while its run is live, and only the step's own return or progress clears it. The rule does not need the ledger's current step to be the slot's, so it would hold if an earlier step's result could be missing.

#### 2. A run the ledger does not know

**Neither case happens: a slot never names a run whose start is not on the disk.** The event and its runs are one unit: `accept` submits `EventAccepted`, any `CronTick`, every `RunStarted` and any `OutboxDone` in one `submit`, so after a crash all of them are in the file or none is. `accept` then waits for that unit before it dispatches anything: an emit with `wait`, a follow-up and a cron start with `wait_uncounted`. Run ids are drawn once in `accept` (`ids.run()`) and recorded in `RunStarted`; replay reads them, it derives nothing. So the run has the same id in every life.

**The design does nothing new here.** A slot whose run is not live is ignored: a run that finished, a run in the dead letters, or a run of another ledger (a slot file copied without its ledger, question 5). The test below holds this order in place.

#### 3. The slot is cleared before the result is recorded

**The rule: a worker writes its slot back to zeros before it submits its attempt's result, so a slot never names an attempt whose result can be in the file.** Rule 1 relies on it. A wrong suspicion costs little; a wrong count dead-letters a healthy run.

- `link::execute` calls `handler_ended` (`slot_clear`) before `complete`, `compensated` and `fail`; on a false condition before `skip`; on a panicking condition before `fail`; and when `effect_started` is refused, before it returns. A marked step clears under the slot lock (`Hold::returned`), so the monitor can never set `alone` again after that.
- The inline runner goes through the same `execute`. Remote steps and timer steps have no slot.
- The one place a slot outlives its attempt's end is a fence: the monitor records it while the abandoned handler still runs, and the slot stays until that handler returns. The ledger then holds the fence under that token, or a newer attempt, so rule 1 ignores the slot. A compaction can restate the fence without its token; then the slot can give one suspicion, never a count: a fenced marked step loses `alone` right after the fence (`alone_cut` with `Cut::Fenced`), and no step is marked while an abandoned handler runs.
- A failed slot write turns counting off and leaves the slot as it was (section 13). It stays an open question.

#### 4. A marked death without its `TaskStarted`

**Counted, by the same argument: the slot says the marked attempt was running when the process died.** Under a stalled disk a marked suspect can wait 10 s in the queue and still start before its record is written. The count holds without the start record:

- **The fence.** `fence_entries` builds `TaskFenced` with the slot's token, and with a poison verdict `StepFailed` and `RunFinished`. `Shard::apply` takes a `TaskFenced` for any step that is not settled, running or not; it leaves the state as it is unless the token is the running one. `poison` reads `counted()` and the step's spec, never its state.
- **The app crash.** `app_crash` needs a `crashed` verdict, a token whose epoch is older than the newest replayed, and the open's fresh stretch. Every open writes its `Epoch` durably before it hands out a token (`Ledger::open`), and a counter that runs out writes the next one first (`change_epoch`), so the slot's token always has an older epoch than the open that counts it. `counted_fences` then forgives it at the step's next progress, as any app crash.
- **No late record.** The dead process wrote nothing after it died: a record still in its memory is gone, and one the kernel took is in the file before the next open replays. The open holds the directory lock, so no other process writes. Only a second owner in standby mode could write to the same ledger, and an engine in standby mode keeps no slot file and counts nothing (section 8). The next attempt's token comes from the new epoch, so nothing under the old token can follow the verdict.

#### 5. Torn, old and foreign slots

The earlier draft's check of the running token also turned away slots that were not this ledger's last life's. Without it, these do:

| Slot | What turns it away |
|---|---|
| torn | its check, as before |
| written in an earlier open | the open number, as before |
| from another boot (Linux) | the boot check, as before: nothing is counted |
| copied without its ledger into another directory | its run is not live there: run ids are random, so another ledger never has it |
| kept while the ledger was restored from a backup of an earlier life | its token's epoch: the restored ledger's last epoch is older than the slot's, so this open's epoch is at most the slot's, and `of < epoch` fails |
| a token reused after such a restore | the same check at this open; the open then zeroes every slot under a new open number, so a later life never reads it |
| a token from an attempt the ledger shows ended | `newest`: its result, failure or fence carries the token, or a newer attempt does |

One case gets through: a ledger restored from a backup taken during the same life that wrote the slot file, with the slot file kept. The run and step are the backup's, and the deaths in the table really happened to them, so the count rests on real evidence; the backup only lost what came after. The docs should say to restore `slots` together with `log/`, or to delete it, which only forgets suspicions.

#### Tests

Each in-process test holds the committer at a new test-only point: `ledger::hold::Point::BeforeWrite` with `Hold::kill()`, which makes the held committer drop its batch and stop as after a failed write, so nothing more reaches the file, as when the process dies. Each then calls `die()`, shuts down with no time, and opens the directory again.

1. **A step's own start never lands** (point 1). A one-step run; the hold armed after `emit` returns, so the batch held is the step's `TaskStarted`; the handler blocks. After the open the step has one suspicion. With the earlier draft: 0.
2. **A later step's start never lands** (point 1). A two-step run, held once step 1's result is durable and step 2's handler blocks. Step 1 is done, step 2 has one suspicion. With the earlier draft: 0.
3. **A running step restated by a snapshot** (point 1). The handler blocks, a compaction runs, then the death. One suspicion. With the earlier draft: 0.
4. **A fence whose record never lands** (point 1). A step judged `timed out` and abandoned; the new attempt starts; the fence and the new start are held and dropped. The step has exactly one suspicion, not two. Passes with the earlier draft too, and guards the newest-token rule.
5. **A run's start never lands** (point 2). The hold armed before `emit`, which does not return: no handler starts and every slot stays empty. After the open there is no run and nothing in the table. Passes with the earlier draft too, and guards the order.
6. **A marked death without its start** (point 4). A suspect with two suspicions, `max_replacements(0)`; in the marking life the hold is armed before the marked attempt's `TaskStarted` is written, and its handler blocks with `alone` in its slot. After the open the step has a `crashed` verdict marked as an app crash, its run is in the dead letters with the crashes as the reason, and reading the ledger file finds no `TaskStarted` under that token. With the earlier draft: no verdict.
7. **Old and foreign slots** (point 5). A slot whose token's epoch is this open's or newer gives nothing; a slot file moved to a fresh directory gives nothing; a slot of a fenced token gives nothing (the existing test 51 of 12.10, kept).
8. **`ran_unended` in `rules.rs`**, as a table of cases: each field of `Seen` on and off, the token equal to, older than and newer than `newest`, its epoch older, equal and newer, the life just before the open and an older one.
9. **Three deaths, no start ever on the disk.** A step with `max_replacements(0)` whose `TaskStarted` is dropped in every life: the fourth open finds its run in the dead letters with one `crashed` verdict, and a replay runs it to the end.
10. **A death in a run that is ending** (`again`). A run of a payment, a marked step `h` and a step `q` tried again and again; in the marking life the run is cancelled (with and without a compaction after it), or `q` fails for good, while `h` holds the mark, and the process dies. `h` gets no verdict and the run stays `Compensating`.
11. **A slot older than the last life** (`of + 1 == epoch`). A marked death, then a life with the slot file put aside, in which the step checkpoints and a snapshot is taken, then the slot file put back. The step gets no verdict.
12. **A checkpoint after a snapshot.** The handler starts, a compaction runs, the handler writes a checkpoint, and the process dies. One suspicion. Without the `Running` rule above: 0, and three such lives in a row gave none.

**The lives model** (`lives_model.rs`) gains two draws per death, of where the disk stopped: whether it holds the start of every step in flight, or stopped just before the latest of them; and, when it holds them, whether it holds the results too, or stopped shortly before the death, so a step that returned after that runs again with no suspicion. The earlier draft's rule, modelled as a death counted only when the start landed, never dead-letters a step whose start never lands; rule 1 gives the same counts whatever the draws, and a healthy step is never charged for a crasher's death.

**The CI job "A step dead-lettered for aborting"** runs `poison-new` built with `RUSTFLAGS="--cfg events_io_slow_writes"`, in a target directory of its own so the older versions' builds are untouched. Under that cfg the committer sleeps 20 ms before each write, so the step's handler always aborts before its `TaskStarted` is written, on any runner's disk. The cfg goes in `Cargo.toml`'s `check-cfg` list beside `outage` and `events_io_loom`; the published crate never sets it, so its behaviour is unchanged. The job's bound becomes exact: lives 1, 2 and 3 end by `SIGABRT` (134), and life 4 finds the run in the dead letters and exits with success. Any other sequence fails the job. A second step runs the same four lives with the build without the cfg, on the runner's own disk, where the start may land before the abort or not, and holds the same bound.

## 6. Running alone

A step with two suspicions or more runs alone. Before it is given to a local worker:

1. **The quiet wait.** It waits until this process has lived longer than the longest of the last four lives that ended uncleanly, plus a tenth and 2 s, held to at least 10 s and at most 10 minutes (section 12.1). After a clean stop of a life at least 2 s longer than those four there is no wait (12.3). Everything else runs meanwhile, other runs and the suspect's own other steps alike. Once a process is past the bound, later suspects in it do not wait.
2. The dispatcher stops starting other local handlers;
3. It waits for the running ones to return, for at most the shorter of `alone_hold` and 10 s; past that, the others run and the wait is tried again (12.3);
4. It starts the suspect, with `alone` set in its slot only if no abandoned handler is running. An abandoned handler may be what ends the process, so a death beside one proves nothing. With one running, the suspect starts without the flag and stays a suspect. The others start again at once: a hold that can count nothing only costs. Counting waits for the next open, where no abandoned handler can run.

Other local handlers start again when the first of these happens:
- the suspect's handler returns or panics;
- a verdict fences it (a step timeout, a heartbeat or a stall);
- `alone_hold` passes, or half the step's timeout if that is shorter (12.7): `Builder::alone_hold`, 5 minutes by default, at least 1 second. The monitor then clears `alone` in the suspect's slot, with no flush, and the suspect runs on as any step. A death after that adds a suspicion and is not counted.

The time for the quiet wait:
- **`lived_ms` counts the whole life,** alone runs included (12.1).
- **The monitor rewrites the header** about once a second while local work is in flight, and at once when local work starts after an idle time. A process can only make a suspect while it runs local work, so the value it leaves is at most a second old. The inline runner, which has no monitor, rewrites it between steps.

A suspect that returns or panics while it ran alone loses its suspicions: its entry leaves the table. It has shown that it is not the cause, and a long step should not pay again at its next retry. A suspect that returns after the hold cleared its flag, or that started without it, keeps them.

- **Only local handlers wait.** The following go on as before: emits, timers, remote workers (a handler in another process cannot end this one), and the committer.
- **One suspect runs alone at a time.** They run in the order they became suspects.
- **Health says so.** A new part, `local alone`, is `Ok` while no suspect waits or runs, and `Slow` otherwise. Its detail names the pipeline and step, and says which of these it is:
  - waiting for the quiet time, with the time left;
  - running alone, with the time left of `alone_hold`;
  - running on with the others after the hold ran out;
  - started without the flag because abandoned handlers still run (their count is in the `workers` part).

  While `quiet_deaths` is above 0, the detail also says the process ended that many times in a row, after about `last_lived_ms`, with no suspect running alone, and that nothing was counted. The snapshot counts the tasks waiting behind a suspect that runs alone in `queued`.

A death while the suspect runs alone is still not proved to be the step's fault. Engine code, or the application's own threads, may have ended the process. The quiet wait covers the most common of these, an application that ends its own process at about the same age every time (section 8). The poison limit covers the rest, because it needs one verdict more than `max_replacements`.

## 7. How many deaths before the dead letters

A step that ends the process every time it runs:

| `max_replacements` | Suspicions | Counted deaths, alone | Deaths in all |
|---|---|---|---|
| 0 | 2 | 1 | 3 |
| 1 | 2 | 2 | 4 |
| 3 (default) | 2 | 4 | 6 |

After a counted death, the step keeps its suspicions, so it runs alone again. Each alone run comes after the quiet wait, so each counted death costs at least 10 s of life, during which the rest of the work runs. The verdicts of the attempt series count as before: a `frozen` verdict and a `crashed` one both count toward the same limit.

A healthy step that happened to be running in two deaths waits for the quiet time, runs alone once, returns, and loses its suspicions. It is not counted, unless the process dies while it runs alone (a kill from outside, 12.12), and its next retry runs with the others.

## 8. Cases

- **Long steps.** A suspect holds every other local handler for the shorter of half its step's timeout and `alone_hold` (12.7). A step's timeout cannot be turned off, but it can be set up to 365 days, so the hold has a bound of its own. Past it, the others start again and the slot's `alone` flag is cleared.
  - Every death within the hold is counted, and one past the step's timeout follows a `timed out` verdict, which counts already.
  - A step that kills the process later in its run than `alone_hold` is not counted, and crashes at every start again. An application with such steps raises `alone_hold`, up to their timeout.

  Alone runs happen only after two unclean deaths with that step in flight, and health names the step while it holds the others.
- **An application that crashes by itself.** A broken application under a supervisor that restarts it every few seconds dies with healthy steps in flight, again and again. Each death gives them a suspicion, so they soon have two. Without the quiet wait, each would run alone into the next crash: about six restarts would dead-letter one healthy run at the default limit, then the next, for as long as the application stays broken. With it, a suspect starts alone only once this process has outlived the longest of the last four unclean lives, with a margin (12.1). A process that dies at the same age every time, under 10 minutes, dies before any alone run: no slot has `alone`, nothing is counted, and health says the process keeps ending with no suspect running alone. A process that dies at varying ages may still outlive all four and then die while a suspect runs alone, and that counts as one death. So can a clean start (12.2). The poison limit then needs one more than `max_replacements` of those for the same step.
- **Small limits.** Section 7. `max_replacements(0)` needs three deaths, not one: the first two could be anyone's.
- **One worker, or the inline runner.** The same rule. Every step runs alone by nature, but the count still needs two suspicions first: the application's own code may be what ends the process (section 11).
- **Abandoned workers.** A handler judged and left running keeps its slot until it returns. At open the ledger shows its attempt ended, by the fence under its token or a newer attempt, so it is never a suspect (section 5.1). A step that hangs and then kills the process is counted by its `frozen` or `timed out` verdicts. While any abandoned handler runs, no suspect starts with `alone` (section 6), so a death it causes is never counted against another step.
- **Remote steps.** They run in another process and are never in a slot. A worker process that dies is judged by its connection, as today.
- **A clean shutdown.** `shutdown` writes the state `stopped`, with a flush, once the workers have returned or its time is up. So does a drop, which shuts down with no time.
  - Handlers still running at that point are the application's choice: nothing is counted for them.
  - A process that exits without `shutdown` or a drop leaves the state `running`. At the next open, everything it was running becomes a suspect, and only a suspect, so nothing is counted unless it happens twice and then again while the step runs alone. The docs say: shut the engine down before exiting.
- **A damaged slot file.** A record whose check fails is ignored. A file too short, with a wrong magic or an unknown version, is treated as no file and rewritten. A file that cannot be read or written turns counting off for that open and says so in health. None of these is ever an open error: the file can only add a count, never stop the engine.
- **Power loss or a system crash.** Unflushed writes may be lost, so a slot may be empty that was set, and nothing is counted for it. It is also possible for a slot to be set that was cleared: the set reached the disk, and the clear did not. That suspect gains one suspicion it did not earn. A count needs the `alone` flag of a step that already had two suspicions, so a false count needs a power loss exactly while such a step runs alone, and one at most per power loss. An outside kill (a deploy, the OOM killer, SIGKILL) that lands while a suspect runs alone counts too: the file cannot tell it from the step. A lost clear of a table entry leaves a step with suspicions it had lost: it runs alone once more, and nothing more. A lost `lived_ms` leaves an older, smaller value: the next wait is shorter, never under 10 s. On Linux the header also records `/proc/sys/kernel/random/boot_id`. An open on another boot ignores the slots, because the system went down. Windows and macOS have no boot identity that std can read without unsafe code, so there the rare false count remains.
- **Standby on shared storage.** Every standby open takes a new term, often on another machine. That machine may read the dead owner's file before the owner's machine has written its cache back, if that machine is still up at all. Neither is the step's fault, and the file cannot tell them apart.
  - **The first PR does not count in standby mode.** A standby engine keeps no `slots` file, and its docs say so.
  - **0.8 can add a file per instance,** with the `standby-<instance>` files of its standby work (EVENT-LOG.md section 7). An instance restarting on its own machine then reads only its own file.
- **Versions.** `slots` is a file of its own; nothing in the ledger changes. 0.7.0 and 0.7.1 ignore files they do not know in the directory, checked against the 0.7.0 tag in CI. An engine that goes back to 0.7.x and forward again finds the file as the newer engine left it. If that was `running`, its slots name tokens that 0.7.x has since run again under new ones, so they are no longer current and are ignored.

## 9. Cost

Two positioned writes of 64 bytes per local task, with no flush: one before the handler, one after. An at-most-once step adds two, around its effect record's wait, beside that record's own flush. One read, one write and one flush per open.

- The monitor's tick: one positioned write of the 64-byte header about once a second while local work is in flight, with no flush.
- While no suspect waits or runs, the dispatcher's alone gate is one load per local task. The slot lock is taken only by a worker running a suspect alone, and a suspect that returns alone writes its table entry once more.
- Expected: about 1 to 2 us per write on Linux, a few us on Windows.
- To measure in the PR, on R1 and the CI runners, by the same-job A/B method:
  - B-1 and B-8 (durable, 1 and 8 emitters);
  - R-1, open and first task, at a million entries.
- B-4 on a memory engine does not change, since a memory engine keeps no file. It is run to show that.

## 10. The PR

| | |
|---|---|
| **Tests that fail on the old code** | A child process opens a durable engine with `max_replacements(1)`, and its step calls `std::process::abort`. The test restarts the child until the run is dead-lettered: after four deaths, with two `crashed` verdicts. On the old code it is never dead-lettered. A healthy run in flight beside the killer, and another queued behind it, both complete, and neither has a verdict. A process that exits after `shutdown` while a handler runs leaves no suspect. |
| **Other tests** | A damaged file in each of the ways of section 8 opens with no error and counts nothing. A slot whose token was fenced is no suspect. Running alone: no other local handler runs while the suspect does, remote tasks keep going, and health names the step. A standby engine writes no file. An application that aborts itself 2 s after every open, with long healthy steps in flight, restarted 30 times: nothing is dead-lettered, no slot was ever `alone`, and health reports the process ending with no suspect running alone. The killer above is still dead-lettered after the deaths in each row of section 7's table. A suspect started while an abandoned handler runs has no `alone` flag, and a death then counts nothing; after the next open it runs alone and is counted. With an `alone_hold` of 1 s and a handler of 3 s, the others start again after 1 s, the slot loses `alone`, and a death after that counts nothing. A suspect that returns alone loses its suspicions, and its next retry runs with the others. |
| **Crash points** | A death between the slot's set and the handler, and between the handler's return and the clear. A death during the rewrite at open, and during `shutdown`'s write. A death during the quiet wait, while an abandoned handler runs beside a suspect, and after `alone_hold` cleared the flag: each a suspicion only. A death between a suspect's return and the clear of its table entry. |
| **Loom** | The dispatcher's alone gate against workers starting and returning. For the drain (12.3): a drain that gives up against a task returning, so the suspect never starts beside a task. For the closed time (12.7): the gate opening and closing against the time kept, in either order. For two engines (12.6): one that opens beside another against the other's suspect starting, so the suspect is never marked with two engines open. (The first version modelled `lived_ms` standing still while a suspect ran alone; 12.1 removed that.) For abandoned handlers: the gate against a running handler being abandoned while it waits, so `alone` is never set while an abandoned handler runs. For the hold: its end against the suspect's return, under the slot's lock, so a slot the worker cleared is never set again, and the others start again exactly once. |
| **Model test** | It gains process deaths during handlers, with the expected counts for any interleaving: no run dead-lettered for deaths it was not alone in. The deaths come at any point, including during the quiet wait, beside abandoned handlers, and after the hold's end. A death counts only from an `alone` slot: after the wait, with no abandoned handler running, within the hold. The schedule of an application that ends its own process at the same age every time dead-letters nothing. |
| **Gates** | Section 9: B-1, B-8 and R-1 within 3%; B-4 unchanged. |
| **Docs** | `max_replacements`, the 0.7.1 known limit removed, `alone_hold` and the quiet wait, the `local alone` health part, `shutdown` before exiting, and the standby exception. |

## 11. Decided

- **The suspect table keeps 1,024 entries.** A crash with more than 1,024 steps in flight needs more than 1,024 workers, so the table can only overflow over several crashes with different steps. Then the entry with the fewest suspicions goes first, and the steps closest to a count stay.
- **One handler in flight is not alone at once.** A crash with one local handler in flight, and no other running, still gives it one suspicion, and it runs alone only with two. Counting it at once would cut the deaths in all for `max_replacements(0)` on one worker from 3 to 1, but it would also charge a step with the application's own crash.

## 12. The rules as built

The rule for everything here: **a healthy step is very rarely worse off than on 0.7.1, and then it can be replayed from the dead letters; when in doubt, nothing is counted.** Sections 5 to 8 describe the first design. Where they differ from this section, this section holds: there is no running alone, no drain, and no local work held back.

The decisions are pure functions in `engine::rules`. The engine calls them, and a model in the tests (`engine::lives_model`) drives the same functions through modelled lives (12.9).

### 12.1 Suspects, and what clears them

- An open after an unclean end gives each step a slot shows ran, with no recorded end, a suspicion, as in section 5, and notes how far into its run the death came: the header's age less the slot's start, at least 0. The slot keeps how long the process had lived when the step's condition or handler started. **Two suspicions make a suspect.**
- **A return or progress clears the suspicions in full, in any life.** Progress is a checkpoint with new data (it differs from the step's last checkpoint) or a sub-task recorded for the first time. The table entry goes, written in place with no flush.
- **It also restarts the step's count of app crashes,** and only that. A `crashed` verdict of a worker thread that ended outside its handler counts as on 0.7.1. The poison check is: (the fences of the attempt series, less the app crashes before the last progress) + 1 > `max_replacements`.
- **Why in full.** A step that moves forward is not what ends the process at a fixed point, and a step that returns has shown it is not the cause. The first version lowered a step's suspicions to one on progress, and only while it ran alone: a step that checkpointed between deaths outside its alone runs was counted as if it made none.
- A step that writes different data before every death, even a time or a counter that does not move it forward, is never counted, as on 0.7.1. The docs say to write only real progress into a checkpoint.

### 12.2 Lives that mark, and free lives

Each life marks or is free, decided at the open from what the header says of the last one (`rules::next_life`):

| The last life | The lives after it |
|---|---|
| marked, ended uncleanly, a suspect got the mark | one free life |
| marked, ended uncleanly, no suspect got the mark | two free lives |
| marked, and it and the marking life before it each left a suspect waiting, or stopped cleanly after a suspect got the mark | one free life |
| any, with no suspect left at this open | this life is free |
| short and clean (it did not outlive the last unclean lives by 2 s), it marked nobody and left nobody waiting | as it found them: the free lives owed and the row of waiting lives stay |

- **In a free life suspects run at once, unmarked, and nothing is counted.** They are not held aside, and a death adds a suspicion only.
- The header keeps the free lives owed and how many marking lives in a row left a suspect waiting, beside three flags of the life: it marks, a suspect got the mark, a suspect waits. A flag that changes rewrites the header at once.
- **Why a free life after a marked one.** An application that ends its own process at about the same age every time, beside a healthy step, would otherwise mark the healthy step in every life the crasher's own suspicion does not stop. A free life after each marking life gives every healthy step a life in which it runs as on 0.7.1, at least every second life.
- **Why two when nobody got the mark.** The marking life then ended in its quiet wait, or with every suspect too late in its run to mark: nothing ran marked, so nothing was learned, and two lives run as on 0.7.1 before the next try.
- **Why one after two lives that left a suspect waiting.** Suspects that wait in life after life (the process dies before their turn) would otherwise never run; a free life lets them.
- **Why a clean stop after the mark counts as leaving a suspect waiting.** A job that stops cleanly after its quiet wait, while the marked suspect still runs, cuts the suspect off as surely as one that stops in the wait. Counted as a life that left nobody waiting, it restarted the row: a healthy step of 5 s cut off by jobs of 12 s, or one of 30 s cut off by jobs of 35 s, was marked in every job and never finished, where 0.7.1 finishes it in the first. Now the second such job is followed by a free life, and the step finishes in it.
- **Why a short clean free life changes nothing.** A check, a migration or an admin tool that opens the directory and shuts down before each start of the application would otherwise take the free life the application's next start is owed, and the application would mark in every life it runs. In the model, with a check before every start and random kills about every 60 s, that raised the share of healthy steps of 300 s ever counted from 27% to 39%, and the share dead-lettered from 0.2% to 2.6% (12.9). A short clean marking life that marked nobody and left nobody waiting, such as a check that runs no step, keeps what it found too: a check between two jobs of 9 s, each a marking life that stops cleanly inside its quiet wait, would otherwise restart the row of waiting lives every time, and the suspect would never get its free life and never run (0.7.1 runs it in the first job). A short clean marking life that left a suspect waiting still moves on, or a tool that stops cleanly at 5 s would mark in every life and never run its suspects.
- **The inline runner marks no one.** It has no monitor to end a window, and its header does not move while a step runs, so a death there would count at any age. Its lives are free, and its suspects run at once, as on 0.7.1. Health says so.

### 12.3 The mark in a marking life

1. **The quiet wait,** as before (section 6): suspects are held aside until the process has lived longer than the last four unclean lives, the longest plus a tenth plus 2 s, held to 10 s to 10 minutes. None after a clean stop of a life at least 2 s longer than the longest of those four (`rules::waives_wait`); a shorter clean life keeps the wait. Nothing else waits.
2. **Who may be marked** (`rules::eligible`): a suspect whose last death came at most `crash_window` less 2 s into its run, and that was not marked in this open. A step whose death came later is never marked, so a death past the window never counts. With a window of 2 s or less, only deaths at age 0 are marked.
3. **One at a time, the least recently marked first** (`rules::mark_order`): by the open each was last marked in, then the open it became a suspect at. The table keeps both.
4. The marked suspect goes to the front of the queue, and the next free worker runs it beside the other handlers. Its slot is marked `alone`.
5. **A flat window from its handler's start,** on the monotonic clock: `crash_window`, 10 s by default, at least 1 s. Only the time in the condition and the handler is watched. An at-most-once step's slot is empty while its effect record is written to the disk, between its condition and its handler, so a death in that wait is not counted against it; a marked step keeps its mark, and its window starts with its handler. The mark comes off when the suspect returns, makes progress, a verdict fences it, its window ends, another engine opens in the process, or `shutdown` begins. The next is then marked.
6. **Once none is left to mark, the rest start together, unmarked.** Later suspects in this life run at once.
7. **No quiet wait when no suspect could be marked.** At the open, the engine looks at every suspect in the slot file, whether its step runs now, waits for a retry or is not due yet. If none is eligible in this life, there is no quiet wait and the marks are over at once: a step whose last crash came late is started at once and not counted. A wait that cannot lead to a mark protects nothing, and held a healthy step of 30 s that last died 12 s in for the wait of a job of 35 s, which then stopped before the step could end. If any suspect is eligible, the wait stays for all of them, and health names a late one with the age of its last death while it waits.

- **Why only a clean life 2 s longer than the unclean ones waives the wait.** A check that opens and shuts down in a fraction of a second before each start of an application that dies 5 s in would otherwise waive the wait for every start: a healthy step of 8 s that the first death caught was marked at once, and dead-lettered at the sixth death. A clean life longer than the unclean ones shows the application can outlive its deaths, so marking at once is safe.
- **Why 2 s longer.** An unclean life's age is the last one the header saved, and the header saves it once a second while work runs (`rules::SAVE_MS`): it can be a second short, and as much again for a save that comes late on a busy machine (`rules::SAVED_SHORT_MS`). A clean stop saves its exact age. An application that dies 0.7 s after each start leaves ages of a few milliseconds; a check of 0.3 s outlasted those, waived the wait, and a healthy step of 8 s was dead-lettered at the sixth death. Whether a clean life of a few milliseconds outlasted them depended on the machine.
- **A clean life longer than the unclean ones can still get a healthy step counted.** A check, a migration, or a clean run of the application itself, 2 s longer than the application's unclean lives, waives the next wait; if the application then dies on its own within a healthy suspect's window, that death counts. A migration of 6 s before each start of an application that dies at 0.2 to 5 s can so dead-letter a healthy step. 0.7.1 would keep that step and finish it once the application lives long enough; here it is in the dead letters, and must be replayed with `engine.dead_letters().replay(run_id)`. This is a limit, documented in API.md and the release notes; the sweep of 12.9 finds every case of it.
- **A crasher that arrives after the marks are over is not counted.** The marks end before it arrives only when a waiting suspect is too late for the window, and only where no quiet wait holds them open: after a clean stop of a life at least 2 s longer than the last unclean ones, or more than 10 minutes in. Marking a latecomer while unmarked suspects run beside it would count a healthy step for another's crash, so it runs unmarked, as on 0.7.1.
- **A crasher in an application that never outlives the quiet wait is not counted,** as on 0.7.1. The application that dies on its own before the wait ends (lives of 5 s and less, or of 12 s once the crasher's counted death lengthens the wait past 12 s), jobs that stop cleanly before 10 s, and a check between a job that waived the wait and the next life, which keeps that wait, all leave no suspect marked. Two changes would count such a crasher sooner, dropping counted deaths from the lives the wait uses, and carrying a waiver through a short check; both would count healthy steps more often, and neither is made.

- **Why the window counts from the handler's start.** The deaths that count are the early ones: the age the table compares is measured from the step's start, so the window is too.
- **Why the margin of 2 s.** A death's age is a saved age less the step's start, so it can be as short as a life's saved age is: `rules::MARGIN_MS` is `rules::SAVED_SHORT_MS`, a second for the save interval and a second for a save that comes late.
- **Why least recently marked first.** A suspect that keeps returning to the table after being marked must not starve the others.
- **Why the default of 10 s.** Most steps that end their process do it within seconds of starting. A longer window counts later crashes, and so also more kills from outside that land while a healthy suspect holds the mark.

### 12.4 Only the marked step counts

- **A death counts only against the step that held the mark,** at the next open, as a `crashed` fence through the monitor's path and poison check (section 5).
- **No mark while a handler is abandoned or another counting engine is open** in the process (12.7), on a worker with no slot, with counting off, or once `shutdown` began. Whenever no mark is possible, the suspects held aside start at once, and health names them and says why. A second engine opened even for a moment while suspects wait ends marking for that whole life. A death beside an abandoned handler proves nothing, since that handler may be what ends the process.
- **Nothing else is held back.** The marked suspect runs beside the other handlers. The first version stopped every other local handler while a suspect ran alone, and needed a drain with a limit, a rest between drains, and deadlines that moved by the time work was held back. All of that is gone.

### 12.5 Telling app crashes from worker crashes

A `crashed` fence is either a worker thread that ended outside its handler (the monitor's) or a process death (the open's). Rule 1 restarts only the second kind at progress, so replay must tell them apart, with no format change:

- Every token carries the ledger's epoch in its high 32 bits, and every open records a new `Epoch` entry.
- The open records its counts right after its epoch, before anything else. Replay calls a `crashed` fence an app crash when it comes in that stretch (after an `Epoch`, with only app crashes and the dead letters they cause since) and its token's epoch is older than the current one. A snapshot or a cron tick ends the stretch.
- A compaction restates an app crash with token 1, and other fences with token 0, as before.
- **An epoch can change in the middle of a life.** The token counter runs out after about 4 billion dispatches in one epoch, and the ledger then records the next `Epoch` and counts on in it. A test sets the counter near its end and checks both kinds across the change, live, after replay and after a compaction.
- **A known gap that only forgives.** A worker thread crash of an older epoch's token, recorded right after such a change, is read as an app crash at replay. Progress after it then takes it off the count. When in doubt, nothing is counted.

### 12.6 A suspect whose run ended goes to a worker

A suspect held aside whose run was cancelled or ended, or whose step was fenced, is handed to a worker at once, which finds it no longer current and records it as any queued task that was not run.

- **Why.** The first version dropped its task, but the step still counted as running. After a replay from the dead letters the monitor found nobody running it and recorded `Lost`: with `max_replacements(0)` a healthy step dead-lettered its run again a second after the replay.

### 12.7 Kept from before

- **`shutdown` takes the mark off first,** before it waits for handlers: a supervisor's kill after too short a grace period is no step's fault. The slot stays set without the mark, so such a kill adds a suspicion only.
- **A condition runs inside the slot.** The slot is written before a step's `when` condition and cleared when the condition skips the step or panics: a condition is the application's code too.
- **A file larger than the largest valid one is damaged,** and rewritten without being read: a file of 3 GB took 2.5 s to open.
- **One engine counts at a time in a process:** while more than one durable engine is open, no suspect is marked, and an engine that opens beside another ends the other's mark under the list's lock. Each engine would blame only its own suspect for a death.

### 12.8 What a step pays

- **A crasher early in its run** is dead-lettered after twice `max_replacements` plus 3 deaths: two to make it a suspect, then a marked death and a free life in turn. 3 with 0, 5 with 1, 9 with 3. It can be replayed.
- **A crash later than `crash_window` less 2 s into the run** is never counted, and the step crashes at every start, as on 0.7.1. Health names it with the age of its last death, and says a larger window would count it: while it waits, and for as long as it runs, in a marking life or a free one. Health is the only pointer to a larger window.
- **A step that causes its own memory shortage** is killed while it holds the mark, and counted. `max_replacements` is the control, and a dead letter can always be replayed.
- **A healthy suspect** is counted only if the process dies while it holds the mark: a kill from outside in its window, or a crasher beside it whose death lands then. A free life follows each such count, in which it runs unmarked.

### 12.9 What the model says

`engine::lives_model` runs scenarios of modelled lives through `rules` and `alone::quiet_need`, with the random numbers of Python's `random` module and the same seeds as a model of the same rules written in Python, and prints its tables with `--ignored print_the_lives_model_tables`. For all 20 rows below the two agree to the digit. Each row gives the share of runs in which the step finished or was dead-lettered, and the median life it happened in, counted from the first life after the two deaths that made the steps suspects.

| Scenario | Step | 0.7.1 | These rules |
|---|---|---|---|
| A tool that stops cleanly at 5 s, a crasher at 1 s | crasher | runs forever | dead-lettered, life 11 |
| A tool that stops cleanly at 25 s: three long suspects, then one of 5 s | the short one | finishes, life 1 | finishes, life 2 |
| The same, the last one of 20 s, its last death at 15 s | the last one | finishes, life 1 | finishes, life 3 |
| A crasher at 1 s alone | crasher | runs forever | dead-lettered, life 7 (death 9) |
| A crasher at 9 s alone | crasher | runs forever | runs forever |
| A crasher at 6 s alone | crasher | runs forever | dead-lettered, life 7 |
| A crasher at an age from 0 to 30 s, and a healthy step of 20 s | crasher | runs forever | dead-lettered, life 91 |
| | healthy | finishes, life 2 | finishes, life 3 |
| Two crashers (1 s, 3 s) and a healthy step of 20 s | crashers | run forever | dead-lettered, lives 13 and 15 |
| | healthy | never finishes | finishes, life 16 |
| A crasher always at 15 s, and a healthy step of 20 s whose last death came at its start | crasher | runs forever | runs forever |
| | healthy | never finishes | finishes, life 1 |
| A crasher at 15 s in 70% of its runs, and a healthy step of 20 s | crasher | finishes, life 2 | finishes, life 2 |
| | healthy | finishes, life 2 | finishes, life 1 |
| Lives of 60 s and 5 s in turn, a step of 20 s | step | finishes, life 1 | finishes, life 3 |
| Deploys: clean and unclean stops, lives of 1 to 90 s, a step of 40 s | step | finishes, life 1 | finishes, life 2 |
| Random kills about every 60 s, a step of 30 s | step | finishes, life 1 | finishes, life 1 |
| The same, a step of 120 s | step | finishes, life 5 | finishes, life 6 |
| The same, a step of 300 s | step | finishes, life 99 | 99.9% finish, life 119; 0.1% dead-lettered, life 589 |

The two rules of 12.2 and 12.3 that came last, a clean stop after the mark counting as leaving a suspect waiting and no quiet wait when no suspect could be marked, changed four rows, in both models alike, and no row of a crasher. All four have random kills: a step killed at random often last died late in its run, and now starts at once in a marking life instead of after the quiet wait. The largest death count in the deploys row went from 12 to 11, and in the row of 30 s from 16 to 15; the step of 120 s finishes in life 6 instead of 7; of steps of 300 s, 0.1% are dead-lettered instead of 0.3%, and the rest finish in life 119 instead of 140. At 1,000 runs these shares move by a few in 1,000 from one change of the rules to the next: over 10,000 runs, 0.27% of steps of 300 s are dead-lettered and 30% counted, the median finishing in life 108, against 0.43%, 33% and life 142 before. With a check before every start, the rows of 120 s and 300 s changed the same way (the second over 10,000 runs: 0.25% dead-lettered and 23% counted, against 0.35% and 27%).

The healthy step of the crasher always at 15 s starts with its last death at its start, as in the Python. Started together with the crasher in every life, it dies at the same age, is never marked, never counted, and never finishes, as on 0.7.1; when the crasher spares lives 3 and 5, which end 30 s in, it finishes in life 3 on 0.7.1 and under these rules: both suspects last died 15 s in, too late for the window, so no suspect could be marked and life 3 has no quiet wait (12.3). With the wait, the abort at 30 s cut the healthy step off, and it finished in life 5. Tests of a real process cover the three cases.

The rule of 12.3 that only a clean life longer than the unclean ones waives the wait, and the rule of 12.2 that a short clean free life changes nothing, changed one number of the model: the largest death count in the deploys row, 11 to 12. Its medians are unchanged, and the two models still agree in every row. Making that clean life 2 s longer, and letting a short clean marking life that marked nobody and left nobody waiting change nothing too, changed no number in either table.

`--ignored print_the_checked_lives_tables` prints a check that opens and shuts down 0.2 s after it starts before every start of the application; the checks count as lives:

| Scenario | 0.7.1 | These rules |
|---|---|---|
| The application dies 3 s after every start (one start in five lasts 60 s), a step of 8 s | finishes, life 8 | finishes, life 6, never counted |
| The same, dying at 5 s | finishes, life 8 | finishes, life 6, never counted |
| The same, dying at 9, 14, 20 or 30 s | finishes, life 2 | finishes, life 4, never counted |
| Random kills about every 60 s, a step of 30 s | finishes, life 2 | finishes, life 4; 5.3% counted once |
| The same, a step of 120 s | finishes, life 10 | finishes, life 12; 6.4% counted |
| The same, a step of 300 s (10,000 runs) | finishes, life 206 | 99.75% finish, life 216; 0.25% dead-lettered; 23% counted |

So in these rows a check of 0.2 s starves no step, and a step that dies only with the application at a steady age is never counted. That holds only with no crasher beside it. A crasher whose deaths come early fills the four unclean lives remembered with short ages, so the quiet wait falls to its floor of 10 s, and the application's own death at its steady age, just past the floor, lands in the window. In seed 1004509 of the random sweep below, the application dies 12 s after every start and a crasher kills the process 1 s in: a healthy step of 29.65 s is marked at 10 s, the application dies 2 s later, and after four such lives the step is dead-lettered. 0.7.1 never finishes it either, since it is longer than any life of the case. A crasher that is not yet a suspect, starting beside the marked step, can get it counted the same way (12.8). With random kills they count no more often than the same kills with no checks: for a step of 300 s over 10,000 runs, 23% counted and 0.25% dead-lettered, against 30% and 0.27%. Without the rule of 12.2, the last row was 2.6% dead-lettered and 39% counted. That holds for checks shorter than the application's unclean lives; a check, a migration or a job that outlasts them by 2 s waives the next wait, and can get a healthy step counted (12.3, and the sweep below).

`test_the_sweep_finds_no_case_worse_than_0_7_1_but_the_known_limits` runs a sweep through the same rules, one step and the lives of one application, in every combination of: a healthy step of 1, 5, 8, 30 or 300 s, or a crasher at 1 s or 6 s; an application that dies 0.2, 0.7, 2, 5, 12 or 60 s after each start; a check of none, 5 ms, 0.3, 1.2 or 6 s; a job that stops cleanly at none, 3, 9, 12, 15, 35 or 60 s; and three orders after two deaths of the application: check then application, check then job, and check, application, check, job in turn. That is 4,158 cases. The lives of a case repeat for all its 120 lives, with no life at the end that lasts. It sees what the code sees: the header saves the age once a second while work runs, a death's age is the saved age less the step's start, and a clean stop saves its exact age. Each case runs against 0.7.1 too. A healthy step is worse when 0.7.1 finishes it and it is dead-lettered, never finishes, or finishes more than 3 lives of the application later. The test fails on any case worse than 0.7.1 outside three known groups (`--ignored print_the_sweep` lists them all):
- **A clean life 2 s longer than the unclean ones waived the wait** (188 cases): a healthy step is dead-lettered, every count right after such a life, the application then dying on its own. 0.7.1 would keep the step and finish it once the application lives long enough; here it must be replayed from the dead letters. A check of 6 s before an application that dies at 0.2 to 5 s gives most of them; a job itself, in turn with deaths of the application, gives the rest.
- **The same cause, counted once** (48 cases): a healthy step counted once, and finishing in the same life as on 0.7.1.
- **A crasher never counted, as on 0.7.1** (366 cases): no marking life of the application outlives the quiet wait and the crasher's crash after its last count (12.3). The application dies on its own, or a job stops cleanly, first.

No healthy step that 0.7.1 finishes is dead-lettered or never finishes, and none finishes more than 3 lives of the application later. Some finish up to 3 lives later: with a check between jobs of 9 s, the step finishes in the third job instead of the first. Before the jobs of 12, 15 and 35 s were added, a clean stop after the mark restarted the row of waiting lives (12.2), and a suspect too late for the window was held for a quiet wait (12.3): with them, the sweep found 69 healthy steps that finish more than 3 lives later or never, such as a step of 5 s cut off by jobs of 12 s in every job: 65 for the first rule, 4 for the second. The group of crashers then took in only lives that ended in the wait, and missed 87 crashers marked after it and cut off by a clean stop before their crash. Before the 2 s, the sweep found 59 healthy steps dead-lettered after a clean life that only outlasted the saved ages: a check of 0.3 s before an application that dies 0.7 s in, or of 1.2 s before one that dies 2 s in; before a short clean marking life could change nothing, 18 healthy steps never finished, with a check between jobs of 3 or 9 s.

`--ignored print_the_random_sweep` draws 30,000 cases instead, each from its own seed, with 57,245 healthy steps in all, and prints those that did worse than on 0.7.1, by kind. A case has one to three healthy steps, sometimes a crasher beside them, one to four workers, steps that come due up to 15 s after the open, lengths that vary from life to life by up to 30%, and lives in turn or in a random order; after its 120 lives come 60 that last, so a step that 0.7.1 finishes once the application is repaired is seen to finish. A healthy step is worse when it is dead-lettered, or when 0.7.1 finishes it in the 120 lives and it finishes only in a life that lasts, or more than 20 lives later. With the rules as built, the run quoted here, seeds 0 to 29,999, finds 2,747 worse, every one of a known kind:
- **A clean life 2 s longer than the unclean ones waived the wait** (2,665): dead-lettered, every count right after such a life, as in the grid.
- **Several suspects in the counted lives** (29): dead-lettered, every count right after such a life, or in a life that a crasher ended or that began with another suspect. A crasher not yet a suspect starts beside the mark and its death lands there (12.8), or a crasher's early deaths fill the four unclean lives remembered, so the wait falls to its floor and the application's own death lands in the mark (seed 1004509 above). All 29 are beside a crasher that kills every life, so 0.7.1 never finishes them either.
- **Lives of varying length** (1): the application outlived the quiet wait now and then and died while the step held the mark (12.3, and the release notes).
- **Several suspects** (12 never, 25 later): the step waited, or was cut off, while another suspect was held aside or marked in the same life.
- **A busy worker** (3 never, 2 later): it waited more than a second for a worker, every one busy, often behind a step that never ends.
- **A step that barely fits** (2 never, 8 later): no life of the case lasts the shortest quiet wait the step was held for, or 10 s if it never was, and the step, so it can finish only in a free life; and the shortest life that runs the application, at its shortest, ends before the step would finish, coming due as late as it can, so a free life that falls there is lost. A step that fits every life that runs the application, once it may start at once, is not one of these: a free life finishes it, as it does a step of 5 s cut off by jobs of 12 s.

Before the two rules that came last (12.2 and 12.3), 3,008 were worse, and 15 of them of no known kind.

Other seeds find a few of no known kind. `RANDOM_FIRST` sets the first seed: from 1, 2, 3 and 4 million, 30,000 cases each, 0, 1, 2 and 1 are of no known kind. All four finish more than 20 lives later than on 0.7.1, each close to a step that barely fits but held at least once for only the 10 s floor; the comment on the kind in `lives_model.rs` names them. With a step that barely fits tested against 10 s, and no kind for several suspects in the counted lives, these four runs left 20 of no known kind: the application's own deaths at 12 s, saved in full while a late step runs, often make the wait 14 to 18 s.

Where the code could differ from the model in Python, it does not here:
- **The quiet wait** is computed in whole milliseconds by `quiet_need`, which the model calls with lives rounded to the millisecond; the Python computes it in seconds. No life in these scenarios ends within a millisecond of a wait's end.
- **A death's age** is the modelled age less up to a second, since the header's age is written once a second. The Python compares it with 8 s; the model hands it to the code in whole milliseconds, rounded up, and the code compares it with the window less 2 s.
- **The waiting flag** is set by the code only in a marking life, since only a marking life holds suspects aside; the model sets it the same way, and so does the Python.

The worse cases are the price of the rules, and each is small: a healthy step finishes a life or two later when the marks of a life come before it; with random kills every minute, about 3 in 1,000 steps of five minutes were dead-lettered, after hundreds of lives, and can be replayed. 0.7.1 never dead-letters such a step, and never dead-letters a crasher either.

### 12.10 Every guard has a test

Each rule of this section and of the file's handling was taken out in turn, in a copy of the tree, and the tests of the feature run: `engine::alone`, `engine::slots`, `engine::rules`, the model test of deaths, the process tests, the lives model, the queue and the worker crash tests, and the tests of the ledger's shards; for the two rules of write order, the power cut tests of the slot file too. All 90 fail at least one test. Nineteen first failed none (rows 21, 27, 48, 50, 64, 68, 69 to 77, 83, 87, 88 and 90); each has a test now, and taking the rule out again fails it. Rows 20, 21, 32, 78 and 79 were taken out again after the code they name changed, and rows 70 and 82 after their tests changed. The lives of a real process, which are ignored and run in CI, are not counted here.

| # | Rule taken out | Fails |
|---|---|---|
| 1 | Two suspicions make a suspect, for the mark | only early deaths are marked least recently marked first |
| 2 | Two suspicions before a marked death counts | a death counts only against a marked suspect; judge counts only alone slots of suspects and only after a death |
| 3 | Only a marked slot counts | a healthy step that died at its start finishes in the first marking life; a second engine in the process ends the hold; a step that kills its process is dead-lettered per max replacements; and 9 more |
| 4 | Only deaths at most the window less 2 s into the run are marked | suspects are marked one at a time and the rest start together; a healthy step that died at its start finishes in the first marking life; only early deaths are marked least recently marked first |
| 5 | The margin of 2 s | suspects are marked one at a time and the rest start together; only early deaths are marked least recently marked first |
| 6 | One mark per suspect per life | a verdict ends the hold; only early deaths are marked least recently marked first |
| 7 | The least recently marked first | only early deaths are marked least recently marked first |
| 8 | Age is the header's age less the slot's start | a healthy step that died at its start finishes in the first marking life; a step that kills its process is dead-lettered per max replacements; model deaths count only from a marked slot; and 1 more |
| 9 | A free life after an unclean marking life with a mark | a step that kills its process is dead-lettered per max replacements; replay tells app crashes from worker crashes across an epoch change; the model keeps the promises of the rules; and 3 more |
| 10 | Two free lives when nobody got the mark | a suspect beside an abandoned handler starts at once and is not counted; the model keeps the promises of the rules; model deaths count only from a marked slot; and 3 more |
| 11 | One free life after two marking lives that left a suspect waiting | free lives follow a marking life |
| 12 | A free life marks nothing | a step that kills its process is dead-lettered per max replacements; a suspect beside an abandoned handler starts at once and is not counted; replay tells app crashes from worker crashes across an epoch change; and 5 more |
| 13 | A life with no suspect is free | a cancel while a suspect holds the mark takes effect at once; a cancelled suspect leaves the suspects held aside at once; a healthy step that waits for local work is not dead-lettered; and 24 more |
| 14 | Free lives owed go down by one | a step that kills its process is dead-lettered per max replacements; a suspect beside an abandoned handler starts at once and is not counted; the model keeps the promises of the rules; and 5 more |
| 15 | An app crash is a crashed fence of an older epoch while fresh | replay tells app crashes from worker crashes across an epoch change; an app crash is a crashed fence of an older epoch while fresh |
| 16 | Only an older epoch's token is an app crash | an app crash is a crashed fence of an older epoch while fresh |
| 17 | Progress forgives the app crashes before it | replay tells app crashes from worker crashes across an epoch change; the quiet wait follows the last lives; the window ends and a death after counts nothing; and 1 more |
| 18 | Progress forgives only app crashes | progress does not forgive a worker crash; replay tells app crashes from worker crashes across an epoch change; progress forgives only the app crashes before it |
| 19 | A restated app crash keeps its kind | replay tells app crashes from worker crashes across an epoch change; an app crash is a crashed fence of an older epoch while fresh |
| 20 | At replay, an epoch begins a fresh stretch | replay tells app crashes from worker crashes across an epoch change; at replay a cron tick or a snapshot ends the stretch of app crashes |
| 21 | At replay, anything else ends it | a worker crash after an epoch change and other entries stays one; at replay a cron tick or a snapshot ends the stretch of app crashes |
| 22 | The open's counts are fresh | replay tells app crashes from worker crashes across an epoch change |
| 23 | A return clears the suspicions | a suspect that returns while marked loses its suspicions; model deaths count only from a marked slot |
| 24 | Progress clears the suspicions | a checkpointing step with clean starts is never dead-lettered; new progress clears the suspicions and the mark |
| 25 | Progress ends the mark | new progress clears the suspicions and the mark |
| 26 | The same checkpoint again is no progress | replay tells app crashes from worker crashes across an epoch change; the same checkpoint again is no progress |
| 27 | A first sub-task is progress | a first sub-task is progress |
| 28 | The death's age is noted at open | a healthy step that died at its start finishes in the first marking life |
| 29 | The slot notes the handler's start | a step that kills its process is dead-lettered per max replacements; model deaths count only from a marked slot |
| 30 | The open the step was last marked in is noted | a marked suspect runs beside the others and a death then is counted; a verdict ends the hold |
| 31 | The quiet wait | suspects start at once when no mark is possible; a healthy step that waits for local work is not dead-lettered; a hung step beside a marked suspect is judged in the old bound; and 8 more |
| 32 | No quiet wait after a clean stop | the quiet wait is the longest of four lives with a margin; a tool that stops cleanly still catches an early crasher; the model keeps the promises of the rules |
| 33 | The last four lives in the wait | the quiet wait follows the last lives |
| 34 | The 10-minute maximum | the quiet wait is the longest of four lives with a margin; a step that kills its process is dead-lettered per max replacements; model deaths count only from a marked slot |
| 35 | One mark at a time | suspects are marked one at a time and the rest start together; suspects are marked one at a time each for its window; process a step that aborts its process is dead-lettered |
| 36 | The rest start together once none is eligible | suspects are marked one at a time and the rest start together; a healthy step that died at its start finishes in the first marking life; a verdict ends the hold |
| 37 | Suspects run at once when no mark is possible | suspects start at once when no mark is possible |
| 38 | The window ends | suspects are marked one at a time and the rest start together; suspects are marked one at a time each for its window; the window ends and a death after counts nothing |
| 39 | The window starts at the handler's start | a cancel while a suspect holds the mark takes effect at once; a hung step beside a marked suspect is judged in the old bound; a hung suspect is judged at its timeout; and 12 more |
| 40 | A verdict ends the mark | a verdict ends the hold |
| 41 | The marked suspect goes to the front | a suspect waits aside and goes to the front when promoted |
| 42 | No mark beside an abandoned handler | suspects start at once when no mark is possible; a suspect beside an abandoned handler starts at once and is not counted; health says why a suspect waits or has no mark; and 1 more |
| 43 | No mark with another counting engine open | health says why a suspect waits or has no mark |
| 44 | An engine that opens ends another's mark | a second engine in the process ends the hold; the window ends and a death after counts nothing |
| 45 | No mark for a worker without a slot | a worker without a slot starts a suspect unmarked |
| 46 | `shutdown` takes the mark off first | a kill during shutdown finds no mark |
| 47 | The header notes that a suspect got the mark | shutdown takes the mark off and notes a waiting suspect; a marked suspect runs beside the others and a death then is counted; a step that kills its process is dead-lettered per max replacements; and 2 more |
| 48 | The header notes that a suspect waits | the quiet wait follows the last lives |
| 49 | A suspect whose run ended goes to a worker | a suspect whose run ended goes to a worker |
| 50 | A stale suspect held aside goes to a worker | a stale suspect goes to a worker at the next look |
| 51 | Slot must match the step's current token | a slot of a fenced token gives no suspicion; judge counts only alone slots of suspects and only after a death |
| 52 | The slot's open number | a slot of an older open is ignored |
| 53 | `stopped` written | shutdown and drop write stopped; model deaths count only from a marked slot; process an exit after shutdown leaves no suspect |
| 54 | `stopped` respected | model deaths count only from a marked slot; process an exit after shutdown leaves no suspect; judge counts only alone slots of suspects and only after a death; and 1 more |
| 55 | Boot id compared | judge counts only alone slots of suspects and only after a death |
| 56 | The age written once a second while work runs | a healthy step that died at its start finishes in the first marking life; the header is fresh when work starts after an idle time; the header is rewritten about once a second while work runs; and 1 more |
| 57 | No header write after `stopped` | no tick after stopped |
| 58 | The four lives rotate | judge counts only alone slots of suspects and only after a death; the header keeps the last four unclean lives |
| 59 | The lives kept after a clean stop | judge counts only alone slots of suspects and only after a death; the header keeps the last four unclean lives |
| 60 | Counts durable before the rewrite | the quiet wait follows the last lives; the window ends and a death after counts nothing; the power cut test of a death on the disk, counted exactly once |
| 61 | Rewrite after the counts | the power cut test of a death on the disk, counted exactly once |
| 62 | The slot cleared after an ordinary handler | a slot is cleared after a skip a condition panic and a refusal; a slot is cleared after an ordinary handler |
| 63 | The slot is set before the condition | a step whose condition runs is in its slot |
| 64 | The slot is cleared on a skip | a slot is cleared after a skip a condition panic and a refusal |
| 65 | The slot is cleared when the condition panics | a slot is cleared after a skip a condition panic and a refusal |
| 66 | The slot is cleared before an at-most-once refusal | a slot is cleared after a skip a condition panic and a refusal |
| 67 | A file longer than the largest valid one is damaged | a file longer than the largest valid one is damaged |
| 68 | The window is 1 s at least | the window is one second at least |
| 69 | A later suspect in the same life runs at once after the marks are over | a later suspect runs at once after the marks are over; a check before each start keeps the quiet wait; a short-lived inline engine runs a suspect after a clean stop; and 8 more |
| 70 | The row of waiting lives restarts when a marking life leaves nobody waiting | free lives follow a marking life |
| 71 | An ordinary returned error restarts the count | a returned error restarts the count of app crashes; the progress place moves when the oldest fence is dropped |
| 72 | A marked suspect whose handler never starts gives up the mark | a marked suspect that never starts gives up the mark |
| 73 | The window start belongs to the token that holds the mark | only the marked suspect's start starts the window |
| 74 | A suspect marked but not yet started counts as waiting | a suspect marked and not yet started counts as waiting |
| 75 | The progress place moves when the list of 256 fences drops its oldest | the progress place moves when the oldest fence is dropped |
| 76 | At replay, a cron tick ends the stretch of app crashes | at replay a cron tick or a snapshot ends the stretch of app crashes |
| 77 | At replay, a snapshot ends the stretch of app crashes | at replay a cron tick or a snapshot ends the stretch of app crashes |
| 78 | Only a clean life longer than the last unclean ones waives the wait | a check before each start keeps the quiet wait; a short-lived inline engine runs a suspect after a clean stop; short checks before every start count no healthy step; and 3 more |
| 79 | A short clean life that marked nobody and left nobody waiting changes nothing | the sweep finds no case worse than 0.7.1 but the known limits; model deaths count only from a marked slot; free lives follow a marking life |
| 80 | The inline runner marks no one | the inline runner marks no one and counts nothing; a short-lived inline engine runs a suspect after a clean stop; model deaths count only from a marked slot |
| 81 | Health names a suspect too late for the window while it runs | health names a suspect too late for the window while it runs |
| 82 | Health names a suspect too late for the window while it waits | a late suspect beside an eligible one keeps the quiet wait |
| 83 | Health drops a late suspect whose step no longer runs under its token | health drops a late suspect no longer current |
| 84 | The clean life outlasts the unclean ones by 2 s, not only their saved ages | a short-lived inline engine runs a suspect after a clean stop; the sweep finds no case worse than 0.7.1 but the known limits; only a clean life that outlasts the unclean ones waives the wait; and 1 more |
| 85 | A short clean marking life, not only a free one, that marked nobody and left nobody waiting changes nothing | the sweep finds no case worse than 0.7.1 but the known limits; free lives follow a marking life |
| 86 | Health gives the age of the deaths only where the runner marks | the inline runner marks no one and counts nothing |
| 87 | A handler that returns drops its late entry | health drops a late suspect no longer current |
| 88 | At replay, an epoch ends the stretch of app crashes | at replay a cron tick or a snapshot ends the stretch of app crashes |
| 89 | A clean stop after a suspect got the mark counts as leaving it waiting | free lives follow a marking life; the sweep finds no case worse than 0.7.1 but the known limits |
| 90 | No quiet wait when no suspect could be marked in the life | health names a suspect too late for the window while it runs |

### 12.11 What the docs say, in full

- **At `crash_window`, first:** a crash later in a step's run than about 8 s with the default window is not counted (memory that runs out after 30 s, say); health names the step; a larger window catches it.
- **At `max_replacements`:** a step that causes its own memory shortage can be dead-lettered, and this is the control; a dead letter can always be replayed. The deaths before the dead letters are twice this plus 3.
- **Everywhere:** a healthy step is very rarely worse off than on 0.7.1, and then it can be replayed. The 0.7.3 notes give the model's numbers (12.9).
- **A kill from outside counts** if it lands while a step holds the mark: a deploy, the OOM killer, SIGKILL. A free life follows.
- **A power cut or a system crash while a step holds the mark** can count it once on Windows and macOS. Only Linux and Android record the boot.
- **The cost** is two positioned writes per local step (one before the handler or condition, one after; an at-most-once step adds two around its effect record's wait) and a header write about once a second while local work runs, none of them flushed. A return or progress of a step in the table adds one more. There is one flush per open, and one per clean stop. Durable runs of very short local steps at full load are about 4 to 5% slower for it (section 13).
- **A clean life longer than the application's unclean lives** (a check, a migration, or the application stopping cleanly, 2 s longer) waives the next wait, and a death of the application on its own within a healthy suspect's window then counts (12.3).
- **A crasher in an application that never outlives the quiet wait** is not counted, as on 0.7.1 (12.3).
- **A suspect whose step never comes due** (a run whose pipeline is no longer defined) keeps the quiet wait in every life that marks, so in jobs shorter than the wait a suspect too late for the window beside it starts only in a free life; cancelling that run lets it start at once from the next open (12.3, item 7).
- **The known gap of 12.5,** which only forgives.

## 13. Getting the slot writes' cost back (0.8)

0.7.3 made durable runs of very short local steps about 4 to 5% slower at full load. In two A/Bs against 0.7.1 on Linux, B-8 (3-step runs, durable, 8 workers, 16 emitters, steps that do nothing) measured 3.7%, 3.8% and 4.8% slower in the three sets of one, and 5.44% in the other (23,334 to 21,913 runs/s, worse in 27 of 27 rounds), with the device flush unchanged. The cost is the two positioned writes per local step of section 9. By calculation, assuming the workers were the limit, that is about 4 to 7 us of worker time per step, so a step that does 1 ms of work pays under 1%. B-1's durable acknowledgement is unchanged, and the first task after an open takes about 27 us longer, once: the worker's first slot write after the open's flush.

The target for 0.8.0 (PLAN-0.8 A5): B-8 within 1% of 0.7.1, with every crash test, alone test and model unchanged. Each option is measured by the same-job A/B method before one is chosen, and they can be combined.

- **One write instead of two between steps.** A worker that goes straight from one step to the next writes the new step over the old one, and zeroes its slot only when it has nothing to run. First prove that a death between the two steps can neither blame the wrong step nor lose a real one. Between the writes the slot names a step that already returned, so the proof has to cover that step's end being durable or not when the process dies, a progress record just before, and the alone mark, which the zeroing write clears today. A model with a death at each point between the two steps, like the deaths model of 12.10, shows it.
- **A memory-mapped slot file.** The file only has to outlive the process, not a power cut, and a mapped page does: a step's slot is then a store to memory, with no system call. Against it: mapping a file needs unsafe code, which the crate forbids, so it needs a small separate crate or a decision to allow it in one module. On Windows a file cannot be cut short while a view of it is mapped, and the open rewrites the file. A full disk shows up as a fault on a store, not as an error from a write that can turn counting off. A network folder may not keep a mapping in step with the file, or allow one at all. Each needs an answer and a test before the choice.
- **Several slots in one write under load.** The slots lie next to each other in the file, so when many workers start and end steps at once one write could carry several. A worker must not start its handler before its own slot is written, and gathering the writes must not put a lock on the worker's path. The gain depends on how often slots change together, which is measured first.
