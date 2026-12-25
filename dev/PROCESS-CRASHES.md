# Counting a step that kills the engine's process

A design, for review before any code. The code lands in its own PR after 0.7.1, before 0.8's A2. It may ship as 0.7.2. When it lands, its decision goes into `PLAN.md` section 18.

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
  - a check.
- **One slot of 64 bytes per local worker thread**, from offset 64, each 64-byte aligned, so no write crosses a sector or a cache line. A slot holds:
  - the run id (16 bytes), the step (2) and the token (8);
  - flags: `alone` (section 6);
  - the open number it was written under;
  - a check over all of it.

  An empty slot is all zeros. Abandoned workers whose handler still runs keep their slot, so the file has `workers + zombie_cap` slots, and the inline runner has slot 0.
- **The suspect table** after the slots: up to 1,024 entries of `(run, step, suspicions)`, each with its check. When it is full, the entry with the fewest suspicions goes first.

Writes are positioned (`FileExt::write_at` on Unix, `seek_write` on Windows) on one handle shared by the workers. Each worker writes only its own slot, so they take no lock.

## 4. The worker's path

1. **Before the handler starts:** the worker writes its slot (run, step, token, flags, open number, check), with no flush.
2. **As soon as the handler returns or panics:** it writes the slot back to zeros, before it records the result.

So a death after the handler returned, while the result is recorded or anywhere else in the engine, finds no step in the slot. No ledger entry, no flush and no format change: E1 does not depend on any of it.

## 5. At open

The open reads `slots` after replaying the ledger, and before `after_recovery`.

- **The state is `stopped`, or there is no file:** nothing was running, and nothing is counted.
- **The state is `running`:** the last process died, or was stopped without `shutdown` or a drop. For each slot whose check holds and whose open number is the header's:
  - **Its step must still be current.** The replayed ledger must have the step running under the slot's token: the slot's `TaskStarted` is the step's last, and no verdict or result follows it. If not, the slot is ignored. This covers a token already fenced, whose abandoned handler was still running when the process died, and a result recorded but not yet cleared.
  - **A current step is a suspect, not guilty.** Its suspicion count in the table goes up by one.
  - **A slot marked `alone`, whose step had two suspicions or more when it started,** is counted. The open records `TaskFenced` with that token and the verdict `crashed`, through the same path as the monitor's fences (`crashed` exists, for a worker thread that ended outside its handler; its doc widens to a process that ended while the handler ran), so the poison check is the existing one: one more than `max_replacements` dead-letters the run, with the reason naming the crashes.
- **Then the open rewrites the file**, with one flush, the only one per open:
  - the state `running` and the next open number;
  - every slot zeroed;
  - the table without runs that are no longer live.
- **Queued runs are never touched.** Only a step in a slot can be a suspect.

## 6. Running alone

A step with two suspicions or more runs alone. Before it is given to a local worker:

1. the dispatcher stops starting other local handlers;
2. it waits for the running ones to return;
3. it starts the suspect with `alone` set in its slot.

Other local handlers start again when the suspect's handler returns, or when its step's timeout judges it.

- **Only local handlers wait.** The following go on as before: emits, timers, remote workers (a handler in another process cannot end this one), and the committer.
- **One suspect runs alone at a time.** They run in the order they became suspects.
- **Health says so.** A new part, `local alone`, is `Slow` while a suspect runs alone, and names its pipeline and step. The snapshot counts the tasks waiting behind it in `queued`.

A death while the suspect runs alone is still not proved to be the step's fault. Engine code, or the application's own threads, may have ended the process. The poison limit takes this into account, because it needs one verdict more than `max_replacements`.

## 7. How many deaths before the dead letters

A step that ends the process every time it runs:

| `max_replacements` | Suspicions | Counted deaths, alone | Deaths in all |
|---|---|---|---|
| 0 | 2 | 1 | 3 |
| 1 | 2 | 2 | 4 |
| 3 (default) | 2 | 4 | 6 |

After a counted death, the step keeps its suspicions, so it runs alone again. The verdicts of the attempt series count as before: a `frozen` verdict and a `crashed` one both count toward the same limit.

A healthy step that happened to be running in two deaths runs alone once, returns, and is never counted. Its suspicions stay until its run ends, so it would run alone again only if it runs again.

## 8. Cases

- **Long steps.** A suspect holds every other local handler for up to its step's timeout (5 minutes by default). That bound is deliberate:
  - every death within a handler's life is then counted;
  - one past its timeout follows a `timed out` verdict, which counts already.

  A shorter bound would leave a step that kills the process late in its run uncounted, crashing at every start again. Alone runs happen only after two unclean deaths with that step in flight, and health names the step while it holds the others.
- **Small limits.** Section 7. `max_replacements(0)` needs three deaths, not one: the first two could be anyone's.
- **One worker, or the inline runner.** The same rule. Every step runs alone by nature, but the count still needs two suspicions first: the application's own code may be what ends the process.
- **Abandoned workers.** A handler judged and left running keeps its slot until it returns. At open its token is no longer current, so it is never a suspect. A step that hangs and then kills the process is counted by its `frozen` or `timed out` verdicts.
- **Remote steps.** They run in another process and are never in a slot. A worker process that dies is judged by its connection, as today.
- **A clean shutdown.** `shutdown` writes the state `stopped`, with a flush, once the workers have returned or its time is up. So does a drop, which shuts down with no time.
  - Handlers still running at that point are the application's choice: nothing is counted for them.
  - A process that exits without `shutdown` or a drop leaves the state `running`. At the next open, everything it was running becomes a suspect, and only a suspect, so nothing is counted unless it happens twice and then again while the step runs alone. The docs say: shut the engine down before exiting.
- **A damaged slot file.** A record whose check fails is ignored. A file too short, with a wrong magic or an unknown version, is treated as no file and rewritten. A file that cannot be read or written turns counting off for that open and says so in health. None of these is ever an open error: the file can only add a count, never stop the engine.
- **Power loss or a system crash.** Unflushed writes may be lost, so a slot may be empty that was set, and nothing is counted for it. It is also possible for a slot to be set that was cleared: the set reached the disk, and the clear did not. That suspect gains one suspicion it did not earn. A count needs the `alone` flag of a step that already had two suspicions, so a false count needs a power loss exactly while such a step runs alone, and one at most per power loss. On Linux the header also records `/proc/sys/kernel/random/boot_id`. An open on another boot ignores the slots, because the system went down. Windows has no boot identity that std can read without unsafe code, so there the rare false count remains.
- **Standby on shared storage.** Every standby open takes a new term, often on another machine. That machine may read the dead owner's file before the owner's machine has written its cache back, if that machine is still up at all. Neither is the step's fault, and the file cannot tell them apart.
  - **The first PR does not count in standby mode.** A standby engine keeps no `slots` file, and its docs say so.
  - **0.8 can add a file per instance,** with the `standby-<instance>` files of its standby work (EVENT-LOG.md section 7). An instance restarting on its own machine then reads only its own file.
- **Versions.** `slots` is a file of its own; nothing in the ledger changes. 0.7.0 and 0.7.1 ignore files they do not know in the directory, checked against the 0.7.0 tag in CI. An engine that goes back to 0.7.x and forward again finds the file as the newer engine left it. If that was `running`, its slots name tokens that 0.7.x has since run again under new ones, so they are no longer current and are ignored.

## 9. Cost

Two positioned writes of 64 bytes per local task, with no flush: one before the handler, one after. One read, one write and one flush per open.

- Expected: about 1 to 2 us per write on Linux, a few us on Windows.
- To measure in the PR, on R1 and the CI runners, by the same-job A/B method:
  - B-1 and B-8 (durable, 1 and 8 emitters);
  - R-1, open and first task, at a million entries.
- B-4 on a memory engine does not change, since a memory engine keeps no file. It is run to show that.

## 10. The PR

| | |
|---|---|
| **Tests that fail on the old code** | A child process opens a durable engine with `max_replacements(1)`, and its step calls `std::process::abort`. The test restarts the child until the run is dead-lettered: after four deaths, with two `crashed` verdicts. On the old code it is never dead-lettered. A healthy run in flight beside the killer, and another queued behind it, both complete, and neither has a verdict. A process that exits after `shutdown` while a handler runs leaves no suspect. |
| **Other tests** | A damaged file in each of the ways of section 8 opens with no error and counts nothing. A slot whose token was fenced is no suspect. Running alone: no other local handler runs while the suspect does, remote tasks keep going, and health names the step. A standby engine writes no file. The model test gains process deaths during handlers, with the expected counts for any interleaving: no run dead-lettered for deaths it was not alone in. |
| **Crash points** | A death between the slot's set and the handler, and between the handler's return and the clear. A death during the rewrite at open, and during `shutdown`'s write. |
| **Loom** | The dispatcher's alone gate against workers starting and returning. |
| **Gates** | Section 9: B-1, B-8 and R-1 within 3%; B-4 unchanged. |
| **Docs** | `max_replacements`, the 0.7.1 known limit removed, the `local alone` health part, `shutdown` before exiting, and the standby exception. |

## 11. Open questions

- The suspect table's 1,024 entries: enough? A crash with more than 1,024 steps in flight needs more than 1,024 workers, so the table can only overflow over several crashes with different steps.
- Two suspicions before running alone: should a crash with one local handler in flight, and no other running, count as alone at once? It would cut a deaths-in-all of 3 to 1 for `max_replacements(0)` on one worker. It would also charge a step with the application's own crash.
