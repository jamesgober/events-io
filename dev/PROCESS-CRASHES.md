# Counting a step that kills the engine's process

A design, for review before any code. The code lands in its own PR after 0.7.1, as 0.7.2, before the deferral of the lone `TaskStarted` flush (A2 in the 0.8 plan). When it lands, its decision goes into `PLAN.md` section 18.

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
  - `lived_ms`: how long this process has lived with no suspect running alone (section 6), rewritten about once a second, with no flush;
  - `last_lived_ms`: the `lived_ms` of the last process that died, set at open;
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

So a death after the handler returned, while the result is recorded or anywhere else in the engine, finds no step in the slot. No ledger entry, no flush and no format change: E1 does not depend on any of it.

## 5. At open

The open reads `slots` after replaying the ledger, and before `after_recovery`.

- **The state is `stopped`, or there is no file:** nothing was running, and nothing is counted. `last_lived_ms` is kept as it was (0 with no file), and `quiet_deaths` goes back to 0.
- **The state is `running`:** the last process died, or was stopped without `shutdown` or a drop. Its `lived_ms` becomes `last_lived_ms`. For each slot whose check holds and whose open number is the header's:
  - **Its step must still be current.** The replayed ledger must have the step running under the slot's token: the slot's `TaskStarted` is the step's last, and no verdict or result follows it. If not, the slot is ignored. This covers a token already fenced, whose abandoned handler was still running when the process died, and a result recorded but not yet cleared.
  - **A current step is a suspect, not guilty.** Its suspicion count in the table goes up by one.
  - **A slot marked `alone`, whose step had two suspicions or more when it started,** is counted. The open records `TaskFenced` with that token and the verdict `crashed`, through the same path as the monitor's fences (`crashed` exists, for a worker thread that ended outside its handler; its doc widens to a process that ended while the handler ran), so the poison check is the existing one: one more than `max_replacements` dead-letters the run, with the reason naming the crashes.
  - **No slot marked `alone`, while a live step had two suspicions or more:** the process died while a suspect waited (section 6), or while it ran without the flag. Nothing is counted for it, and `quiet_deaths` goes up by one. With a slot marked `alone`, `quiet_deaths` goes back to 0.
- **Then the open rewrites the file**, with one flush, the only one per open:
  - the state `running` and the next open number;
  - `lived_ms` at 0, `last_lived_ms` and `quiet_deaths` as above;
  - every slot zeroed;
  - the table without runs that are no longer live.
- **Queued runs are never touched.** Only a step in a slot can be a suspect.

## 6. Running alone

A step with two suspicions or more runs alone. Before it is given to a local worker:

1. **The quiet wait.** It waits until this process has lived, with no suspect running alone, longer than the last process that died did: `lived_ms` must pass `last_lived_ms`, held to at least 10 s and at most 10 minutes. Everything else runs meanwhile, other runs and the suspect's own other steps alike. Once a process is past the bound, later suspects in it do not wait.
2. The dispatcher stops starting other local handlers;
3. It waits for the running ones to return;
4. It starts the suspect, with `alone` set in its slot only if no abandoned handler is running. An abandoned handler may be what ends the process, so a death beside one proves nothing. With one running, the suspect starts without the flag and stays a suspect. The others start again at once: a hold that can count nothing only costs. Counting waits for the next open, where no abandoned handler can run.

Other local handlers start again when the first of these happens:
- the suspect's handler returns or panics;
- a verdict fences it (a step timeout, a heartbeat or a stall);
- `alone_hold` passes: a builder setting, `Builder::alone_hold`, 5 minutes by default, at least 1 second. The monitor then clears `alone` in the suspect's slot, with no flush, and the suspect runs on as any step. A death after that adds a suspicion and is not counted.

The time for the quiet wait:
- **`lived_ms` counts only time with no suspect running alone.** It stops while one holds the others, and starts again when the hold ends. So a step that kills the process a minute into its alone run does not make every later wait a minute longer.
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

A healthy step that happened to be running in two deaths waits for the quiet time, runs alone once, returns, and loses its suspicions. It is never counted, and its next retry runs with the others.

## 8. Cases

- **Long steps.** A suspect holds every other local handler for the shorter of its step's timeout and `alone_hold` (5 minutes each by default). A step's timeout cannot be turned off, but it can be set up to 365 days, so the hold has a bound of its own. Past it, the others start again and the slot's `alone` flag is cleared.
  - Every death within the hold is counted, and one past the step's timeout follows a `timed out` verdict, which counts already.
  - A step that kills the process later in its run than `alone_hold` is not counted, and crashes at every start again. An application with such steps raises `alone_hold`, up to their timeout.

  Alone runs happen only after two unclean deaths with that step in flight, and health names the step while it holds the others.
- **An application that crashes by itself.** A broken application under a supervisor that restarts it every few seconds dies with healthy steps in flight, again and again. Each death gives them a suspicion, so they soon have two. Without the quiet wait, each would run alone into the next crash: about six restarts would dead-letter one healthy run at the default limit, then the next, for as long as the application stays broken. With it, a suspect starts alone only once this process has outlived the last one. A process that dies at the same age every time dies before any alone run: no slot has `alone`, nothing is counted, and health says the process keeps ending with no suspect running alone. A process that dies at varying ages may still outlive the last one and then die while a suspect runs alone, and that counts as one death. The poison limit then needs one more than `max_replacements` of those for the same step.
- **Small limits.** Section 7. `max_replacements(0)` needs three deaths, not one: the first two could be anyone's.
- **One worker, or the inline runner.** The same rule. Every step runs alone by nature, but the count still needs two suspicions first: the application's own code may be what ends the process (section 11).
- **Abandoned workers.** A handler judged and left running keeps its slot until it returns. At open its token is no longer current, so it is never a suspect. A step that hangs and then kills the process is counted by its `frozen` or `timed out` verdicts. While any abandoned handler runs, no suspect starts with `alone` (section 6), so a death it causes is never counted against another step.
- **Remote steps.** They run in another process and are never in a slot. A worker process that dies is judged by its connection, as today.
- **A clean shutdown.** `shutdown` writes the state `stopped`, with a flush, once the workers have returned or its time is up. So does a drop, which shuts down with no time.
  - Handlers still running at that point are the application's choice: nothing is counted for them.
  - A process that exits without `shutdown` or a drop leaves the state `running`. At the next open, everything it was running becomes a suspect, and only a suspect, so nothing is counted unless it happens twice and then again while the step runs alone. The docs say: shut the engine down before exiting.
- **A damaged slot file.** A record whose check fails is ignored. A file too short, with a wrong magic or an unknown version, is treated as no file and rewritten. A file that cannot be read or written turns counting off for that open and says so in health. None of these is ever an open error: the file can only add a count, never stop the engine.
- **Power loss or a system crash.** Unflushed writes may be lost, so a slot may be empty that was set, and nothing is counted for it. It is also possible for a slot to be set that was cleared: the set reached the disk, and the clear did not. That suspect gains one suspicion it did not earn. A count needs the `alone` flag of a step that already had two suspicions, so a false count needs a power loss exactly while such a step runs alone, and one at most per power loss. A lost clear of a table entry leaves a step with suspicions it had lost: it runs alone once more, and nothing more. A lost `lived_ms` leaves an older, smaller value: the next wait is shorter, never under 10 s. On Linux the header also records `/proc/sys/kernel/random/boot_id`. An open on another boot ignores the slots, because the system went down. Windows has no boot identity that std can read without unsafe code, so there the rare false count remains.
- **Standby on shared storage.** Every standby open takes a new term, often on another machine. That machine may read the dead owner's file before the owner's machine has written its cache back, if that machine is still up at all. Neither is the step's fault, and the file cannot tell them apart.
  - **The first PR does not count in standby mode.** A standby engine keeps no `slots` file, and its docs say so.
  - **0.8 can add a file per instance,** with the `standby-<instance>` files of its standby work (EVENT-LOG.md section 7). An instance restarting on its own machine then reads only its own file.
- **Versions.** `slots` is a file of its own; nothing in the ledger changes. 0.7.0 and 0.7.1 ignore files they do not know in the directory, checked against the 0.7.0 tag in CI. An engine that goes back to 0.7.x and forward again finds the file as the newer engine left it. If that was `running`, its slots name tokens that 0.7.x has since run again under new ones, so they are no longer current and are ignored.

## 9. Cost

Two positioned writes of 64 bytes per local task, with no flush: one before the handler, one after. One read, one write and one flush per open.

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
| **Loom** | The dispatcher's alone gate against workers starting and returning. For the quiet wait: the header's tick against a suspect starting and ending, so `lived_ms` never moves while a suspect runs alone, and no suspect starts alone before the bound while other tasks keep starting. For abandoned handlers: the gate against a running handler being abandoned while it waits, so `alone` is never set while an abandoned handler runs. For the hold: its end against the suspect's return, under the slot's lock, so a slot the worker cleared is never set again, and the others start again exactly once. |
| **Model test** | It gains process deaths during handlers, with the expected counts for any interleaving: no run dead-lettered for deaths it was not alone in. The deaths come at any point, including during the quiet wait, beside abandoned handlers, and after the hold's end. A death counts only from an `alone` slot: after the wait, with no abandoned handler running, within the hold. The schedule of an application that ends its own process at the same age every time dead-letters nothing. |
| **Gates** | Section 9: B-1, B-8 and R-1 within 3%; B-4 unchanged. |
| **Docs** | `max_replacements`, the 0.7.1 known limit removed, `alone_hold` and the quiet wait, the `local alone` health part, `shutdown` before exiting, and the standby exception. |

## 11. Decided

- **The suspect table keeps 1,024 entries.** A crash with more than 1,024 steps in flight needs more than 1,024 workers, so the table can only overflow over several crashes with different steps. Then the entry with the fewest suspicions goes first, and the steps closest to a count stay.
- **One handler in flight is not alone at once.** A crash with one local handler in flight, and no other running, still gives it one suspicion, and it runs alone only with two. Counting it at once would cut the deaths in all for `max_replacements(0)` on one worker from 3 to 1, but it would also charge a step with the application's own crash.
