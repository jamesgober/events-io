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

1. **The quiet wait.** It waits until this process has lived longer than the longest of the last four lives that ended uncleanly, plus a tenth and 2 s, held to at least 10 s and at most 10 minutes (section 12.1). After a clean stop there is no wait (12.2). Everything else runs meanwhile, other runs and the suspect's own other steps alike. Once a process is past the bound, later suspects in it do not wait.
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
- **Abandoned workers.** A handler judged and left running keeps its slot until it returns. At open its token is no longer current, so it is never a suspect. A step that hangs and then kills the process is counted by its `frozen` or `timed out` verdicts. While any abandoned handler runs, no suspect starts with `alone` (section 6), so a death it causes is never counted against another step.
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
| **Loom** | The dispatcher's alone gate against workers starting and returning. For the drain (12.3): a drain that gives up against a task returning, so the suspect never starts beside a task. For the closed time (12.7): the gate opening and closing against the time kept, in either order. For two engines (12.6): one that opens beside another against the other's suspect starting, so the suspect is never marked with two engines open. (The first version modelled `lived_ms` standing still while a suspect ran alone; 12.1 removed that.) For abandoned handlers: the gate against a running handler being abandoned while it waits, so `alone` is never set while an abandoned handler runs. For the hold: its end against the suspect's return, under the slot's lock, so a slot the worker cleared is never set again, and the others start again exactly once. |
| **Model test** | It gains process deaths during handlers, with the expected counts for any interleaving: no run dead-lettered for deaths it was not alone in. The deaths come at any point, including during the quiet wait, beside abandoned handlers, and after the hold's end. A death counts only from an `alone` slot: after the wait, with no abandoned handler running, within the hold. The schedule of an application that ends its own process at the same age every time dead-letters nothing. |
| **Gates** | Section 9: B-1, B-8 and R-1 within 3%; B-4 unchanged. |
| **Docs** | `max_replacements`, the 0.7.1 known limit removed, `alone_hold` and the quiet wait, the `local alone` health part, `shutdown` before exiting, and the standby exception. |

## 11. Decided

- **The suspect table keeps 1,024 entries.** A crash with more than 1,024 steps in flight needs more than 1,024 workers, so the table can only overflow over several crashes with different steps. Then the entry with the fewest suspicions goes first, and the steps closest to a count stay.
- **One handler in flight is not alone at once.** A crash with one local handler in flight, and no other running, still gives it one suspicion, and it runs alone only with two. Counting it at once would cut the deaths in all for `max_replacements(0)` on one worker from 3 to 1, but it would also charge a step with the application's own crash.

## 12. Whole lives, limits on the waits, and their costs

The rule for everything here: **a step that is not to blame never ends worse off than on 0.7.1, and when in doubt nothing is counted.** Sections 3 to 9 are updated to match; where they still differ, this section holds.

### 12.1 The quiet wait learns whole lives, with a margin

- `lived_ms` is how long this process has lived since its open, **the time a suspect runs alone included**. It is rewritten about once a second while local work is in flight, and at once when local work starts after an idle time.
- The header keeps **the last four lives that ended uncleanly** (`lives`, newest first), in place of `last_lived_ms`. A clean stop adds none.
- **The wait is the longest of those four, plus a tenth, plus 2 s,** held to at least 10 s and at most 10 minutes.

Why each part:
- **The whole life.** The first version stopped `lived_ms` while a suspect ran alone. After a counted death the file then kept the shorter age, the wait never grew past it, and an application that dies at a fixed age had nearly every later death counted against a healthy long step: dead-lettered at death 6, at ages from 11.6 s to 20.2 s.
- **The margin.** The age is written once a second, so the value a death leaves is up to a second short. A process that waited for exactly that value started the suspect alone just before the age it would die at. The 2 s covers the second with a second to spare, and the tenth covers the jitter of a timer, a probe or a leak.
- **The longest of four.** With the last life alone, deaths that alternate between a short age and a long one let every long life outlive the wait the short one set. With four, the wait stays past the longest recent age.
- **What a real crasher pays.** Its life is the wait plus the time it takes to end the process, so each counted death raises the next wait by a tenth and 2 s: 10 s, 13 s, 16.3 s and 19.9 s before the first four counts. It is still dead-lettered after `max_replacements` plus 3 deaths.

Still a limit: an application that dies at a fixed age past 10 minutes, the longest wait. It is documented.

### 12.2 No quiet wait after a clean stop

When the file says `stopped`, the open waits for nothing: the first suspect may run alone at once. The lives are kept, so a later unclean open waits as before.

- **Why.** A process that opens, runs until idle and stops (a command-line tool, a scheduled job, an inline engine) never lives 10 s. A suspect never ran in it, and nothing would ever change that, so a step killed twice from outside was lost for good, with only health to say so. On 0.7.1 it runs at once. A clean stop shows that the last process was not caught in a crash loop at its end.
- **What it costs.** Take an application that dies at a fixed age A and is sometimes stopped cleanly. After each clean start a suspect runs alone at once, and if it is still running at A, it is counted.
  - A step shorter than A returns, and loses its suspicions.
  - A step longer than A that writes no checkpoint never completes on 0.7.1 either: it starts over at every life and is always cut off at A. On 0.7.2 it is counted once per clean start whose alone run A ends, and reaches the dead letters after `max_replacements` plus 1 such starts: 4 with the default 3.
  - A step longer than A that checkpoints completes over several lives on 0.7.1. On 0.7.2 it does too, by the next rule.
  - The release notes say so.
  - The alternative would mark the suspect only while the process is younger than every recorded unclean life, less the margin. That would also hide a real crasher that ends the process at about the same age, every second clean start, forever. It was not taken.
- **Progress lowers the suspicions.** A suspect running alone, still marked, that writes a checkpoint with new data has its suspicions lowered to 1. New data means it differs from the checkpoint the step had when this attempt began. The table entry is written once, in place, with no flush. At the next open an `alone` slot whose step had fewer than two suspicions counts nothing, and the death adds one suspicion as any other does: the step is a suspect again, with two.
  - **Why.** A step that moves forward is not what ends the process at a fixed age. With this rule a checkpointing step that moves forward in each alone run is never counted across clean starts, and it completes as on 0.7.1. A test runs such a step over seven lives, two killed, then clean starts each followed by an alone run killed after its checkpoint, with `max_replacements(0)`: it is never dead-lettered.
  - **The same checkpoint written again is not progress.** A crasher that writes its checkpoint unchanged before it ends the process is counted as before. So is one that writes no checkpoint at all.
  - A crasher that writes new data and then ends the process is not counted at that death. It ends the next process too; with two suspicions again it waits, runs alone, and is counted unless it makes progress again. A step that truly makes progress at every life is one that 0.7.1 also ran over and over; it is no worse off.

### 12.3 The wait for the other handlers has a limit

The dispatcher stops starting other local handlers, and waits for the running ones (section 6, steps 2 and 3). That wait (the drain) now gives up after **the shorter of `alone_hold` and 10 s**. The others then run for four times as long as the drain lasted, and at least 4 s. Then the drain is tried again.

- Health says the suspect waits for the other local handlers, and how many drains have given up.
- **Why.** Before, only the running handlers' own timeouts bounded the drain, and those can be days. Two long steps caught by two kills stopped all local work until the first returned.
- The drain is not part of `alone_hold`, which starts when the suspect does. The docs say so.
- The 4 s floor never binds: `alone_hold` is at least 1 s, so a drain that gives up lasted at least 1 s, and four times that is 4 s already. It stays as a guard for a shorter limit later; taking it out fails no test, as the table in 12.11 shows.

### 12.4 Why 12.2 and 12.3 cannot hide a crasher

A suspect runs only when a worker takes it from the gate. While it waits, held aside, it runs nowhere, so it cannot end the process. After every open, a real crasher is in one of three states:

1. **It runs alone and ends the process: counted.**
2. **It waits, and the process lives.** It waits either for the quiet time, or for drains that keep giving up. Nothing crashes. `local alone` is `Slow`, and names the step and what it waits for.
3. **It waits, and the process dies of something else.** That is not the crasher's doing. `quiet_deaths` grows, and health says the process keeps ending with nothing counted.

- **12.2 only shortens a wait,** so it can only move a crasher from state 2 or 3 into state 1.
- **12.3 never starts the suspect.** It lets the others run between drains, so a crasher stays in state 2 until a drain finishes, visible all that time. A drain finishes as soon as every handler running when it began has returned within the limit.
- **A crasher runs unmarked, and so uncounted, only in these cases.** Each shows in health:
  - beside an abandoned handler (section 6);
  - while another engine counts in the same process (12.6);
  - after its hold ran out;
  - on a worker that has no slot in the file (all slots taken by workers still running abandoned handlers);
  - with counting off, after a write to the slot file failed;
  - once `shutdown` began (12.5).
- **Each such unmarked run that ends the process** adds one suspicion and nothing else. It goes back to state 1 at the next open where the case does not hold.

What stays uncounted, as in section 8:
- a crash later than the hold;
- a process that has an abandoned handler at every start;
- a second engine open at every start;
- a step that crashes the process only when other handlers run beside it. Running alone, it returns and loses its suspicions;
- a step that writes a checkpoint with different data, even data that does not move it forward (a time or a counter in it), before each death while it runs alone (12.2).

Each repeats with the suspect shown in health, and none is worse than 0.7.1.

**What health shows.** While suspects wait, `local alone` is `Slow` and names the first of them: its pipeline and step, how long it has waited (since it was first held aside in this process), and why, which is one of:
- the quiet time, with the time left;
- the other local handlers, with how many still run and how many drains have given up;
- the suspect running alone, which it waits behind;
- and, when it would start without the mark: abandoned handlers, another counting engine in this process, or counting off.

It adds how many other suspects wait. A suspect that runs says whether it runs alone and for how long yet, runs on after its hold ran out, or started or runs on without the mark, and why.

### 12.5 `shutdown` takes the mark off first

When `shutdown` (or a drop) begins, it ends the hold of a suspect running alone and clears `alone` in its slot. Only then does it wait for the handlers.

- **Why.** A supervisor's SIGKILL after a grace period that is too short is an ordinary deploy, not the step's doing. Before, a kill while `shutdown` waited found the slot marked, and counted it.
- The slot stays set without the mark, so a kill then adds one suspicion, as any outside kill does.
- The gate stays closed when the hold ends this way. The queue stops a moment later, and a task held back must not start in between: it would run, and complete, in a life that is stopping, and a test that killed the engine then and expected the task at the next open found it done.

### 12.6 One engine counts at a time in a process

A process-wide list holds the open durable engines that keep a slot file.

- **While it holds more than one, no suspect is marked `alone`.** An engine that opens beside another ends the other's hold first, under the list's lock, which the decision to mark also takes.
- Health says counting is held back while another engine in this process counts.
- **Why.** Each engine blames only its own suspect for a death. With a crasher in one engine and a healthy long step in the other, both waits end together. The healthy step was counted from death 3 on, and dead-lettered at death 6. One gate shared by several engines would need one hold across ledgers. Counting nothing while two are open costs only what 0.7.1 never had.
- **Lock order:** the list's lock, then the slot lock. The slot lock stays a leaf, and nothing takes the list's lock while holding another of the engine's locks.

### 12.7 Local work held back does not run a task's clocks

- **A suspect's hold ends at half its step's timeout,** if that is shorter than `alone_hold`. A step that waits for other local work (it emits and waits for that run) gets the rest of its time with the others running.
- **While the gate holds local work back** (draining, or a suspect alone), no local task is judged on time. The engine keeps the gate's closed time on the clock it judges by. A local lease records the closed total when it is taken. Its timeout, heartbeat and stall deadlines move later by the closed time since then, **by at most half its timeout plus 10 s in all**.
- **Why.**
  - A suspect that waits for other local work held back the very work it waited for. It was judged `timed out`, kept its suspicions, and ran alone again until it was dead-lettered.
  - A step that was never a suspect could be judged too, if it was waiting while the gate drained.
  - On 0.7.1 neither happens. A verdict caused by the engine's own gate must not count toward the dead letters, so none is given.
- Remote leases keep their clocks: their work is not held back.

**How long a task can stand still.** Write D for the drain's limit, the shorter of `alone_hold` and 10 s, and T for a step's timeout.
- **A hold never overlaps another running task.** A hold begins only after a drain finished, and a drain finishes only when no local task runs. A handler that was abandoned counts as done.
- **So a running task overlaps only drains that gave up.** Each lasts at most D, and the others then run for at least four times D. At most a fifth of the task's time after its first drain is closed.
- **A hung task is judged by 1.25 T + D at the latest:** the first drain, then one closed part for every four open ones until T of open time has passed. With the defaults that is 1.25 T + 10 s, plus the monitor's next wake, under a second. A test hangs a step with T = 3 s beside a suspect whose drain never finishes, with `alone_hold` 1 s, and sees it judged `timed out` between 3 s and 4.75 s, plus that wake.
- **A hung suspect is judged by 1.5 T:** its own hold is at most T/2, and no drain follows while no other suspect waits. With more suspects behind it, drains that give up add at most the cap.
- **The cap holds in every case:** no deadline moves more than T/2 + 10 s, so no local task is judged later than 1.5 T + 10 s past its start. It never binds when the rules above hold; it is there in case they do not, and a unit test checks it.
- **A cancel and `shutdown` are never held back.** A cancel during a drain or a hold takes effect at once, and `shutdown` keeps its deadline: tests check both.

### 12.8 A condition runs inside the slot

The slot is written before a step's `when` condition runs, and cleared when the condition skips the step or panics.

- **Why.** A condition is the application's code too. A condition that ended the process left no slot, so such a step crashed the engine at every start, forever: the bug this release fixes.

### 12.9 A suspect whose run ended leaves at once

A suspect held aside whose run was cancelled, or ended in any other way, leaves the gate's queue when that happens. The next drain also skips one that is no longer current.

- **Why.** Before, its task stayed queued, and the engine waited for every running handler in order to run nothing.

### 12.10 A file larger than the largest valid one is damaged

The open reads the file's length first. One longer than the largest valid file is treated as damaged and rewritten, without being read: 4,096 slots and the table, about 300 KB.

- **Why.** A 3 GB file took 2.5 s to open, and all of it went into memory.

### 12.11 Every guard has a test

Each rule of sections 5, 6 and 12 has a test that fails when the rule is taken out. Each of 44 was taken out in turn, in a copy of the tree, and the tests of the feature run (the crash suite too, for the write order). The table names the tests that failed.

| # | Rule taken out | Fails |
|---|---|---|
| 1 | Slot must match the step's current token | a slot of a fenced token gives no suspicion; judge counts only alone slots of suspects |
| 2 | Two suspicions needed first, and fewer than two count nothing | new progress alone lowers the suspicions; judge counts only alone slots of suspects |
| 3 | Only slots marked alone count | a suspect beside an abandoned handler is not counted; the hold runs out and a death after counts nothing; the model test |
| 4 | No mark beside an abandoned handler | a suspect beside an abandoned handler is not counted; health says why a suspect waits |
| 5 | The quiet wait as a whole | twelve tests, among them a healthy step that waits for local work is not dead-lettered |
| 6 | Mark removed when the hold ends | the hold runs out and a death after counts nothing; a kill during shutdown finds no mark |
| 7 | Suspicions cleared when it returns alone | a suspect that returns alone loses its suspicions; the model test |
| 8 | `stopped` written | shutdown and drop write stopped; a short-lived inline engine runs a suspect after a clean stop |
| 9 | `stopped` respected | the model test; an exit after shutdown leaves no suspect |
| 10 | Boot id compared | judge counts only alone slots of suspects |
| 11 | The drain waits for running handlers | a step running while the gate drains gets no verdict; a suspect runs alone and a death then is counted |
| 12 | The last four lives, not the 10 s minimum alone | the quiet wait follows the last lives |
| 13 | The 10-minute maximum | the quiet wait is the longest of four lives with a margin |
| 14 | The age written once a second while work runs | the header is fresh when work starts after an idle time; the header is rewritten about once a second |
| 15 | The slot's open number | a slot of an older open is ignored |
| 16 | The counts durable before the rewrite | the crash suite: a death on the disk is counted exactly once |
| 17 | The rewrite after the counts | the crash suite: a death on the disk is counted exactly once |
| 18 | A verdict ends the hold | a verdict ends the hold |
| 19 | A second for the others between two suspects | the others run a second between two suspects |
| 20 | No mark for a worker without a slot | a worker without a slot starts a suspect unmarked |
| 21 | No header write after `stopped` | no tick after stopped |
| 22 | The slot cleared after an ordinary handler | a slot is cleared after an ordinary handler |
| 23 | 12.1: the four lives rotate | the header keeps the last four unclean lives |
| 24 | 12.2: no quiet wait after a clean stop | a short-lived inline engine runs a suspect after a clean stop |
| 25 | 12.2: the lives kept after a clean stop | the header keeps the last four unclean lives |
| 26 | 12.3: the drain gives up | a second suspect does not stop local work past the drain limit; a hung step beside a suspect that never drains is judged in bound |
| 27 | 12.3: the rest is four times the drain | a drain gives up and rests four times as long |
| 28 | 12.3: the rest is 4 s at least | none: the floor never binds (12.3) |
| 29 | 12.5: shutdown takes the mark off first | a kill during shutdown finds no mark |
| 30 | 12.6: nothing marked with two engines open | the process test of two engines |
| 31 | 12.6: a new engine ends the others' holds | a second engine in the process ends the hold |
| 32 | 12.7: the hold is half the timeout at most | a hung suspect is judged by one and a half timeouts |
| 33 | 12.7: the closed time moves a local lease's deadlines | a hung step beside a suspect that never drains is judged in bound; a step running while the gate drains gets no verdict |
| 34 | 12.7: the move is half the timeout plus 10 s at most | a lease moves by the closed time up to half its timeout and 10 s |
| 35 | 12.8: the slot is set before the condition | a step whose condition runs is in its slot |
| 36 | 12.8: the slot is cleared on a skip | a slot is cleared after a skip, a condition panic and a refusal |
| 37 | 12.8: the slot is cleared when the condition panics | the same test |
| 38 | 12.8: the slot is cleared before an at-most-once refusal | the same test, its condition cancelling the run |
| 39 | 12.9: a cancelled suspect leaves the gate's queue | a cancelled suspect leaves the gate at once |
| 40 | 12.9: a drain skips a stale suspect | a drain skips a suspect whose run ended |
| 41 | 12.10: a file longer than the largest valid one is damaged | a file longer than the largest valid one is damaged |
| 42 | 12.2: new progress alone lowers the suspicions | new progress alone lowers the suspicions; a checkpointing step with clean starts is never dead-lettered |
| 43 | 12.2: the same checkpoint again is no progress | the same checkpoint again is no progress |
| 44 | 12.5: the gate stays closed when shutdown ends the hold | shutdown takes the mark off and starts nothing held back |

Three rules first failed no test: the lives in the wait (only the 10 s minimum mattered), the hold at half the timeout (the bound checked was too loose), and the slot cleared before a refusal (no test reached it: the refusal comes only when the step lost its place between the condition and the effect). Each has a test now, and taking the rule out again fails it. One rule still fails none, the 4 s floor of the rest, because it never binds.

### 12.12 What the docs say, in full

- **A kill from outside counts** if it lands while a suspect runs alone: a deploy, the OOM killer, SIGKILL.
- **A power cut or a system crash while a suspect runs alone** can count it once on Windows and macOS. Only Linux and Android record the boot.
- **The cost** is two positioned writes per local step (one before the handler or condition, one after) and a header write about once a second while local work runs, none of them flushed. A suspect running alone that makes progress adds one more. There is one flush per open, and one per clean stop.
- **The wait for the other handlers** (12.3) is not part of `alone_hold`.
- "Never runs a suspect alone" and "is never counted" are kept only where they are true.
