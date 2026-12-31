<h1 align="center">
  <img width="90px" height="auto" src="https://raw.githubusercontent.com/jamesgober/jamesgober/main/media/icons/hexagon-3.svg" alt="Triple Hexagon">
  <br><b>CHANGELOG</b>
</h1>
<p>
  All notable changes to <code>events-io</code> will be documented in this file. The format is based on <a href="https://keepachangelog.com/en/1.1.0/">Keep a Changelog</a>,
  and this project adheres to <a href="https://semver.org/spec/v2.0.0.html/">Semantic Versioning</a>.
</p>

---

## [Unreleased]

## [0.7.5] - 2026-12-31

### Fixed

- After a watch on a connected engine got no answer within `remote_timeout`, every later watch on that connection was refused with "a connection holds one watch": the engine had started the first one all the same. It is now ended there too, so the next one is taken. Since 0.6.0.
- `Engine::shutdown`, or a drop, of a connected engine waited for a connection it was making, whatever its deadline: about 5 s for an engine that takes the connection and says nothing, and longer for an address that does not answer or a name with several addresses. It now leaves that thread behind, and no other address is tried. The thread and its socket can outlive the call by up to about 10 s, or by as long as the system's name lookup takes. At most eight are left like that in a process; past that a close waits for its own, as before. Since 0.6.0.
- A task that started on a remote worker just as the worker answered the engine's question which tasks it runs could be judged `Frozen` and count against the step's `max_replacements`, although its handler had not run and never did. A task whose worker has not asked to hold it now counts nothing when it is taken away, and is sent again, as one judged `Lost`, `Dead` or `TimedOut` already was. The limit on how often in a row that may happen covers it too. A handler that did start and then froze counts as before. Since 0.6.0.

## [0.7.4] - 2026-12-31

### Added

- `ShutdownReport::undelivered_events`: how many monitor events had not reached the watchers when the deadline passed, the one a callback was still busy with included.
- `LinkFull { after }` in `EmitError`, `DefineError`, `CancelError`, `DeadLetterError` and `MonitorError`: the link to the engine was up, and the request still waited to be sent when `remote_timeout` ran out. It was never sent and is not sent later, so it had no effect. `Unavailable` stays the error for a request that was sent and got no answer. Code that sends again on `Unavailable` should do so on `LinkFull` too; it is always safe.

### Fixed

- A handler that hung past its timeout kept its worker for good when its run was not live any more: in the dead letters after another step failed, discarded while the handler ran, or cancelled. With one worker nothing else ran after that, and the `workers` health part said all was well. It is now taken away at its step's timeout as in any other run, or when it freezes or stalls: another worker starts, `Snapshot::stuck` and `MonitorEvent::TaskFenced` name the step, and health counts the abandoned thread until the handler returns. The zombie cap holds as before: past it no worker is started until one of those handlers returns. Since 0.3.0 for dead letters, and since 0.4.0 for cancels.
- A dead letter went on saying that an at-most-once step was still running after the remote worker running it was lost, until the next start. It now says that the step may have run as soon as the worker's lease has ended.
- A run replayed after the remote worker of one of its steps was lost could stand still: the step stayed `Running` with nobody running it, until something else happened in the engine. It now goes on at once.
- In a cancelled run, the worker of an at-most-once step past its effect record could be taken away as frozen although it had just sent a heartbeat: the check that it is still silent was not made again before it was taken away, as it is in any other run. 0.7.3 has this.
- A watch callback that started or stopped a watch, its own included, waited for itself for good, and `Engine::shutdown` never returned. A callback that held the last handle on the engine could hang the thread that stopped its watch. A callback may now do both. A watch started in a callback gets the events after the one it was started at. Since 0.3.0, when `watch` came in.
- `Engine::shutdown` waited for a watch callback that blocks whatever its deadline. It now waits up to its deadline, and dropping an engine without `shutdown` waits up to a second for the last events to be delivered, connected engines included. What is not delivered by then is counted in the report and still delivered while the program runs on; give `shutdown` time for it if the program is about to exit.
- On a connected engine, starting or stopping a watch waited until the callbacks of all the others had returned. Stopping one now waits only for its own. Since 0.6.0, when connected engines came in.
- A link with large traffic in both directions could stand still. The thread of a connected engine that reads the link could wait for a write, while the engine at the other end waited to be read before it read on. The engine then cut the link after about 5 s, and it could happen again on the next one: emits got no answer in time, and tasks came late or went to other workers. The reading thread now waits for no write, and neither does a worker's heartbeat thread. At most 64 MiB of requests wait to be sent, the first to come the first to go, so small ones do not hold up a large one for good. Since 0.6.0, when remote workers came in.
- A healthy task could be taken away from a worker with much to send over a slow link: its heartbeats waited for every request before them. A worker's heartbeats, and its answers to the engine's question which tasks it runs, now go before the requests that wait, and a handler that waits for the engine, for a checkpoint say, counts as alive while its request is still waiting to be sent. A heartbeat still waits for the write under way, and for what the operating system, or a relay on the way, has already taken. Since 0.6.0.
- A worker's ping, whose answer renews its own view of its leases, could go out on a new connection without the heartbeats queued just before it on the last one. The engine renews a lease on a heartbeat alone, so it judged as before, but the worker could go on with a task up to one heartbeat timeout longer than it should; a late result was refused as always. Heartbeats and their ping now go together or not at all. Since 0.6.0.
- A `shutdown` or drop of a connected engine could last until the engine at the other end cut a full link. It now leaves a write that is stuck behind.
- A worker whose link was made again, or that registered another handler while it worked, could be given fewer tasks at once than it has threads until its link ended. It took a worker with two threads or more, and that moment to fall between the engine recording the result of one of its tasks and the answer reaching it, while another of its tasks still ran. The engine then went on holding a room for the finished task. The worker's other threads went on working, so nothing was lost or run twice. Since 0.7.1.
- A task that reached a worker as it was stopping, and that it dropped, was kept for it until its lease ended, though the worker had said it runs nothing more. It now goes to another worker as soon as the stopping one has answered what it still runs, with no attempt counted. A worker that has ended its last task and closed its link by then has not answered: such a task waits for its lease as before.
- Handlers registered by several threads at once on a connected engine could be left unserved: an older list of them could reach the engine after a newer one. The engine then kept the tasks of a missing handler waiting until another handler was registered or the link was made again. Since 0.6.0.
- The engine could run one worker more than `workers` says, for as long as it lived. When the watchdog replaces a monitor thread that was held up, and the old one goes on at that moment, both could start a worker for the same gap. With `workers(1)`, two steps could then run at the same time. Workers are now counted and added in one step. Since 0.3.0.
- `Engine::shutdown(Duration::MAX)` panicked. It now waits for as long as it takes.
- The first heartbeat of a task on a remote worker could be sent up to a second late, when the task started just as the heartbeat thread went to sleep. With a heartbeat timeout near a second or less the engine could take such a task away. Since 0.6.0.

### Changed

- A handler that returns after its step's timeout, in a run already in the dead letters, no longer has its result recorded. It is refused, as in a live run: by then the attempt is over, and a replay may have started the next one, so two attempts of the step could both have counted. On a replay such a step runs again, or, if it runs at most once and its effect record was written, the run comes back to the dead letters as `EffectUnknown`. Give a step whose late result matters a longer timeout.
- `Engine::shutdown` no longer waits until its deadline for a handler that hung past its timeout in a run that was not live: it counts in `ShutdownReport::abandoned_workers`, not in `busy_workers`.
- `Stuck::dead_lettered` is also true for a verdict in a run that was in the dead letters already.

## [0.7.3] - 2026-12-30

### Added

- `Builder::crash_window`: how long a suspect step holds the alone mark, from its handler's start, 10 s by default and at least 1 s (D-088). A crash later in a step's run than this less 2 s is not counted: with the default, a step that ends the process after about 8 s, such as one whose memory runs out after 30 s, runs again at every start as on 0.7.1. Health names it while it waits or runs, and a larger window catches it. Only the time in the condition and the handler is watched: an at-most-once step's slot is empty while its effect record is written to the disk, between its condition and its handler, so a death in that wait is not counted against it; a marked step keeps its mark, and its window starts with its handler. The inline runner has no window and counts no such crash.
- `DeadLetterError::StillRunning { run, step, worker }`: a replay of an `EffectUnknown` letter is refused while the engine knows an attempt of its at-most-once step that was taken away still runs, in this process or on a remote worker's open connection. The error names the step and where it runs. Wait until it ends, or stop that worker or the application, then check the effect. On a link it comes back with its fields; an older connected process sees it as `Remote { code, reason }`, with the whole sentence as the reason.
- `DeadLetterKind::EffectUnsettled`: an at-most-once step whose effect record was written and whose result was not when its run was cancelled, or compensated for another step's failure. The run keeps its end, and the letter comes once the step settles: it ran after the end and was not undone, or its outcome is lost and it may have run, its compensation not run. A step that succeeds while its cancelled run still compensates gets no letter when the pipeline compensates on cancel and gives the step a compensation: it is compensated instead (below). A clean failure leaves no letter, except for a remote step in flight when a cancel ends its run at once: it is told to stop and its result is refused, so its letter says it may have run. Discard it once the effect is checked: the discard settles the steps the letter names, and is recorded with the attempts it settles, so the letter stays gone at every later open; another step of the run still in flight gets a letter of its own. `DeadLetterError::EndedByIntent { run, step }` refuses a replay, since running the step again would undo the run's end. `RunDetail::unsettled` names such steps, and the `unsettled effects` health part counts the letters and those found at the open. Over a link the letter goes as `EffectUnknown`, which older connected processes read, `EndedByIntent` as error code 19 (`Remote { code, reason }` to an older process), and `RunDetail::unsettled` is not sent.
- The `local alone` health part. It is `Slow` while a suspect step waits or runs. It names the first waiting suspect, how long it has waited and why: the quiet time with the time left, or the suspect that holds the mark. It counts the other suspects waiting. For a suspect that runs it says whether it holds the mark and how long its window has left, runs on after its window ended, or started without the mark, and why. A suspect whose last death came too late for the window is named with that age while it waits beside one that can be marked and while it runs, in any life, with a note that a larger `crash_window` would count it. In a free life it says the life marks no suspect. While processes keep dying with no suspect marked, it says how many times in a row, and that nothing was counted.

### Fixed

- `Monitor::snapshot` could stop the engine for good. It read the health of runs while it held the list of stuck tasks, and a verdict on a stuck step takes the two the other way round, so each could wait for the other. In 0.7.1 and 0.7.2 it takes feature `remote`, a step whose tasks were taken back from workers more than once in a row, and a snapshot at the moment another step of that part of the engine is judged stuck. A snapshot now holds no lock while it reads the health of runs.
- `Engine::load` and `load_str` could stop the engine for good. A load that ran beside another load or a definition, while events were being emitted and steps dispatched, could wait for the pipelines with the handlers locked, while the threads that had the pipelines waited for the handlers. Emits, dispatches and `shutdown` then waited forever; what was recorded was safe, and a restart went on with it. A program that loads its pipeline files once, before it emits, could not meet it. Since 0.5.0.
- `Engine::shutdown(deadline)` of a connected engine did not wait for its running handlers, though its documentation says so. It closed the link at once, so their results were lost: the engine ran each step again after its lease ended, and sent an at-most-once step that had started to the dead letters. It now waits for them up to the deadline. The engine sends the worker nothing more once it has heard of the shutdown: new tasks go to other workers. A task sent just before that and not started is sent to another worker once its heartbeat timeout has passed, and no attempt is counted. A handler still running at the deadline is counted in `busy_workers`, as before. Since 0.6.0, when remote workers came in.
- A step could start before the record it depends on was on the disk. When the monitor fenced a step (it timed out, froze, stalled, or its worker thread crashed), it dispatched every ready step of the run at once, not only the fenced one, and taking back a remote task that never started did the same. So a step could start on its predecessor's result before that result was recorded: after a crash the predecessor ran again, and the step had already acted on an output the ledger never kept. And a compensation could start before the failure that called for it was recorded: after a crash the ledger knew nothing of the failure, the failed step ran again and could succeed, and the run could end `Completed` with the compensation done. It took a fence within one flush of the other record, so it was rare on a fast disk and likely on a stalled one. Fences have done this since 0.4.0 and remote take-backs since 0.7.1, and the 0.7.1 on crates.io has both. Now every step waits until what it rests on is on the disk, whatever starts it (D-089), and a fenced or taken-back step still goes at once when nothing of its own is pending (D-044). The same rule covers a step that waited for its handler, registered while a dead-letter replay of its run was being written, and a step that an older pending action started after its run was replayed, which could happen since 0.2.0. The fix costs about 0.06 to 0.07 us per step on a memory engine, 2 to 4% in the in-memory benchmarks, and nothing on durable or remote engines.
- A step's next attempt could act on a checkpoint or sub-task output that was not on the disk yet. When the monitor fenced a step, most often because a stalled disk made it time out, the new attempt started at once with the progress the old one had recorded in memory, and `resume()` and `ctx.subtask` handed it over. If the process then died, the ledger had no such progress, and the attempt after that did the work again: a payment taken twice, under two receipts. A stalled disk causes both the timeout and the missing record, so the two come together. Since 0.3.0, and the 0.7.1 on crates.io has it. Now an attempt starts only once its own last checkpoint or sub-task output is durable, and `ctx.subtask` waits for an output another attempt recorded before it hands it over.
- Watchers heard `RunFinished`, and could act on it, before the run's end was on the disk. A program that exited on that event without `shutdown` could find the run unfinished at its next start and do its work again, at every start. `RunFinished` now comes once the end is durable, from the thread that acts on durable records. The other events, the monitor's snapshots and its run details still show the state in memory, which can be a flush ahead of the disk; the `watch` docs say so. If the ledger fails first, `RunFinished` never comes: watch for the ledger's `Health` event as well. Since 0.3.0, when `watch` came in.
- A step that crashes your program at every start, even right after it starts, is now found and set aside after a few restarts. A step whose handler or `when` condition ends the engine's own process (an abort, `std::process::exit`, a fault in native code) is now counted against `max_replacements` and reaches the dead-letter queue (D-088). Before, no verdict was recorded before the process died, so the step ran again at every restart and could take the engine down at every start.
  - A durable engine notes each local step in a `slots` file in its ledger directory, before its condition or handler, with how long the process had lived: two 64-byte positioned writes per task (an at-most-once step adds two, around the wait for its effect record), and a header write about once a second while local work runs, none of them flushed.
  - Durable runs of very short local steps at full load are about 4 to 5% slower, from those two writes. B-8 (3-step runs, durable, 8 workers, 16 emitters, steps that do nothing) measured 3.7 to 5.44% slower than 0.7.1 in two A/Bs on Linux, with the device flush unchanged. By calculation, not measurement, that is about 4 to 7 us of worker time per step, so a step that does 1 ms of work pays under 1%. The first task after an open takes about 27 us longer, once per open, and a single emitter's durable acknowledgement is unchanged. 0.8.0 is to win it back.
  - A step running when the process ends without `shutdown` or a drop gains a suspicion; a step with two is a suspect. A crash is seen however quickly it comes after the step's start: the slot shows the attempt ran even if its `TaskStarted`, which `dispatch` does not wait for, never reached the ledger, and the ledger says only whether the attempt ended (a result, a failure or a fence under its token, or a newer attempt). One death gives a step one suspicion, however many slots name it. A slot written under a token of the open's epoch or a later one, as from a ledger since restored from a backup, counts nothing. A step that cannot run again gains nothing: its run finished, is in the dead letters, or is ending (cancelled, or another step failed for good), unless the step is one of its compensations. A slot from a life before the one that just ended counts only if the ledger still has the step running under the slot's token. A return, or progress (a checkpoint with new data, or a sub-task recorded for the first time), takes all its suspicions away in any life, and restarts its count of process deaths. The count of worker thread crashes is kept as before.
  - Each life marks or is free. A life with no suspect is free. A life that marked is followed by one free life if it ended uncleanly, by two if no suspect got the mark; two marking lives in a row that each left a suspect waiting, or stopped cleanly after a suspect got the mark, are followed by one. In a free life suspects run at once and nothing is counted. A short clean life, one that does not waive the wait, such as a check, changes nothing if it marked nobody and left nobody waiting: it uses up no free life, and does not restart the row of lives that left a suspect waiting.
  - In a marking life, after an unclean end, suspects wait until the new process has lived longer than the last four unclean lives (the longest plus a tenth plus 2 s, 10 s to 10 minutes). After a clean stop they wait for nothing, if that life lasted at least 2 s longer than the longest of those four: the age of an unclean life is saved once a second, so it can be a second short, or more on a busy machine, and a clean stop saves its exact age. A shorter clean life, such as a check or a migration that opens the directory and shuts down, keeps the wait. When no suspect could get the mark in a life, there is no wait: a step whose last crash came late is started at once and not counted. Nothing else is held back.
  - Then the suspects whose last death came no later in their run than `crash_window` less 2 s get the mark one at a time, the least recently marked first, each for `crash_window`, and run beside the other handlers. The rest then start together, unmarked. A death while a step holds the mark, a kill from outside included, is recorded at the next open as a `crashed` verdict. A step that ends the process early in its run, every time, is dead-lettered after 3 deaths with `max_replacements(0)`, 5 with 1, and 9 with the default 3. With `max_replacements(0)` the process dies three times, and the fourth start finds the step in the dead letters.
  - No suspect gets the mark beside an abandoned handler, while another durable engine is open in the process, on a worker with no slot, with counting off, or once `shutdown` began; suspects then run at once. A second engine opened while suspects wait ends marking for that life. `shutdown` and a drop take the mark off before they wait for handlers.
  - The inline runner marks no one: it has no monitor to end a window, and its header does not move while a step runs. Its suspects run at once, as on 0.7.1.
  - A healthy step is very rarely worse off than on 0.7.1, and then it can be replayed from the dead letters. In a model of an application killed at random about every 60 s, about 3 in 1,000 healthy steps of 300 s were dead-lettered, and none of 30 s or 120 s. A step that causes its own memory shortage can be dead-lettered; `max_replacements` is the control.
  - Back up and restore `slots` together with `log/`, or delete it, which only forgets suspicions.
  - A damaged, oversized or unreadable file never fails an open. A memory engine and an engine in standby mode count no such death. Shut the engine down before the process exits.
  - A clean life longer than the application's unclean lives (a check, a migration, or the application stopping cleanly) waives the next wait, and a death on its own within a healthy suspect's window then counts. A crasher in an application that never outlives the quiet wait is not counted, as on 0.7.1.
  - Going back to 0.7.1 is safe for the data, but 0.7.1 counts process deaths that progress forgave in 0.7.3, and a compaction there makes that permanent.

- An at-most-once step could run twice when an operator replayed a dead letter of its run. A replay of a letter for another step of the run cleared every step's effect record, so a step that had started, and whose outcome was lost, ran again. A started step whose last replacement made it a poison task or met the zombie cap was dead-lettered as `StepFailed`, not `EffectUnknown`, so its letter did not say it may have run. A step fenced while its effect record was on its way to the disk still started once the record landed, after its run was dead-lettered. And a handler that panicked or returned `StepError::unknown` after its run had already been dead-lettered for another step left no mark, so a replay ran it again. Now a replay runs an at-most-once step again only when the letter names it as `EffectUnknown` or the step reported a failure itself; in each of these cases the run comes back to the dead letters as `EffectUnknown` for that step instead. The replay of another step's letter has done this since 0.5.0, when at-most-once steps came in, and 0.7.1 and 0.7.2 have all four. Letters recorded before the upgrade stay as they were: a poison-task letter of a started at-most-once step still runs it again when replayed.
- An at-most-once step could make its effect twice when an operator replayed its `EffectUnknown` letter while the attempt that started still ran: a handler taken away at its timeout keeps running, and could make the effect after the replay made it, and a remote worker could get the answer to its effect record and start its handler after the task was taken away. Now the replay is refused while the engine knows of such an attempt, and a worker checks, right before the handler, that the task was not taken away since its effect record was answered. Since 0.5.0, and 0.7.1 and 0.7.2 have it. The engine cannot know of an attempt on a remote connection that was lost, or from before a restart; the letter says so, and the step's idempotency key is what lets an outside service refuse the second request.
- The handler of an at-most-once step that hung past its timeout, in a run cancelled after the step's effect record, was never replaced: its worker stayed taken, so with one worker nothing else ran, and the `workers` health part said all was well. It is now replaced as after any other timeout. Any other step of a cancelled run still keeps its worker (see Known limits). Since 0.5.0, when at-most-once steps came in, and 0.7.1 and 0.7.2 have it.
- Two compensations of a run could run at the same time, or in the wrong order. It took three things: a run that failed for good while another of its steps was still running, a compaction while that step ran, and then the process stopping before the run ended. The compaction's snapshot did not say the step was running, so a replay of it started the compensation of an earlier step at once. At the next open that compensation ran beside the compensation of the step that had been running, or before it. A snapshot now says which steps and which compensation are running, and the next open goes on as the run would have: the compensations in the reverse of the order their steps completed in, one at a time. Since 0.4.0, when compensations came in. A directory that 0.7.2 or older compacted in that state still lacks this: 0.7.3 runs its compensations one at a time, and where the log after the snapshot does not show which one was running, their order may be wrong. Where 0.7.2 or older started two compensations of a run, as 0.7.2 can after a restart, 0.7.3 goes on with one, the first in the order, and the other waits its turn with its attempts and retry kept; nothing runs beside one that failed for good. 0.7.0, 0.7.1 and 0.7.2 read the new snapshot, and run such compensations in order, one at a time.
- A task taken away from a remote worker at its timeout, or by a fence, was asked about only once the monitor woke for something else, so its room stayed held, and the worker idle, until then. It is asked within a second.
- A dead letter could name the wrong step: the first failed step of the run by position, not the one whose failure ended the run, so an operator checked the wrong step. 0.7.1 and 0.7.2 have it. It now names the step whose failure ended the run.
- An at-most-once step could make its effect with nobody told. When its run was cancelled, or compensated for another step's failure, after the step's effect record and before its result, the run ended `Cancelled` or `Compensated` with no dead letter: a handler that succeeded after a cancel had its result dropped, and one whose outcome was lost (taken away at its timeout, `StepError::unknown`, the engine stopping) left the step not done, so its compensation never ran either. Now the step gets an `EffectUnsettled` letter (above) and the run keeps its end. Since 0.5.0, when at-most-once steps came in. Runs an older engine left that way get their letters at the first open, unless a compaction there dropped them from its history. Going back to 0.7.2 or older is safe for the data, which they read as before, without the letters. A run still compensating after a cancel, whose payment succeeded after the cancel, when an older engine opens the directory: 0.7.0, 0.7.1, 0.7.2 and 0.7.3 all take the payment as the step done and refund it once, given the output it recorded, with no letter, whether 0.7.3 compacted the directory first or not. CI checks this. A compaction there drops what 0.7.3 recorded after the run's end: back on 0.7.3 the letter says the step may have run, even if it ran, failed cleanly, or its letter was discarded, and a run past the older engine's history limits has no letter.
  - A step that succeeds while its cancelled run still compensates is compensated instead, when the pipeline compensates on cancel (`Pipeline::compensate_on_cancel`) and gives the step a compensation: the success is recorded with the step's output, the step counts as done, and its compensation runs once the compensation in flight has ended, given that output, wherever the step ran, in this process or on a remote worker. A crash at any point from the success to the compensation's end leaves one compensation recorded as done, in the next life if not before. The walk does not wait for the step: when its last compensation ends first, the run ends and the step gets the letter, so the outcome depends on which comes first. A step whose effect record was written and whose result was lost to a crash gets the letter too.
  - Nothing starts while a compensation of the run is in flight: ready, running, waiting for its retry, or failed, live, after a replay and after a compaction. A walk with no such late success runs its compensations in the same order and number as before.
  - A run already in the dead letters keeps its letter `step "pay" ran, and was not undone`: this version's replay of that run does not compensate the step, since a person may have undone it by hand. Settle such letters before going back to 0.7.2 or older: on 0.7.2 a replay of the run takes the step as done and compensates it, and a compaction on an older version can have the same effect here. If 0.7.2 began that compensation and stopped before it ended, 0.7.3 does not run it again and the letter stays: check with the payment service whether the refund was made. Let cancelled runs that still compensate end before going back to 0.7.2 or older, too: a step that succeeded while another compensation ran is compensated once there, but not after that compensation. From a 0.7.3 snapshot its compensation runs first; from a log 0.7.3 did not compact, the two run at once. A compensation an older version recorded for such a step settles it: back on 0.7.3 no letter says it was not undone.
  - Compensations run at least once: one cut by a crash runs again in the next life.
- The packaged crate, as crates.io serves it, failed 8 of its own tests with all features and 1 with default features: the package left out the files they read. It now ships the sealed envelope's golden file, the fuzz seed corpora, which are now kept in `tests/seeds`, and the HTTP tests' CA certificate. No private key ships: the HTTPS test, which needs the test server's key, skips in a packaged crate and says so. A new CI job packages the crate, unpacks it outside the checkout and runs its tests with default and all features. The 0.7.1 and 0.7.2 packages have the failures; the library itself is not affected.
- A replayed run could go straight back to the dead letters with `not run: the run went to the dead-letter queue while this step waited`, though nothing had failed. A run that fails for good can leave another of its steps waiting for a worker. The worker that took it saw that the run was dead, and recorded the step as not run a moment later. A replay in that moment made the run live again, and the record then counted as a real failure: the run went back to the dead letters, or started its compensations if a step before had one. No handler ran for the step and no effect was repeated or lost, and replaying the run again worked, unless it was compensated. It took a replay within microseconds of the worker's look, so it was likeliest for a program that replays each dead letter at once: a test that does so within 20 us saw 22,078 of 164,365 runs come back on 0.7.2, and none of 153,522 now. With a remote worker the moment was a message there and back. Since 0.3.0. Now the engine looks and records at once, under one lock, so a replay comes before both or after both. A worker of an older version on a link gets the fix with the engine; a newer worker on an older engine does not.
- A replayed run could stand still for about 10 s, or go back to the dead letters as a poison task whose worker was `lost`, though no worker was. If a run failed for good after a worker had taken another of its steps and before the step's handler started, an at-most-once step (since 0.5.0) or a step whose condition was false (since 0.4.0) stayed `Running` with nobody running it, and nothing was recorded. A replay then waited for it until the health check found it lost, 9.9 s later with the default `health_every`, and that counted against `max_replacements`: with 0, the run went back to the dead letters. An inline engine has no health check: there, when two threads called `run_until_idle` at once, the run could wait until the next open. Now such an at-most-once step is recorded as not run, and the replay runs it, and such a skipped step is recorded as skipped.
- On Windows, a power cut at the wrong moment could leave a compacted directory that didn't open; `Cargo.toml` now asks for wal-db 1.10, which fixes it.

### Changed

- The docs of `Step::compensate` say that a compensation runs with its step's retries and timeout. A compensation slower than that timeout is taken away and started again, and again: make compensations idempotent, and give the step a timeout they fit in.
- `Retry::backoff`'s docs say to use a backoff. With none, a worker that fails at once is free again at once and takes the retry, so one bad worker can spend every attempt before it is retired as misbehaving.
- The dead letter of an at-most-once step that may have run says so, and what to do: `step "pay" runs at most once and may have run: the engine stopped or its worker was replaced before its result was recorded. Its attempt may still be running and could make the effect later: once its worker has stopped, check whether it happened, then replay to run it again, or discard.` Before, it said the step had started, which is not true when the process died after the effect record reached the disk and before the handler.
- The docs of `Effect::AtMostOnce`, `DeadLetterKind::EffectUnknown` and `Ctx::idempotency_key` say that an attempt taken away can still make the effect after its letter, when the engine refuses a replay for it and when it cannot know, that a restart frees a handler that hangs for good, and that giving the outside service the step's idempotency key is what closes it.
- The docs say what happens to an at-most-once step in a run that is cancelled or compensates while its handler runs (an `EffectUnsettled` letter), and that a restored backup older than a step's effect record runs it again.
- An open applies each pipeline definition once. Since 0.7.2 it applied every definition first and then again where the log met it; a definition already known with the same bytes is now passed over the second time. That halves the work on definitions at an open with very many pipelines; the extra read of the log for them stays.
- An open that finds the file `head`, which says where a log starts, missing or unreadable, with the start of the log gone, says so in plain words, that nothing was changed, and to restore that file or the directory from a backup without deleting the log's files. It is still `OpenError::Corrupt`; only the text is new.
- The poison rule's docs say that an application that dies by itself at every start can get a healthy step dead-lettered, and that a replay after the repair brings it back.
- A dead letter names, beside the step it is for, each other at-most-once step of its run whose effect is unsettled: `step "pay" runs at most once and is still running: its effect may still happen`, `... and may have run`, `step "pay" ran, and was not undone, after its run was cancelled` for one that succeeded once its run was in the dead letters, or, in a cancelled run whose compensation failed, `step "pay" succeeded after its run was cancelled, and its compensation has not run: a replay runs it`, read from the order the steps completed in, so a clock set back hides none. Before, a discard dropped them unread. A payment made after a cancel now stays known through a failed compensation and its replay, and a compaction keeps it.
- The dead letter of a poison task that timed out gives the step's timeout: `(timed out, timed out, with a timeout of 30 s)`. The docs of `Policy::timeout` say that a step's timeout counts its own writes to the disk (the wait for what it rests on, an at-most-once step's effect record, its checkpoints), and must be longer than those take on that disk.
- `EmitError::Ledger`, `DefineError::Ledger`, `CancelError::Ledger` and `DeadLetterError::Ledger` say that the request "may not have been recorded" instead of "could not be recorded", and `CtxError::Ledger` says the same of a checkpoint or sub-task. A write cut off by a failing or closing ledger, such as a replay or discard made as the engine shuts down, can still be on the disk at the next open.

### Known limits

- **A link with large traffic in both directions can stand still.** When a connected engine emits large events and serves handlers that get large tasks at the same time, both ends can wait for the other to read. The link then stands still until the engine cuts it, after about 5 s, and it can happen again on the next one. In a test with 8 threads that emit 1 MiB events and handlers that take 1 MiB tasks, most emits got no answer in time. An emit without an answer may have been recorded, so sending it again without a key can start its run twice: give each such emit a key (`emit_with(..).key(..)`) and send it again with the same one. A `shutdown` of the connected engine, or dropping it, can then take longer than its deadline: it ends once the engine at the other end cuts the link. To avoid the standstill, emit from one connected engine and serve handlers from another, and do not let handlers that get large tasks send large follow-up events, checkpoints or sub-task outputs: keep large data in a store and send its key. Since 0.6.0.
- **A watch callback must not start or stop a watch, hold the last handle on the engine, or block.** The engine calls it while it holds its list of watches. A callback that starts or stops a watch, its own included, waits for itself and gets no more events, and `shutdown` then never returns. `shutdown` waits for a callback that blocks, whatever its deadline. A callback that holds the last `Arc<Engine>` can hang the thread that stops the watch. Send the event to a channel and act on it in a thread of your own. Since 0.3.0.
- **A handler that hangs past its timeout keeps its worker when its run is in the dead letters, discarded or cancelled.** The engine takes a hanging handler away at its step's timeout and starts another worker, but not in three cases. Another step of the run failed for good, and the run is in the dead letters. Its letter was discarded while the handler ran. Or the run was cancelled, with or without compensations; only an at-most-once step whose effect record was written is still taken away then (0.7.3). If such a handler never returns, its worker stays busy until a restart, so each such case costs one worker. Health does not show it. `Monitor::tasks` does: with `TaskFilter::new().older_than(..)` it gives the run, the step and the worker, and `Monitor::run` says how that run stands, unless its letter was discarded. The worker is free again as soon as the handler returns, so give each call a handler makes a time limit of its own. Older versions have this too.
- **The letter of such a run does not notice that a remote worker is gone.** If the worker running an at-most-once step of a run already in the dead letters is lost, the letter goes on saying `step "pay" runs at most once and is still running: its effect may still happen` until the next start, which then says that it may have run. If you replay the run and cancel it before that, no `EffectUnsettled` letter comes until the next start; `RunDetail::unsettled` names the step. Check whether the effect happened before you replay or discard the letter. 0.7.2 and older name the step in neither place.
- **A replayed run can stand still after a remote worker was lost.** If the remote worker running a step is lost while the step's run is in the dead letters, and you replay the run after that worker's lease has ended, the step stays `Running` with nobody running it, and the run waits for as long as nothing else happens in the engine. Any new event, or a restart, gets it going: with the default `health_every`, about 5 s after the event. An at-most-once step whose effect had started then goes to the dead letters as `EffectUnknown`.

## [0.7.2] - 2026-12-29

### Fixed

- A directory compacted while other threads emitted could fail to open with an error like `the ledger has a damaged record at byte 0 with intact records after it (a run names a pipeline version the ledger does not define); it was not opened and nothing was cut`. Nothing in the directory is lost or damaged, so do not delete it: 0.7.2 opens it, with every event and run it holds. A run started just as a compaction began could be written ahead of the definition of its pipeline version that the compaction restated, and the compaction then cut the older definition away. An open now reads every definition before the runs, and a compaction writes the definitions in the record that begins it, so no run comes between them. The more threads emit during a compaction, the likelier it was; a later compaction healed the log, so what counted was the last one before the engine stopped, whether by a shutdown, a crash or a takeover. Plain engines from 0.2.0 on and standby engines from 0.6.0 on have it: with eight threads emitting and `compact_after` at 16 KiB, every version from 0.2.0 to 0.7.1 refused most such directories, and with every engine default and 20 kB events 0.7.1 refused 3 of 3, and one try on each older version refused on all but 0.5.0. In standby mode nearly every directory compacted under emits refused to open, and a standby takeover is exactly when the directory needs to open. A plain engine with small events and the default history keeps most of its log as kept runs and puts compaction off; that is no protection, since with larger events the defaults fail too. Only 0.7.1 is on crates.io; earlier versions are release tags.

## [0.7.1] - 2026-12-24

Delays and retries wait differently from 0.7.0. They wait on the monotonic clock plus any suspend the system shows, not on the wall clock (D-083, D-084):
- A wall clock set back or forward no longer moves them.
- After a suspend, one whose time has passed ends within a second of waking on Linux, Android and Windows.
- On macOS, the wait stands still while the machine sleeps. In 0.7.0 it ended on waking there.
- Cron triggers and `wait_cron` still follow the wall clock.

### Fixed

- A step whose at-most-once mark, checkpoint or sub-task took longer than its heartbeat window to become durable is no longer judged frozen. Each waits until its record is durable, and nothing renewed the task meanwhile, so a slow disk's flush or a busy engine had the task replaced, or dead-lettered with no replacements left, and a remote worker fenced its own task. While the engine holds a request about a task, the task's heartbeat window now stands still on both sides, and runs again in full from the answer (D-087). A request holds only the task it names, from its arrival, including while it waits for a link thread when its worker registers another handler. On the worker only an answer renews the task, an error answer included, so a worker cut off from its engine still stops its task. Timeouts and stall timeouts keep counting.
- `Cargo.toml` asks for wal-db 1.9, the first version with what the ledger's store implements. 0.6.0 and 0.7.0 asked for 1.8 and do not build with it: a lockfile that had resolved wal-db 1.8 failed to compile. A CI job now builds and tests with the lowest version of each direct dependency that `Cargo.toml` allows.
- A remote worker that sends a finished sub-task again after the ledger failed to sync it is no longer told it was recorded. The engine answered from memory, which runs ahead of the disk, so a crash could lose a sub-task the worker had been told was durable. It now waits until everything before the answer is durable, and fails if a sync failed.
- A worker abandoned by the monitor whose handler returned just before the mark leaves at once. It used to wait on the queue until the next task came, counted as an abandoned worker still running, in health and against the zombie cap (#59).
- A remote step whose attempt was judged frozen is no longer replaced over and over until it is dead-lettered as a poison task. The engine freed the attempt's room on its connection at once, though the worker's thread still ran the old handler; the replacement, sent to the same worker, waited behind it without a heartbeat, its lease lapsed, the probe found it not running, and it was judged `Lost` and sent there again. A task taken away now keeps its room until the worker's answer to a probe no longer lists it. The connection is asked within a second, and every second until then, so a handler that returns gives its room back within about a second. After a reconnect or an engine restart, a task the worker's answer lists from before holds its room too. A new serving connection is asked what its worker still runs before it is given any task, so a task is no longer sent to wait behind a handler from before a reconnect or restart. A remote task judged lost, dead or timed out whose worker never asked to hold it, and so never ran its handler, is sent again and no longer counts against the poison limit (`max_replacements`): a link that kept dropping could put a run in the dead letters. The connection that dropped it gets no task for a second, so the next copy goes elsewhere first without idling a worker that has free rooms. A step taken back this way more than 4 times in a row counts again, so a payload that ends its worker before the worker asks still reaches the dead letters; any task of the step its worker asks to hold starts the count over, and a run that ends drops its counts. A probe that goes unanswered judges a lapsed lease's worker dead even when the lease waited behind a question about tasks taken away; a worker asked only about such tasks is judged dead once it has answered nothing for a whole heartbeat window. A handler that never returns holds its room until its worker is restarted: the new `remote rooms` health part turns `Slow` and names the worker while tasks wait behind a handler that an answer showed still running, and those tasks count in the snapshot's `queued`.
- `run_until_idle` returns only when no timer is due. A timer that fired could ready a timer step that was due at once, such as a zero delay after another delay, and the call returned with it still waiting.
- A delay or retry whose time passed while the machine was suspended ends within a second of waking on Linux, Android and Windows (D-084). On Linux the timer thread's sleep stood still through the suspend, so the wait usually ran again for its full remaining time. The suspend is read from `/proc/uptime`, with separate counts for beginning a wait and for checking it, so neither a thread held up between the two reads nor the clocks' steps can make a wait end early; with nothing suspended a wait is at most 3 ms longer. An uptime that is missing or odd counts nothing until the engine restarts.
- On Windows, a machine waking from sleep no longer judges every running task frozen or timed out, lets every remote lease lapse, or has the watchdog restart the monitor (D-085). Windows' monotonic clock runs on through sleep and hibernation, and judgments were made on it. They are now made on a clock that leaves out any stretch in which the whole engine stood still. Delays and retries still count the sleep. A stretch no longer than twice the health period and a second (11 s by default) is not left out, so a shorter sleep still counts. A process paused or starved for longer has that stretch left out too, on every system. The watchdog judges the monitor on the monotonic clock as well, so a monitor that hangs while no handler beats is still restarted when the engine is read less often than that stretch.
- A delay or retry never ends before its length. Clocks are read in whole milliseconds, and a wait begun late in one could end up to a millisecond early.
- A wall clock set back or forward while the engine runs no longer moves delays and retries (D-083). The timer thread slept on the wall clock: set back an hour, every armed delay and retry waited an hour more; set forward, they fired early. They now wait on the monotonic clock, and their recorded deadlines are unchanged. Cron triggers and cron waits follow the wall clock, and a clock set forward past a tick is seen within a second.

## [0.7.0] - 2026-12-23

### Added

- The measuring method in the repository: `benches/ab/ab.sh OLD NEW` and its analysis program in `benches/ab/` (D-079). The two bench builds alternate in one job, pinned, for 9 rounds with the order turning each round, over three repeats. A repeat whose baseline drifts is void and runs again. A round on a slowed disk runs again and replaces the slow run, and when more than half are slow the result does not count. A run that crashes, or passes `MEMCAP_GB`, makes the result not count. Raw logs of every published figure go in `benches/results/`, with a README naming the builds, the machine, the cores and the flush.
- Bench cases: B-4 one run at a time, B-5 durable completions with the queue full, R-1 replay at a million entries and the first task after it, I-1 an idle engine's wake-ups (Linux), and M-1 and A-1 in `benches/memory.rs`, bytes per run in flight and allocations per emit. M-1 and A-1 count with an allocator that lives in the bench; the library still forbids unsafe code. B-1 and B-8 print the device's flush beside their figures. Every case runs for `EVENTS_IO_BENCH_SECS` (10 s) after `EVENTS_IO_BENCH_WARMUP_SECS` (2 s).

### Changed

- A durable wait parks under its ticket, and a record unparks only the waiters it made durable, each woken waiter unparking two more (D-080). Every record used to wake every waiter. Entries are encoded outside the ledger lock.
- Submitted entries go to stripes, one per core up to 64, each under its own lock on its own cache line (D-081). The committer takes every entry up to one counter's value from the stripes marked and writes them in that order, so the log keeps one order and the durable mark is unchanged. Eight emitters no longer run slower than one.
- After a long write the committer waits for the threads it released to emit again, so their entries share the next record (D-080, D-082). It counts threads, not entries, so workers' completions that nobody waits on no longer end the wait early. A thread released alone causes no wait, and a memory ledger never reaches the count.
- A durable 3-step run on its own takes about 6 flushes, where it took 5: the same seven ledger submissions, with the first step's start written at once instead of with its completion. Timed on a Linux runner, the run's end is durable as soon as before (p50 -0.4%, p99 +0.7%). It takes the ledger's lock 16 times, where it took 510 to 643.
- Completion of a step on a memory engine costs 1.7% more than before these fixes (B-4 inline, one core, function-aligned builds, 27 of 27 rounds). 0.8.0 is to win it back.

### Fixed

- A memory engine's memory no longer grows with every event (0.6.0 and earlier have this). Its log was wal-db's `MemStore`, which cannot drop a prefix, so compaction freed nothing: two million finished one-step runs held 838 MB. A memory engine now uses a log that frees what compaction cuts, and the same two million runs hold 5 to 7 MB. `Builder::ledger_store` documents that a store that cannot drop a prefix keeps every record.
- An emit whose event was already durable could return `LedgerError::Failed` or `Closed` when the ledger ended in the same moment, so a caller that retried without a dedupe key stored the event twice. A wait now reads the durable mark again after it sees the end. The loom model of a park that returns early no longer yields, which had hidden this, and a new model and a real-thread test cover it. 0.6.0 does not have this.
- Emits that start no run now lead to compaction too, in memory and on disk (0.6.0 and earlier have this). Compaction was considered only when a run finished or was cancelled, so an engine whose emits matched no pipeline grew its ledger for as long as they came: on disk, more space and a longer replay at every open. The ledger's committer now signals when the log outgrows the compaction size, whatever wrote to it. And a compaction put off because the ledger was mostly live runs is considered again once half of them have ended: an engine whose emitters ran ahead of its workers kept a ledger twice its busiest moment, 40 MB after 200,000 runs had finished.
- The ledger's limit on entries waiting for its committer, 64 MiB, bounds the total again. Since entries went to stripes, each stripe's share was raised to the largest record, 32 MiB, so about 1 GiB could wait on a 32-thread machine before an emit waited for room, for example while a disk stalled. Each stripe now takes its share of the limit and may go over it by one entry. 0.6.0 does not have this.
- An emit from a thread-local's destructor, as a per-thread buffer sends what it held when its thread ends, no longer aborts the process. The ledger encoded into a thread-local buffer that is already gone at that point; such an emit now uses a buffer of its own. 0.6.0 does not have this.
- After a long write the committer waits for the threads it released to emit again, and that wait now ends within 1 ms however long the write took; after a disk stall of seconds it could hold ready events back for an eighth as long again. It times the write alone, without a head cut or owner check after it.
- A reopened directory compacts from what its log holds. The ledger opened with its head at 0, while its end counts every byte ever written, so after a restart the log's size read as its whole lifetime and had to double before the next compaction. An engine restarted more often than that never compacted again, and its disk use and replay time grew with every event. The monitor's ledger size read the same way until the first cut. The head is now the position of the first record the log holds. 0.6.0 and earlier have this.
- One application thread emitting to a matched pipeline on a durable engine no longer makes the committer wait after its records. The engine's acknowledger was counted among the threads a record released, so a lone emitter was two. The follow-ups a step sends and the runs a cron pipeline starts are not counted either: the acknowledger and the timer thread send them, not a caller.
- An event already synced to disk is no longer reported `LedgerError::Failed` when the ledger fails right after it in the same pass: a snapshot or head cut written after the batch, or a later record of a batch too large for one. Its emitter is told it is durable before the ledger ends, so a retry does not write it twice. In standby mode only once the directory is confirmed still the engine's. 0.6.0 and earlier have this.
- A custom `ledger_store` that panics on the ledger's thread no longer leaves every emit waiting for good: the ledger fails as the thread unwinds, and a standby engine runs its failure hook as for any other failure.

## [0.6.0] - 2026-12-21

### Added

- Feature `remote`: remote mode. Its wire format is `EIO/1`: capped length-prefixed frames, the hello read before authentication, and one message for each call between the engine and a remote emitter or worker. Every count and length is checked before anything is allocated, and two new fuzz targets, `wire_decode` and `hello`, cover it (D-067).
- Remote mode's secure channel, keys and door (D-068):
  - Links authenticate with crypt-io's X25519 and pre-shared-key handshake, which gives forward secrecy. Frames are sealed with AES-256-GCM-SIV under per-direction counter nonces, so a replayed, reordered or moved frame does not open.
  - New public types: `PeerKey`, `RemoteKey` and `Rights`. Every message from a link is checked against its key's rights.
  - The door is bouncer-io as net-io's gate. A failed handshake, a frame that does not open or a message beyond a key's rights counts as a strike against the source, and repeated strikes ban it.
  - Every refusal is a `SecuritySignal` and a `MonitorEvent::LinkRefusal`.
  - `remote` adds net-io and bouncer-io (and through them better-bucket, clock-lib and rate-net), all first party.
  - Benchmark R-6 compares the frame cipher with ChaCha20-Poly1305: AES-256-GCM-SIV is 2.3 times faster at 256 bytes and 7% faster at 4 KiB, and 9% slower at 64 KiB.
- An engine that listens for remote emitters (D-069):
  - `Builder::listen`, `peer_key`, `remote_define` and `remote_resend_window`, and `Engine::listening`. An engine that listens needs a `security_sink`.
  - Remote emits and pipeline definitions, each answered only once durable. Errors keep their kind across the link, and a request beyond its key's rights is refused without closing the connection.
  - A remote define is a `remote.define` security signal and a `MonitorEvent::RemoteDefine` naming its key, and the ledger records which key made each new version. `remote_define(false)` turns remote defines off.
  - A connection that does not finish its hello in 10 seconds is reported as `remote.hello.slow`. A connection may have 1,024 requests in flight.
  - A remote emitter's resends after a lost connection are answered as duplicates, with or without an application key.
  - The remote crash suite, remote emits with network faults in the model test, attack tests, and a loom model of the reply queue.
  - Benchmarks R-2 and R-5 over loopback: a remote emit's round trip takes 36.5 us against 1.1 us for a local one, and a new link with one emit 574 us. Single-node speed is unchanged against 0.5.0.

- The engine's state and operations over a link (D-070):
  - A link may query the engine (a snapshot, a run, the tasks, the dead letters) and watch its monitor events with the `MONITOR` right, and cancel, replay or discard runs with `OPERATE`.
  - A connection's watch drops events it has no room for (more than 4,096 or 8 MiB unsent), and says how many in a `Dropped` event, so a slow link never holds up the engine.
  - An operation resent after a lost connection is done once, and every copy gets the first one's answer.
  - Errors keep their fields across a link. `EmitError`, `DefineError`, `CancelError` and `DeadLetterError` have three new variants for remote mode: `Unavailable`, `NotAllowed` and `Remote`.
  - The remote crash suite and the model test drive cancel, replay and discard over cut links; a loom model covers the event queue.
- The connected engine (D-071), public from D-073: `Builder::connect(addrs, key)` and `Builder::remote_timeout`. A local application goes remote by changing that one builder line:
  - The same `Engine` and `Monitor`, with every call going over a link to the engine that owns the ledger: emits, pipelines, the monitor, cancels and dead letters.
  - Loading a pipeline file over a link defines none of its pipelines when one is refused, as a local load does. The engine checks each one first with a new `Check` request, which records nothing.
  - Calls that belong to the owner fail with a new `NotOwner` variant: `DefineError::NotOwner` for `condition` and `unseal`, and `RunError::NotOwner` for `run_until_idle`. (`on` and `handler` serve remote workers, below.)
  - A connected process keeps one watch on its link however many it has, modeled under loom. After a lost link, the link is reported back up (`Health::Ok`) only once the engine has answered the watch on the new connection, so an event right after it is not missed; a watch the engine refuses then is reported `Down`.
  - A monitor call with no answer from the engine fails with the new `MonitorError` (see Changed).
- Remote workers, the task exchange (D-072):
  - A connected engine's `handler` and `on` serve the handler to the engine. Its steps run in the connected process, up to its `workers` count at once, and the engine records their results, checkpoints and sub-tasks.
  - A handler the engine registered itself runs on its own workers. Otherwise its tasks go to the connections serving it, to the one with the most room; a step whose handler nobody serves waits for one.
  - Each task carries a fresh random secret. A message without it is refused and reported as a new `remote.task.forged` security signal naming the key.
  - A remote task the engine stops hearing from is judged lost and sent again, and a worker that cannot reach the engine fences its task itself. A result is answered once durable, as recorded, already recorded (a resend) or refused (a fenced attempt), and the worker resends it until it has an answer. An at-most-once handler runs only after its start is recorded.
  - Worker tests over TCP and the simulated network (cuts at every frame, a split, engine restarts), a remote-worker crash workload, remote workers in the model test, loom models of the task queue, and benchmark R-3: over loopback, a one-step run on a remote worker takes 125 us against 36 us on a local worker, and 8 remote workers finish a run every 42 us against 5.1 us locally. Single-node speed is unchanged against main (B-3 and B-4 within 3% on aligned builds, the emit path's code identical).

- Remote workers, judged as local ones are (D-073):
  - A remote task the engine stops hearing from is probed: the engine asks its connection which tasks the worker runs. One it runs is `Frozen`, one it does not is `Lost`, and no answer within `Builder::probe_timeout` (default 2 s), or no connection to ask, is `Dead`, which closes the connection. Heartbeats whose `Ctx::progress` stops moving are `Stalled`. Each verdict sends the step again.
  - Every task taken away is sent a `Cancel`, as is every task of a run that `Engine::cancel` ends; the worker fences a running task and drops a queued one.
  - A connection with a frozen or stalled task gets no tasks for a heartbeat timeout. One whose failed attempts keep succeeding on other workers is quarantined for `Builder::quarantine_for` (default 10 minutes). Both `Dead` and quarantine are reported as `WorkerRetired`; a remote worker's id has the top bit set.
  - The door admits 256 connections per address at once and 50 new ones per second (bursts of 256), up from bouncer-io's 64 and 20, so a fleet of workers on one host reconnects at once; `Builder::door_budget` changes it.
  - Tests over TCP for each verdict, Cancel and quarantine; probes in the model test (every answer, and none) and in the remote-worker crash workload; a loom model of a cancel racing a task's start.

- The supervisor for worker processes (D-075):
  - `Supervisor::new(program).args(..).instances(n).start(&engine)` starts worker processes, restarts each that exits (after a pause that doubles from 100 ms to 30 s while it keeps exiting soon after starting), and kills each whose connection the engine retires as `Dead` or `Misbehaving`. `Supervising::instances` reports each one's process, starts, exits and kills, and `stop` (or dropping it) kills them all.
  - Each child gets `EVENTS_IO_INSTANCE`, which a connected engine sends with what it serves. The engine reports it in the new `MonitorEvent::RemoteWorkerJoined` (with `RemoteWorkerLeft`) and in `Snapshot::remote_workers`, which lists each serving connection with its key, instance, handlers, capacity, tasks held and whether it is suspect or quarantined. A supervisor kills only its own children, and only the generation that opened the retired connection.
  - Tests with real child processes (restarts, a quarantined instance killed and started again, stop, a missing program), and a property test of the supervisor's decisions against a model.

- The standby engine (D-076):
  - `Builder::standby(true)` with `dir`: `build` waits for the directory's lock, then takes the directory over with a new term, which fences an engine still writing it after losing its lock (paused, or cut off from the lock). The fenced engine acknowledges nothing more: after every durable write its ledger reads the term back, and a newer one fails it closed (health `Down`, the reason in its detail). A fenced engine that listens stops listening, so links move on to the next address, the new owner's.
  - Each term writes a log directory of its own (`log-<term>`), and the new owner replays each older one only up to the length it measured after its term was on the disk, so nothing the old engine writes later is read. A takeover asks for a compaction at once, which drops the older logs. A 0.5.0 directory is taken over as it is; a directory opened in standby mode is refused by an engine without it.
  - The cost, in standby mode only, is one open and read of the owner file per group commit. B-16 on Windows with an NVMe disk: a single emitter's durable acknowledgement goes from 414 to 542 us at the median, and 64 emitters from 85,500 to 72,300 events/s.
  - Crash-suite tests freeze the old engine across a takeover (before a write, after a durable write, and before a head cut) with a power cut at every step of both engines; the same pauses on real directories; the builder through takeovers, a compaction, the lock wait and a fenced listener.

- Process suites: real worker and engine processes over TCP. Worker processes under the supervisor are killed in the middle of steps, from inside and from outside, and no run is lost, no at-most-once step runs twice, and the record is the same after a restart. A worker process is stopped whole (`SIGSTOP`, Unix) and judged dead, and its late result is refused. A worker process is cut off by a partition that forwards nothing, and it fences its own attempt while the step is recorded once. A standby takes over from an owner process killed while a client emits, and every emit the client saw acknowledged is in the new owner's record.
- `docs/SECURITY.md`: the threat table, each row with its defence, its cost and the tests that attack it; the security signals; what events-io does not cover; and a hardening checklist.

### Not in this release

- Routes are replaced by `connect`: a handler runs wherever a connected process registers it (D-077). The same-host link and TLS under the link are planned for 0.8.0. The public `Transport` and `Runner` seams come with the task-io runner (D-074, D-077).

### Changed

- **Breaking:** `Monitor::snapshot`, `Monitor::run`, `Monitor::tasks` and `DeadLetters::list` return `Result<_, MonitorError>` (D-071). A connected engine asks another process, which may not answer or may refuse, and an empty list must not stand for "unreachable". A local engine always answers `Ok`. `MonitorError` is `#[non_exhaustive]`: `Unavailable { after }`, `NotAllowed { reason }` (also a security signal at the engine), `ShuttingDown` and `Remote { code, reason }`. To migrate, add `?` (or handle the error):

  ```rust
  // 0.5
  let snap = engine.monitor().snapshot();
  // 0.6
  let snap = engine.monitor().snapshot()?;
  ```

- A pipeline file's `[node] mode` is `"single"`, `"engine"` or `"connect"`, and is checked against how the loading engine was built: a mismatch is refused at the `mode` key, naming the fix. `mode = "remote"` and any `[service."NAME"]` table are refused, with what to write instead (D-077).
- The ledger's record format is 2, for the entry that says which key defined a pipeline. Records in format 1 still read (D-069).
- Defining a pipeline again while its first definition waits on a sync now waits for that sync too, so a repeat after a failed sync fails as the first did.
- Cancelling a run that is already ending now waits until what ended it is durable, so a cancel repeated after a failed sync fails as the first did (D-070).
- `SecuritySignal::run` is now `Option<RunId>`, `None` for a refused link, and the signal has two new fields, `key_id` and `key_name`. `SecuritySink`, `SecuritySignal` and `SecurityLog` are exported with feature `remote` as well as `http` (D-068).
- Workers and emits reach the engine core through one internal link, the calls remote mode carries over the network (0.6.0, D-066). Nothing an application sees changes, and single-node speed is unchanged: B-3 and B-4 are within 2.1% of 0.5.0 in fat-LTO release builds, with default features and with `remote` (measured alternately and pinned; figures in the release notes).
- With feature `remote`, each emit checks whether the engine is local or connected, about one branch per event. B-4's emit time is 1.4% higher in that build than in 0.5.0.

### Fixed

- A worker thread that ended while the monitor was judging the workers (its panic still unwinding when it was looked at) was retired as crashed, but its task was left without a verdict, and a later health check judged it `Lost`. The task ran again either way; its verdict and stuck-task record said lost instead of crashed. The monitor now fences the task an ended worker still holds, as `Crashed`, when it drops the worker.

## [0.5.0] - 2026-12-19

### Added

- Effect policies (FR-27). `Step::effect(Effect::AtMostOnce)` records that a step's effect started, durably, before its handler runs; if its result is never recorded (a restart, a replaced worker), or the handler panics or returns the new `StepError::unknown`, the step is not run again and the run goes to the dead-letter queue as `EffectUnknown` for an operator to settle. `Effect::AtLeastOnce` stays the default. Pipeline files take `effect = "at_most_once"`.
- `DeadLetter::kind` says why a run is in the dead-letter queue: `StepFailed`, `CompensationFailed` or `EffectUnknown`.
- Spec format 4 records each step's effect policy; specs recorded by 0.2.0 to 0.4.x decode as at least once.
- A seed corpus for the `spec_decode` fuzz target, in every spec format.
- Database writes (FR-30). `Step::db_write(name)` applies the `Write` its input holds through the engine's `Database` (`Builder::database`), with the step's idempotency key; the output is `new` or `already`. `MemoryDatabase` is a key-honouring reference. `DbError` retries, fails, or is an unknown outcome. Pipeline files take `kind = "db_write"`. A built-in step whose seam is not configured is refused at definition (`DefineError::NotConfigured`).
- A `db_write_value` fuzz target for the `Write` decoder.
- Notifications (FR-29). `Step::notify(name)` sends the `Notification` its input holds: to the engine's `Notifier` (`Builder::notifier`) with the step's idempotency key, or as an event on a topic through the step's outbox (`Builder::notify_topic`), exactly once. `NotifyError` retries, fails, or is an unknown outcome. Pipeline files take `kind = "notify"`. A `notification_value` fuzz target covers the decoder.
- `OpenError::InvalidConfig` for a builder setting that is not valid.
- Email (FR-28), feature `email`. `Step::email(name)` sends the `Email` its input holds through the engine's SMTP server (`Builder::smtp`, on smtp-net 0.9 and tls-net 0.13 with aws-lc). Its `Message-ID` is keyed BLAKE3 under the application's wire key (`Builder::wire_key`) over the idempotency key and the domain, so retries carry the same one and the raw key never goes out (D-058). A lost reply after the data is an unknown outcome: at least once resends, at most once dead-letters. Pipeline files take `kind = "email"`. An `email_value` fuzz target covers the decoder.
- Feature `prebuilt-nasm`: aws-lc's prebuilt objects, so a Windows build needs no NASM.
- HTTP (FR-31), feature `http` for sending. `Step::http(name, Http::post(url).header(..))` sends the request its definition holds, with the input as its body, over http-net 0.10 and tls-net 0.13. Every request carries an `Idempotency-Key` derived under the wire key from the idempotency key and the host (D-058). A 2xx completes the step with the body as output (capped); 408, 425, 429 and 503 retry, honouring `Retry-After`; another 5xx or a lost reply is an unknown outcome; redirects are not followed (D-059). Pipeline files take `kind = "http"` with `method`, `url` and `headers`. Spec format 4 stores the request.
- `HttpConfig`: the destination check, a total timeout per request (30 s by default), the response cap, private trust anchors and per-host credentials, which never go in a definition and only over `https` (D-061). Proxy variables are never read.
- The destination check (D-060): `EgressPolicy` and its default `StandardEgress`, which allows ports 80 and 443 and refuses loopback, private, link-local, CGNAT, documentation, benchmarking, multicast and reserved ranges, and the IPv6 forms that embed an IPv4 address in them (mapped, compatible, NAT64, 6to4, Teredo). The host is resolved once and the connection goes to the address the policy chose.
- Security events: a refused destination goes to the application's `SecuritySink` as a `SecuritySignal` and to the monitor as `MonitorEvent::SecurityRefusal`. `SecurityLog` is a bounded sink. An HTTP step needs a sink to be defined.
- `DefineError::InvalidHttp` for a request that is not valid.
- `http_url` and `http_response` fuzz targets, and a `spec_decode` seed with an HTTP step.
- Sealing at rest (6.14), feature `seal`. `Pipeline::sealed(true)` (or `sealed = true` in a file) encrypts the pipeline's data in the ledger with AES-256-GCM-SIV from crypt-io: event payloads, header values and dedupe keys, step outputs, checkpoints, sub-task outputs and outbox items, and the follow-ups of a sealed run (D-062). Keys come from `Builder::seal_key(id, key)`: the highest id seals, every one opens, and a compaction restates everything under the newest, so an old key can then go. A versioned envelope binds each field to where it sits (D-063); `tests/fixtures/sealed-v1.bin` pins the format.
- `Engine::unseal` redefines a sealed pipeline unsealed and compacts; `Engine::pipeline` and pipeline files refuse to (D-064). A sealed pipeline with no key is refused at definition.
- `DefineError::Sealing`, `OpenError::UnknownSealKey`, and `SEAL_KEY_LEN`.
- A `sealed_envelope` fuzz target, sealing in the crash suite and the model test, and benchmark B-14.
- Per-tenant quotas (T-13). `Builder::tenant_quota(n)` bounds the runs each tenant (the `tenant` header) may have in flight, and `tenant_quota_for(name, n)` sets one tenant's own limit. Events without a tenant header share the `NO_TENANT` bucket. An emit over its tenant's limit fails with `EmitError::TenantBusy` and records nothing; follow-ups, cron ticks and replays are counted but never refused. Counts are rebuilt on open (D-065). Benchmark B-15.

## [0.4.1] - 2026-12-18

### Fixed

- Step completion was about 14% slower than in 0.3.0, and replay 2 to
  5%, measured alternately on one pinned core. 0.4.0 added two fields to
  every run, a list that allocated on each run's first completion and the
  state of a compensating run, and a second timer lock for each task the
  inline runner ran. The completion order is now a number on each step,
  the compensating state is boxed (a run is 120 bytes, from 168), and the
  inline runner takes due retries and cron ticks under one lock.
  Completion is within 3% of 0.3.0 and replay matches it. Nothing written
  to the ledger changed.

## [0.4.0] - 2026-12-17

### Added

- Pipeline files: `Engine::load(path)` and `Engine::load_str(text)` read a
  strict subset of TOML into the same pipelines the builder makes. Every
  error names its line and column; a file with one mistake defines nothing.
  Format reference in `docs/PIPELINE-FILES.md`. Fuzz target `pipeline_file`.
- Conditions: `Step::when` with `Condition::header`, `Condition::output`
  (`equals`, `not_equals`, `exists`) or `Condition::named`, a predicate
  registered with `Engine::condition`. A false condition skips the step,
  and a skipped step satisfies the steps after it.
- Sagas: `Step::compensate(handler)`. When a step fails for good, the run's
  completed steps are compensated one at a time, the last one first, each
  with the step's output and idempotency key. The run ends `Compensated`, or
  in the dead-letter queue as `CompensationFailed`, where a replay runs the
  compensations that are left.
- `Engine::cancel(run)`, and `Pipeline::compensate_on_cancel`. A cancelled
  run starts no more steps and the results of steps in flight are refused.
- `RunStatus::Compensating`, `Compensated` and `Cancelled`;
  `MonitorEvent::Compensating` and `StepCompensated`;
  `StepDetail::compensation`.
- Timers: `Step::delay(name, d)` waits up to 365 days and
  `Step::wait_cron(name, expr)` waits for the next tick of a cron
  expression, each on a durable timer that keeps its deadline across
  restarts and compactions.
- Cron triggers: `Pipeline::cron(expr)` (five fields, UTC) and
  `Pipeline::catch_up(CatchUp::One | CatchUp::None)`. Each tick is recorded
  with the run it starts, so a restart never runs a tick twice. Fuzz target
  `cron`.
- Pipeline file keys `cron` and `catch_up` (pipelines), `delay` and
  `wait_cron` (steps).

### Fixed

- A monitor snapshot taken while a task was being fenced could show its run
  dead-lettered, or the fence recorded, without the stuck task in
  `Snapshot::stuck`. The stuck task is now recorded under the same lock as
  the fence.
- A ledger crash test could fail when the number of syncs in its workload
  varied by one with thread timing.

## [0.3.0] - 2026-12-15

### Added

- The task monitor. One thread watches every worker's lease slot and sleeps
  until the earliest deadline of the tasks in hand. Verdicts: `TimedOut`
  (past the step's timeout), `Frozen` (no heartbeat), `Stalled` (progress
  stopped moving), `Crashed` (the worker thread ended holding the task),
  `Lost` (no worker holds a running step) and `Misbehaving` (a worker whose
  failures succeed elsewhere). A verdict fences the task, abandons and
  replaces a worker still inside its handler, and dispatches the step
  again, resuming from its last checkpoint with its sub-tasks kept. A
  replacement is not a retry attempt.
- Poison tasks: past `max_replacements` verdicts in one attempt series the
  run goes to the dead-letter queue with every verdict. A zombie cap bounds
  abandoned threads.
- `Ctx::heartbeat`, `progress`, `checkpoint`, `resume`, `subtask`,
  `is_fenced`. Checkpoints and sub-task results are durable before the call
  returns, and survive retries, replacements, compaction and restarts.
- Step timeouts and monitor settings in `Policy` and `Step` (`timeout`,
  `heartbeat_timeout`, `stall_timeout`, `max_replacements`), resolved per
  setting at engine, pipeline and step level.
- `Builder`: `step_timeout`, `heartbeat_timeout`, `stall_timeout`,
  `max_replacements`, `health_every`, `zombie_cap`, `retention`, `history`.
- Component health (ledger, workers, acknowledger, monitor), checked while
  work is in flight, and a watchdog that restarts a monitor thread that
  ended or stopped.
- `Engine::monitor()` and `Monitor`: `snapshot` (runs by pipeline, live
  tasks, stuck tasks, workers, retired workers, ledger, health, per-step
  latency), `run` (a run's attempts, failures, verdicts, checkpoint and
  sub-tasks), `tasks` with `TaskFilter`, and `watch`, which pushes
  `MonitorEvent`s to a closure or a channel as they happen.
  `Snapshot::write_json` with no dependency.
- Run history: completed runs are kept, without their payloads, for
  `retention` and up to `history` runs, across compaction and restarts.
- `ShutdownReport::abandoned_workers`; `CtxError::Fenced` and
  `CtxError::Ledger`; `Verdict` is public; limits `MAX_CHECKPOINT`,
  `MAX_SUBTASKS`, `MAX_SUBTASK_BYTES`, `MAX_REPLACEMENTS`.
- Tests: fault tests that produce every verdict; the crash suite now covers
  sub-tasks and checkpoints; the model test now fences tasks and checks that
  no sub-task runs twice and every attempt resumes from the last
  acknowledged checkpoint; loom models of the lease slot, the monitor's
  wake-up and a retiring worker's queue hand-off.
- `docs/ARCHITECTURE.md`; R-2 and R-3 in `benches/engine.rs`.

### Changed

- The pipeline spec format is 2: it records each step's monitor settings.
  Ledgers written by 0.2.0 open with the defaults.
- A task that no longer holds its step when a worker takes it (fenced while
  queued, or its run discarded) is dropped without running its handler. In
  0.2.0 it ran and its result was refused.
- A worker that leaves the pool passes a pending wake-up on to another
  worker.

## [0.2.0] - 2026-12-12

### Added

- `Engine`: `open` (durable, in a directory), `memory`, `builder`; `on`,
  `handler` and `pipeline` to define work; `emit` and `emit_with` (dedupe
  key, headers, strict matching), which return once the event and the runs
  it starts are durable; `dead_letters` to list, replay and discard failed
  runs; `run_until_idle` for the inline runner; `shutdown` with a deadline.
- `Builder`: `dir`, `memory`, `ledger_store` (any `wal_db::WalStore`),
  `workers`, `inline`, `max_in_flight`, `dedupe_window`, `compact_after`,
  `policy`.
- `Pipeline`, `Step`, `Retry` and `Policy`: ordered and DAG pipelines,
  validated when defined (names, triggers, cycles, inputs, limits) and
  versioned, so runs in flight finish on the version they started on. An
  identical definition records nothing. Retry settings at engine, pipeline
  and step level, the most specific winning.
- `Ctx`: a handler's input, topic, headers, ids, attempt, idempotency key,
  outputs of earlier steps, and `emit` for follow-up events, recorded with
  the step's completion and sent once.
- `StepError`: `retry`, `retry_after`, `permanent`; any error converts to a
  retry; a panic in a handler is caught as a retry.
- Retries with exponential backoff and full jitter; a step that runs out of
  attempts, or fails permanently, sends its run to the dead-letter queue. A
  replay starts a new series of attempts for the failed steps.
- Dedupe keys: a repeat inside the window answers with the first emit's runs
  and starts nothing, after a restart and after a compaction too.
- Recovery resumes runs in flight, arms retry timers and sends unsent
  follow-ups. Compaction restates live state and cuts the log.
- Worker threads with an acknowledger thread that waits for durability and
  acts on completions, so workers never wait on a flush; an inline runner
  for tests.
- `Emitted`, `PipelineVersion`, `DeadLetter`, `ShutdownReport`; the errors
  `DefineError`, `EmitError`, `CtxError`, `DeadLetterError`, `RunError`,
  `ShutdownError`; limits as constants (`MAX_PAYLOAD` and the rest).
- Tests: the crash suite at every engine step boundary; a model test against
  a reference model with ledger replay after every operation; loom models of
  the ready queue and the retry timers; the fuzz target `spec_decode`.
- Examples `quickstart` and `pipeline`; first benchmarks in
  `benches/engine.rs`.

### Changed

- Requires wal-db 1.8, which fixes a Windows durability bug in
  `truncate_before` (compaction calls it). The ledger also opens its log
  with wal-db's lock, inside its own directory lock.
- The crash suites run through the real directory ledger on wal-db's
  segmented store, on outage's simulated disk, with the disk model of each
  platform; the stand-in store is removed. The failed-sync tests fail syncs
  spread over every sync the workload makes.
- A ledger submission is now one unit, always written in one record, so
  after a crash all of its entries are present or none is. 0.1.0 could split
  a large batch across records.
- `docs/API.md` describes what shipped; the differences from the approved
  draft are listed in it and in `dev/PLAN.md` (D-020 to D-030). Step
  timeouts and `Builder::retention` move to 0.3.0.

## [0.1.0] - 2026-12-12

### Added

- `RunId` and `EventId`: opaque 16-byte ids made without a clock read or a
  shared write per id, printed and parsed as 32 hexadecimal digits.
- `Token`: a task's fencing token, `(epoch << 32) | counter`, so tokens only
  grow across restarts.
- `IdempotencyKey`: the run id and step number, plus a sub-task name for
  sub-task keys; the same across retries, replacements and restarts.
- `OpenError` and `LedgerError`, each saying what to do.
- The ledger (internal): its record format with a bounded decoder that
  checks every length and count before it allocates; an exclusive lock on
  the ledger directory; epochs; one committer thread that groups concurrent
  commits into one flush and makes each record durable before writing the
  next, so wal-db's strict open refuses only real damage; fail-stop after a
  failed sync; recovery; compaction by writing live state into the log and
  cutting its head.
- A crash suite with the outage kit: a power cut at every crash point of a
  small workload, at a bounded sample of points in a larger one of commits,
  batches and a compaction, a second cut inside the recovery, and failed
  syncs; nothing acknowledged is lost, nothing
  unsubmitted appears, tokens never go back.
- The fuzz target `ledger_decode`: the decoder never panics, and whatever
  decodes encodes back to the same bytes.
- `dev/PLAN.md`, `dev/ROADMAP.md`, `dev/DIRECTIVES.md`, and the API draft in
  `docs/API.md` for the 0.2.0 design lock.
- CI on Linux, macOS and Windows, stable and 1.89; the crash suite; a fuzz
  smoke run; `cargo audit`, `cargo deny`, and a check that every runtime
  dependency is a first-party crate.

[Unreleased]: https://github.com/jamesgober/events-io/compare/v0.7.5...HEAD
[0.7.5]: https://github.com/jamesgober/events-io/compare/v0.7.4...v0.7.5
[0.7.4]: https://github.com/jamesgober/events-io/compare/v0.7.3...v0.7.4
[0.7.3]: https://github.com/jamesgober/events-io/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/jamesgober/events-io/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/jamesgober/events-io/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/jamesgober/events-io/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/jamesgober/events-io/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/jamesgober/events-io/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/jamesgober/events-io/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/jamesgober/events-io/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/jamesgober/events-io/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/jamesgober/events-io/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/jamesgober/events-io/releases/tag/v0.1.0
