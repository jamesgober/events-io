# 0.7.0 gate, the durable cases on GitHub's Linux runners

B-1, B-2 and B-8 compared old against new on GitHub-hosted Linux runners, because R1's disk could not give a steady flush that day (`../2026-12-23-gate-0.7.0-b3-b4-one-core`). The gate passed under the rule below. No engine figure moved by more than 5% in more than one repeat, and nothing went over 5% in all three repeats of either set. The figures are comparisons on these runners, not R1's figures; the Windows figures published with 0.6.0 were not measured again.

## The rule, set before any result

- **Budget:** 5%, not R1's 3%, because a shared runner is noisier.
- **Fail:** a metric more than 5% worse in all three repeats.
- **One more set of three:** a metric over in one or two repeats.
- **The second set is the last:** a metric over in all three of its repeats fails, and otherwise it passes. This clause was written down after the first set's results and before the second set ran.

## Builds and runners

- **Old build:** f6e8580 (main before the 0.7.0 fixes) with the 0.7.0 `benches/engine.rs` (blob 9878c9c). That file is the only difference from f6e8580.
- **New build:** fff02b0, tree 59027578374bbaf7a0de0d70dfea2242864a256d, the tree 0.7.0 is released from.
- **Build flags:**
  - Rust 1.95.0, `cargo bench --features remote --bench engine --no-run` (release).
  - `RUSTFLAGS="-C llvm-args=-align-all-functions=6"`, so functions are aligned (D-071).
  - One `Cargo.lock` for both builds.
  - R1's B-3 and B-4 job used default features. Here both builds have `remote`, which adds the local-or-connected check to every emit, on both sides alike.
- **Runners:** `ubuntu-24.04`, 4 logical processors and 16 GB, with every repeat its own job on its own runner (`bench-durable.yml`). The bench directory is on the root file system, ext4 mounted `nobarrier,data=writeback`. A flush there returns once the virtual disk holds the data, so these durable figures are the engine against that disk, not against a disk that survives a power cut.
- **Method:**
  - Each job first took five flush readings (B-1 and B-8 for 3 s each, 140 s apart, new build) and wrote them down (`flush-readings.txt`). The median of B-8's five flush p50 readings is that runner's quiet figure, and a round is void when a run's flush is more than 1.5 times it.
  - `benches/ab/ab.sh` then ran with `ONLY=b1,b2,b8`, 9 alternating rounds and one repeat per job.
  - Settings: `CORES=0-3`, `BASELINE="16 emitters"`, `FLUSH="16 emitters | device flush p50"`, `RATIO=1.5`, `FLUSH_QUIET` set to that quiet figure, `BUDGET=5` and `MEMCAP_GB=12`.
  - `EVENTS_IO_BENCH_SECS` was left at its default: 10 s counted after a 2 s warm-up.
- **Results:** in both sets, 0 void rounds and 0 crashes in every repeat.
- **Workflow:** branch `bench/0.7.0-durable-linux`. Set 1 ran from commit d6568e7 (run 51401519481) and set 2 from commit 5a752f0 (run 51410493382), which reads `ab.sh`'s exit code instead of stopping at it and adds the last clause of the rule. `bench-durable.yml` here is the second version.

| Set, repeat | Processor | Disk | B-8 flush p50, five readings (us) | Quiet, void bar (us) | Counted rounds (UTC) |
|---|---|---|---|---|---|
| 1, 1 | Intel Xeon 6973P-C | Azure NVMe | 346, 354, 351, 320, 302 | 346, 519 | 18:16 to 18:30 |
| 1, 2 | AMD EPYC 9V74 | Azure NVMe | 196, 174, 176, 177, 172 | 176, 264 | 18:29 to 18:44 |
| 1, 3 | Intel Xeon 6975P-C | AWS EBS | 105, 77, 96, 97, 79 | 96, 144 | 18:21 to 18:35 |
| 2, 1 | Intel Xeon Platinum 8573C | Azure NVMe | 247, 268, 249, 270, 245 | 249, 374 | 19:06 to 19:21 |
| 2, 2 | AMD EPYC 9V45 | Azure NVMe | 203, 192, 201, 189, 199 | 199, 299 | 19:06 to 19:20 |
| 2, 3 | AMD EPYC 9V45 | Azure NVMe | 175, 175, 178, 172, 175 | 175, 263 | 19:06 to 19:21 |

## Results

Each change is the median of the nine per-round changes, new against old, from each repeat's `report.txt`. For a rate, minus is fewer per second; for a time, plus is slower. A bold figure is over 5%.

| Metric | Set 1: repeats 1, 2, 3 | Set 2: repeats 1, 2, 3 |
|---|---|---|
| B-1 emit to durable ack, 1 emitter: p50 | -0.97%, -0.65%, +0.99% | +0.10%, -0.01%, +0.29% |
| B-1: p99 | -1.18%, -15.95%, +0.27% | +0.25%, -3.48%, +1.13% |
| B-1: above the flush (p50 less the flush) | +0.72%, -30.66%, -8.82% | **+13.85%**, -28.06%, -7.27% |
| B-1: device flush p50 | -1.14%, +2.48%, +0.66% | -0.86%, +2.59%, +0.52% |
| B-2 emit, durable, 8 emitters | -2.09%, +31.70%, -1.84% | -0.66%, +0.41%, -0.61% |
| B-2 emit, durable, 64 emitters | -0.64%, -4.34%, +0.20% | -0.32%, +2.91%, +4.25% |
| B-8 3-step pipeline runs, durable, 8 workers, 16 emitters | -1.52%, **-7.83%**, -1.09% | -0.26%, +0.91%, -0.27% |
| B-8: device flush p50 | -0.27%, -0.16%, -0.92% | +0.45%, +1.71%, +0.70% |
| B-8: device flush p99 | -2.82%, -23.29%, **+13.35%** | -1.17%, +2.91%, **+9.76%** |

- **Set 1:** two metrics went over, each in one repeat. B-8's runs/s was over in repeat 2, whose runner was the noisiest: B-2 with 8 emitters there spread from -15% to +78% between its quartiles. B-8's device flush p99 was over in repeat 3. So the second set ran.
- **Set 2:** B-1's "above the flush" was over in repeat 1. It is the 9 to 24 us left after the flush, so a few microseconds move it by double digits. B-8's device flush p99 was over in repeat 3. Neither is over in all three repeats, so the set passes.
- **The device flush figures** are the bench's own probe of the disk: 250 raw flushes before the run and 250 after, outside the engine.

## Counts that depend on no disk

Ledger lock acquisitions and records per item, durable, counted on R1 with a test-only patch on each tree (`counts/`). Every record is one flush. The ranges are over the runs in `counts/counts.txt`.

| Case | Old: locks, flushes | New: locks, flushes |
|---|---|---|
| Emit to durable ack, no run, 1 emitter | 3.00, 1.000 | 3.00, 1.000 |
| Emit to durable ack, no run, 16 emitters | 2.5 to 3.9, 0.063 | 1.9 to 4.1, 0.063 |
| 3-step run, 8 workers, 16 emitters | 33 to 44, 0.064 to 0.065 | 6.6 to 18.5, 0.065 to 0.067 |
| 3-step run, 8 workers, one run at a time | 510 to 643, 5.00 to 5.02 | 16.0, 5.98 to 6.00 |

With 16 emitters a flush carries about 16 emits in both builds, and the lock count varies with contention. One run at a time, both builds make the same seven ledger submissions per run, of the same kinds. Old wrote the first step's `TaskStarted` and `StepCompleted` in one record because its committer picked the `TaskStarted` up later, after the step had already finished. New writes the `TaskStarted` at once, so a lone run takes one more flush. That depends on timing and adds no work.

## Files

- `set-N/repeat-N/`:
  - `machine.txt`: the runner.
  - `flush-readings.txt`: the readings and the quiet figure.
  - `rounds.log`: every round of both builds.
  - `report.txt`: `ab.sh`'s report.
  - `exit-code.txt`: `ab.sh`'s exit code.
- `counts/`: the counting patches for each tree and their output.
- `bench-durable.yml`: the workflow.
