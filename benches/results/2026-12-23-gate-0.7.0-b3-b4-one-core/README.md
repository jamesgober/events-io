# 0.7.0 gate, B-3 and B-4 on one core

This gate passed. Every metric is within the 3% budget (`report.txt`). The largest change is B-4's memory inline completion, 1.72% slower than the build before the 0.7.0 fixes, and slower in 27 of 27 rounds. 0.8.0's plan carries it as something to win back. Before the lock fix this figure was 3.38% (`../2026-12-23-gate-0.7.0-b3-b4-one-core-over-budget`).

| Case | Change |
|---|---|
| B-3 in-process emit overhead, no subscriber, not durable, 1 emitter | -0.14% |
| B-3, 8 emitters | +1.51% (better) |
| B-3, 64 emitters | -0.73% |
| B-4 one-step run, memory, inline: emit and dispatch | -0.38% (better) |
| B-4: completion | +1.72% (slower) |
| B-4: runs/s | -0.65% |

Each change is the median of the per-round changes, new against old. For a rate, minus is fewer per second; for a time, plus is slower.

- **Old build:** f6e8580 (main before the 0.7.0 fixes) with the 0.7.0 `benches/engine.rs`. That file is the only difference from f6e8580.
- **New build:** tree 59027578374bbaf7a0de0d70dfea2242864a256d (commit fff02b0), the tree 0.7.0 is released from.
- **Build flags:** `cargo bench --bench engine` (release, default features), `RUSTFLAGS="-C llvm-args=-align-all-functions=6"`: function-aligned builds (D-071).
- **Machine:** R1, AMD Ryzen 9 9950X3D (16 cores, 32 threads), Windows 11. A shared machine: other programs were stopped, and no cargo or rustc ran during the job.
- **Cores:** affinity 0x3 (two logical processors of one core), high priority.
- **Method:**
  - `benches/ab/ab.sh`: 9 alternating rounds and 3 repeats, waiting up to 10 minutes before each repeat for other cargo or rustc processes (none were left).
  - `ONLY=b3,b4`, `BASELINE="1 emitter(s)"`, `BUDGET=3` and `MEMCAP_GB=16`.
  - `EVENTS_IO_BENCH_SECS` was left at its default: 10 s counted after a 2 s warm-up.
- **When:** 2026-12-23, 16:45 to 17:40 UTC.
- **Results:** 0 void rounds and 0 crashes, with the machine 7 to 11% busy.
- **Not durable:** these are memory figures, so no device flush applies.

## The durable cases did not run on R1

The durable cases (B-1, B-2, B-8) were to follow on R1, but only if the disk's flush was under 1.5 times its quiet figure (340 us, so 510 us). It was not (`r1-flush-readings.txt`):

- **Idle:** 1 of 5 readings was under 510 us. They were 418 us, 2.14 ms, 4.15 ms, 1.42 ms and 1.47 ms, with no cargo, rustc or fuzz process running.
- **Under load:** eight B-1 runs back to back read 309 us for the first, then 1.97 to 2.20 ms for the other seven.

The disk is quick for the first run after a pause and then holds steady at about 2 ms under sustained writes. The void bar was not raised, so the durable cases were compared on GitHub's Linux runners instead (`../2026-12-23-gate-0.7.0-durable-linux-runners`).
