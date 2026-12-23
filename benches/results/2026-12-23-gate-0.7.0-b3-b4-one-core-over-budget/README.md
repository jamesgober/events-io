# 0.7.0 gate, B-3 and B-4 on one core: over budget

This gate failed, and 0.7.0 was not released on it. B-4's memory inline completion was 3.38% slower than the build before the 0.7.0 fixes, against a budget of 3% (`report.txt`). The new build was slower in 23 of 27 rounds, and in every round of repeats 2 and 3.

The cause was an extra lock. A check added to `maybe_compact`, which runs after every finished run, read the ledger's failure under its state lock, so every completion took that lock once more, a lock the committer also uses. It now reads an atomic flag instead. A gate on the fixed tree follows. The gate stopped at the first job over budget, so the durable jobs (B-1, B-2, B-8) did not run.

- **Old build:** f6e8580 (main before the 0.7.0 fixes) with the 0.7.0 `benches/engine.rs`. That file is the only difference from f6e8580.
- **New build:** tree 52f7e382bd8c842450aa354ea18524d85882c668, the 0.7.0 fixes before the lock was removed.
- **Build flags:** `cargo bench --bench engine` (release), `RUSTFLAGS="-C llvm-args=-align-all-functions=6"`: function-aligned builds (D-071).
- **Machine:** R1, AMD Ryzen 9 9950X3D (16 cores, 32 threads), Windows 11. A shared machine: other programs were stopped or held to the other cores, and no cargo or rustc ran during the job.
- **Cores:** affinity 0x3 (two logical processors of one core), high priority.
- **Method:**
  - `benches/ab/ab.sh`: 9 alternating rounds and 3 repeats, waiting up to 10 minutes before each repeat for other cargo or rustc processes (none were left).
  - `ONLY=b3,b4`, `BASELINE="1 emitter(s)"`, `BUDGET=3` and `MEMCAP_GB=16`.
  - `EVENTS_IO_BENCH_SECS` was left at its default: 10 s counted after a 2 s warm-up.
- **When:** 2026-12-23, 11:48 to 12:44 UTC.
- **Results:** 0 void rounds and 0 crashes, with the machine 7 to 11% busy.
- **Not durable:** these are memory figures, so no device flush applies.
