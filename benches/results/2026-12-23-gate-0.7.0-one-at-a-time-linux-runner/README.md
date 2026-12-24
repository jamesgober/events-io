# 0.7.0 gate, 3-step durable runs one at a time, on a GitHub Linux runner

One run in flight is how a small application with one thing going on uses a durable pipeline. The counts in `../2026-12-23-gate-0.7.0-durable-linux-runners/counts` show such a run takes about 6 flushes in 0.7.0, against 5 before, for the same seven ledger submissions. B-1, B-2 and B-8 at 16 emitters would not show what that costs, so this job times the whole run.

It passed. The run's end is durable 0.40% sooner at p50 (1.463 ms before, 1.458 ms now) and 0.74% later at p99, against a budget of 5% on p50 set before the job ran. B-2 at 64 emitters, looked at again, is 1.24% faster.

| Case | Old | New | Change |
|---|---|---|---|
| B-8 3-step pipeline runs, durable, 8 workers, one at a time: end durable p50 | 1.463 ms | 1.458 ms | -0.40% |
| B-8 one at a time: end durable p99 | 3.103 ms | 3.121 ms | +0.74% |
| B-8 one at a time: finished p50 | 1.084 ms | 1.082 ms | -0.61% |
| B-8 one at a time: finished p99 | 2.328 ms | 2.344 ms | +3.02% |
| B-1 emit to durable ack, 1 emitter: p50 | 207.5 us | 207.1 us | -0.23% |
| B-2 emit, durable, 8 emitters | 27,666/s | 27,788/s | +0.54% |
| B-2 emit, durable, 64 emitters | 146,908/s | 146,579/s | +1.24% |

The old and new columns are each build's median over the nine rounds. Each change is the median of the nine per-round changes, so its sign can differ from the two medians'. For a rate, minus is fewer per second; for a time, plus is slower. Every figure is in `report.txt`.

## The case

The case is `b8one`: one 3-step pipeline (three handlers that do nothing) on a durable engine with 8 workers, one run in flight, as `engine.rs` here adds it to the 0.7.0 bench source. Each run is timed from its emit:

- **finished:** to the moment the monitor's watch reports the run finished, which is when its end is written.
- **end durable:** to the moment one more emit after that is acknowledged. That acknowledgement covers everything the ledger wrote before it, so the run's end is durable by then.

The flush is measured in the same directory just before and just after: 250 raw flushes each. The case is not in the repository's `benches/engine.rs` yet.

## Builds and runner

- **Old build:** f6e8580 (main before the 0.7.0 fixes) with `engine.rs` here as its `benches/engine.rs`.
- **New build:** fff02b0, tree 59027578374bbaf7a0de0d70dfea2242864a256d, the tree 0.7.0 is released from, with the same `engine.rs`.
- **Build flags:** Rust 1.95.0, `cargo bench --features remote --bench engine --no-run` (release), `RUSTFLAGS="-C llvm-args=-align-all-functions=6"`, and one `Cargo.lock` for both builds.
- **Runner:** `ubuntu-24.04`, AMD EPYC 7763, 4 logical processors and 16 GB. The disk is an Azure virtual disk with ext4 mounted `nobarrier,data=writeback`, so a flush returns once the virtual disk holds the data. These are comparisons on that disk, not figures for a disk that survives a power cut.
- **Flush readings first** (`flush-readings.txt`): five readings of the case's flush p50 read 177 to 180 us. The quiet figure is 178.6 us, and the void bar is 267.8 us.
- **Method:** `benches/ab/ab.sh` with `ONLY=b1,b8one`, 9 alternating rounds and one repeat. Settings: `CORES=0-3`, `BASELINE="64 emitters"`, `FLUSH="one at a time | device flush p50"`, `RATIO=1.5`, `FLUSH_QUIET=178.556`, `BUDGET=5` and `MEMCAP_GB=12`. `EVENTS_IO_BENCH_SECS` was left at its default: 10 s counted after a 2 s warm-up.
- **When:** 2026-12-23, 20:30 to 20:44 UTC.
- **Results:** 0 void rounds and 0 crashes, and `ab.sh` exited 0.
- **Workflow:** branch `bench/0.7.0-durable-linux`, commit 26dccd5, run 51426507385. `bench-one-at-a-time.yml` here is that workflow.
