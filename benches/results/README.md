# Raw measurement logs

Each published figure keeps the logs it came from here, one directory per measurement, named by date and what it measured (for example `2026-12-23-gate-0.7.0-b1-b4-b8-whole-machine`). A directory holds what `benches/ab/ab.sh` wrote to `OUT`: every repeat's log with every round of both builds, and `report.txt`. It also holds a `README.md` naming the two builds (commit and build flags), the machine, the cores the runs were pinned to, `EVENTS_IO_BENCH_SECS`, and the device flush where the figure is durable.

The method is `dev/PLAN-0.7.md` section 3.
