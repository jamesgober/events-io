# events-io - Documentation

Reference documentation for the `events-io` crate.

## Sections

- [API Reference](./API.md): every public item, with examples, and what each later version adds.
- [Architecture](./ARCHITECTURE.md): how the engine and the task monitor are built.
- [Pipeline files](./PIPELINE-FILES.md): defining pipelines in a file instead of code.
- [Release notes](./release/): one file per release.

Added as the crate grows: `PERFORMANCE.md` (0.7.0), `SECURITY.md` and `PLATFORM-NOTES.md` (0.8.0), `STABILITY-1.0.md` (0.9.0).

## Status

Task monitor (`0.3.0`): heartbeats, progress, checkpoints, sub-tasks, health scans with verdicts, worker replacement and resume, step timeouts, and the monitoring API, on the local engine from `0.2.0` and the ledger from `0.1.0`. The design is in [`../dev/PLAN.md`](../dev/PLAN.md) and the schedule in [`../dev/ROADMAP.md`](../dev/ROADMAP.md).

<sub>Copyright &copy; 2026 <strong>James Gober</strong>. Licensed under Apache-2.0 OR MIT.</sub>
