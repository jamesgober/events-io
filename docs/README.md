# events-io - Documentation

Reference documentation for the `events-io` crate.

## Sections

- [API Reference](./API.md): every public item, with examples, and what each later version adds.
- [Architecture](./ARCHITECTURE.md): how the engine and the task monitor are built.
- [Pipeline files](./PIPELINE-FILES.md): defining pipelines in a file instead of code.
- [Security](./SECURITY.md): the threat model, what defends against each threat and the tests that attack it, the security signals, and a hardening checklist.
- [Release notes](./release/): one file per release.

Added as the crate grows: `PERFORMANCE.md` (0.7.0), `PLATFORM-NOTES.md` (0.8.0), `STABILITY-1.0.md` (0.9.0).

## Status

Remote mode (`0.6.0`): listening engines, connected engines, remote workers with probes and quarantine, a supervisor for worker processes and a standby engine, on the built-in steps of `0.5.0`, the pipeline files and sagas of `0.4.0`, the task monitor of `0.3.0`, the local engine of `0.2.0` and the ledger of `0.1.0`. The design is in [`../dev/PLAN.md`](../dev/PLAN.md) and the schedule in [`../dev/ROADMAP.md`](../dev/ROADMAP.md).

<sub>Copyright &copy; 2026 <strong>James Gober</strong>. Licensed under Apache-2.0 OR MIT.</sub>
