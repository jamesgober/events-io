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

[Unreleased]: https://github.com/jamesgober/events-io/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/jamesgober/events-io/releases/tag/v0.1.0
