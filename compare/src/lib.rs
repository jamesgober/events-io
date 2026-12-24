//! The load generator and the adapters for comparing events-io with other
//! systems, under the rules in `compare/RULES.md`.
//!
//! - [`clock`]: the clock a run is timed on, real or virtual.
//! - [`adapter`]: what a system under test provides.
//! - [`generator`]: the open-loop load generator. Each event has an intended
//!   send time fixed before the run, and its latency counts from that time,
//!   so a stall delays every event behind it in the figures, as it does in
//!   the system.
//! - [`events_io`]: the events-io adapter.

pub mod adapter;
pub mod clock;
pub mod events_io;
pub mod generator;
pub mod payload;

#[cfg(test)]
mod fake;
