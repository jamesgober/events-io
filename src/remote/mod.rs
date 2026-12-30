//! Remote mode (0.6.0, being built; dev/PLAN-0.6.md): engines, emitters and
//! workers in different processes, over an authenticated, sealed link.
//!
//! So far: the `EIO/1` wire format, the secure channel over it, link keys
//! and their rights, the door, and the listening engine (emits and
//! defines from links). Connected processes and remote workers come in the
//! next items, so parts are used only by their tests and fuzz targets for
//! now (a fuzz build uses only part of them).
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod channel;
pub(crate) mod client;
pub(crate) mod door;
pub(crate) mod errors;
#[cfg(test)]
mod full_link_tests;
pub(crate) mod host;
pub(crate) mod keys;
#[cfg(test)]
mod late_copy_tests;
pub(crate) mod line;
pub(crate) mod listen;
pub(crate) mod outbox;
#[cfg(test)]
mod process_tests;
#[cfg(test)]
pub(crate) mod sim;
pub(crate) mod supervisor;
#[cfg(test)]
mod tests;
pub(crate) mod view;
pub(crate) mod wire;
#[cfg(test)]
mod worker_tests;
