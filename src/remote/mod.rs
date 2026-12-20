//! Remote mode (0.6.0, being built; dev/PLAN-0.6.md): engines, emitters and
//! workers in different processes, over an authenticated, sealed link.
//!
//! So far: the `EIO/1` wire format, the secure channel over it, link keys
//! and their rights, and the door. The network link that uses them comes in
//! the next items, so until then only their tests and fuzz targets do (a
//! fuzz build uses only part of them).
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod channel;
pub(crate) mod door;
pub(crate) mod keys;
pub(crate) mod wire;
