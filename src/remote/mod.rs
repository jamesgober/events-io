//! Remote mode (0.6.0, being built; dev/PLAN-0.6.md): engines, emitters and
//! workers in different processes, over an authenticated, sealed link.
//!
//! So far: the `EIO/1` wire format. The network link that uses it comes in
//! the next items, so until then only its tests and fuzz targets do (a fuzz
//! build uses only part of it).
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod wire;
