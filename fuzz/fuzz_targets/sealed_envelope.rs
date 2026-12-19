//! Arbitrary bytes as a sealed field and as a ledger record opened with
//! seal keys: opening never panics, an opened record holds nothing sealed,
//! and sealed bytes open only in their own place.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::sealed_envelope(data) {
        panic!("{broken}");
    }
});
