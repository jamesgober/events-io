//! Ledger records: decoding never panics, never allocates past its limits,
//! and whatever decodes encodes back to the same bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::ledger_decode(data) {
        panic!("{broken}");
    }
});
