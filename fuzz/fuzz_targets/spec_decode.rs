//! Pipeline definitions as the ledger stores them: decoding never panics,
//! refuses anything a definition could not be, and whatever decodes encodes
//! back to the same bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::spec_decode(data) {
        panic!("{broken}");
    }
});
