//! Arbitrary bytes as EIO/1 messages, alone and as a stream of frames:
//! decoding never panics, frames keep to the cap, and whatever decodes
//! encodes back to the same bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::wire_decode(data) {
        panic!("{broken}");
    }
});
