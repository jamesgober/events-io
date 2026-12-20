//! Arbitrary bytes as the frames read before authentication (a hello and
//! its reply): decoding never panics, and whatever decodes encodes back to
//! the same bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::hello(data) {
        panic!("{broken}");
    }
});
