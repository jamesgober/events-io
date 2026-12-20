//! Arbitrary bytes as the frames read before authentication (a hello and
//! its reply): decoding never panics, whatever decodes encodes back to the
//! same bytes, and a hello with any public key runs the listener's half of
//! the handshake without panicking.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::hello(data) {
        panic!("{broken}");
    }
});
