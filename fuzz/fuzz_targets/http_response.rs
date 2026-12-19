//! A server's reply, as the HTTP step reads it, split into reads of sizes
//! the input chooses: reading never panics, and a kept body is within the
//! cap.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::http_response(data) {
        panic!("{broken}");
    }
});
