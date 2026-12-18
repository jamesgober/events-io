//! A database write, as a db_write step reads its input: decoding never
//! panics, refuses anything over a limit before it allocates, and whatever
//! decodes encodes back to the same bytes.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::db_write_value(data) {
        panic!("{broken}");
    }
});
