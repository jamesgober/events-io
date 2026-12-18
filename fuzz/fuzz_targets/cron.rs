//! Cron expressions: parsing never panics, and a parsed expression's ticks
//! come later each time, on a minute, and each is the last tick up to
//! itself.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::cron(data) {
        panic!("{broken}");
    }
});
