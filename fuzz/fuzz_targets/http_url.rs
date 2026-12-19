//! An HTTP step's URL, as the definition reads it: parsing never panics,
//! and whatever parses renders to a URL that parses to the same place.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::http_url(data) {
        panic!("{broken}");
    }
});
