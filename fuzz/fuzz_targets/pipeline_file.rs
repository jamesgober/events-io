//! Pipeline and deployment files: reading never panics, every error points
//! inside the text, and whatever reads resolves or is refused without a
//! panic.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(broken) = events_io::fuzzing::pipeline_file(data) {
        panic!("{broken}");
    }
});
