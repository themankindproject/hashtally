//! The objects of an archived checkpoint that a restore reads: its description,
//! held to its manifest, and the metadata a manifest carries.
//!
//! The input is `description NUL manifest`.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let (description, manifest) = match data.iter().position(|&b| b == 0) {
        Some(at) => (&data[..at], &data[at + 1..]),
        None => (data, &data[data.len()..]),
    };
    hashtally_server::fuzzing::checkpoint_description(description, manifest);
    hashtally_server::fuzzing::checkpoint_metadata(manifest);
});
