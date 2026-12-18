//! The body of `POST /v1/refs:batch`: whatever a caller with a write token
//! sends. A body that is accepted must decode, operation by operation, as the log
//! decodes it.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // The limit of the defaults, and a small one, which the rows of a few
    // operations reach.
    for max_rows in [1_000_000, 4] {
        let _ = hashtally_server::fuzzing::batch(data, max_rows);
    }
});
