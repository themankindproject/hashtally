//! `PUT /v1/refs/{key}` and `DELETE /v1/refs/{key}?version=N`: the key of the
//! path, the `x-version` header or the query string, and the body.
//!
//! The input is `key\nx-version\nbody`.

#![no_main]

use hashtally_server_fuzz::{bare, header, parts, text};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let [key, version, body] = parts::<3>(data);
    let Some(key) = text(key) else {
        return;
    };
    let config = bare();
    let _ = hashtally_server::fuzzing::write_request(&config, key, header(version), body);
    if let Some(query) = text(version) {
        let _ = hashtally_server::fuzzing::delete_request(key, query);
    }
});
