//! `POST /v1/search`: the query string, the two headers and the body, taken by
//! the checks of the route and then run on a small catalog, as a search thread
//! runs it. A search that panics is a 500 and an error line in a node; here it
//! is a finding.
//!
//! The input is `query\nx-deadline-ms\nx-min-lsn\nbody`.

#![no_main]

use hashtally_server_fuzz::{catalog, config, header, parts, text, with_scratch};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let [query, deadline, min_lsn, body] = parts::<4>(data);
    let Some(query) = text(query) else {
        return;
    };
    with_scratch(|scratch| {
        let _ = hashtally_server::fuzzing::search_request(
            config(),
            catalog(),
            scratch,
            query,
            header(deadline),
            header(min_lsn),
            body,
        );
    });
});
