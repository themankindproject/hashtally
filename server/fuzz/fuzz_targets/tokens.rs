//! A tokens file, and the `authorization` headers of a request held to it: the
//! file the operators write, and what callers send.
//!
//! The input is `role byte, file, NUL, header, NUL, header...`: the file is
//! read as the node reads it, and the route of `role` takes the request if the
//! headers hold one token of the file for that role in the right form.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&role, rest)) = data.split_first() else {
        return;
    };
    let mut fields = rest.split(|&b| b == 0);
    let file = fields.next().unwrap_or_default();
    let headers: Vec<&[u8]> = fields.take(3).collect();
    let _ = hashtally_server::fuzzing::tokens(file, role, &headers);
});
