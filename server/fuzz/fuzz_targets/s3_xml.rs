//! What S3 answers: a page of a listing, an error, the start of an upload, a
//! date. The archive's bucket is not trusted to send what it should.

#![no_main]

use hashtally_server::archive::S3Archive;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // An archive with no prefix, and one with a prefix that keys are taken
    // from.
    let _ = S3Archive::read_response_for_fuzzing("", data);
    let _ = S3Archive::read_response_for_fuzzing("prod/", data);
});
