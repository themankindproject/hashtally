//! The frames of the peer port, of every kind: what a peer that the group's
//! authority has signed for may send. A bug there must not take a node down.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    hashtally_server::fuzzing::peer_frames(data);
});
