//! The hello, the first frame of a connection of the peer port.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    hashtally_server::fuzzing::peer_hello(data);
});
