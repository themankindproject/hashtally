//! Ports for the nodes of a test: a node of a group is told the ports of its
//! peers before any of them listens, so they cannot be left to the system as
//! the client port is.

use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};

/// The range they are taken from. The system gives port 0 and the near end of
/// a connection a port of its own range (from 32768 on Linux, 49152 on macOS
/// and Windows), and would give away one that was found free there before the
/// node listens on it. It never gives one of these.
const FIRST: u32 = 20_000;
const COUNT: u32 = 12_000;
/// How far apart two test processes start to look.
const STRIDE: u32 = 64;

/// A port of loopback that nothing listens on, given once in this process.
pub fn free_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let start = (std::process::id() % (COUNT / STRIDE)) * STRIDE;
    for _ in 0..COUNT {
        let port = FIRST + (start + NEXT.fetch_add(1, Ordering::Relaxed)) % COUNT;
        let port = u16::try_from(port).expect("the range is of ports");
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no port of {FIRST} to {} is free", FIRST + COUNT - 1);
}
