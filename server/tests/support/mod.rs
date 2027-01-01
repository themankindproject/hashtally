//! What the integration tests share: each test that needs any of it says
//! `mod support;`. Nothing here is a test, since it would run once in each.

#![allow(dead_code, reason = "each test uses a part of it")]

/// Requests to a node's router in this process.
pub mod calls;
/// Certificate authorities and the certificates they sign.
pub mod certs;
/// A client of the client port of a node that runs as a process.
pub mod client;
/// The certificate and the tokens of the client port.
pub mod credentials;
/// Scratch directories; the unit tests of `src` use them too.
pub mod dir;
/// Free ports for the nodes of a group.
pub mod ports;
/// The server binary as a process.
pub mod process;
/// The references the tests write, and how a request spells them.
pub mod refs;
/// Seeded random numbers.
pub mod rng;
/// An S3 on loopback.
pub mod s3;
