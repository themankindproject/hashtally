//! The references the tests write and search for, and how a request spells them.

use std::fmt::Write as _;
use std::path::Path;

use hashtally::{CatalogStore, Key};

/// The rows of reference `r`: 300 hashes over 20,000, times from 100.
pub fn rows(r: u32) -> Vec<(u32, u32)> {
    let mut state = u64::from(r).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..300)
        .map(|i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state % 20_000) as u32, 100 + i * 30)
        })
        .collect()
}

/// A clip of reference `r` heard 40 frames into it, with noise.
pub fn clip(r: u32) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = rows(r).into_iter().map(|(h, t)| (h, t - 40)).collect();
    out.extend((0..100u32).map(|i| (20_000 + i, i)));
    out
}

/// The key of reference `r` in a catalog whose keys start with `fill`.
pub fn key_of(fill: u8, r: u32) -> Key {
    let mut key = [fill; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
}

/// A key as a UUID string, written independently of the server.
pub fn uuid(key: &Key) -> String {
    let mut text = String::new();
    for (i, byte) in key.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        write!(text, "{byte:02x}").expect("a string takes text");
    }
    text
}

/// Rows as a body carries them: little-endian `u32` pairs.
pub fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// The key of the one reference of a catalog [`seed`] makes, and its UUID.
pub const KEY: Key = [0x5A; 16];
pub const KEY_UUID: &str = "5a5a5a5a-5a5a-5a5a-5a5a-5a5a5a5a5a5a";

/// `n` rows over 50,000 hashes; [`seed`]'s reference has the first 200.
pub fn spread(n: u32) -> Vec<(u32, u32)> {
    (0..n)
        .map(|i| (i.wrapping_mul(2_654_435_761) % 50_000, 100 + i * 30))
        .collect()
}

/// A catalog directory with one reference, which a node serves.
pub fn seed(dir: &Path) {
    let mut store = CatalogStore::create(dir).expect("a store");
    store.upsert(KEY, 1, spread(200)).expect("an upsert");
    store.save().expect("a save");
}

/// The reference `n` of the archive tests: its UUID and its rows, as the write
/// route takes them.
pub fn reference(n: u32) -> (String, Vec<u8>) {
    let rows: Vec<_> = (0..120)
        .map(|i| ((n * 97 + i * 13) % 30_011, 100 + i * 30))
        .collect();
    (uuid(&key_of(0xA5, n)), body(&rows))
}
