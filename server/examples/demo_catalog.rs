//! A small catalog with keys, for trying the server and `examples/client.py`:
//! three references of 400 rows each. `client.py` writes the same keys and
//! rows out again by the same formulas, to search for them.
//!
//! ```bash
//! cargo run --example demo_catalog -- DIR
//! ```

use hashtally::{CatalogStore, Key};

/// The key of reference `k`: `00000000-0000-4000-8000-00000000000k`.
fn key_of(k: u8) -> Key {
    let mut key = [0; 16];
    key[6] = 0x40;
    key[8] = 0x80;
    key[15] = k;
    key
}

/// The rows of reference `k`: row `i` is hash `i * 2654435761 + (k + 1) *
/// 0x9E3779B9` (mod 2^32) at time `100 + 30 * i`.
fn rows(k: u8) -> Vec<(u32, u32)> {
    (0..400u64)
        .map(|i| {
            let hash = (i * 2_654_435_761 + (u64::from(k) + 1) * 0x9E37_79B9) % (1 << 32);
            (hash as u32, 100 + 30 * i as u32)
        })
        .collect()
}

fn main() {
    let Some(dir) = std::env::args().nth(1) else {
        eprintln!("usage: demo_catalog DIR");
        std::process::exit(2);
    };
    let mut store = CatalogStore::create(&dir).expect("a new catalog directory");
    for k in 0..3 {
        store.upsert(key_of(k), 1, rows(k)).expect("an upsert");
    }
    store.save().expect("a save");
    println!("{dir}: 3 references, 400 rows each");
}
