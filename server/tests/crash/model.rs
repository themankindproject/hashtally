//! What the harness knows a node holds: the writes it sends, what each must
//! answer, and the catalog a run of them leaves, kept in memory and
//! computed from the rules of the specification alone.
//!
//! The rules (specification, "Data and write semantics"): a change to a key
//! at a version the key already has, or an older one, is `ignored`; a
//! removal leaves a record at its version, so a late upsert is ignored; an
//! upsert of a key with no live reference is `added`, of one with a live
//! reference `replaced`. Nothing here asks the server.

use std::fmt::Write as _;

use hashtally::ReferenceDigest;
use serde_json::{Value, json};

use crate::rng::Rng;

/// The first four bytes of every key the harness writes, so that a key the
/// node holds that it never wrote cannot be mistaken for one.
const KEY_PREFIX: [u8; 4] = *b"htcr";

/// The hashes of a reference are drawn from this many, so that references
/// share them and the catalog's lists hold many.
const HASH_SPACE: u64 = 2_000;

/// A key: 16 bytes.
pub type Key = [u8; 16];

/// The key of reference number `index`.
pub fn key_of(index: usize) -> Key {
    let mut key = [0u8; 16];
    key[..4].copy_from_slice(&KEY_PREFIX);
    key[12..].copy_from_slice(&(index as u32).to_be_bytes());
    key
}

/// A key as the API writes it: a UUID, lowercase.
pub fn uuid(key: &Key) -> String {
    let mut text = String::with_capacity(36);
    for (at, byte) in key.iter().enumerate() {
        if matches!(at, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        write!(text, "{byte:02x}").expect("a string takes text");
    }
    text
}

/// A write of one reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// Add or replace the reference of `key`: the rows are those of
    /// [`rows_of`] for the key, the version and the variant, which tells two
    /// upserts of one version apart, so that an upsert the node must ignore
    /// cannot be mistaken for one it applied.
    Upsert {
        key: usize,
        version: u64,
        variant: u32,
    },
    /// Remove the reference of `key` at `version`.
    Remove { key: usize, version: u64 },
}

impl Op {
    /// The reference the write is of.
    pub fn key(self) -> usize {
        match self {
            Self::Upsert { key, .. } | Self::Remove { key, .. } => key,
        }
    }

    /// The version it is made at.
    pub fn version(self) -> u64 {
        match self {
            Self::Upsert { version, .. } | Self::Remove { version, .. } => version,
        }
    }

    /// The rows an upsert carries; none for a removal.
    pub fn rows(self) -> Vec<(u32, u32)> {
        match self {
            Self::Upsert {
                key,
                version,
                variant,
            } => rows_of(key, version, variant),
            Self::Remove { .. } => Vec::new(),
        }
    }
}

/// What a write did, as a node answers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// An upsert of a key with no live reference.
    Added,
    /// An upsert that replaced an older version.
    Replaced,
    /// A removal that took.
    Removed,
    /// A write at a version the key has or has passed.
    Ignored,
}

impl Status {
    /// The status a node's answer names, if it is one.
    pub fn parse(word: &str) -> Option<Self> {
        match word {
            "added" => Some(Self::Added),
            "replaced" => Some(Self::Replaced),
            "removed" => Some(Self::Removed),
            "ignored" => Some(Self::Ignored),
            _ => None,
        }
    }
}

/// What the node holds of a key it has heard of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Known {
    /// The version of the last change that took.
    pub version: u64,
    /// Whether the key has a live reference.
    pub live: bool,
    /// The variant of the upsert that made the reference; 0 for a removal.
    pub variant: u32,
}

/// The references of one writer: the keys `base` to `base + keys.len()`.
/// Each writer owns its keys alone and sends one request at a time, so a
/// write's answer follows from the writes the writer has had answered, and
/// the order in which different writers' writes reach the log cannot change
/// what any key holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Model {
    /// The index of the first key.
    pub base: usize,
    /// What the node holds of each key, or nothing for a key it has never
    /// been written.
    pub keys: Vec<Option<Known>>,
}

impl Model {
    /// A model of keys `base` to `base + count`, all unknown.
    pub fn new(base: usize, count: usize) -> Self {
        Self {
            base,
            keys: vec![None; count],
        }
    }

    /// What is known of key number `index`.
    pub fn get(&self, index: usize) -> Option<Known> {
        self.keys[index - self.base]
    }

    /// Apply a write and say what the node must answer.
    pub fn apply(&mut self, op: Op) -> Status {
        let known = &mut self.keys[op.key() - self.base];
        match op {
            Op::Upsert {
                version, variant, ..
            } => {
                let status = match known {
                    Some(k) if version <= k.version => return Status::Ignored,
                    Some(Known { live: true, .. }) => Status::Replaced,
                    _ => Status::Added,
                };
                *known = Some(Known {
                    version,
                    live: true,
                    variant,
                });
                status
            }
            Op::Remove { version, .. } => {
                if known.is_some_and(|k| version <= k.version) {
                    return Status::Ignored;
                }
                *known = Some(Known {
                    version,
                    live: false,
                    variant: 0,
                });
                Status::Removed
            }
        }
    }
}

/// The rows of the reference of `key` written at `version` as `variant`:
/// 1 to 40 of them, now and then 300 to 400 so that a log record is large and a
/// segment rolls within one, now and then one twice (a node holds it once).
pub fn rows_of(key: usize, version: u64, variant: u32) -> Vec<(u32, u32)> {
    let mut rng = Rng::stream(
        (key as u64) << 32 | u64::from(variant),
        version.wrapping_mul(0x9E37_79B9),
    );
    let count = if rng.chance(3) {
        rng.between(300, 400)
    } else {
        rng.between(1, 40)
    };
    let mut rows: Vec<(u32, u32)> = (0..count)
        .map(|_| (rng.below(HASH_SPACE) as u32, rng.below(100_000) as u32))
        .collect();
    if rng.chance(15) {
        rows.push(rows[0]);
    }
    rows
}

/// A reference's rows as a request carries them: 8 bytes each, the hash
/// then the time, little-endian.
pub fn row_bytes(rows: &[(u32, u32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// How many distinct rows a reference has, and their checksum: what a
/// node's digest of the reference holds.
pub fn distinct(rows: &[(u32, u32)]) -> (u64, u64) {
    let mut rows = rows.to_vec();
    rows.sort_unstable();
    rows.dedup();
    let checksum = rows.iter().fold(0u64, |sum, &(h, t)| {
        sum.wrapping_add(ReferenceDigest::row_checksum(h, t))
    });
    (rows.len() as u64, checksum)
}

/// The digest line a node must give for a live key: its version, the
/// distinct rows and their checksum.
pub fn digest_line(key: usize, known: Known) -> Value {
    let (rows, checksum) = distinct(&rows_of(key, known.version, known.variant));
    json!({
        "key": uuid(&key_of(key)),
        "version": known.version,
        "rows": rows,
        "checksum": checksum.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_versions_decide() {
        let mut model = Model::new(10, 3);
        let up = |key, version, variant| Op::Upsert {
            key,
            version,
            variant,
        };
        let rm = |key, version| Op::Remove { key, version };
        assert_eq!(model.apply(up(10, 5, 0)), Status::Added);
        assert_eq!(model.apply(up(10, 5, 1)), Status::Ignored);
        assert_eq!(model.apply(up(10, 4, 1)), Status::Ignored);
        assert_eq!(model.apply(up(10, 6, 1)), Status::Replaced);
        assert_eq!(model.apply(rm(10, 6)), Status::Ignored);
        assert_eq!(model.apply(rm(10, 7)), Status::Removed);
        assert_eq!(model.apply(up(10, 7, 2)), Status::Ignored);
        assert_eq!(model.apply(up(10, 8, 2)), Status::Added);
        assert_eq!(model.apply(rm(11, 3)), Status::Removed);
        assert_eq!(model.apply(rm(11, 3)), Status::Ignored);
        assert_eq!(model.apply(rm(11, 4)), Status::Removed);
        assert_eq!(
            model.get(10),
            Some(Known {
                version: 8,
                live: true,
                variant: 2
            })
        );
        assert_eq!(model.get(12), None);
    }

    #[test]
    fn a_key_is_a_uuid_and_rows_repeat() {
        assert_eq!(
            uuid(&key_of(0x0102_0304)),
            "68746372-0000-0000-0000-000001020304"
        );
        assert_eq!(rows_of(3, 9, 1), rows_of(3, 9, 1));
        assert_ne!(rows_of(3, 9, 1), rows_of(3, 9, 2));
        assert_eq!(row_bytes(&[(1, 2)]), [1, 0, 0, 0, 2, 0, 0, 0]);
    }
}
