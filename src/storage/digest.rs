//! Reference digests (`mmap`): one short summary per live keyed reference, equal between
//! two catalogs that hold the same data.
//!
//! A [`ReferenceDigest`] is a reference's key, its version, its row count and a
//! checksum of its rows. The checksum is the sum, modulo 2<sup>64</sup>, of
//! [`ReferenceDigest::row_checksum`] over the reference's distinct `(hash, time)`
//! rows: a sum does not depend on the order of its terms, and a row counts
//! once however many times it was added, so two catalogs that hold the same
//! rows for a key give the same digest whatever their segment layout, their
//! merges, the coding of their references or the order the rows came in. A
//! row that differs (another hash, another time, one more or one less)
//! changes the checksum, and with it the digest, except with probability
//! 2<sup>-64</sup>; a different version or key shows in its own field.
//!
//! The row checksum is XXH64 with seed 0 of the row's eight bytes, which is
//! what a system that holds the same rows as `(hash UInt32, t_anchor UInt32)`
//! reproduces with one query: `ClickHouse`'s `xxHash64` of the row as a
//! `UInt64`, summed with `sum`. The usage guide writes it out.
//!
//! [`ReferenceDigests::compute`] makes them all in one pass over the catalog's
//! postings, which is what a restore drill (a restored store against a
//! follower) and a reconciliation against another store of the same
//! references compare.

use alloc::vec::Vec;
use core::fmt;
use core::ops::Range;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use crate::util::par::{hardware, lock, run_tasks, slots};
use crate::{Catalog, Key, Keys, Segment};

/// The summary of one live keyed reference: what two catalogs that hold
/// the same data agree on, and what differs when a row does.
///
/// What the checksum is made of is [`ReferenceDigest::row_checksum`].
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReferenceDigest {
    /// The caller's key of the reference.
    pub key: Key,
    /// The version the reference was added with: the key's latest.
    pub version: u64,
    /// The reference's distinct `(hash, time)` rows.
    pub rows: u64,
    /// The sum, modulo 2<sup>64</sup>, of [`ReferenceDigest::row_checksum`] over
    /// those rows; 0 for a reference without rows.
    pub checksum: u64,
}

const P1: u64 = 0x9E37_79B1_85EB_CA87;
const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const P3: u64 = 0x1656_67B1_9E37_79F9;
const P4: u64 = 0x85EB_CA77_C2B2_AE63;
const P5: u64 = 0x27D4_EB2F_1656_67C5;

impl ReferenceDigest {
    /// What one row adds to its reference's checksum: XXH64 with seed 0 of
    /// the row's eight bytes, `hash` and then `time`, each as a
    /// little-endian `u32`. Those are the bytes of a row in the HTTP API's
    /// bodies, and of the `u64` `hash | time << 32`.
    ///
    /// The definition is XXH64 and nothing of this crate's, so a system with
    /// an XXH64 of its own can reproduce a checksum from the same rows:
    /// `ClickHouse`'s `xxHash64` of that `UInt64` gives this value, and so
    /// does Python's `xxhash.xxh64_intdigest(struct.pack('<II', hash, time))`.
    /// Four multiplications for the eight bytes, a few nanoseconds.
    ///
    /// # Examples
    ///
    /// ```
    /// use hashtally::ReferenceDigest;
    ///
    /// assert_eq!(ReferenceDigest::row_checksum(1, 0), 11_468_921_228_449_061_269);
    /// assert_eq!(
    ///     ReferenceDigest::row_checksum(123_456_789, 987_654_321),
    ///     2_222_244_351_832_916_486
    /// );
    /// ```
    #[must_use]
    #[inline]
    pub const fn row_checksum(hash: u32, time: u32) -> u64 {
        // XXH64's path for eight bytes of input: one round of the 8-byte
        // loop, no 4-byte or 1-byte tail, then the avalanche.
        let row = hash as u64 | (time as u64) << 32;
        let mut h = P5.wrapping_add(8);
        h ^= row.wrapping_mul(P2).rotate_left(31).wrapping_mul(P1);
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        h ^= h >> 33;
        h = h.wrapping_mul(P2);
        h ^= h >> 29;
        h = h.wrapping_mul(P3);
        h ^ (h >> 32)
    }
}

/// The rows of one reference id as the pass sums them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Sum {
    checksum: u64,
    rows: u64,
}

/// The digests of every live keyed reference of a catalog, sorted by key.
///
/// [`ReferenceDigests::compute`] makes them in one pass over the catalog's
/// postings; [`iter`](ReferenceDigests::iter) walks them in key order and
/// [`get`](ReferenceDigests::get) finds one by key. A live reference without
/// a key (one added with [`CatalogStore::add`](crate::CatalogStore::add)) has no
/// digest, and neither has a removed key.
///
/// # Memory
///
/// What is kept is the sums, 16 bytes per reference id (the ids of removed
/// references too, which a catalog never reuses), and the ids of the digests
/// in key order, 4 bytes per live keyed reference; the keys and versions
/// are read from the [`Keys`] it borrows when a digest is made. A pass on
/// several threads sums on each its own 16 bytes per id and adds them
/// together at the end, so its peak is that many times the first, and it
/// takes no more threads than keep that under 256 MiB.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), hashtally::StorageError> {
/// use hashtally::{CatalogStore, ReferenceDigests};
/// # let dir = std::env::temp_dir().join(format!("hashtally-doc-digests-{}", std::process::id()));
/// # let _ = std::fs::remove_dir_all(&dir);
///
/// let mut store = CatalogStore::create(&dir)?;
/// store.upsert([1; 16], 7, [(100, 0), (101, 10)])?;
/// store.upsert([2; 16], 3, [(100, 5), (102, 15), (102, 15)])?;
///
/// let digests = ReferenceDigests::compute(store.catalog(), store.keys(), 1);
/// let one = digests.get(&[2; 16]).expect("the key is live");
/// // The duplicate row counts once.
/// assert_eq!((one.version, one.rows), (3, 2));
/// assert_eq!(digests.iter().map(|d| d.key[0]).collect::<Vec<_>>(), [1, 2]);
/// # drop(store);
/// # std::fs::remove_dir_all(&dir)?;
/// # Ok(())
/// # }
/// ```
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub struct ReferenceDigests<'a> {
    keys: &'a Keys,
    /// The ids of the live keyed references, by key.
    order: Vec<u32>,
    /// The sums of each reference id, as far as one was counted.
    sums: Vec<Sum>,
}

/// Postings below which a pass runs on the calling thread: below this,
/// starting threads costs more than it saves.
const PARALLEL_MIN: usize = 1 << 20;

/// Hashes a task of a pass walks, at most. A task is a few hundred
/// thousand postings of a catalog with runs of a dozen; many tasks per
/// thread keep a slow one (a run of a popular hash) from holding the rest
/// up.
const TASK_KEYS: usize = 1 << 15;

/// Bytes the sums of all the threads of a pass may take together.
const SUMS_BYTES: usize = 256 << 20;

impl<'a> ReferenceDigests<'a> {
    /// The digests of every live reference of `catalog` that has a key in
    /// `keys`: the catalog and keys of a [`CatalogStore`](crate::CatalogStore) or
    /// a [`MappedDir`](crate::MappedDir), which belong together.
    ///
    /// The pass reads every posting once, in order, so it takes time
    /// proportional to the catalog's postings and reads the whole of a
    /// mapped catalog's files, the times included. It runs on up to
    /// `threads` threads (the calling thread among them, at most the
    /// hardware's, and one for a catalog of under 2<sup>20</sup> postings)
    /// that each take a stretch of a segment's hashes at a time. Neither the
    /// digests nor their order depend on the number of threads.
    #[must_use]
    pub fn compute(catalog: &Catalog, keys: &'a Keys, threads: usize) -> Self {
        let ids = catalog.reference_count();
        let mut order: Vec<u32> = Vec::with_capacity(keys.len());
        order
            .extend((0..ids as u32).filter(|&id| catalog.is_live(id) && keys.record(id).is_some()));
        if order.is_empty() {
            return Self {
                keys,
                order,
                sums: Vec::new(),
            };
        }
        order.sort_unstable_by(|&a, &b| key_of(keys, a).cmp(key_of(keys, b)));
        let threads = if catalog.posting_count() < PARALLEL_MIN {
            1
        } else {
            threads.clamp(1, hardware())
        };
        Self {
            keys,
            order,
            sums: sums_of(catalog, threads, TASK_KEYS),
        }
    }

    /// The number of digests: live references that have a key.
    #[must_use]
    pub fn len(&self) -> usize {
        self.order.len()
    }

    /// Whether there is no live reference with a key.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// The digests in order of key, the bytes of the keys compared as
    /// unsigned numbers (which is the order of their UUID strings).
    pub fn iter(
        &self,
    ) -> impl ExactSizeIterator<Item = ReferenceDigest> + DoubleEndedIterator + '_ {
        self.order.iter().map(|&id| self.digest(id))
    }

    /// The digest of the live reference that has `key`, or `None`
    /// when the key is unknown or was removed. A search of the digests
    /// by key, `O(log n)` lookups.
    #[must_use]
    pub fn get(&self, key: &Key) -> Option<ReferenceDigest> {
        let at = self
            .order
            .binary_search_by(|&id| key_of(self.keys, id).cmp(key))
            .ok()?;
        Some(self.digest(self.order[at]))
    }

    /// Heap bytes held, approximately: see the type's notes on memory.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.order.capacity() * size_of::<u32>() + self.sums.capacity() * size_of::<Sum>()
    }

    fn digest(&self, id: u32) -> ReferenceDigest {
        let &(key, version) = self
            .keys
            .record(id)
            .expect("a digest is made for an id that has a record");
        let sum = self.sums.get(id as usize).copied().unwrap_or_default();
        ReferenceDigest {
            key,
            version,
            rows: sum.rows,
            checksum: sum.checksum,
        }
    }
}

impl fmt::Debug for ReferenceDigests<'_> {
    /// Counted rather than listed: one digest per live keyed reference.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReferenceDigests")
            .field("len", &self.order.len())
            .finish_non_exhaustive()
    }
}

/// The key of an id that has a record.
fn key_of(keys: &Keys, id: u32) -> &Key {
    &keys
        .record(id)
        .expect("a digest is made for an id that has a record")
        .0
}

/// The sums of every reference id of `catalog`, one entry per id up to the
/// largest any posting has, on up to `threads` threads that take `task_keys`
/// hashes of a segment at a time.
fn sums_of(catalog: &Catalog, threads: usize, task_keys: usize) -> Vec<Sum> {
    let buffered = catalog.buffered();
    let segments: Vec<&Segment> = catalog.segments().chain(buffered.as_ref()).collect();
    // A posting's reference is below the catalog's ids; sizing to the
    // largest any segment holds makes the pass total whatever a damaged
    // directory's segments claim.
    let ids = segments
        .iter()
        .filter_map(|segment| segment.max_reference())
        .map(|max| max as usize + 1)
        .fold(catalog.reference_count(), usize::max);
    let tasks: Vec<(usize, Range<usize>)> = segments
        .iter()
        .enumerate()
        .flat_map(|(s, segment)| {
            let keys = segment.hash_count();
            (0..keys)
                .step_by(task_keys.max(1))
                .map(move |from| (s, from..(from + task_keys.max(1)).min(keys)))
        })
        .collect();
    let threads = threads
        .min(SUMS_BYTES / (ids.max(1) * size_of::<Sum>()))
        .min(tasks.len())
        .max(1);
    if threads == 1 {
        let mut sums = vec![Sum::default(); ids];
        for (s, keys) in tasks {
            add_rows(segments[s], keys, &mut sums);
        }
        return sums;
    }
    let next = AtomicUsize::new(0);
    let done = slots::<Vec<Sum>>(threads);
    run_tasks(threads, threads, |worker| {
        let mut sums = vec![Sum::default(); ids];
        while let Some((s, keys)) = tasks.get(next.fetch_add(1, Relaxed)) {
            add_rows(segments[*s], keys.clone(), &mut sums);
        }
        *lock(&done[worker]) = Some(sums);
    });
    // A thread that could not be started left its share to the others,
    // and the calling thread always works.
    let mut parts = done
        .into_iter()
        .filter_map(|slot| slot.into_inner().unwrap_or_else(PoisonError::into_inner));
    let mut total = parts.next().expect("the calling thread sums its share");
    for part in parts {
        for (sum, add) in total.iter_mut().zip(part) {
            sum.checksum = sum.checksum.wrapping_add(add.checksum);
            sum.rows += add.rows;
        }
    }
    total
}

/// Add every posting of the runs of `segment`'s hashes `keys` to the sums of
/// its reference. `sums` has an entry for every reference the segment holds.
fn add_rows(segment: &Segment, keys: Range<usize>, sums: &mut [Sum]) {
    segment.for_each_posting(keys, |hash, reference, time| {
        let sum = &mut sums[reference as usize];
        sum.checksum = sum
            .checksum
            .wrapping_add(ReferenceDigest::row_checksum(hash, time));
        sum.rows += 1;
    });
}

#[cfg(test)]
mod tests {
    use alloc::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::RefCoding;
    use crate::util::test_util::Rng;

    /// XXH64 as its specification gives it, for any length: the reference
    /// that the eight-byte path of [`ReferenceDigest::row_checksum`] is held to.
    fn xxh64(data: &[u8], seed: u64) -> u64 {
        let word = |at: &[u8]| u64::from_le_bytes(at[..8].try_into().expect("8 bytes"));
        let round = |acc: u64, input: u64| {
            acc.wrapping_add(input.wrapping_mul(P2))
                .rotate_left(31)
                .wrapping_mul(P1)
        };
        let merge =
            |acc: u64, value: u64| (acc ^ round(0, value)).wrapping_mul(P1).wrapping_add(P4);
        let mut rest = data;
        let mut h = if data.len() >= 32 {
            let mut v = [
                seed.wrapping_add(P1).wrapping_add(P2),
                seed.wrapping_add(P2),
                seed,
                seed.wrapping_sub(P1),
            ];
            while rest.len() >= 32 {
                for (i, lane) in v.iter_mut().enumerate() {
                    *lane = round(*lane, word(&rest[8 * i..]));
                }
                rest = &rest[32..];
            }
            let joined = v[0]
                .rotate_left(1)
                .wrapping_add(v[1].rotate_left(7))
                .wrapping_add(v[2].rotate_left(12))
                .wrapping_add(v[3].rotate_left(18));
            v.iter().fold(joined, |h, &lane| merge(h, lane))
        } else {
            seed.wrapping_add(P5)
        };
        h = h.wrapping_add(data.len() as u64);
        while rest.len() >= 8 {
            h = (h ^ round(0, word(rest)))
                .rotate_left(27)
                .wrapping_mul(P1)
                .wrapping_add(P4);
            rest = &rest[8..];
        }
        if rest.len() >= 4 {
            let four = u64::from(u32::from_le_bytes(rest[..4].try_into().expect("4 bytes")));
            h = (h ^ four.wrapping_mul(P1))
                .rotate_left(23)
                .wrapping_mul(P2)
                .wrapping_add(P3);
            rest = &rest[4..];
        }
        for &byte in rest {
            h = (h ^ u64::from(byte).wrapping_mul(P5))
                .rotate_left(11)
                .wrapping_mul(P1);
        }
        h ^= h >> 33;
        h = h.wrapping_mul(P2);
        h ^= h >> 29;
        h = h.wrapping_mul(P3);
        h ^ (h >> 32)
    }

    /// The reference implementation is XXH64: the values `ClickHouse` 24.8
    /// and 25.8 (`xxHash64`) and Python's `xxhash` give, one for each path
    /// through the algorithm.
    #[test]
    fn the_reference_xxh64_gives_the_known_values() {
        let known: [(&[u8], u64); 6] = [
            (b"", 17_241_709_254_077_376_921),
            (b"a", 15_154_266_338_359_012_955),
            (b"Hello, world!", 17_691_043_854_468_224_118),
            (
                b"The quick brown fox jumps over the lazy dog, again and again and again",
                820_183_466_028_621_060,
            ),
            (
                b"0123456789abcdef0123456789abcdef",
                7_217_744_722_875_508_421,
            ),
            (
                b"abcdefghijklmnopqrstuvwxyz0123456789ABCDEF",
                1_539_807_644_204_849_525,
            ),
        ];
        for (input, want) in known {
            assert_eq!(
                xxh64(input, 0),
                want,
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    /// A row's checksum is XXH64 of its eight bytes, which `ClickHouse`'s
    /// `xxHash64(bitOr(toUInt64(hash), bitShiftLeft(toUInt64(time), 32)))` gives
    /// as well: the values below are what it returned.
    #[test]
    fn a_rows_checksum_is_xxh64_of_its_eight_bytes() {
        let from_clickhouse = [
            (0, 0, 3_803_688_792_395_291_579),
            (1, 0, 11_468_921_228_449_061_269),
            (0, 1, 14_582_801_687_385_121_449),
            (3_735_928_559, 12_345, 16_759_420_702_036_740_884),
            (u32::MAX, u32::MAX, 9_642_548_396_912_002_761),
            (123_456_789, 987_654_321, 2_222_244_351_832_916_486),
            (7, 168_749, 16_108_847_182_202_270_275),
        ];
        for (hash, time, want) in from_clickhouse {
            assert_eq!(
                ReferenceDigest::row_checksum(hash, time),
                want,
                "row ({hash}, {time})"
            );
        }
        let mut rng = Rng(0x5848_4836_3400_0001);
        for _ in 0..2_000 {
            let (hash, time) = (rng.bits(32), rng.bits(32));
            let mut bytes = [0u8; 8];
            bytes[..4].copy_from_slice(&hash.to_le_bytes());
            bytes[4..].copy_from_slice(&time.to_le_bytes());
            assert_eq!(
                ReferenceDigest::row_checksum(hash, time),
                xxh64(&bytes, 0),
                "row ({hash}, {time})"
            );
        }
    }

    /// The sums of each id a naive pass would make: a set of rows, so that
    /// a duplicate counts once.
    fn model(references: &[Vec<(u32, u32)>]) -> Vec<Sum> {
        references
            .iter()
            .map(|rows| {
                let set: BTreeSet<(u32, u32)> = rows.iter().copied().collect();
                Sum {
                    checksum: set.iter().fold(0u64, |acc, &(h, t)| {
                        acc.wrapping_add(ReferenceDigest::row_checksum(h, t))
                    }),
                    rows: set.len() as u64,
                }
            })
            .collect()
    }

    /// A reference's rows: some hashes shared with the others and some
    /// repeated, and times that repeat so that rows are duplicated.
    fn rows(rng: &mut Rng, n: usize) -> Vec<(u32, u32)> {
        (0..n)
            .map(|_| (rng.below(400) as u32 * 3, rng.below(30) as u32 * 5))
            .collect()
    }

    /// Every number of threads and every size of task gives the sums of
    /// the model, over a catalog of several segments, with references
    /// removed and a reference without rows.
    #[test]
    fn the_sums_do_not_depend_on_threads_or_task_size() {
        let mut rng = Rng(0x5848_4836_3400_0002);
        for coding in [RefCoding::Packed, RefCoding::Gaps] {
            let mut catalog = Catalog::new();
            catalog.set_ref_coding(coding);
            let mut references = Vec::new();
            for r in 0..70 {
                let n = if r == 3 {
                    0
                } else {
                    1 + rng.below(120) as usize
                };
                let rows = rows(&mut rng, n);
                assert_eq!(catalog.add(rows.iter().copied()), r);
                references.push(rows);
            }
            for r in [5u32, 40, 41] {
                assert!(catalog.remove(r));
            }
            assert!(catalog.segment_count() > 1, "several segments");
            let want = model(&references);
            let live = |sums: &[Sum]| -> Vec<(u32, Sum)> {
                (0..70u32)
                    .filter(|&id| catalog.is_live(id))
                    .map(|id| (id, sums[id as usize]))
                    .collect()
            };
            let expected = live(&want);
            for (threads, task_keys) in [(1, usize::MAX), (1, 1), (2, 1), (3, 5), (4, 64), (8, 1)] {
                let sums = sums_of(&catalog, threads, task_keys);
                assert_eq!(
                    live(&sums),
                    expected,
                    "{coding:?}, {threads} threads, tasks of {task_keys} hashes"
                );
            }
        }
    }

    /// The same references with other ids, added in another order, are the
    /// same digests by key; so are the references of a catalog and the
    /// ones its segments are merged into.
    #[test]
    fn digests_are_by_key_whatever_the_ids_and_the_segments() {
        let mut rng = Rng(0x5848_4836_3400_0003);
        let dir = crate::util::test_util::TempDir::new("digest-ids");
        let by_key: BTreeMap<u8, Vec<(u32, u32)>> =
            (1..=25).map(|k| (k, rows(&mut rng, 40))).collect();
        let key = |k: u8| -> Key { [k; 16] };
        let digests_of = |order: Vec<u8>, name: &str, compact: bool| {
            let mut store = crate::CatalogStore::create(dir.0.join(name)).expect("a store");
            for (n, k) in order.into_iter().enumerate() {
                store
                    .upsert(key(k), 10 + u64::from(k), by_key[&k].iter().copied())
                    .expect("an upsert");
                if compact && n % 7 == 6 {
                    store.compact().expect("a compaction");
                }
            }
            if compact {
                store.compact().expect("a compaction");
            }
            let digests = ReferenceDigests::compute(store.catalog(), store.keys(), 1);
            digests.iter().collect::<Vec<_>>()
        };
        let forward: Vec<u8> = (1..=25).collect();
        let backward: Vec<u8> = (1..=25).rev().collect();
        let a = digests_of(forward.clone(), "a", false);
        assert_eq!(a.len(), 25);
        assert_eq!(a, digests_of(backward, "b", true));
        assert_eq!(a, digests_of(forward, "c", true));
        let want = model(&by_key.values().cloned().collect::<Vec<_>>());
        for (digest, (k, sum)) in a.iter().zip(by_key.keys().zip(want)) {
            assert_eq!(
                (digest.key, digest.version, digest.rows, digest.checksum),
                (key(*k), 10 + u64::from(*k), sum.rows, sum.checksum)
            );
        }
    }

    /// The digests of a catalog with a write buffer are those of the same
    /// catalog with its buffer flushed.
    #[test]
    fn the_buffer_is_summed_with_the_segments() {
        let mut rng = Rng(0xB0FF_D16E);
        let mut cat = Catalog::new();
        cat.set_buffer_limit(Some(3_000));
        for _ in 0..40 {
            let n = rng.below(400) as usize;
            cat.add((0..n).map(|_| (rng.bits(12), rng.below(500) as u32)));
        }
        cat.remove(37);
        assert!(cat.buffered_postings() > 0 && cat.segment_count() > 0);
        let mut flushed = cat.clone();
        flushed.flush();
        // Removed references are left out of a flush; their sums are not
        // asked for.
        let live = |sums: Vec<Sum>| -> Vec<(usize, Sum)> {
            sums.into_iter()
                .enumerate()
                .filter(|&(id, _)| cat.is_live(id as u32))
                .collect()
        };
        assert_eq!(live(sums_of(&cat, 2, 64)), live(sums_of(&flushed, 2, 64)));
    }
}
