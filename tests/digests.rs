//! Reference digests (`mmap` feature): two catalogs that hold the same data give
//! the same digests, however they came by it, and any row that differs
//! changes the digest of its reference and of no other.
#![cfg(feature = "mmap")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use hashtally::{
    Catalog, CatalogStore, Key, MappedDir, RefCoding, ReferenceDigest, ReferenceDigests, Upsert,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Shuffle in place (Fisher-Yates).
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-digests-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a fresh directory");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn key(n: u32) -> Key {
    let mut key = [0xC3; 16];
    key[12..].copy_from_slice(&n.to_be_bytes());
    key
}

/// What a store holds: the version and the distinct rows of each key.
type Content = BTreeMap<Key, (u64, BTreeSet<(u32, u32)>)>;

/// Rows over a small range of hashes, so that references share hashes and
/// repeat them, with the odd duplicate among them.
fn rows(rng: &mut Rng, n: usize) -> Vec<(u32, u32)> {
    let mut rows: Vec<(u32, u32)> = (0..n)
        .map(|_| (rng.below(500) as u32 * 11, rng.below(2_000) as u32))
        .collect();
    if let Some(&first) = rows.first() {
        rows.push(first);
    }
    rows
}

fn content(rng: &mut Rng, keys: u32) -> Content {
    (0..keys)
        .map(|k| {
            let n = 30 + rng.below(60) as usize;
            let rows = rows(rng, n);
            (key(k), (100 + u64::from(k), rows.into_iter().collect()))
        })
        .collect()
}

/// The digests a naive pass over `content` makes, by key.
fn model(content: &Content) -> Vec<ReferenceDigest> {
    content
        .iter()
        .map(|(&key, (version, rows))| ReferenceDigest {
            key,
            version: *version,
            rows: rows.len() as u64,
            checksum: rows.iter().fold(0u64, |sum, &(hash, time)| {
                sum.wrapping_add(ReferenceDigest::row_checksum(hash, time))
            }),
        })
        .collect()
}

fn digests(catalog: &Catalog, keys: &hashtally::Keys, threads: usize) -> Vec<ReferenceDigest> {
    let digests = ReferenceDigests::compute(catalog, keys, threads);
    let listed: Vec<ReferenceDigest> = digests.iter().collect();
    assert_eq!(listed.len(), digests.len());
    assert!(
        listed.windows(2).all(|w| w[0].key < w[1].key),
        "sorted by key"
    );
    for digest in &listed {
        assert_eq!(digests.get(&digest.key), Some(*digest));
    }
    listed
}

fn store_digests(store: &CatalogStore) -> Vec<ReferenceDigest> {
    digests(store.catalog(), store.keys(), 1)
}

fn mapped_digests(dir: &std::path::Path) -> Vec<ReferenceDigest> {
    let mapped = MappedDir::map(dir).expect("the directory maps");
    digests(&mapped.catalog, &mapped.keys, 2)
}

/// Add every key of `content` in the order given, plainly.
fn plain_store(dir: &std::path::Path, content: &Content) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a store");
    for (&key, (version, rows)) in content {
        let added = store.upsert(key, *version, rows.iter().copied());
        assert!(matches!(added, Ok(Upsert::Added { .. })));
    }
    store
}

#[test]
fn two_stores_with_the_same_content_give_the_same_digests() {
    let mut rng = Rng(0xD16E_5701);
    let scratch = TempDir::new("same");
    let content = content(&mut rng, 60);
    let want = model(&content);

    // A: plainly, in key order, one segment per reference merged as the
    // catalog likes, saved.
    let mut a = plain_store(&scratch.0.join("a"), &content);
    a.save().expect("a save");
    assert_eq!(store_digests(&a), want);
    assert_eq!(mapped_digests(&scratch.0.join("a")), want);

    // B: shuffled keys; each first at an older version with other rows,
    // then replaced by the final rows in another order and with every
    // duplicate repeated; keys that were never kept added and removed, and
    // one removed and added back; references as gaps; compactions in
    // between; saved and reopened.
    let mut order: Vec<Key> = content.keys().copied().collect();
    rng.shuffle(&mut order);
    let dir = scratch.0.join("b");
    let mut b = CatalogStore::create(&dir).expect("a store");
    b.set_ref_coding(RefCoding::Gaps);
    for (n, &key) in order.iter().enumerate() {
        let (version, final_rows) = &content[&key];
        let stale = rows(&mut rng, 40);
        b.upsert(key, version - 50, stale)
            .expect("an older version");
        let mut rows: Vec<(u32, u32)> = final_rows.iter().copied().collect();
        rows.extend(final_rows.iter().copied().take(5));
        rng.shuffle(&mut rows);
        let replaced = b.upsert(key, *version, rows).expect("the final version");
        assert!(matches!(replaced, Upsert::Replaced { .. }));
        if n % 9 == 8 {
            b.compact_deltas().expect("a compaction");
        }
        if n % 13 == 12 {
            let gone = key_not_kept(n as u32);
            b.upsert(gone, 7, rows_for(&mut rng)).expect("an upsert");
            assert!(b.remove_key(gone, 8).expect("a removal"));
        }
    }
    let back = order[3];
    let (version, final_rows) = &content[&back];
    b.remove_key(back, version + 1).expect("a removal");
    // Added back at a later version: a digest of that version, so A holds
    // it at that version too.
    b.upsert(back, version + 2, final_rows.iter().copied())
        .expect("added back");
    let mut content_b = content.clone();
    content_b.get_mut(&back).expect("a key of the content").0 = version + 2;
    b.compact().expect("a full compaction");
    b.save().expect("a save");
    let want_b = model(&content_b);
    assert_eq!(store_digests(&b), want_b);
    assert_eq!(mapped_digests(&dir), want_b);
    drop(b);
    let reopened = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(store_digests(&reopened), want_b);

    // The same content as A's, once A holds that one key at that version
    // too: the digests are equal, entry for entry.
    a.upsert(back, version + 2, final_rows.iter().copied())
        .expect("a newer version");
    assert_eq!(store_digests(&a), store_digests(&reopened));
    assert_eq!(store_digests(&a), want_b);
    assert_eq!(store_digests(&a).len(), content.len());
}

fn key_not_kept(n: u32) -> Key {
    key(10_000 + n)
}

fn rows_for(rng: &mut Rng) -> Vec<(u32, u32)> {
    rows(rng, 12)
}

/// A reference's rows changed by one mutation, and whether the set of
/// rows is still the same.
fn mutate(rng: &mut Rng, rows: &BTreeSet<(u32, u32)>) -> (BTreeSet<(u32, u32)>, &'static str) {
    let mut list: Vec<(u32, u32)> = rows.iter().copied().collect();
    let at = rng.below(list.len() as u64) as usize;
    let (hash, time) = list[at];
    let kind = rng.below(8);
    let name = match kind {
        0 => {
            list[at].0 = hash ^ (1 << rng.below(32));
            "another hash"
        }
        1 => {
            list[at].1 = time ^ (1 << rng.below(32));
            "another time"
        }
        2 => {
            list.remove(at);
            "one row fewer"
        }
        3 => {
            list.push((rng.next() as u32, rng.next() as u32));
            "one row more"
        }
        4 => {
            // Two rows trade their times: the same hashes, the same times,
            // other rows.
            let other = rng.below(list.len() as u64) as usize;
            let (h2, t2) = list[other];
            list[at].1 = t2;
            list[other].1 = time;
            if h2 == hash || t2 == time {
                "two rows trade times (a no-op)"
            } else {
                "two rows trade times"
            }
        }
        5 => {
            list.push((hash, time));
            "a row repeated"
        }
        6 => {
            list[at].0 = hash.wrapping_add(1);
            "the next hash"
        }
        _ => {
            list[at].1 = time.wrapping_add(1);
            "the next time"
        }
    };
    (list.into_iter().collect(), name)
}

#[test]
fn a_row_that_differs_changes_its_references_digest_and_no_other() {
    let mut rng = Rng(0xD16E_5702);
    let scratch = TempDir::new("differ");
    let mut content = content(&mut rng, 24);
    let mut store = plain_store(&scratch.0.join("store"), &content);
    let mut before = store_digests(&store);
    assert_eq!(before, model(&content));
    let keys: Vec<Key> = content.keys().copied().collect();
    let (mut changed, mut same) = (0, 0);
    for trial in 0..150 {
        let key = keys[rng.below(keys.len() as u64) as usize];
        let (version, old_rows) = content[&key].clone();
        let (rows, how) = mutate(&mut rng, &old_rows);
        // Another store of the content before the change, but for this
        // one reference: built apart, so the digests are of two stores.
        let twin_dir = scratch.0.join("twin");
        let mut twin_content = content.clone();
        twin_content.get_mut(&key).expect("a key of the content").1 = rows.clone();
        let twin = plain_store(&twin_dir, &twin_content);
        let after_twin = store_digests(&twin);
        drop(twin);
        std::fs::remove_dir_all(&twin_dir).expect("the twin goes");

        // The same change made to the first store as a newer version.
        let replaced = store.upsert(key, version + 1, rows.iter().copied());
        assert!(matches!(replaced, Ok(Upsert::Replaced { .. })));
        content.get_mut(&key).expect("a key of the content").1 = rows.clone();
        content.get_mut(&key).expect("a key of the content").0 = version + 1;
        let after = store_digests(&store);
        assert_eq!(after, model(&content), "trial {trial}: {how}");
        assert_eq!(before.len(), after.len());
        for (old, new) in before.iter().zip(&after) {
            assert_eq!(old.key, new.key);
            if new.key != key {
                assert_eq!(old, new, "trial {trial} ({how}): another reference changed");
                continue;
            }
            assert_eq!(new.version, version + 1);
            if rows == old_rows {
                same += 1;
                assert_eq!((old.rows, old.checksum), (new.rows, new.checksum), "{how}");
            } else {
                changed += 1;
                assert_ne!(old.checksum, new.checksum, "trial {trial}: {how}");
            }
        }
        // The two stores differ in one reference's rows, and so in its
        // digest alone (and its version, which the twin does not bump).
        for (twin, old) in after_twin.iter().zip(&before) {
            if twin.key == key && rows != old_rows {
                assert_ne!(twin.checksum, old.checksum, "trial {trial}: {how}");
            } else {
                assert_eq!((twin.rows, twin.checksum), (old.rows, old.checksum));
            }
        }
        before = after;
    }
    assert!(changed > 100, "{changed} changes: the trials changed rows");
    assert!(
        same > 0,
        "{same}: some trials changed no row (a row repeated)"
    );
}

#[test]
fn removed_keys_and_references_without_keys_have_no_digest() {
    let scratch = TempDir::new("none");
    let mut store = CatalogStore::create(scratch.0.join("store")).expect("a store");
    let empty = ReferenceDigests::compute(store.catalog(), store.keys(), 1);
    assert!(empty.is_empty());
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.iter().count(), 0);
    assert_eq!(empty.get(&key(1)), None);

    store
        .add([(1, 1), (2, 2)])
        .expect("a reference without a key");
    store.upsert(key(1), 5, [(10, 1), (11, 2)]).expect("added");
    store.upsert(key(2), 6, [(20, 1)]).expect("added");
    store.upsert(key(3), 7, [(30, 1)]).expect("added");
    assert!(store.remove_key(key(2), 9).expect("removed"));
    assert!(store.remove_key(key(8), 9).is_ok_and(|had| !had), "unknown");
    // A key with a live reference that has no rows has a digest of none.
    store.upsert(key(4), 1, []).expect("added without rows");
    store.save().expect("a save");

    let listed = store_digests(&store);
    let keys: Vec<Key> = listed.iter().map(|d| d.key).collect();
    assert_eq!(keys, [key(1), key(3), key(4)]);
    let hash = |h: u32, t: u32| ReferenceDigest::row_checksum(h, t);
    assert_eq!(
        (listed[0].version, listed[0].rows, listed[0].checksum),
        (5, 2, hash(10, 1).wrapping_add(hash(11, 2)))
    );
    assert_eq!(
        (listed[1].version, listed[1].rows, listed[1].checksum),
        (7, 1, hash(30, 1))
    );
    assert_eq!(
        (listed[2].version, listed[2].rows, listed[2].checksum),
        (1, 0, 0)
    );
    assert_eq!(mapped_digests(&scratch.0.join("store")), listed);
    let all = ReferenceDigests::compute(store.catalog(), store.keys(), 1);
    assert_eq!(all.get(&key(2)), None, "removed");
    assert_eq!(all.get(&key(8)), None, "never held");
}

/// A catalog of more than 2^20 postings is summed on several threads when
/// asked to, and the digests are the same on one thread and on many.
#[test]
fn digests_do_not_depend_on_the_number_of_threads() {
    let mut rng = Rng(0xD16E_5703);
    let scratch = TempDir::new("threads");
    let mut store = CatalogStore::create(scratch.0.join("store")).expect("a store");
    let mut content = Content::new();
    for k in 0..400u32 {
        let rows: BTreeSet<(u32, u32)> = (0..2_800)
            .map(|_| (rng.below(60_000) as u32, rng.below(170_000) as u32))
            .collect();
        store
            .upsert(key(k), 1, rows.iter().copied())
            .expect("an upsert");
        content.insert(key(k), (1, rows));
    }
    assert!(store.catalog().posting_count() > 1 << 20);
    store.save().expect("a save");
    let want = model(&content);
    for threads in [1, 2, 5, 64] {
        assert_eq!(
            digests(store.catalog(), store.keys(), threads),
            want,
            "{threads} threads"
        );
    }
    let mapped = MappedDir::map(scratch.0.join("store")).expect("the directory maps");
    assert_eq!(digests(&mapped.catalog, &mapped.keys, 3), want, "mapped");
}
