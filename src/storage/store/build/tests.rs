use super::*;
use crate::storage::store::Stop;
use crate::{CatalogBuilder, MappedDir, Query, Scratch, SearchOptions};
use alloc::format;

use crate::util::test_util::TempDir;

use crate::util::test_util::Rng;

/// References of random rows, some with none and some with rows
/// repeated.
fn references(rng: &mut Rng, n: usize) -> Vec<Vec<(u32, u32)>> {
    (0..n)
        .map(|_| {
            let len = match rng.below(10) {
                0 => 0,
                _ => 1 + rng.below(40) as usize,
            };
            let mut rows: Vec<(u32, u32)> = (0..len)
                .map(|_| (rng.below(300) as u32, rng.below(200) as u32))
                .collect();
            if len > 0 && rng.below(4) == 0 {
                rows.push(rows[0]);
            }
            rows
        })
        .collect()
}

fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                // The lock file is the store's, not the catalog's.
                .filter(|name| name != crate::storage::manifest::LOCK)
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn assert_same(got: &Catalog, want: &Catalog, what: &str) {
    assert_eq!(got.reference_count(), want.reference_count(), "{what}: ids");
    assert_eq!(got.live_count(), want.live_count(), "{what}: live");
    assert_eq!(
        got.segment_count(),
        want.segment_count(),
        "{what}: segments"
    );
    for (a, b) in got.segments().zip(want.segments()) {
        assert_eq!(a, b, "{what}: the segment");
    }
}

/// One reference per chunk gives more than 8 × 8 chunks, so the
/// merges run three levels deep; the catalog is the one
/// `CatalogBuilder` builds, on one thread and on several, and the
/// directory opens as it.
#[test]
fn builds_what_the_catalog_builder_builds() {
    let mut rng = Rng(0xB01D_5EED);
    let refs = references(&mut rng, 300);
    let mut plain = CatalogBuilder::default();
    for rows in &refs {
        plain.add(rows.iter().copied());
    }
    let want = plain.build();
    let query = Query::from_pairs(
        refs[7].iter().copied().chain(refs[200].iter().copied()),
        Some(64),
    );
    let options = SearchOptions::default();
    let found = want.search(&query, &options, &mut Scratch::new()).unwrap();
    let scratch = TempDir::new("same");
    for threads in [1usize, 4] {
        let dir = scratch.0.join(format!("threads-{threads}"));
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.settings.threads = threads;
        builder.chunk_postings(1);
        for (i, rows) in refs.iter().enumerate() {
            assert_eq!(builder.add(rows.iter().copied()).unwrap(), i as u32);
        }
        let store = builder.finish().unwrap();
        assert_same(store.catalog(), &want, "built");
        let got = store
            .catalog()
            .search(&query, &options, &mut Scratch::new())
            .unwrap();
        assert_eq!(got, found, "{threads} threads: candidates");
        assert_eq!(files(&dir).len(), 2, "the manifest and one segment");
        drop(store);
        assert_same(&Catalog::map_dir(&dir).unwrap(), &want, "mapped");
        assert_same(CatalogStore::open(&dir).unwrap().catalog(), &want, "opened");
    }
}

/// No reference, references without rows, and a chunk larger than the
/// whole build.
#[test]
fn empty_and_small_builds() {
    let scratch = TempDir::new("empty");
    let dir = scratch.0.join("none");
    let store = CatalogStore::builder(&dir).unwrap().finish().unwrap();
    assert_eq!(store.catalog().reference_count(), 0);
    assert_eq!(files(&dir), ["MANIFEST"]);

    let dir = scratch.0.join("no-rows");
    let mut builder = CatalogStore::builder(&dir).unwrap();
    for _ in 0..5 {
        builder.add([]).unwrap();
    }
    let store = builder.finish().unwrap();
    assert_eq!(store.catalog().reference_count(), 5);
    assert_eq!(store.catalog().live_count(), 5);
    assert_eq!(store.catalog().segment_count(), 0);
    drop(store);
    assert_eq!(
        CatalogStore::open(&dir)
            .unwrap()
            .catalog()
            .reference_count(),
        5
    );

    let dir = scratch.0.join("one-chunk");
    let mut rng = Rng(0x0C40);
    let refs = references(&mut rng, 30);
    let mut builder = CatalogStore::builder(&dir).unwrap();
    let mut plain = CatalogBuilder::default();
    for rows in &refs {
        builder.add(rows.iter().copied()).unwrap();
        plain.add(rows.iter().copied());
    }
    assert_same(
        builder.finish().unwrap().catalog(),
        &plain.build(),
        "one chunk",
    );
    // A directory with a catalog is refused.
    assert!(CatalogStore::builder(&dir).is_err());
}

/// A failure while a chunk is written, while chunks are merged, or
/// while the manifest is written leaves an empty directory, and a
/// build in it starts again; so does a builder dropped half-way.
#[test]
fn a_failed_build_leaves_nothing() {
    let mut rng = Rng(0xFA11_B01D);
    let refs = references(&mut rng, 40);
    let scratch = TempDir::new("failed");
    let dir = scratch.0.join("store");
    for fault in 0..5 {
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.chunk_postings(1);
        let mut failed = None;
        for (i, rows) in refs.iter().enumerate() {
            if fault == 0 && i == 20 {
                builder.faults.write = Some(16);
            }
            if let Err(e) = builder.add(rows.iter().copied()) {
                failed = Some(e);
                break;
            }
        }
        match fault {
            0 => assert!(failed.is_some(), "a chunk write fails"),
            1 => builder.faults.write = Some(64),
            2 => builder.faults.create = true,
            3 => builder.faults.stop = Some(Stop::AfterTempManifest),
            _ => {}
        }
        if fault == 0 || fault == 4 {
            drop(builder);
        } else {
            assert!(builder.finish().is_err(), "fault {fault}");
        }
        assert_eq!(files(&dir), Vec::<String>::new(), "fault {fault}");
    }
    let mut builder = CatalogStore::builder(&dir).unwrap();
    builder.chunk_postings(1);
    let mut plain = CatalogBuilder::default();
    for rows in &refs {
        builder.add(rows.iter().copied()).unwrap();
        plain.add(rows.iter().copied());
    }
    assert_same(builder.finish().unwrap().catalog(), &plain.build(), "again");
}

/// Once every id is given the builder takes no further reference, and what
/// it has is still a catalog.
#[test]
fn a_builder_out_of_ids_says_so_and_can_be_finished() {
    let scratch = TempDir::new("no-ids");
    let mut builder = CatalogStore::builder(scratch.0.join("store")).expect("a builder");
    builder.upsert([1; 16], 1, [(1, 1)]).expect("an id");
    builder.next = u32::MAX;
    for refused in [
        builder.add([(2, 2)]).map(drop),
        builder.upsert([1; 16], 2, [(2, 2)]).map(drop),
    ] {
        assert!(
            matches!(refused, Err(StorageError::IdsExhausted)),
            "{refused:?}"
        );
    }
    builder.next = 1;
    let store = builder.finish().expect("the catalog");
    assert_eq!(store.catalog().posting_count(), 1);
}

/// A builder whose chunk could not be written has lost that chunk's
/// rows. It takes no further reference and does not finish, where going
/// on would build a catalog without them; dropped, it leaves nothing.
#[test]
fn a_builder_that_lost_a_chunk_goes_no_further() {
    let scratch = TempDir::new("lost");
    let dir = scratch.0.join("store");
    let mut builder = CatalogStore::builder(&dir).unwrap();
    builder.chunk_postings(1);
    assert_eq!(builder.add([(1, 2), (3, 4)]).unwrap(), 0);
    builder.faults.write = Some(16);
    assert!(builder.add([(5, 6)]).is_err(), "the chunk write fails");
    assert!(builder.add([(7, 8)]).is_err(), "no further reference");
    assert!(builder.add([]).is_err(), "not even one without rows");
    assert!(builder.finish().is_err(), "no catalog without the chunk");
    assert_eq!(files(&dir), Vec::<String>::new());
    // The directory is free for a build that starts again.
    let mut builder = CatalogStore::builder(&dir).unwrap();
    builder.add([(1, 2)]).unwrap();
    assert_eq!(builder.finish().unwrap().catalog().posting_count(), 1);
}

type Call = (Key, u64, Vec<(u32, u32)>);

/// Calls of `upsert` over a dozen keys at five versions, some with no
/// rows: a key comes back at a newer, an equal and an older version.
fn upserts(rng: &mut Rng, n: usize) -> Vec<Call> {
    (0..n)
        .map(|_| {
            let key = [1 + rng.below(12) as u8; 16];
            let version = 1 + rng.below(5);
            let rows = (0..rng.below(30))
                .map(|_| (rng.below(300) as u32, rng.below(200) as u32))
                .collect();
            (key, version, rows)
        })
        .collect()
}

/// Everything a caller can see of two stores' catalogs: the keys and
/// versions, the ids and whether each is live, and the answers to
/// `queries`.
fn assert_same_keyed(got: &CatalogStore, want: &CatalogStore, queries: &[Query], what: &str) {
    assert_eq!(got.keys(), want.keys(), "{what}: keys");
    let (got, want) = (got.catalog(), want.catalog());
    assert_eq!(got.reference_count(), want.reference_count(), "{what}: ids");
    assert_eq!(got.live_count(), want.live_count(), "{what}: live");
    for id in 0..want.reference_count() as u32 {
        assert_eq!(got.is_live(id), want.is_live(id), "{what}: id {id} live");
    }
    let options = SearchOptions {
        min_total_votes: 2,
        ..SearchOptions::default()
    };
    for (i, query) in queries.iter().enumerate() {
        let found = want.search(query, &options, &mut Scratch::new()).unwrap();
        assert!(!found.is_empty(), "{what}: query {i} finds something");
        let same = got.search(query, &options, &mut Scratch::new()).unwrap();
        assert_eq!(same, found, "{what}: query {i}");
    }
}

/// A builder takes the calls of `CatalogStore::upsert` and makes the
/// store they make: the same answers, ids, keys and versions, liveness
/// and search results, at every size of chunk and number of threads,
/// and again once it is saved, opened and compacted. A replaced
/// reference's rows stay in the segment, removed, as a store's do, so
/// that a compaction of either drops the same ones.
#[test]
fn upserts_build_what_a_store_makes() {
    let mut rng = Rng(0x0B5E_7001);
    let calls = upserts(&mut rng, 150);
    let scratch = TempDir::new("keyed");
    let mut want = CatalogStore::create(scratch.0.join("store")).unwrap();
    let answers: Vec<Upsert> = calls
        .iter()
        .map(|(key, version, rows)| want.upsert(*key, *version, rows.iter().copied()).unwrap())
        .collect();
    let count = |is: fn(&Upsert) -> bool| answers.iter().filter(|a| is(a)).count();
    assert!(count(|a| matches!(a, Upsert::Added { .. })) > 5);
    assert!(count(|a| matches!(a, Upsert::Replaced { .. })) > 5);
    assert!(count(|a| matches!(a, Upsert::Ignored)) > 5);
    // Queries from references that are still live, with rows to find.
    let live: Vec<&Vec<(u32, u32)>> = calls
        .iter()
        .zip(&answers)
        .filter_map(|((_, _, rows), answer)| match answer {
            Upsert::Added { id } | Upsert::Replaced { id, .. }
                if want.catalog().is_live(*id) && rows.len() > 5 =>
            {
                Some(rows)
            }
            _ => None,
        })
        .collect();
    let queries: Vec<Query> = live
        .iter()
        .step_by(live.len() / 4)
        .map(|rows| Query::from_pairs(rows.iter().copied(), Some(64)))
        .collect();
    assert!(queries.len() >= 4, "{} queries", queries.len());
    want.compact().unwrap();
    let live_postings = want.catalog().posting_count();

    for (threads, chunk) in [(1usize, 1usize), (4, 1), (1, 25), (4, usize::MAX)] {
        let what = format!("{threads} threads, chunks of {chunk}");
        let dir = scratch.0.join(format!("built-{threads}-{chunk}"));
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.settings.threads = threads;
        builder.chunk_postings(chunk);
        for ((key, version, rows), answer) in calls.iter().zip(&answers) {
            let got = builder
                .upsert(*key, *version, rows.iter().copied())
                .unwrap();
            assert_eq!(got, *answer, "{what}: the answer");
        }
        let store = builder.finish().unwrap();
        assert_same_keyed(&store, &want, &queries, &what);
        assert!(
            store.catalog().posting_count() > live_postings,
            "{what}: the replaced references' rows are still there"
        );
        drop(store);

        // Saved with its keys: a reader sees them, and a store opens them.
        assert_eq!(
            MappedDir::map(&dir).unwrap().keys,
            *want.keys(),
            "{what}: mapped"
        );
        let mut store = CatalogStore::open(&dir).unwrap();
        assert_same_keyed(&store, &want, &queries, &format!("{what}, opened"));

        // A compaction drops the rows of the references the calls replaced.
        store.compact().unwrap();
        assert_eq!(
            store.catalog().posting_count(),
            live_postings,
            "{what}: compacted"
        );
        assert_same_keyed(&store, &want, &queries, &format!("{what}, compacted"));

        // The store goes on from the keys: the version the key has is
        // ignored, the next one replaces the reference it has.
        let (key, _, rows) = &calls[0];
        let latest = want.keys().version(key).unwrap();
        let old = want.keys().id(key).unwrap();
        let same = store.upsert(*key, latest, rows.iter().copied()).unwrap();
        assert_eq!(same, Upsert::Ignored, "{what}");
        let next = store
            .upsert(*key, latest + 1, rows.iter().copied())
            .unwrap();
        assert!(
            matches!(next, Upsert::Replaced { old: o, .. } if o == old),
            "{what}"
        );
    }
}

/// References added with and without keys share one id space, and a
/// build that holds no key saves none.
#[test]
fn keyed_and_keyless_references_share_ids() {
    let scratch = TempDir::new("mixed");
    let dir = scratch.0.join("store");
    let mut builder = CatalogStore::builder(&dir).unwrap();
    assert_eq!(builder.add([(1, 1)]).unwrap(), 0);
    let upsert = builder.upsert([7; 16], 3, [(2, 2)]).unwrap();
    assert_eq!(upsert, Upsert::Added { id: 1 });
    assert_eq!(builder.add([(3, 3)]).unwrap(), 2);
    let upsert = builder.upsert([7; 16], 4, [(4, 4)]).unwrap();
    assert_eq!(upsert, Upsert::Replaced { id: 3, old: 1 });
    // Not read: the key has a later version.
    let upsert = builder.upsert([7; 16], 2, core::iter::from_fn(|| panic!("rows read")));
    assert_eq!(upsert.unwrap(), Upsert::Ignored);
    let store = builder.finish().unwrap();
    let keys = store.keys();
    assert_eq!(
        (keys.key(0), keys.key(1), keys.key(2)),
        (None, Some(&[7; 16]), None)
    );
    assert_eq!(
        (keys.id(&[7; 16]), keys.version(&[7; 16])),
        (Some(3), Some(4))
    );
    assert_eq!(store.catalog().reference_count(), 4);
    assert_eq!(store.catalog().live_count(), 3);
    drop(store);
    let opened = CatalogStore::open(&dir).unwrap();
    assert_eq!(opened.keys().id(&[7; 16]), Some(3));
    assert_eq!(
        opened.keys().version_of(1),
        Some(3),
        "the replaced record is kept"
    );

    let dir = scratch.0.join("keyless");
    let mut builder = CatalogStore::builder(&dir).unwrap();
    builder.add([(1, 1)]).unwrap();
    drop(builder.finish().unwrap());
    assert!(CatalogStore::open(&dir).unwrap().keys().is_empty());
}
