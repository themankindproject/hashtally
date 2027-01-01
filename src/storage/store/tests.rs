use super::*;
use crate::{Posting, Query, Scratch, SearchOptions};
use alloc::format;

use crate::util::test_util::TempDir;

/// Open a directory without its lock, as a store on a file system that
/// does not honour locks would.
fn open_unlocked(dir: &Path) -> Result<CatalogStore, StorageError> {
    CatalogStore::open_with(dir, false, None)
}

use crate::util::test_util::Rng;

fn rows(rng: &mut Rng, hashes: u32) -> Vec<(u32, u32)> {
    let n = 20 + rng.below(120) as usize;
    (0..n)
        .map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(500) as u32))
        .collect()
}

/// The segments of a catalog as they stand: their postings in order
/// and the references of each.
fn shape(cat: &Catalog) -> Vec<Vec<Posting>> {
    cat.segments().map(|s| s.postings().collect()).collect()
}

/// Everything a caller can see of a catalog.
type State = (Vec<Vec<Posting>>, usize, usize, Vec<bool>);

fn state(cat: &Catalog) -> State {
    (
        shape(cat),
        cat.reference_count(),
        cat.live_count(),
        (0..cat.reference_count() as u32)
            .map(|id| cat.is_live(id))
            .collect(),
    )
}

/// The files of `dir` and their lengths, without the lock file, which is
/// the store's and not the catalog's.
fn files(dir: &Path) -> Vec<(String, u64)> {
    let mut out: Vec<(String, u64)> = std::fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .filter(|e| e.file_name() != LOCK)
        .map(|e| {
            (
                e.file_name().to_string_lossy().into_owned(),
                e.metadata().map_or(0, |m| m.len()),
            )
        })
        .collect();
    out.sort();
    out
}

/// A catalog directory of random additions, removals, both compactions
/// and saves, against a plain catalog given the same calls: after every
/// step the segments, the ids and the liveness agree, and so does a
/// map of the directory after every save and a store opened again.
#[test]
fn a_random_sequence_matches_a_plain_catalog() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let scratch = TempDir::new("model");
    let hashes = 60u32;
    for spill in [0usize, 5, usize::MAX] {
        let dir = scratch.0.join(format!("spill-{spill}"));
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store.set_spill_postings(spill);
        let mut plain = Catalog::new();
        let mut ids: Vec<u32> = Vec::new();
        let mut saved: Option<State> = None;
        for step in 0..40 {
            match rng.below(10) {
                0..=3 => {
                    let r = rows(&mut rng, hashes);
                    let id = store.add(r.clone()).expect("an addition");
                    let other = plain.add(r);
                    assert_eq!(id, other, "spill {spill}: step {step}");
                    ids.push(id);
                }
                4..=5 => {
                    let n = 1 + rng.below(3) as usize;
                    let batch: Vec<Vec<(u32, u32)>> =
                        (0..n).map(|_| rows(&mut rng, hashes)).collect();
                    let range = store
                        .add_many(batch.iter().map(|r| r.iter().copied()))
                        .expect("a batch");
                    let other = plain.add_many(batch.iter().map(|r| r.iter().copied()));
                    assert_eq!(range, other, "spill {spill}: step {step}");
                    ids.extend(range);
                }
                6..=7 if !ids.is_empty() => {
                    let id = ids[rng.below(ids.len() as u64) as usize];
                    assert_eq!(store.remove(id), plain.remove(id), "spill {spill}");
                }
                8 => {
                    if step % 2 == 0 {
                        store.compact_deltas().expect("a compaction");
                        plain.compact_deltas();
                    } else {
                        store.compact().expect("a compaction");
                        plain.compact();
                    }
                }
                _ => {
                    store.save().expect("a save");
                    saved = Some(state(&plain));
                    assert_same(
                        store.catalog(),
                        &plain,
                        &format!("spill {spill}: step {step}"),
                    );
                    let mapped = Catalog::map_dir(&dir).expect("a mapped directory");
                    assert_same(&mapped, &plain, &format!("spill {spill}: mapped"));
                    let trusted =
                        Catalog::map_dir_trusted(&dir).expect("a trusted mapped directory");
                    assert_same(&trusted, &plain, &format!("spill {spill}: trusted"));
                }
            }
            assert_same(
                store.catalog(),
                &plain,
                &format!("spill {spill}: step {step}"),
            );
        }
        // A store dropped without a save opens as the catalog of the
        // last save that returned.
        if let Some(want) = saved {
            drop(store);
            let reopened = CatalogStore::open(&dir).expect("an opened store");
            let got = state(reopened.catalog());
            assert_eq!(got, want, "spill {spill}: after a crash");
        }
    }
}

/// A search with a best-bin floor on a directory mapped without its
/// pages faulted in asks the kernel for its runs' times first, and finds
/// what filtering the bins of the same search without the floor finds.
#[test]
fn a_best_bin_search_on_a_lazy_map_finds_what_the_bins_say() {
    let mut rng = Rng(0xB1_11A2);
    let scratch = TempDir::new("lazy");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    for _ in 0..300 {
        store.add(rows(&mut rng, 40)).expect("an addition");
    }
    store.save().expect("a save");
    let lazy = Catalog::map_dir_trusted(&dir).expect("a lazy map");
    assert!(lazy.segments().any(Segment::times_lazy), "mapped lazily");
    let query = Query::from_pairs(
        (0..200).map(|_| (rng.below(40) as u32, rng.below(500) as u32)),
        Some(64),
    );
    let mut s = Scratch::new();
    let mut kept = 0;
    for floor in [2, 3, 5] {
        let mut o = SearchOptions {
            min_total_votes: 2,
            ..SearchOptions::default()
        };
        let all = lazy.search(&query, &o, &mut s).expect("a search");
        o.min_best_votes = floor;
        let got = lazy.search(&query, &o, &mut s).expect("a search");
        let want: Vec<_> = all.into_iter().filter(|c| c.votes >= floor).collect();
        assert_eq!(got, want, "floor {floor}");
        kept += got.len();
    }
    assert!(kept > 0, "some candidates reach a floor");
}

/// A segment file that a later merge replaces goes when it is replaced,
/// unless the manifest on disk names it: between saves the directory
/// holds the files of the catalog's parts and those of the last save,
/// and no others, however many merges were merged again. A file the
/// manifest names stays until the save that replaces the manifest, so
/// the directory maps as the saved catalog all along.
#[test]
fn a_replaced_segment_file_goes_unless_the_manifest_names_it() {
    let mut rng = Rng(0x0DD_F11E5);
    let scratch = TempDir::new("replaced");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(0);
    let on_disk = |dir: &Path| -> Vec<String> {
        files(dir)
            .into_iter()
            .map(|(name, _)| name)
            .filter(|name| manifest::segment_id(name).is_some())
            .collect()
    };
    let held = |store: &CatalogStore, saved: &[u32]| -> Vec<String> {
        let mut ids = files_of(store.catalog());
        ids.extend_from_slice(saved);
        ids.sort_unstable();
        ids.dedup();
        ids.into_iter().map(manifest::segment_name).collect()
    };
    let first = store.next_file;
    for step in 0..40 {
        store.add(rows(&mut rng, 60)).expect("an addition");
        assert_eq!(on_disk(&dir), held(&store, &[]), "step {step}");
    }
    let merges = (store.next_file - first) as usize;
    assert!(
        merges > on_disk(&dir).len() + 4,
        "{merges} merges wrote a file each, and most were merged again"
    );

    store.save().expect("a save");
    let saved = files_of(store.catalog());
    let want = state(store.catalog());
    assert_eq!(on_disk(&dir), held(&store, &[]), "a save sweeps");
    let mut replaced = false;
    for step in 0..40 {
        store.add(rows(&mut rng, 60)).expect("an addition");
        assert_eq!(
            on_disk(&dir),
            held(&store, &saved),
            "step {step} since the save"
        );
        let parts = files_of(store.catalog());
        replaced |= saved.iter().any(|file| !parts.contains(file));
    }
    assert!(replaced, "a merge replaced a segment the manifest names");
    let mapped = Catalog::map_dir(&dir).expect("the saved catalog");
    assert_eq!(state(&mapped), want, "the directory is the saved catalog");
    drop(mapped);
    store.save().expect("a second save");
    assert_eq!(on_disk(&dir), held(&store, &[]), "the second save sweeps");
}

/// Two catalogs made by the same calls have the same segments, ids and
/// liveness.
fn assert_same(got: &Catalog, want: &Catalog, what: &str) {
    assert_eq!(
        got.segment_count(),
        want.segment_count(),
        "{what}: segments"
    );
    for (i, (a, b)) in got.segments().zip(want.segments()).enumerate() {
        assert_eq!(a.len(), b.len(), "{what}: segment {i} postings");
        assert_eq!(a.hash_count(), b.hash_count(), "{what}: segment {i} keys");
        assert_eq!(
            a.postings().collect::<Vec<_>>(),
            b.postings().collect::<Vec<_>>(),
            "{what}: segment {i}"
        );
    }
    assert_eq!(got.reference_count(), want.reference_count(), "{what}: ids");
    assert_eq!(got.live_count(), want.live_count(), "{what}: live");
    for id in 0..want.reference_count() as u32 {
        assert_eq!(got.is_live(id), want.is_live(id), "{what}: id {id}");
    }
}

/// A store's catalog gives the same search results as the plain catalog
/// it mirrors, whatever the spill threshold: zero sends every merge to
/// a file, `usize::MAX` keeps them all on the heap.
#[test]
fn every_spill_threshold_gives_the_same_catalog() {
    let mut rng = Rng(0x5A1B_7E57);
    let scratch = TempDir::new("spill");
    let hashes = 80u32;
    let mut plain = Catalog::new();
    let mut calls: Vec<Vec<Vec<(u32, u32)>>> = Vec::new();
    for _ in 0..14 {
        let batch: Vec<Vec<(u32, u32)>> =
            (0..=rng.below(3)).map(|_| rows(&mut rng, hashes)).collect();
        plain.add_many(batch.iter().map(|r| r.iter().copied()));
        calls.push(batch);
    }
    for id in [0u32, 4, 7] {
        plain.remove(id);
    }
    plain.compact_deltas();
    let query = Query::from_pairs(
        (0..300).map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(500) as u32)),
        Some(64),
    );
    let options = SearchOptions::default();
    let want = plain
        .search(&query, &options, &mut Scratch::new())
        .expect("a search");
    let mut results = Vec::new();
    for spill in [0usize, 1, 200, usize::MAX] {
        let dir = scratch.0.join(format!("spill-{spill}"));
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store.set_spill_postings(spill);
        for batch in &calls {
            store
                .add_many(batch.iter().map(|r| r.iter().copied()))
                .expect("a batch");
        }
        for id in [0u32, 4, 7] {
            assert!(store.remove(id));
        }
        store.compact_deltas().expect("a compaction");
        assert_same(store.catalog(), &plain, &format!("spill {spill}"));
        let got = store
            .catalog()
            .search(&query, &options, &mut Scratch::new())
            .expect("a search");
        assert_eq!(got, want, "spill {spill}: candidates");
        store.save().expect("a save");
        let mapped = Catalog::map_dir(&dir).expect("a mapped directory");
        let got = mapped
            .search(&query, &options, &mut Scratch::new())
            .expect("a search");
        assert_eq!(got, want, "spill {spill}: mapped candidates");
        results.push(got);
    }
    for got in &results[1..] {
        assert_eq!(got, &results[0], "every threshold");
    }
}

/// A store of `n` references over `hashes` hashes, every merge written
/// to a file.
fn small_store(dir: &Path, rng: &mut Rng, n: u32, hashes: u32) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a fresh directory");
    store.set_spill_postings(0);
    for _ in 0..n {
        store.add(rows(rng, hashes)).expect("an addition");
    }
    store
}

/// `save` stopped after each of its steps: the directory opens as the
/// old catalog before the manifest is renamed and as the new one after
/// it, and no file is left that the manifest does not name.
#[test]
fn a_save_stopped_at_any_step_leaves_a_catalog_that_opens() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let scratch = TempDir::new("crash-points");
    for (stop, old) in [
        (Stop::AfterSegments, true),
        (Stop::AfterTempManifest, true),
        (Stop::AfterRename, false),
        (Stop::BeforeDeletions, false),
    ] {
        let dir = scratch.0.join(format!("{stop:?}"));
        // Segments stay on the heap, so every save has files to write
        // and each of its steps runs.
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        for _ in 0..6 {
            store.add(rows(&mut rng, 40)).expect("an addition");
        }
        store.save().expect("the first save");
        let want = state(store.catalog());
        // A change the stopped save may or may not make durable. One
        // part is new and has no file, so the save writes a segment.
        for _ in 0..8 {
            store.add(rows(&mut rng, 40)).expect("an addition");
        }
        store.remove(1);
        let changed = state(store.catalog());
        store.set_metadata(alloc::format!("{stop:?}"));
        store.faults.stop = Some(stop);
        let err = match store.save() {
            Ok(saved) => panic!("{stop:?}: the save does not stop: {saved:?}"),
            Err(e) => e,
        };
        assert!(matches!(err, StorageError::Io(_)), "{stop:?}: {err:?}");
        // What the directory opens as is the old catalog before the
        // rename and the new one after it. It is read, not opened: a
        // store that opens a directory takes it over.
        let MappedDir {
            catalog: on_disk,
            manifest,
            ..
        } = MappedDir::map(&dir).expect("the directory opens");
        let got = state(&on_disk);
        // The metadata goes with the catalog it was saved with.
        let saved_with = if old {
            alloc::string::String::new()
        } else {
            alloc::format!("{stop:?}")
        };
        assert_eq!(
            manifest.metadata(),
            saved_with.as_bytes(),
            "{stop:?}: the metadata"
        );
        assert_eq!(manifest.store_id(), Some(store.store_id()), "{stop:?}");
        if old {
            assert_eq!(got, want, "{stop:?}: the catalog on disk");
            // The store still holds its change: nothing was durable,
            // and a save after the fault writes it.
            assert_eq!(state(store.catalog()), changed, "{stop:?}: the store");
            store.save().expect("a save after the fault");
            assert_eq!(state(store.catalog()), changed, "{stop:?}: saved");
            assert_eq!(
                state(&Catalog::map_dir(&dir).expect("the directory")),
                changed,
                "{stop:?}: saved to disk"
            );
        } else {
            assert_eq!(got, changed, "{stop:?}: the new catalog on disk");
        }
        // Every file is the manifest or a segment it names, and a store
        // opens the directory and saves again.
        drop(store);
        let mut store = CatalogStore::open(&dir).expect("the directory opens");
        store
            .add(rows(&mut rng, 40))
            .expect("an addition after the crash");
        store.save().expect("a save after the crash");
        let segments = files(&dir)
            .into_iter()
            .filter(|(name, _)| name.starts_with("seg-"))
            .count();
        assert_eq!(
            segments,
            store.catalog().segment_count(),
            "{stop:?}: the segment files"
        );
        for (name, _) in files(&dir) {
            assert!(
                name == MANIFEST || (name.starts_with("seg-") && name.contains(".afs")),
                "{stop:?}: stray file {name}"
            );
        }
    }
}

/// A save that fails to write a segment or the manifest returns the
/// error, leaves the catalog and the files the manifest names as they
/// were, and the next save writes the catalog.
#[test]
fn a_failed_save_changes_nothing() {
    let mut rng = Rng(0x0DDB_A110_5EED_1234);
    let scratch = TempDir::new("failed-save");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 5, 30);
    store.save().expect("the first save");
    for fault in 0..3 {
        for _ in 0..2 {
            store.add(rows(&mut rng, 30)).expect("an addition");
        }
        let want = state(store.catalog());
        let on_disk = state(&Catalog::map_dir(&dir).expect("the directory"));
        // The additions wrote segment files of their own; the failed
        // save adds none, since the file it fails on is its first.
        let before_files = files(&dir);
        match fault {
            0 => store.faults.create = true,
            1 => store.faults.write = Some(16),
            _ => store.faults.write = Some(0),
        }
        let err = store.save().expect_err("the save fails");
        assert!(matches!(err, StorageError::Io(_)), "fault {fault}: {err:?}");
        assert_eq!(state(store.catalog()), want, "fault {fault}: the store");
        assert_eq!(files(&dir), before_files, "fault {fault}: the files");
        assert_eq!(
            state(&Catalog::map_dir(&dir).expect("the directory")),
            on_disk,
            "fault {fault}: the catalog on disk"
        );
        store.save().expect("a save without the fault");
        let opened = open_unlocked(&dir).expect("the directory opens");
        assert_eq!(state(opened.catalog()), state(store.catalog()));
    }
}

/// A merge that fails to create or write its file returns the error and
/// leaves the catalog and the directory as they were; the next call
/// succeeds.
#[test]
fn a_failed_merge_changes_nothing() {
    let mut rng = Rng(0x4146_4958_0000_0001);
    let scratch = TempDir::new("failed-merge");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 40);
    store.save().expect("the first save");
    for fault in 0..2 {
        for _ in 0..2 {
            store.add(rows(&mut rng, 40)).expect("an addition");
        }
        // More than one part, so the compaction merges, and the spill
        // threshold sends the merge to a file.
        assert!(store.catalog().segment_count() > 1);
        let want = state(store.catalog());
        let before = files(&dir);
        if fault == 0 {
            store.faults.create = true;
        } else {
            store.faults.write = Some(8);
        }
        let err = store.compact().expect_err("the merge fails");
        assert!(matches!(err, StorageError::Io(_)), "fault {fault}: {err:?}");
        assert_eq!(state(store.catalog()), want, "fault {fault}: the catalog");
        assert_eq!(files(&dir), before, "fault {fault}: the files");
        store.compact().expect("a compaction without the fault");
        store.save().expect("a save without the fault");
        Catalog::map_dir(&dir).expect("the directory opens");
    }
}

/// A store whose every merge goes to a file builds the same catalog on
/// one thread as on several.
#[test]
fn a_store_builds_the_same_catalog_on_one_thread_and_on_several() {
    let mut rng = Rng(0x7EAD_0F1E);
    let scratch = TempDir::new("threads");
    let hashes = 50u32;
    let mut calls: Vec<Vec<Vec<(u32, u32)>>> = Vec::new();
    let mut plain = Catalog::new();
    for _ in 0..12 {
        let batch: Vec<Vec<(u32, u32)>> =
            (0..=rng.below(2)).map(|_| rows(&mut rng, hashes)).collect();
        plain.add_many(batch.iter().map(|r| r.iter().copied()));
        calls.push(batch);
    }
    plain.remove(3);
    plain.compact();
    let mut built = Vec::new();
    for threads in [1usize, 4] {
        let dir = scratch.0.join(format!("threads-{threads}"));
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store.settings.threads = threads;
        store.set_spill_postings(0);
        for batch in &calls {
            store
                .add_many(batch.iter().map(|r| r.iter().copied()))
                .expect("a batch");
        }
        store.remove(3);
        store.compact().expect("a compaction");
        store.save().expect("a save");
        assert_same(store.catalog(), &plain, &format!("{threads} threads"));
        built.push(Catalog::map_dir(&dir).expect("a mapped directory"));
    }
    assert_same(&built[0], &built[1], "one thread against several");
}

/// A manifest that is truncated, flipped, of a later version or of
/// another kind is a `StorageError`; so is a segment file that is gone
/// or does not fit its entry.
#[test]
fn corruption_is_an_error_and_never_a_panic() {
    let mut rng = Rng(0xFA_0001);
    let scratch = TempDir::new("corruption");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 40);
    store.save().expect("the save");
    // The store maps its segments, and Windows refuses to write a
    // mapped file.
    drop(store);
    let manifest = dir.join(MANIFEST);
    let good = std::fs::read(&manifest).expect("the manifest");
    let segment = files(&dir)
        .into_iter()
        .map(|(name, _)| name)
        .find(|name| name.starts_with("seg-"))
        .expect("a segment file");
    let segment = dir.join(segment);
    let segment_bytes = std::fs::read(&segment).expect("the segment");
    let repaired = || {
        std::fs::write(&manifest, &good).expect("the manifest again");
        std::fs::write(&segment, &segment_bytes).expect("the segment again");
    };
    for what in [
        "truncated",
        "flipped",
        "later version",
        "another kind",
        "missing segment",
        "a segment of another shape",
    ] {
        let mut bad = good.clone();
        match what {
            "truncated" => std::fs::write(&manifest, &good[..good.len() / 2]).unwrap(),
            "flipped" => {
                // The first byte of the liveness bitmap.
                bad[40] ^= 0x40;
                std::fs::write(&manifest, &bad).unwrap();
            }
            "later version" => {
                bad[4] = 9;
                std::fs::write(&manifest, &bad).unwrap();
            }
            "another kind" => {
                bad[0] = b'X';
                std::fs::write(&manifest, &bad).unwrap();
            }
            "missing segment" => std::fs::remove_file(&segment).unwrap(),
            _ => {
                // A valid segment of one posting, which is not the
                // segment the entry describes.
                let mut bytes = Vec::new();
                Segment::from_postings(alloc::vec![Posting::new(1, 0, 0)])
                    .write_to(&mut bytes)
                    .unwrap();
                std::fs::write(&segment, bytes).unwrap();
            }
        }
        let mapped = Catalog::map_dir(&dir);
        assert!(mapped.is_err(), "{what}: mapped");
        if what == "missing segment" {
            assert!(
                matches!(mapped, Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound),
                "a missing file is reported as one"
            );
        }
        let opened = CatalogStore::open(&dir);
        assert!(opened.is_err(), "{what}: opened");
        repaired();
    }
    Catalog::map_dir(&dir).expect("the repaired directory");
}

/// A store or builder on a directory another store holds is refused,
/// and the files the holder has not saved yet survive the attempt;
/// once the holder is gone the directory opens.
#[test]
fn a_held_directory_refuses_a_second_store() {
    let mut rng = Rng(0x10C4_ED00);
    let scratch = TempDir::new("held");
    let dir = scratch.0.join("store");
    let mut first = small_store(&dir, &mut rng, 5, 30);
    first.save().expect("the first save");
    // Every merge writes a file, so the addition leaves one unsaved.
    first.set_spill_postings(0);
    first.add(rows(&mut rng, 30)).expect("an addition");
    let unsaved = files(&dir);
    let attempts = [
        ("open", CatalogStore::open(&dir).map(drop)),
        ("open_trusted", CatalogStore::open_trusted(&dir).map(drop)),
        ("create", CatalogStore::create(&dir).map(drop)),
        ("builder", CatalogStore::builder(&dir).map(drop)),
    ];
    for (what, attempt) in attempts {
        assert!(
            matches!(attempt, Err(StorageError::Locked)),
            "{what}: {attempt:?}"
        );
    }
    assert_eq!(files(&dir), unsaved, "the holder's files");
    first.save().expect("the holder saves");
    let saved = state(first.catalog());
    drop(first);
    let reopened = CatalogStore::open(&dir).expect("the directory is free");
    assert_eq!(state(reopened.catalog()), saved);
}

/// A second store on the same directory, where the lock does not hold
/// it off, makes the first one's next save fail, and changes nothing.
#[test]
fn a_second_writer_makes_the_first_save_fail() {
    let mut rng = Rng(0xB0B0_1234);
    let scratch = TempDir::new("second-writer");
    let dir = scratch.0.join("store");
    let mut first = small_store(&dir, &mut rng, 5, 30);
    first.save().expect("the first save");
    let mut second = open_unlocked(&dir).expect("a second store");
    second.add(rows(&mut rng, 30)).expect("an addition");
    second.save().expect("the second store saves");
    let before = files(&dir);
    first.add(rows(&mut rng, 30)).expect("an addition");
    let err = first.save().expect_err("the first store is stale");
    assert!(matches!(err, StorageError::Conflict), "{err:?}");
    assert_eq!(files(&dir), before, "the directory");
    // And the directory is still the second store's catalog.
    let opened = open_unlocked(&dir).expect("the directory opens");
    assert_same(opened.catalog(), second.catalog(), "the second store's");
}

/// Two stores of one directory give their next segment file the same
/// name. The one that comes second fails instead of writing over the
/// file of the first, and its catalog stays as it was.
#[test]
fn a_segment_file_is_never_written_over() {
    let mut rng = Rng(0x0C10_BBE5);
    let scratch = TempDir::new("no-clobber");
    let dir = scratch.0.join("store");
    let mut first = small_store(&dir, &mut rng, 5, 30);
    first.save().expect("the first save");
    let mut second = open_unlocked(&dir).expect("a second store");
    second.set_spill_postings(0);
    // One merge, written to a file: a compaction with a reference to
    // drop merges whatever the segments are. (A file of a merge that
    // is merged again before a save would be gone by now, and its
    // name free.)
    assert!(second.remove(0), "a reference to drop");
    second.compact().expect("a compaction");
    assert_eq!(second.next_file, first.next_file + 1, "one file");
    let taken = files(&dir);
    let name = dir.join(manifest::segment_name(first.next_file));
    let bytes = std::fs::read(&name).expect("the second store's segment");
    let before = state(first.catalog());
    let id = first.add(rows(&mut rng, 30));
    let after_add = state(first.catalog());
    let err = id
        .and_then(|_| first.compact())
        .expect_err("the name is taken");
    assert!(matches!(err, StorageError::Conflict), "{err:?}");
    // Whichever of the two calls merged is the one that failed, and
    // that one changed nothing.
    let now = state(first.catalog());
    assert!(now == before || now == after_add, "the first store");
    assert_eq!(files(&dir), taken, "the directory");
    assert_eq!(std::fs::read(&name).expect("the segment"), bytes);
    second.save().expect("the second store saves");
    let opened = Catalog::map_dir(&dir).expect("the directory opens");
    assert_same(&opened, second.catalog(), "the second store's");
}

/// The contract in the docs: a file that a manifest has named never
/// changes, and once it is removed its name does not come back, through
/// any run of changes, merges, saves, checkpoints with changes in
/// between, and reopens.
#[test]
fn a_file_a_manifest_named_never_changes() {
    let mut rng = Rng(0x1AAB_1E01);
    let scratch = TempDir::new("immutable");
    let dir = scratch.0.join("store");
    // Each file a manifest has named, as it was when it was first seen.
    let mut seen: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut removed: Vec<String> = Vec::new();
    let mut check = |what: &str| {
        for (name, first) in &seen {
            match fs::read(dir.join(name)) {
                Ok(now) => {
                    assert!(
                        now == *first && !removed.contains(name),
                        "{what}: {name} changed or came back"
                    );
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if !removed.contains(name) {
                        removed.push(name.clone());
                    }
                }
                Err(e) => panic!("{what}: {name}: {e}"),
            }
        }
        let manifest = Manifest::read(&dir).expect("the manifest");
        let named = manifest
            .entries()
            .iter()
            .map(ManifestEntry::file_name)
            .chain(manifest.key_files.iter().map(KeyFile::file_name));
        for name in named {
            let bytes = fs::read(dir.join(&name)).expect("a file the manifest names");
            seen.entry(name).or_insert(bytes);
        }
    };
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    let mut version = 0u64;
    for step in 0..70u64 {
        store.set_spill_postings(if rng.below(3) == 0 { usize::MAX } else { 0 });
        for _ in 0..=rng.below(3) {
            version += 1;
            match rng.below(6) {
                0..=2 => {
                    let n = rng.below(25);
                    store
                        .upsert(key(n), version, rows(&mut rng, 30))
                        .expect("an upsert");
                }
                3 => {
                    let n = rng.below(25);
                    store.remove_key(key(n), version).expect("a removal");
                }
                4 => {
                    store.add(rows(&mut rng, 30)).expect("an addition");
                }
                _ => match rng.below(3) {
                    0 => store.compact_deltas().expect("a compaction"),
                    1 => store.compact().expect("a compaction"),
                    _ => {
                        store.remove(rng.below(8) as u32);
                    }
                },
            }
            if store.generation().is_some() {
                check("after a change");
            }
        }
        match step % 5 {
            0 | 1 => {
                store.save().expect("a save");
            }
            2 => {
                let checkpoint = store.checkpoint().expect("a checkpoint");
                version += 1;
                store
                    .upsert(key(30), version, rows(&mut rng, 30))
                    .expect("an upsert");
                store.compact_deltas().expect("a compaction");
                let written = checkpoint.write().expect("a write");
                if store.generation().is_some() {
                    check("after a write");
                }
                store.finish(written).expect("a finish");
            }
            3 => {
                store.save().expect("a save");
                drop(store);
                store = CatalogStore::open(&dir).expect("a reopen");
            }
            _ => {}
        }
        if store.generation().is_some() {
            check(&format!("step {step}"));
        }
    }
    assert!(seen.len() > 12, "{} files seen", seen.len());
    assert!(!removed.is_empty(), "files were replaced");
}

/// A merge to a file asks whether its name is free before it writes
/// anything: the merge of a whole catalog is not written only to be
/// refused its name.
#[test]
fn a_taken_name_stops_a_merge_before_it_is_written() {
    let mut rng = Rng(0x7A4E_0F11);
    let scratch = TempDir::new("taken-name");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 30);
    // Another writer's file where the next merge would go.
    let name = dir.join(manifest::segment_name(store.next_file));
    std::fs::write(&name, b"another writer's").expect("a file");
    assert!(store.remove(0), "a reference to drop");
    let before = state(store.catalog());
    let taken = files(&dir);
    // A write that would fail at its first byte, were there one.
    store.faults.write = Some(0);
    let err = store.compact().expect_err("the name is taken");
    assert!(matches!(err, StorageError::Conflict), "{err:?}");
    assert_eq!(store.faults.write, Some(0), "the merge wrote nothing");
    assert_eq!(state(store.catalog()), before, "the catalog");
    assert_eq!(files(&dir), taken, "the directory");
}

/// A merge leaves its file unsynced and the save that names the file
/// syncs it: between saves the store holds the files of its catalog
/// that no save has synced, and after a save none, whether the save
/// went through or stopped once its segments were on disk.
#[test]
fn a_merge_file_waits_for_a_save_to_be_synced() {
    let mut rng = Rng(0x5A7E_D15C);
    let scratch = TempDir::new("unsynced");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(0);
    let sorted = |mut files: Vec<u32>| {
        files.sort_unstable();
        files
    };
    for step in 0..20 {
        store.add(rows(&mut rng, 60)).expect("an addition");
        assert_eq!(
            sorted(store.unsynced.clone()),
            sorted(files_of(store.catalog())),
            "step {step}"
        );
    }
    assert!(!store.unsynced.is_empty(), "a merge wrote a file");
    store.faults.stop = Some(Stop::AfterSegments);
    store.save().expect_err("a save stopped");
    assert_eq!(store.unsynced, Vec::<u32>::new(), "synced before the stop");
    store.save().expect("a save");
    assert_eq!(store.unsynced, Vec::<u32>::new());

    let mut merged = false;
    for step in 0..20 {
        store.add(rows(&mut rng, 60)).expect("an addition");
        let held = files_of(store.catalog());
        assert!(
            store
                .unsynced
                .iter()
                .all(|file| held.contains(file) && !store.named.contains(file)),
            "step {step}: files of the catalog that no manifest names"
        );
        merged |= !store.unsynced.is_empty();
    }
    assert!(merged, "a merge wrote a file after the save");
    store.save().expect("a second save");
    assert_eq!(store.unsynced, Vec::<u32>::new());
    let want = state(store.catalog());
    drop(store);
    let opened = CatalogStore::open(&dir).expect("every check of a load");
    assert_eq!(state(opened.catalog()), want);
}

/// A directory without a manifest is no catalog: opening or pruning it
/// fails and leaves it as it was, without a lock file.
#[test]
fn a_directory_without_a_catalog_is_left_alone() {
    let scratch = TempDir::new("no-catalog");
    let dir = scratch.0.join("plain");
    std::fs::create_dir_all(&dir).expect("a directory");
    std::fs::write(dir.join("notes.txt"), b"not a catalog").expect("a file");
    let missing = |err: StorageError| {
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
            "{err:?}"
        );
    };
    missing(CatalogStore::open(&dir).expect_err("no catalog"));
    missing(CatalogStore::open_trusted(&dir).expect_err("no catalog"));
    missing(crate::storage::replica::prune(&dir).expect_err("no catalog"));
    missing(CatalogStore::open(dir.join("absent")).expect_err("no directory"));
    let names: Vec<_> = std::fs::read_dir(&dir)
        .expect("the directory")
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert_eq!(names, ["notes.txt"]);
}

/// A store counts the directories made for it, and its first save
/// syncs the entry of each one, not only of the last: a crash cannot
/// lose one of them with the catalog inside it.
#[test]
fn the_directories_made_for_a_store_are_counted() {
    let scratch = TempDir::new("nested");
    assert_eq!(levels_to_make(&scratch.0), 0);
    assert_eq!(levels_to_make(Path::new("")), 0);
    let dir = scratch.0.join("a").join("b").join("c");
    assert_eq!(levels_to_make(&dir), 3);
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    assert_eq!(store.made, 3);
    store.add([(1, 2)]).expect("an addition");
    store.save().expect("a first save");
    drop(store);
    assert_eq!(levels_to_make(&dir), 0);
    assert_eq!(CatalogStore::open(&dir).expect("the catalog").made, 0);

    let built = scratch.0.join("x").join("y");
    let mut builder = CatalogStore::builder(&built).expect("a builder");
    builder.add([(1, 2)]).expect("an addition");
    assert_eq!(builder.finish().expect("a build").made, 2);
    sync_parents(&built, 2).expect("every level syncs");
    sync_parents(Path::new("relative"), 5).expect("up to where the path starts");
}

/// A directory with segment files and no manifest holds no catalog: a
/// store that never saved left them, and a new store starts over.
#[test]
fn a_new_store_clears_what_an_unsaved_one_left() {
    let mut rng = Rng(0x1EF7_0E55);
    let scratch = TempDir::new("unsaved");
    let dir = scratch.0.join("store");
    let mut unsaved = small_store(&dir, &mut rng, 8, 30);
    unsaved.compact().expect("a compaction");
    assert!(files(&dir).iter().any(|(name, _)| name.starts_with("seg-")));
    drop(unsaved);
    let mut store = small_store(&dir, &mut rng, 8, 30);
    store.compact().expect("a compaction");
    store.save().expect("a save");
    let opened = Catalog::map_dir(&dir).expect("the directory opens");
    assert_same(&opened, store.catalog(), "the new store's");
    assert_eq!(files(&dir).len(), 2, "the manifest and one segment");
}

/// A part's id range can be wider than the references its segment
/// holds: a batch whose first and last references have no rows, and a
/// merge that drops the references at either end. The directory still
/// opens as the same catalog, whichever way the merge went.
#[test]
fn ranges_wider_than_the_references_open_again() {
    let mut rng = Rng(0x0E0E_5EED);
    let scratch = TempDir::new("wide-ranges");
    for spill in [0usize, usize::MAX] {
        let dir = scratch.0.join(format!("spill-{spill}"));
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store.set_spill_postings(spill);
        let batch = [
            Vec::new(),
            rows(&mut rng, 30),
            rows(&mut rng, 30),
            Vec::new(),
        ];
        let ids = store
            .add_many(batch.iter().map(|r| r.iter().copied()))
            .expect("a batch");
        assert_eq!(ids, 0..4);
        store.save().expect("a save of the batch");
        assert_same(
            &Catalog::map_dir(&dir).expect("the batch opens"),
            store.catalog(),
            "the batch",
        );
        for _ in 0..5 {
            store.add(rows(&mut rng, 30)).expect("an addition");
        }
        // The first and the last reference with postings go, so the
        // compacted segment holds a narrower range than its parts did.
        assert!(store.remove(1));
        assert!(store.remove(8));
        store.compact().expect("a compaction");
        store.save().expect("a save of the compaction");
        let want = state(store.catalog());
        assert_eq!(state(&Catalog::map_dir(&dir).expect("it maps")), want);
        assert_eq!(
            state(&Catalog::map_dir_trusted(&dir).expect("it maps trusted")),
            want
        );
        drop(store);
        let opened = CatalogStore::open(&dir).expect("it opens");
        assert_eq!(state(opened.catalog()), want, "spill {spill}");
    }
}

/// A store removes the segment files and temporaries a manifest does
/// not name, and nothing else: a file of another name in the directory
/// is not the store's to delete.
#[test]
fn files_of_other_names_are_left_alone() {
    let mut rng = Rng(0xF11E_5AFE);
    let scratch = TempDir::new("other-files");
    let dir = scratch.0.join("store");
    std::fs::create_dir_all(&dir).expect("the directory");
    let others = ["notes.txt", "seg-notes.afs", "MANIFEST.bak", "data.tmp"];
    for name in others {
        std::fs::write(dir.join(name), b"not a segment").expect("a file of another name");
    }
    let mut store = small_store(&dir, &mut rng, 6, 30);
    store.save().expect("a save");
    store.compact().expect("a compaction");
    store.save().expect("a save that deletes the old segments");
    // What a crash leaves: a segment no manifest names and a temporary.
    let stray = manifest::segment_name(900);
    let temp = manifest::temp_name(901);
    std::fs::write(dir.join(&stray), b"left by a crash").expect("a stray segment");
    std::fs::write(dir.join(&temp), b"left by a crash").expect("a stray temporary");
    drop(store);
    let mut store = CatalogStore::open(&dir).expect("the directory opens");
    assert!(!dir.join(&stray).exists(), "the stray segment goes");
    assert!(!dir.join(&temp).exists(), "the stray temporary goes");
    store.add(rows(&mut rng, 30)).expect("an addition");
    store.save().expect("a save");
    for name in others {
        assert_eq!(
            std::fs::read(dir.join(name)).expect("the file is still there"),
            b"not a segment",
            "{name}"
        );
    }
}

/// A manifest may name a segment without postings, which a load maps
/// and gives no part: opening the directory keeps the segment's file,
/// which the manifest on disk still names, so the directory opens
/// again as it was.
#[test]
fn a_segment_without_postings_keeps_its_file() {
    let mut rng = Rng(0x0E3F_7A11);
    let scratch = TempDir::new("no-postings");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 4, 30);
    store.save().expect("a save");
    let file = store.next_file;
    checkpoint::write_segment(
        &dir,
        &mut store.faults,
        &Segment::from_postings(Vec::new()),
        file,
        &mut Vec::new(),
    )
    .expect("a segment file without postings");
    let name = manifest::segment_name(file);
    let bytes = std::fs::read(dir.join(MANIFEST)).expect("the manifest");
    let mut named = manifest::read(&bytes).expect("the manifest reads");
    named.entries.push(ManifestEntry {
        file,
        bytes: std::fs::metadata(dir.join(&name)).expect("the file").len(),
        keys: 0,
        postings: 0,
        ids: None,
        removals: 0,
    });
    named.next_file = file + 1;
    named.generation += 1;
    let mut out = Vec::new();
    named.write(&mut out).expect("the manifest is written");
    std::fs::write(dir.join(MANIFEST), out).expect("the manifest is replaced");
    let want = state(store.catalog());
    drop(store);
    for _ in 0..2 {
        let store = CatalogStore::open(&dir).expect("the directory opens");
        assert!(dir.join(&name).exists(), "the file without postings stays");
        assert_eq!(state(store.catalog()), want);
    }
}

/// A directory keeps what its catalog knew of its removals: reopened, it
/// calls for the compactions the catalog it was saved from would. A
/// manifest whose words record nothing, as earlier versions write it,
/// is read as they read it.
#[test]
fn a_reopened_catalog_weighs_removals_as_it_was_saved() {
    use crate::{Compaction, CompactionPolicy};
    let mut rng = Rng(0x5EED_0F0F);
    let scratch = TempDir::new("removals");
    let dir = scratch.0.join("store");
    let policy = CompactionPolicy::default();
    let reopen = |store: CatalogStore| {
        drop(store);
        CatalogStore::open(&dir).expect("the directory opens")
    };
    let mut store = small_store(&dir, &mut rng, 100, 300);
    store.compact().expect("a compaction");
    // Removed from the middle of the range, so compacting them away
    // leaves the range as it was.
    for id in 10..30 {
        assert!(store.remove(id));
    }
    assert_eq!(
        store.catalog().compaction_due(&policy),
        Some(Compaction::Full)
    );
    store.compact().expect("a compaction");
    store.save().expect("a save");
    let mut store = reopen(store);
    assert_eq!(
        store.catalog().compaction_due(&policy),
        None,
        "nothing to drop"
    );
    // Five removals are 5 % of the 100 ids; the sixth passes it.
    for id in 40..45 {
        assert!(store.remove(id));
        store.save().expect("a save");
        store = reopen(store);
        assert_eq!(store.catalog().compaction_due(&policy), None, "{id}");
    }
    assert!(store.remove(45));
    store.save().expect("a save");
    store = reopen(store);
    assert_eq!(
        store.catalog().compaction_due(&policy),
        Some(Compaction::Full)
    );
    store.compact().expect("a compaction");
    store.save().expect("a save");
    let store = reopen(store);
    assert_eq!(store.catalog().compaction_due(&policy), None);
    drop(store);

    // Words that record nothing: every removal in the range counts.
    let bytes = std::fs::read(dir.join(MANIFEST)).expect("the manifest");
    let mut unknown = manifest::read(&bytes).expect("the manifest reads");
    for entry in &mut unknown.entries {
        entry.removals = 0;
    }
    let mut out = Vec::new();
    unknown.write(&mut out).expect("the manifest is written");
    std::fs::write(dir.join(MANIFEST), out).expect("the manifest is replaced");
    let store = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(
        store.catalog().compaction_due(&policy),
        Some(Compaction::Full)
    );
}

/// A directory that does not exist has no catalog; a store created in
/// one that already holds a catalog is refused.
#[test]
fn a_directory_of_its_own() {
    let mut rng = Rng(0x5151);
    let scratch = TempDir::new("own-directory");
    let missing = scratch.0.join("nothing").join("here");
    assert!(Catalog::map_dir(&missing).is_err());
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.add(rows(&mut rng, 20)).expect("an addition");
    store.save().expect("the save");
    drop(store);
    let err = CatalogStore::create(&dir).expect_err("the catalog is there");
    assert!(matches!(err, StorageError::Io(e) if e.kind() == io::ErrorKind::AlreadyExists));
    CatalogStore::create_from(&dir, Catalog::new()).expect_err("and stays there");
}

/// A store opened again finds the same catalog, and a clone of a
/// catalog the store holds saves the same segments.
#[test]
fn a_clone_of_the_catalog_saves_the_same_segments() {
    let mut rng = Rng(0xC10E);
    let scratch = TempDir::new("clone");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 40);
    store.save().expect("the save");
    let copy = store.catalog().clone();
    let other = scratch.0.join("copy");
    let mut store = CatalogStore::create_from(&other, copy).expect("a fresh directory");
    store.set_spill_postings(usize::MAX);
    store.save().expect("the copy saves");
    let a = Catalog::map_dir(&dir).expect("the original");
    let b = Catalog::map_dir(&other).expect("the copy");
    assert_same(&a, &b, "the copy");
}

/// The coding of the references outlives a save: a store opened again
/// keeps building gap-coded segments, and a switch back to packing
/// followed by a compaction rewrites every segment, on disk too.
#[test]
fn the_reference_coding_is_saved_and_a_compaction_converts() {
    let mut rng = Rng(0xC0DE_0001);
    let scratch = TempDir::new("coding");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(0);
    store.set_ref_coding(RefCoding::Gaps);
    let mut plain = Catalog::new();
    for _ in 0..6 {
        let r = rows(&mut rng, 40);
        store.add(r.clone()).expect("an addition");
        plain.add(r);
    }
    store.save().expect("the save");
    drop(store);
    let mut store = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(store.catalog().ref_coding(), RefCoding::Gaps);
    assert!(
        store
            .catalog()
            .segments()
            .all(|s| s.ref_coding() == RefCoding::Gaps)
    );
    assert_same(store.catalog(), &plain, "gaps, reopened");
    let mapped = Catalog::map_dir(&dir).expect("the map");
    assert_eq!(mapped.ref_coding(), RefCoding::Gaps);
    assert_same(&mapped, &plain, "gaps, mapped");
    drop(mapped);

    store.set_ref_coding(RefCoding::Packed);
    let r = rows(&mut rng, 40);
    store.add(r.clone()).expect("an addition");
    plain.add(r);
    store.compact().expect("the compaction");
    plain.compact();
    store.save().expect("the save");
    drop(store);
    let store = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(store.catalog().ref_coding(), RefCoding::Packed);
    assert!(
        store
            .catalog()
            .segments()
            .all(|s| s.ref_coding() == RefCoding::Packed)
    );
    assert_same(store.catalog(), &plain, "packed, reopened");
}

/// A compaction that a keep empties leaves no part and no file.
#[test]
fn a_merge_that_removes_every_posting_leaves_no_file() {
    let mut rng = Rng(0xE3E3);
    let scratch = TempDir::new("emptied");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 40);
    store.save().expect("the save");
    for id in 0..store.catalog().reference_count() as u32 {
        assert!(store.remove(id));
    }
    store.compact().expect("the compaction");
    assert_eq!(store.catalog().segment_count(), 0);
    store.save().expect("the save");
    drop(store);
    let opened = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(opened.catalog().segment_count(), 0);
    assert_eq!(opened.catalog().reference_count(), 6);
    assert_eq!(opened.catalog().live_count(), 0);
    // Only the manifest is left: the segments went with the save.
    assert_eq!(files(&dir).len(), 1);
}
/// The metadata and the store id are saved with the catalog: a store
/// opened again, a mapping and the manifest find the ones of the last
/// save, and what was set after it is lost with the rest of the
/// changes.
#[test]
fn the_metadata_and_the_store_id_go_with_the_catalog() {
    let mut rng = Rng(0x3E7A_DA7A);
    let scratch = TempDir::new("metadata");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    let id = store.store_id();
    assert_eq!((store.generation(), store.metadata()), (None, &b""[..]));
    store.add(rows(&mut rng, 30)).expect("an addition");
    store.set_metadata(*b"offset 41");
    store.save().expect("the first save");
    assert_eq!(store.generation(), Some(1));
    // A save that changes nothing else records new metadata.
    store.set_metadata(*b"offset 42");
    store.save().expect("a save of the metadata alone");
    let want = state(store.catalog());
    // Set and never saved: gone when the store goes.
    store.add(rows(&mut rng, 30)).expect("an addition");
    store.set_metadata(*b"offset 43");
    drop(store);

    let MappedDir {
        catalog, manifest, ..
    } = MappedDir::map(&dir).expect("the directory");
    assert_eq!(state(&catalog), want);
    assert_eq!(manifest.metadata(), b"offset 42");
    assert_eq!(manifest.store_id(), Some(id));
    assert_eq!((manifest.generation(), manifest.format_version()), (2, 2));
    let trusted = MappedDir::map_trusted(&dir).expect("the directory");
    assert_eq!(trusted.manifest, manifest);
    assert_eq!(Manifest::read(&dir).expect("the manifest"), manifest);

    let mut store = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(store.metadata(), b"offset 42");
    assert_eq!((store.store_id(), store.generation()), (id, Some(2)));
    store.save().expect("a save");
    assert_eq!(
        Manifest::read(&dir).expect("the manifest").metadata(),
        b"offset 42"
    );
    drop(store);

    // Another store, even in the same place, draws another id.
    let other = scratch.0.join("other");
    let store = CatalogStore::create(&other).expect("a fresh directory");
    assert_ne!(store.store_id(), id);
    drop(store);
    std::fs::remove_dir_all(&dir).expect("the directory goes");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.save().expect("a save");
    assert_ne!(store.store_id(), id);
    assert_eq!(store.generation(), Some(1));
}

/// A section of a later version that asks to be kept goes unchanged
/// into every manifest a store saves, and a replica copies it; a store
/// refuses a directory with one that does not ask to be kept, which a
/// mapping still reads; and one that is required is refused by all.
#[test]
fn a_store_keeps_the_sections_of_a_later_version() {
    let mut rng = Rng(0x5EC7_1045);
    let scratch = TempDir::new("sections");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.add(rows(&mut rng, 30)).expect("an addition");
    store.set_metadata(*b"offset 1");
    store.save().expect("a save");
    drop(store);
    // What a later version would write: the manifest, with a section.
    let later = |flags| {
        let mut m = Manifest::read(&dir).expect("the manifest");
        m.unknown = vec![Section {
            tag: 99,
            flags,
            bytes: b"later".to_vec(),
        }];
        let mut bytes = Vec::new();
        m.write(&mut bytes).expect("written");
        std::fs::write(dir.join(MANIFEST), bytes).expect("written");
        m
    };

    let kept = later(manifest::KEEP);
    let mut store = CatalogStore::open(&dir).expect("the directory opens");
    store.add(rows(&mut rng, 30)).expect("an addition");
    store.save().expect("a save");
    store.compact().expect("a compaction");
    store.save().expect("a save");
    let want = state(store.catalog());
    drop(store);
    let m = Manifest::read(&dir).expect("the manifest");
    assert_eq!(m.unknown, kept.unknown);
    assert_eq!(m.metadata(), b"offset 1");
    assert_eq!(m.generation(), kept.generation() + 2);
    assert_eq!(
        state(&MappedDir::map(&dir).expect("a mapping").catalog),
        want
    );
    let copy = scratch.0.join("copy");
    crate::storage::replica::sync(&dir, &copy).expect("a copy");
    assert_eq!(
        Manifest::read(&copy).expect("the copy's manifest").unknown,
        kept.unknown
    );

    later(0);
    assert_eq!(
        state(&MappedDir::map(&dir).expect("a mapping").catalog),
        want
    );
    assert!(matches!(
        CatalogStore::open(&dir),
        Err(StorageError::UnsupportedFeature(99))
    ));
    later(manifest::REQUIRED | manifest::KEEP);
    assert!(matches!(
        MappedDir::map(&dir),
        Err(StorageError::UnsupportedFeature(99))
    ));
    assert!(matches!(
        CatalogStore::open(&dir),
        Err(StorageError::UnsupportedFeature(99))
    ));
    assert!(matches!(
        crate::storage::replica::sync(&dir, &copy),
        Err(StorageError::UnsupportedFeature(99))
    ));
    // Refused before anything was swept: every file is still there.
    assert_eq!(files(&dir).len(), files(&copy).len());
}

#[test]
fn a_bulk_build_saves_its_metadata() {
    let mut rng = Rng(0xB1D_3E7A);
    let scratch = TempDir::new("build-metadata");
    let dir = scratch.0.join("store");
    let mut builder = CatalogStore::builder(&dir).expect("a fresh directory");
    builder.metadata(*b"snapshot at 7").chunk_postings(50);
    for _ in 0..5 {
        builder.add(rows(&mut rng, 30)).expect("an addition");
    }
    let store = builder.finish().expect("the build");
    let manifest = Manifest::read(&dir).expect("the manifest");
    assert_eq!(manifest.metadata(), b"snapshot at 7");
    assert_eq!(manifest.store_id(), Some(store.store_id()));
}

/// A save whose sync of a merged file or of the directory fails
/// returns the error, and so does every save after it: a failed sync
/// may have lost the data with no later sync to say so. The directory
/// opens as the catalog of the last save that returned, and a store
/// that opens it saves again.
#[test]
fn a_failed_sync_refuses_every_later_save() {
    let mut rng = Rng(0x5EC_FA11);
    let scratch = TempDir::new("failed-sync");
    // The first sync of a save is of a file a merge wrote, or of the
    // directory when no merge wrote one.
    for merged in [true, false] {
        let dir = scratch.0.join(alloc::format!("store-{merged}"));
        let mut store = small_store(&dir, &mut rng, 5, 30);
        store.save().expect("the first save");
        let saved = state(store.catalog());
        for _ in 0..3 {
            store.add(rows(&mut rng, 30)).expect("an addition");
        }
        if merged {
            store.compact_deltas().expect("a merge to a file");
            assert!(
                !store.unsynced.is_empty(),
                "the merge left its file unsynced"
            );
        } else {
            store.set_spill_postings(usize::MAX);
        }
        store.faults.sync = true;
        let first = store.save().expect_err("the sync fails");
        let StorageError::SyncFailed(cause) = &first else {
            panic!("merged {merged}: {first:?}");
        };
        assert_eq!(cause.to_string(), "the store could not sync a file");
        let again = store.save().expect_err("and the next save refuses");
        assert!(
            again.to_string().contains("open the directory again"),
            "{again}"
        );
        let StorageError::SyncFailed(cause) = &again else {
            panic!("merged {merged}: {again:?}");
        };
        assert!(
            cause.to_string().contains("earlier save")
                && cause.to_string().contains("could not sync a file"),
            "{cause}"
        );
        assert_eq!(
            state(&Catalog::map_dir(&dir).expect("the directory")),
            saved,
            "merged {merged}: the catalog on disk"
        );
        drop(store);
        let mut store = CatalogStore::open(&dir).expect("the directory opens");
        assert_eq!(state(store.catalog()), saved);
        store.add(rows(&mut rng, 30)).expect("an addition");
        store.save().expect("a save after opening again");
    }
}
/// A save reports the generation of the manifest it wrote and the
/// files that manifest added to the catalog on disk.
#[test]
fn a_save_reports_what_it_wrote() {
    let mut rng = Rng(0x5A7E_D001);
    let scratch = TempDir::new("saved");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    let mut named: Vec<String> = Vec::new();
    for round in 0..4u64 {
        match round {
            0 => drop(store.add(rows(&mut rng, 30)).expect("an addition")),
            1 => {}
            2 => drop(
                store
                    .upsert(key(round), 1, rows(&mut rng, 30))
                    .expect("an upsert"),
            ),
            _ => {
                store.set_spill_postings(0);
                store.add(rows(&mut rng, 30)).expect("an addition");
                store.compact().expect("a compaction");
            }
        }
        let saved = store.save().expect("a save");
        let m = Manifest::read(&dir).expect("the manifest");
        let now: Vec<String> = m
            .entries()
            .iter()
            .map(ManifestEntry::file_name)
            .chain(m.key_files.iter().map(KeyFile::file_name))
            .collect();
        let new: Vec<&String> = now.iter().filter(|n| !named.contains(n)).collect();
        let bytes = new
            .iter()
            .map(|n| std::fs::metadata(dir.join(n)).expect("a file").len())
            .sum();
        let want = Saved {
            generation: m.generation(),
            files_written: new.len(),
            bytes_written: bytes,
        };
        assert_eq!(saved, want, "round {round}");
        assert_eq!(store.generation(), Some(saved.generation));
        assert_eq!(saved.files_written == 0, round == 1, "round {round}");
        named = now;
    }
}

fn key(n: u64) -> Key {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&n.to_le_bytes());
    key
}

/// For each key, its latest version and the rows of its live reference,
/// if it has one.
type KeyModel = std::collections::HashMap<Key, (u64, Option<Vec<(u32, u32)>>)>;

/// The store's keys are the model's, and each live key's reference is.
fn check_keys(store: &CatalogStore, model: &KeyModel) {
    let keys = store.keys();
    assert_eq!(keys.known(), model.len());
    assert_eq!(
        keys.len(),
        model.values().filter(|(_, rows)| rows.is_some()).count()
    );
    for (k, (version, rows)) in model {
        assert_eq!(keys.version(k), Some(*version));
        let id = keys.id(k);
        assert_eq!(id.is_some(), rows.is_some());
        if let Some(id) = id {
            assert!(store.catalog().is_live(id));
            assert_eq!(keys.key(id), Some(k));
            assert_eq!(keys.version_of(id), Some(*version));
        }
    }
    assert_eq!(store.catalog().live_count(), keys.len());
}

/// Upserts, removals and their retries, in random order, with saves,
/// crashes and reopenings between them, against a `KeyModel`.
#[test]
fn keyed_changes_match_a_model() {
    let mut rng = Rng(0x4B45_5953_0001);
    let scratch = TempDir::new("keys-model");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(200);
    let mut model = KeyModel::new();
    let mut saved = None;
    for step in 0..600 {
        let k = key(rng.below(40));
        let current = model.get(&k).map(|&(v, _)| v);
        // Mostly newer versions, sometimes a retry or an older one.
        let version = match rng.below(6) {
            0 => current.unwrap_or(1),
            1 => current.map_or(1, |v| v.saturating_sub(1)),
            _ => current.unwrap_or(0) + 1 + rng.below(3),
        };
        let stale = current.is_some_and(|v| version <= v);
        if rng.below(4) == 0 {
            let had = model.get(&k).is_some_and(|(_, rows)| rows.is_some());
            let removed = store.remove_key(k, version).expect("a removal");
            if stale {
                assert!(!removed, "step {step}: a stale removal");
            } else {
                assert_eq!(removed, had, "step {step}");
                model.insert(k, (version, None));
            }
        } else {
            let r = rows(&mut rng, 30);
            let had = model.get(&k).and_then(|(_, rows)| rows.as_ref()).is_some();
            let outcome = store.upsert(k, version, r.clone()).expect("an upsert");
            match outcome {
                Upsert::Ignored => assert!(stale, "step {step}: ignored"),
                Upsert::Added { id } => {
                    assert!(!stale && !had, "step {step}: added");
                    assert_eq!(store.keys().id(&k), Some(id));
                    model.insert(k, (version, Some(r)));
                }
                Upsert::Replaced { id, old } => {
                    assert!(!stale && had, "step {step}: replaced");
                    assert!(!store.catalog().is_live(old) && store.catalog().is_live(id));
                    model.insert(k, (version, Some(r)));
                }
            }
        }
        check_keys(&store, &model);
        match rng.below(40) {
            0 => {
                store.save().expect("a save");
                saved = Some(model.clone());
            }
            1 => {
                // A crash: what was not saved is gone, and before the
                // first save the directory holds no catalog.
                drop(store);
                store = match &saved {
                    Some(_) => CatalogStore::open(&dir).expect("the directory opens"),
                    None => CatalogStore::create(&dir).expect("a fresh directory"),
                };
                store.set_spill_postings(200);
                model = saved.clone().unwrap_or_default();
                check_keys(&store, &model);
            }
            2 => store.compact().expect("a compaction"),
            _ => {}
        }
    }
    store.save().expect("a save");
    let mapped = MappedDir::map(&dir).expect("the directory");
    assert_eq!(&mapped.keys, store.keys());
    assert_eq!(state(&mapped.catalog), state(store.catalog()));
    // A search finds each live key's rows under its own id.
    let mut scratch = crate::Scratch::new();
    let options = crate::SearchOptions {
        min_total_votes: 30,
        ..Default::default()
    };
    for (k, (_, rows)) in &model {
        let Some(rows) = rows else { continue };
        let query = crate::Query::from_pairs(rows.iter().copied(), None);
        let found = mapped
            .catalog
            .search(&query, &options, &mut scratch)
            .expect("a search");
        let best = found.iter().max_by_key(|c| c.votes).expect("a candidate");
        assert_eq!(mapped.keys.key(best.reference), Some(k));
    }
}

/// Many saves of a few upserts each leave a handful of key files, and
/// the directory holds no other.
#[test]
fn key_files_stay_few() {
    let mut rng = Rng(0x4B45_5953_0002);
    let scratch = TempDir::new("keys-few");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    for n in 0..300u64 {
        store
            .upsert(key(n), 1, rows(&mut rng, 5))
            .expect("an upsert");
        if n % 7 == 3 {
            // An addition without a key breaks the run of records.
            store.add(rows(&mut rng, 5)).expect("an addition");
        }
        store.save().expect("a save");
    }
    let manifest = Manifest::read(&dir).expect("the manifest");
    let on_disk = files(&dir)
        .into_iter()
        .filter(|(name, _)| name.starts_with("keys-"))
        .count();
    assert_eq!(on_disk, manifest.key_files.len());
    // A run of records between key-less additions, and a few files for
    // each run of seven.
    assert!(
        manifest.key_files.len() <= 3 * (300 / 7 + 1),
        "{}",
        manifest.key_files.len()
    );
    assert_eq!(MappedDir::map(&dir).expect("the directory").keys.len(), 300);

    let mut store = CatalogStore::create(scratch.0.join("only-keys")).expect("a directory");
    for n in 0..300u64 {
        store
            .upsert(key(n), 1, rows(&mut rng, 5))
            .expect("an upsert");
        store.save().expect("a save");
    }
    let files = store.key_files.len();
    assert!(files <= 9, "{files} key files for 300 saves");
}

/// `save` stopped after each of its steps: the keys on disk are the old
/// ones before the rename of the manifest and the new ones after it.
#[test]
fn a_save_stopped_at_any_step_keeps_the_keys_of_its_catalog() {
    let mut rng = Rng(0x4B45_5953_0003);
    let scratch = TempDir::new("keys-crash");
    for (stop, old) in [
        (Stop::AfterSegments, true),
        (Stop::AfterTempManifest, true),
        (Stop::AfterRename, false),
        (Stop::BeforeDeletions, false),
    ] {
        let dir = scratch.0.join(alloc::format!("{stop:?}"));
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        for n in 0..6 {
            store
                .upsert(key(n), 1, rows(&mut rng, 30))
                .expect("an upsert");
        }
        store.save().expect("the first save");
        let want = store.keys().clone();
        store
            .upsert(key(2), 2, rows(&mut rng, 30))
            .expect("an upsert");
        store
            .upsert(key(9), 1, rows(&mut rng, 30))
            .expect("an upsert");
        store.remove_key(key(4), 2).expect("a removal");
        let changed = store.keys().clone();
        store.faults.stop = Some(stop);
        store.save().expect_err("the save stops");
        let on_disk = MappedDir::map(&dir).expect("the directory").keys;
        assert_eq!(
            on_disk,
            if old { want } else { changed.clone() },
            "{stop:?}"
        );
        drop(store);
        let mut store = CatalogStore::open(&dir).expect("the directory opens");
        store
            .upsert(key(20), 1, rows(&mut rng, 30))
            .expect("an upsert");
        store.save().expect("a save after the crash");
        let mapped = MappedDir::map(&dir).expect("the directory");
        assert_eq!(&mapped.keys, store.keys(), "{stop:?}");
    }
}

/// A replica copies the key files, checks them, and prunes the ones a
/// later manifest no longer names.
#[test]
fn a_replica_copies_and_prunes_key_files() {
    let mut rng = Rng(0x4B45_5953_0004);
    let scratch = TempDir::new("keys-replica");
    let (src, dst) = (scratch.0.join("src"), scratch.0.join("dst"));
    let mut store = CatalogStore::create(&src).expect("a fresh directory");
    for round in 0..5u64 {
        for n in 0..4 {
            store
                .upsert(key(n), round + 1, rows(&mut rng, 20))
                .expect("an upsert");
        }
        store.save().expect("a save");
        crate::replica::sync(&src, &dst).expect("a sync");
        let mapped = MappedDir::map_trusted(&dst).expect("the replica");
        assert_eq!(&mapped.keys, store.keys(), "round {round}");
        drop(mapped);
        crate::replica::prune(&dst).expect("a prune");
        let key_files = |dir: &Path| {
            files(dir)
                .into_iter()
                .filter(|(name, _)| name.starts_with("keys-"))
                .map(|(name, _)| name)
                .collect::<Vec<_>>()
        };
        assert_eq!(key_files(&dst), key_files(&src), "round {round}");
    }
}

/// A damaged, cut or missing key file is an error when the directory is
/// read, and never a panic.
#[test]
fn a_damaged_key_file_is_an_error() {
    let mut rng = Rng(0x4B45_5953_0005);
    let scratch = TempDir::new("keys-damage");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    for n in 0..5 {
        store
            .upsert(key(n), 1, rows(&mut rng, 20))
            .expect("an upsert");
    }
    store.save().expect("a save");
    drop(store);
    let (name, _) = files(&dir)
        .into_iter()
        .find(|(name, _)| name.starts_with("keys-"))
        .expect("a key file");
    let path = dir.join(&name);
    let good = std::fs::read(&path).expect("the key file");
    for damage in ["flip", "cut", "missing"] {
        let mut bad = good.clone();
        match damage {
            "flip" => bad[30] ^= 1,
            "cut" => bad.truncate(bad.len() - 8),
            _ => {}
        }
        if damage == "missing" {
            std::fs::remove_file(&path).expect("the file goes");
        } else {
            std::fs::write(&path, &bad).expect("the file is replaced");
        }
        assert!(MappedDir::map(&dir).is_err(), "{damage}");
        assert!(MappedDir::map_trusted(&dir).is_err(), "{damage}");
        assert!(CatalogStore::open(&dir).is_err(), "{damage}");
        std::fs::write(&path, &good).expect("the file is restored");
    }
    assert_eq!(MappedDir::map(&dir).expect("the directory").keys.len(), 5);
}

/// A store of `n` keyed references whose merges go where `spill` sends
/// them, not saved.
fn keyed_store(dir: &Path, rng: &mut Rng, spill: usize, n: u64) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a fresh directory");
    store.set_spill_postings(spill);
    for k in 0..n {
        store.upsert(key(k), 1, rows(rng, 40)).expect("an upsert");
    }
    store
}

/// A store that has given every id changes nothing more and says so; it
/// goes on searching what it has. Its liveness table is 4 GB of zeros that
/// nobody writes to, which take no memory where they come from `mmap`.
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[test]
fn a_store_out_of_ids_says_so_and_changes_nothing() {
    let scratch = TempDir::new("no-ids");
    let mut store = CatalogStore::create(scratch.0.join("store")).expect("creates");
    store.upsert(key(1), 5, [(1, 1)]).expect("an id");
    store.catalog.exhaust_ids();
    let before = (store.keys().clone(), store.catalog().segment_count());
    for refused in [
        store.add([(1, 1)]).map(drop),
        store.add_many([[(1, 1)], [(2, 2)]]).map(drop),
        store.upsert(key(1), 6, [(1, 1)]).map(drop),
        store.remove_key(key(1), 6).map(drop),
        store.remove_key(key(2), 1).map(drop),
    ] {
        assert!(
            matches!(refused, Err(StorageError::IdsExhausted)),
            "{refused:?}"
        );
    }
    // What takes no id is no error.
    assert_eq!(
        store.upsert(key(1), 5, [(1, 1)]).expect("a replay"),
        Upsert::Ignored
    );
    let none: [[(u32, u32); 0]; 0] = [];
    assert_eq!(store.add_many(none).expect("nothing"), u32::MAX..u32::MAX);
    assert_eq!(
        (store.keys().clone(), store.catalog().segment_count()),
        before
    );
}

/// Changes of every kind: a replaced key, a new one, a removal, a
/// reference without a key, a removal of a reference by its id, and a
/// compaction, which joins every part there is.
fn change_everything(store: &mut CatalogStore, rng: &mut Rng) {
    store
        .upsert(key(2), 2, rows(rng, 40))
        .expect("a replacement");
    store.upsert(key(50), 1, rows(rng, 40)).expect("a new key");
    assert!(store.remove_key(key(3), 2).expect("a removal"));
    store.add(rows(rng, 40)).expect("a reference without a key");
    assert!(store.remove(0));
    store.compact().expect("a compaction");
}

/// The files of `dir` but the lock that are neither the manifest nor a
/// segment or key file that the manifest or the store's catalog names.
fn strays(dir: &Path, store: &CatalogStore) -> Vec<String> {
    let manifest = Manifest::read(dir).expect("the manifest");
    let mut named: Vec<String> = manifest
        .entries()
        .iter()
        .map(ManifestEntry::file_name)
        .chain(manifest.key_files.iter().map(KeyFile::file_name))
        .collect();
    named.extend(
        files_of(store.catalog())
            .into_iter()
            .map(manifest::segment_name),
    );
    named.push(MANIFEST.into());
    files(dir)
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| !named.contains(name))
        .collect()
}

fn assert_no_strays(dir: &Path, store: &CatalogStore, what: &str) {
    assert_eq!(
        strays(dir, store),
        Vec::<String>::new(),
        "{what}: stray files"
    );
}

/// A checkpoint's manifest is the catalog as it froze, with the
/// metadata set before then and the keys saved by then; what changes
/// before `finish` is in the store and in the next checkpoint's
/// manifest, and nothing is written twice.
#[test]
fn a_checkpoint_describes_the_catalog_as_it_froze() {
    let mut rng = Rng(0xC4EC_0001);
    let scratch = TempDir::new("checkpoint-frozen");
    for spill in [0usize, usize::MAX] {
        let dir = scratch.0.join(format!("spill-{spill}"));
        let mut store = keyed_store(&dir, &mut rng, spill, 6);
        store.set_metadata("frozen");
        let frozen = state(store.catalog());
        let frozen_keys = store.keys().clone();
        let frozen_ids = store.catalog().reference_count() as u32;
        let checkpoint = store.checkpoint().expect("a freeze");
        change_everything(&mut store, &mut rng);
        store.set_metadata("later");
        let later = state(store.catalog());
        assert_ne!(later, frozen, "spill {spill}: the changes");
        let written = checkpoint.write().expect("a write");
        assert!(
            matches!(MappedDir::map(&dir), Err(StorageError::Io(_))),
            "spill {spill}: no manifest until the finish"
        );
        let saved = store.finish(written).expect("a finish");
        assert_eq!(saved.generation, 1, "spill {spill}");
        assert_eq!(store.generation(), Some(1));
        assert_eq!(store.keys_saved, frozen_ids, "spill {spill}: keys saved");
        let on_disk = MappedDir::map(&dir).expect("the directory");
        assert_eq!(
            state(&on_disk.catalog),
            frozen,
            "spill {spill}: the catalog"
        );
        assert_eq!(on_disk.keys, frozen_keys, "spill {spill}: the keys");
        assert_eq!(on_disk.manifest.metadata(), b"frozen", "spill {spill}");
        assert_eq!(on_disk.manifest.generation(), 1);
        assert_eq!(state(store.catalog()), later, "spill {spill}: the store");
        assert_eq!(store.metadata(), b"later");

        // The next checkpoint has what changed, and only that.
        let heap = store.catalog().segment_count() - files_of(store.catalog()).len();
        let saved = store.save().expect("the next save");
        assert_eq!(saved.generation, 2);
        assert!(saved.files_written >= heap, "spill {spill}: the heap parts");
        let on_disk = MappedDir::map(&dir).expect("the directory");
        assert_eq!(state(&on_disk.catalog), later, "spill {spill}: later");
        assert_eq!(&on_disk.keys, store.keys(), "spill {spill}: later keys");
        assert_eq!(on_disk.manifest.metadata(), b"later");
        assert_no_strays(&dir, &store, &format!("spill {spill}"));
    }
}

/// A part the checkpoint wrote that the catalog still holds is a mapping
/// of the file from `finish` on, and is not written again; one that a
/// merge replaced is gone, its file named by the manifest until the next
/// save, and the merge's own part is written by that save, once.
#[test]
fn a_part_is_written_once_whether_a_merge_replaced_it_or_not() {
    let mut rng = Rng(0xC4EC_0002);
    let scratch = TempDir::new("checkpoint-once");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(usize::MAX);
    for _ in 0..4 {
        store.add(rows(&mut rng, 40)).expect("an addition");
    }
    let parts = store.catalog().segment_count();
    assert!(files_of(store.catalog()).is_empty(), "all on the heap");

    // No merge in between: every part moves to its file.
    let checkpoint = store.checkpoint().expect("a freeze");
    let written = checkpoint.write().expect("a write");
    let saved = store.finish(written).expect("a finish");
    assert_eq!(saved.files_written, parts);
    assert_eq!(
        files_of(store.catalog()).len(),
        parts,
        "every part is mapped"
    );
    let again = store.save().expect("a save of the same catalog");
    assert_eq!(again.files_written, 0, "nothing is written twice");

    // A merge between the freeze and the finish replaces every part. The
    // new one is too small to merge into the tail by itself.
    store.add((0..5).map(|h| (h, h))).expect("a small addition");
    assert!(store.catalog().segment_count() >= 2);
    let checkpoint = store.checkpoint().expect("a freeze");
    let frozen = state(store.catalog());
    store.compact().expect("a compaction");
    assert_eq!(store.catalog().segment_count(), 1);
    let written = checkpoint.write().expect("a write");
    let saved = store.finish(written).expect("a finish");
    assert!(saved.files_written > 0);
    assert!(
        files_of(store.catalog()).is_empty(),
        "the merge is on the heap"
    );
    assert_eq!(
        state(&Catalog::map_dir(&dir).expect("the directory")),
        frozen,
        "the frozen catalog is on disk"
    );
    let held = files(&dir)
        .into_iter()
        .filter(|(name, _)| manifest::segment_id(name).is_some())
        .count();
    assert!(held > 1, "the files of the frozen parts stay: {held}");
    let last = store.save().expect("the next save");
    assert_eq!(last.files_written, 1, "the merge's part, once");
    assert_no_strays(&dir, &store, "after the next save");
    assert_eq!(
        files(&dir)
            .iter()
            .filter(|(name, _)| name.starts_with("seg-"))
            .count(),
        1
    );
}

/// A checkpoint stopped at each step of its write or its finish, while
/// the store keeps changing and merging on its own thread: the
/// directory opens as the last checkpoint that finished, which is the
/// one before it or the frozen one once the manifest was renamed, and
/// the store goes on.
#[test]
fn a_checkpoint_stopped_at_any_step_leaves_the_last_finished_one() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut rng = Rng(0xC4EC_0003);
    let scratch = TempDir::new("checkpoint-crash");
    for (stop, written, new) in [
        (Stop::AfterSegments, false, false),
        (Stop::AfterTempManifest, false, false),
        (Stop::AfterRename, true, true),
        (Stop::BeforeDeletions, true, true),
    ] {
        let dir = scratch.0.join(format!("{stop:?}"));
        // Every merge goes to a file, so that the checkpoint freezes
        // files of merges that no save has synced.
        let mut store = keyed_store(&dir, &mut rng, 0, 8);
        store.save().expect("the first save");
        let before = state(store.catalog());
        let before_keys = store.keys().clone();
        for k in 20..30 {
            store
                .upsert(key(k), 1, rows(&mut rng, 40))
                .expect("an upsert");
        }
        assert!(!store.unsynced.is_empty(), "{stop:?}: files to sync");
        store.set_metadata(format!("{stop:?}"));
        let frozen = state(store.catalog());
        let frozen_keys = store.keys().clone();
        store.faults.stop = Some(stop);
        let checkpoint = store.checkpoint().expect("a freeze");

        // Merges that join frozen parts, then more while the write runs
        // on another thread.
        store.compact().expect("a compaction");
        let done = AtomicBool::new(false);
        let outcome = std::thread::scope(|scope| {
            let done = &done;
            let writer = scope.spawn(move || {
                let outcome = checkpoint.write();
                done.store(true, Ordering::Release);
                outcome
            });
            let mut k = 100;
            while !(k >= 110 && done.load(Ordering::Acquire)) {
                store
                    .upsert(key(k), 1, rows(&mut rng, 40))
                    .expect("an upsert");
                if k % 5 == 0 {
                    store.compact_deltas().expect("a compaction");
                }
                k += 1;
            }
            writer.join().expect("the writer does not panic")
        });
        let later = state(store.catalog());
        let finished = match outcome {
            Ok(w) => {
                assert!(written, "{stop:?}: the write does not stop");
                store.finish(w)
            }
            Err(e) => {
                assert!(!written, "{stop:?}: the write stops");
                Err(e)
            }
        };
        let err = finished.expect_err("the step stops");
        assert!(matches!(err, StorageError::Io(_)), "{stop:?}: {err:?}");

        let on_disk = MappedDir::map(&dir).expect("the directory opens");
        let (want, want_keys) = if new {
            (&frozen, &frozen_keys)
        } else {
            (&before, &before_keys)
        };
        assert_eq!(
            &state(&on_disk.catalog),
            want,
            "{stop:?}: the catalog on disk"
        );
        assert_eq!(&on_disk.keys, want_keys, "{stop:?}: the keys on disk");
        let metadata = if new {
            format!("{stop:?}")
        } else {
            String::new()
        };
        assert_eq!(on_disk.manifest.metadata(), metadata.as_bytes(), "{stop:?}");
        assert_eq!(on_disk.manifest.generation(), if new { 2 } else { 1 });
        assert_eq!(state(store.catalog()), later, "{stop:?}: the store");
        assert_eq!(store.generation(), Some(on_disk.manifest.generation()));

        // The next save writes the store's catalog, and a store that
        // opens the directory after it finds that.
        store.save().expect("a save after the stop");
        assert_eq!(
            state(&Catalog::map_dir(&dir).expect("the directory")),
            later,
            "{stop:?}: saved"
        );
        assert_no_strays(&dir, &store, &format!("{stop:?}"));
        drop(store);
        let reopened = CatalogStore::open(&dir).expect("the directory opens");
        assert_eq!(state(reopened.catalog()), later, "{stop:?}: reopened");
    }
}

/// A crash at a step of the write, as a failed file: the files the
/// write made are removed, the store is as it was, and the next
/// checkpoint writes everything again.
#[test]
fn a_failed_write_removes_what_it_wrote() {
    let mut rng = Rng(0xC4EC_0004);
    let scratch = TempDir::new("checkpoint-failed");
    let dir = scratch.0.join("store");
    let mut store = keyed_store(&dir, &mut rng, usize::MAX, 6);
    store.save().expect("the first save");
    for k in 10..16 {
        store
            .upsert(key(k), 1, rows(&mut rng, 40))
            .expect("an upsert");
    }
    for fault in 0..4 {
        let want = state(store.catalog());
        let before = files(&dir);
        let reserved = store.next_file;
        match fault {
            0 => store.faults.create = true,
            1 => store.faults.write = Some(16),
            2 => store.faults.stop = Some(Stop::AfterSegments),
            _ => store.faults.stop = Some(Stop::AfterTempManifest),
        }
        let checkpoint = store.checkpoint().expect("a freeze");
        assert!(
            store.next_file > reserved,
            "fault {fault}: ids are reserved"
        );
        let err = checkpoint.write().expect_err("the write fails");
        assert!(matches!(err, StorageError::Io(_)), "fault {fault}: {err:?}");
        assert_eq!(files(&dir), before, "fault {fault}: the files");
        assert_eq!(state(store.catalog()), want, "fault {fault}: the store");
    }
    // The slot is free, and the ids of the failed writes are not reused.
    let reserved = store.next_file;
    let saved = store.save().expect("a save without a fault");
    assert!(saved.files_written > 0);
    assert!(store.next_file > reserved);
    assert_eq!(
        state(&Catalog::map_dir(&dir).expect("the directory")),
        state(store.catalog())
    );
    assert_no_strays(&dir, &store, "after the save");
}

/// A checkpoint or a written checkpoint that is dropped leaves the
/// directory's catalog as it was and frees the store's slot; the
/// files a dropped one wrote go with the next save.
#[test]
fn a_dropped_checkpoint_leaves_the_directory_as_it_was() {
    let mut rng = Rng(0xC4EC_0005);
    let scratch = TempDir::new("checkpoint-dropped");
    let dir = scratch.0.join("store");
    let mut store = keyed_store(&dir, &mut rng, usize::MAX, 6);
    store.save().expect("the first save");
    let saved = state(store.catalog());
    for k in 10..14 {
        store
            .upsert(key(k), 1, rows(&mut rng, 40))
            .expect("an upsert");
    }
    let heap = store.catalog().segment_count() - files_of(store.catalog()).len();
    assert!(heap > 0);

    // Dropped before the write: nothing was read or written.
    let before = files(&dir);
    drop(store.checkpoint().expect("a freeze"));
    assert_eq!(files(&dir), before, "a dropped checkpoint");

    // Dropped after the write: the files are there, and no manifest
    // names them.
    let written = store
        .checkpoint()
        .expect("a freeze after a drop")
        .write()
        .expect("a write");
    drop(written);
    let after_drop = files(&dir);
    assert!(after_drop.len() > before.len(), "the write made files");
    assert!(
        after_drop
            .iter()
            .any(|(name, _)| name == manifest::MANIFEST_TEMP)
    );
    assert_eq!(Manifest::read(&dir).expect("the manifest").generation(), 1);
    assert_eq!(
        state(&Catalog::map_dir(&dir).expect("the directory")),
        saved,
        "the catalog on disk"
    );
    assert_eq!(store.generation(), Some(1));
    assert!(
        files_of(store.catalog()).len() < store.catalog().segment_count(),
        "the parts are still on the heap"
    );

    // The next save writes them, and removes what the dropped one wrote.
    let extra: Vec<&String> = after_drop
        .iter()
        .map(|(name, _)| name)
        .filter(|name| !before.iter().any(|(b, _)| &b == name))
        .collect();
    let again = store.save().expect("the next save");
    assert_eq!(again.generation, 2);
    assert!(again.files_written >= heap);
    for name in extra {
        assert!(!dir.join(name).exists(), "{name} is gone");
    }
    assert_no_strays(&dir, &store, "after the next save");
    assert_eq!(
        state(&Catalog::map_dir(&dir).expect("the directory")),
        state(store.catalog())
    );
}

/// A store has one checkpoint in flight: a second one, and a save, are
/// refused from the freeze until the written checkpoint is finished or
/// either is dropped, and the store changes meanwhile as it did.
#[test]
fn a_second_checkpoint_is_refused_while_one_is_in_flight() {
    let mut rng = Rng(0xC4EC_0006);
    let scratch = TempDir::new("checkpoint-one");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 5, 30);
    let refused = |store: &mut CatalogStore, what: &str| {
        let err = store.checkpoint().expect_err(what);
        assert!(
            matches!(err, StorageError::CheckpointInFlight),
            "{what}: {err:?}"
        );
        let err = store.save().expect_err(what);
        assert!(
            matches!(err, StorageError::CheckpointInFlight),
            "{what}: {err:?}"
        );
    };
    let checkpoint = store.checkpoint().expect("a freeze");
    refused(&mut store, "frozen");
    store.add(rows(&mut rng, 30)).expect("a change in flight");
    let written = checkpoint.write().expect("a write");
    refused(&mut store, "written");
    store.finish(written).expect("a finish");
    let checkpoint = store.checkpoint().expect("a freeze after a finish");
    refused(&mut store, "frozen again");
    drop(checkpoint);
    let written = store
        .checkpoint()
        .expect("a freeze after a drop")
        .write()
        .expect("a write");
    refused(&mut store, "written again");
    drop(written);
    store.save().expect("a save after a drop");

    // A written checkpoint of another store is refused, and the slot of
    // the store that wrote it is free again.
    let mut other = small_store(&scratch.0.join("other"), &mut rng, 3, 30);
    let foreign = other
        .checkpoint()
        .expect("a freeze")
        .write()
        .expect("a write");
    let err = store.finish(foreign).expect_err("not this store's");
    assert!(
        matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::InvalidInput),
        "{err:?}"
    );
    other.save().expect("the other store saves");
    store.save().expect("and this one still does");
}

/// A checkpoint keeps the directory locked until it is gone, even when
/// the store is dropped first: nothing else sweeps or reuses its files.
#[test]
fn a_checkpoint_keeps_the_directory_locked() {
    let mut rng = Rng(0xC4EC_0007);
    let scratch = TempDir::new("checkpoint-lock");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 5, 30);
    store.save().expect("a save");
    store.add(rows(&mut rng, 30)).expect("an addition");
    let checkpoint = store.checkpoint().expect("a freeze");
    drop(store);
    assert!(matches!(
        CatalogStore::open(&dir),
        Err(StorageError::Locked)
    ));
    let written = checkpoint.write().expect("a write");
    assert!(matches!(
        CatalogStore::open(&dir),
        Err(StorageError::Locked)
    ));
    drop(written);
    let store = CatalogStore::open(&dir).expect("the directory opens");
    assert_eq!(store.generation(), Some(1));
    assert_no_strays(&dir, &store, "reopened");
}

/// A sync that fails in a write on another thread stops the store the
/// way one that fails in a save does: no checkpoint or save after it,
/// and the directory is the last finished checkpoint's.
#[test]
fn a_sync_that_fails_in_a_write_stops_the_store() {
    let mut rng = Rng(0xC4EC_0008);
    let scratch = TempDir::new("checkpoint-sync");
    for merged in [true, false] {
        let dir = scratch.0.join(format!("store-{merged}"));
        let mut store = small_store(&dir, &mut rng, 5, 30);
        store.save().expect("the first save");
        let saved = state(store.catalog());
        for _ in 0..3 {
            store.add(rows(&mut rng, 30)).expect("an addition");
        }
        if merged {
            store.compact_deltas().expect("a merge to a file");
            assert!(
                !store.unsynced.is_empty(),
                "the merge left its file unsynced"
            );
        } else {
            store.set_spill_postings(usize::MAX);
        }
        store.faults.sync = true;
        let checkpoint = store.checkpoint().expect("a freeze");
        let first = std::thread::spawn(move || checkpoint.write())
            .join()
            .expect("no panic")
            .expect_err("the sync fails");
        let StorageError::SyncFailed(cause) = &first else {
            panic!("merged {merged}: {first:?}");
        };
        assert_eq!(cause.to_string(), "the store could not sync a file");
        // The store learns of it at its next call, however the error
        // was handled.
        for err in [
            store.checkpoint().expect_err("refused"),
            store.save().expect_err("refused"),
        ] {
            let StorageError::SyncFailed(cause) = &err else {
                panic!("merged {merged}: {err:?}");
            };
            assert!(
                cause.to_string().contains("earlier save")
                    && cause.to_string().contains("could not sync a file"),
                "{cause}"
            );
        }
        assert_eq!(
            state(&Catalog::map_dir(&dir).expect("the directory")),
            saved,
            "merged {merged}: the catalog on disk"
        );
        drop(store);
        let mut store = CatalogStore::open(&dir).expect("the directory opens");
        store.add(rows(&mut rng, 30)).expect("an addition");
        store.save().expect("a save after opening again");
    }
}

/// Another writer that saves after the freeze makes the checkpoint fail,
/// at the write if it saved before, at the finish if it saved after, and
/// the directory stays the other writer's, with no manifest of this
/// one's left.
#[test]
fn a_second_writer_makes_the_checkpoint_fail() {
    let mut rng = Rng(0xC4EC_0009);
    let scratch = TempDir::new("checkpoint-conflict");
    for at_write in [true, false] {
        let dir = scratch.0.join(format!("store-{at_write}"));
        let mut first = small_store(&dir, &mut rng, 5, 30);
        first.save().expect("the first save");
        let mut second = open_unlocked(&dir).expect("a second store");
        first.add(rows(&mut rng, 30)).expect("an addition");
        let checkpoint = first.checkpoint().expect("a freeze");
        // A save that writes no segment, so that no file name is taken.
        let mut save_second = || {
            assert!(second.remove(0));
            second.save().expect("the second store saves");
        };
        let err = if at_write {
            save_second();
            checkpoint.write().expect_err("the write sees the save")
        } else {
            let written = checkpoint.write().expect("a write");
            save_second();
            first.finish(written).expect_err("the finish sees the save")
        };
        assert!(matches!(err, StorageError::Conflict), "{err:?}");
        assert!(
            files(&dir)
                .iter()
                .all(|(name, _)| name != manifest::MANIFEST_TEMP),
            "at_write {at_write}: no temporary manifest"
        );
        if at_write {
            assert!(
                files(&dir).iter().all(|(name, _)| !manifest::is_temp(name)),
                "the write made no file"
            );
        }
        assert_eq!(Manifest::read(&dir).expect("the manifest").generation(), 2);
        let opened = open_unlocked(&dir).expect("the directory opens");
        assert_same(opened.catalog(), second.catalog(), "the second store's");
        assert_eq!(first.generation(), Some(1), "the first store did not move");
        assert!(first.checkpoint().is_ok(), "the slot is free");
    }
}

/// `finish_deferred` leaves the files the new manifest replaces, and the
/// heap segments it wrote, to the caller: another thread clears them
/// while the store goes on, and a `Leftovers` that is dropped leaves its
/// files to the next save.
#[test]
fn a_finish_can_leave_its_clearing_to_another_thread() {
    let mut rng = Rng(0xC4EC_000A);
    let scratch = TempDir::new("checkpoint-leftovers");
    let dir = scratch.0.join("store");
    let mut store = small_store(&dir, &mut rng, 6, 40);
    store.save().expect("the first save");
    for round in 0..2 {
        // A compaction replaces every file the manifest names.
        store.add(rows(&mut rng, 40)).expect("an addition");
        store.compact().expect("a compaction");
        let written = store
            .checkpoint()
            .expect("a freeze")
            .write()
            .expect("a write");
        let (saved, leftovers) = store.finish_deferred(written).expect("a finish");
        assert_eq!(saved.generation, 2 + round, "round {round}");
        let on_disk = Manifest::read(&dir).expect("the manifest");
        assert_eq!(on_disk.generation(), saved.generation);
        let left = strays(&dir, &store);
        assert!(!left.is_empty(), "round {round}: the replaced files wait");
        store.add(rows(&mut rng, 40)).expect("an addition");
        assert!(store.checkpoint().is_ok());
        if round == 0 {
            let removed = std::thread::spawn(move || leftovers.clear())
                .join()
                .expect("the clearing does not panic");
            assert_eq!(removed, left.len());
            assert_no_strays(&dir, &store, "cleared");
        } else {
            drop(leftovers);
            assert_eq!(strays(&dir, &store), left, "dropped: the files stay");
            store.save().expect("a save lists them again");
            assert_no_strays(&dir, &store, "the next save");
        }
    }
}

/// A store with a write buffer and merges left to another thread saves
/// what it holds, the buffer included, and opens again as the catalog
/// an unbuffered one makes, with no file left over.
#[test]
fn a_buffered_store_saves_its_buffer() {
    let mut rng = Rng(0xB0FF_5701);
    let scratch = TempDir::new("store-buffered");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.set_spill_postings(0);
    store.set_buffer_limit(Some(700)).expect("a limit");
    store.set_merge_limit(Some(1_500));
    let mut plain = Catalog::new();
    let mut installed = 0;
    for i in 0..300u32 {
        let added = rows(&mut rng, 1_000);
        assert_eq!(store.add(added.clone()).expect("an add"), plain.add(added));
        if i % 11 == 0 {
            assert_eq!(store.remove(i / 2), plain.remove(i / 2));
        }
        if let Some(merge) = store.take_merge() {
            let merged = merge.run();
            assert!(store.install_merge(merged).expect("an install"));
            installed += 1;
        }
        if i % 37 == 36 {
            store.save().expect("a save");
            assert_eq!(store.catalog().buffered_postings(), 0, "a save flushes");
            assert_no_strays(&dir, &store, &format!("save {i}"));
        }
    }
    assert!(installed > 2, "{installed}");
    assert!(store.catalog().buffered_postings() > 0);
    store.save().expect("a save");
    drop(store);
    let store = CatalogStore::open(&dir).expect("the store again");
    let live = |cat: &Catalog| {
        let mut all: Vec<Posting> = cat
            .segments()
            .flat_map(Segment::postings)
            .filter(|p| cat.is_live(p.reference))
            .collect();
        all.sort_unstable();
        all
    };
    assert_eq!(live(store.catalog()), live(&plain));
    assert_eq!(store.catalog().reference_count(), plain.reference_count());
}

/// A merge left to another thread and written to a file is installed,
/// saved and opened again as the catalog that merging inline makes; one
/// made out of date leaves no file behind, nor does one that failed.
#[test]
fn a_merge_run_elsewhere_is_installed_and_saved() {
    let mut rng = Rng(0xDEFE_0001);
    let scratch = TempDir::new("store-deferred");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.set_spill_postings(0);
    store.set_merge_limit(Some(400));
    let mut inline = Catalog::new();
    let mut installed = 0;
    for i in 0..150u32 {
        let added = rows(&mut rng, 1_000);
        store.add(added.clone()).expect("an add");
        inline.add(added);
        if i % 9 == 0 {
            assert_eq!(store.remove(i / 2), inline.remove(i / 2));
        }
        if let Some(merge) = store.take_merge() {
            assert!(merge.to_file());
            let merged = std::thread::spawn(move || merge.run())
                .join()
                .expect("the merge");
            assert!(store.install_merge(merged).expect("an install"));
            installed += 1;
        }
        if i % 40 == 39 {
            store.save().expect("a save");
            assert_no_strays(&dir, &store, &format!("save {i}"));
        }
    }
    assert!(installed > 2, "{installed}");
    store.save().expect("a save");
    drop(store);
    let mut store = CatalogStore::open(&dir).expect("the store again");
    let live = |cat: &Catalog| {
        let mut all: Vec<Posting> = cat
            .segments()
            .flat_map(Segment::postings)
            .filter(|p| cat.is_live(p.reference))
            .collect();
        all.sort_unstable_by_key(|p| (p.hash, p.reference, p.time));
        all.dedup();
        all
    };
    assert_eq!(live(store.catalog()), live(&inline));

    store.set_spill_postings(0);
    store.set_merge_limit(Some(400));
    let merge = loop {
        store.add(rows(&mut rng, 1_000)).expect("an add");
        if let Some(merge) = store.take_merge() {
            break merge;
        }
    };
    let merged = merge.run();
    store.compact().expect("a compaction");
    assert!(!store.install_merge(merged).expect("no error"));
    store.save().expect("a save");
    assert_no_strays(&dir, &store, "an out-of-date merge");

    // A merge whose file name is taken fails, and leaves nothing.
    let merge = loop {
        store.add(rows(&mut rng, 1_000)).expect("an add");
        if let Some(merge) = store.take_merge() {
            break merge;
        }
    };
    let (_, file) = merge.file.clone().expect("a file");
    let taken = dir.join(manifest::segment_name(file));
    std::fs::write(&taken, b"another writer's").expect("a file");
    let merged = merge.run();
    assert!(store.install_merge(merged).is_err());
    std::fs::remove_file(&taken).expect("the file");
    store.save().expect("a save");
    assert_no_strays(&dir, &store, "a failed merge");
    assert!(store.catalog().merge_pending() || store.take_merge().is_none());
}

/// A save beside a merge that runs elsewhere, or that has run and waits to
/// be installed, leaves the merge's file alone, and the saves after the
/// install go through.
#[test]
fn a_save_keeps_the_file_of_a_merge_that_is_out() {
    let mut rng = Rng(0xDEFE_0002);
    let scratch = TempDir::new("store-merge-out");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.set_spill_postings(0);
    store.set_merge_limit(Some(400));
    let mut inline = Catalog::new();
    let mut out = |store: &mut CatalogStore, inline: &mut Catalog| loop {
        let added = rows(&mut rng, 1_000);
        store.add(added.clone()).expect("an add");
        inline.add(added);
        if let Some(merge) = store.take_merge() {
            break merge;
        }
    };

    // While it writes, as a merge that has its file open.
    let merge = out(&mut store, &mut inline);
    let (_, file) = merge.file.clone().expect("a file");
    let writing = dir.join(manifest::temp_name(file));
    std::fs::write(&writing, b"half a segment").expect("a file");
    store.save().expect("a save beside the merge");
    assert!(writing.exists(), "the save took the file being written");
    std::fs::remove_file(&writing).expect("the file");

    // Once it has run, and is not installed yet.
    let merged = merge.run();
    store.save().expect("a save beside the result");
    assert!(dir.join(manifest::segment_name(file)).exists());
    assert!(store.install_merge(merged).expect("an install"));
    store.save().expect("a save of what was installed");
    assert_no_strays(&dir, &store, "installed");

    // One that is given up is not kept: its file goes, and so does the
    // claim on it when it comes back out of date.
    let merged = out(&mut store, &mut inline).run();
    store.compact().expect("a compaction");
    assert!(!store.install_merge(merged).expect("no error"));
    assert_eq!(store.merging, Vec::<u32>::new());
    store.save().expect("a save");
    assert_no_strays(&dir, &store, "out of date");

    drop(store);
    let store = CatalogStore::open(&dir).expect("the store again");
    let live = |cat: &Catalog| {
        let mut all: Vec<Posting> = cat
            .segments()
            .flat_map(Segment::postings)
            .filter(|p| cat.is_live(p.reference))
            .collect();
        all.sort_unstable_by_key(|p| (p.hash, p.reference, p.time));
        all.dedup();
        all
    };
    assert_eq!(live(store.catalog()), live(&inline));
}
