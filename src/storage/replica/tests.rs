use super::*;
use crate::util::test_util::{Rng, TempDir};
use crate::{Catalog, CatalogStore, Manifest, Posting};
use alloc::string::String;
use alloc::vec::Vec;
use std::path::PathBuf;

fn rows(rng: &mut Rng) -> Vec<(u32, u32)> {
    (0..20 + rng.below(80))
        .map(|_| (rng.below(70) as u32, rng.below(400) as u32))
        .collect()
}

/// Everything a search can see of a catalog.
fn state(catalog: &Catalog) -> (Vec<Vec<Posting>>, Vec<bool>) {
    (
        catalog.segments().map(|s| s.postings().collect()).collect(),
        (0..catalog.reference_count() as u32)
            .map(|id| catalog.is_live(id))
            .collect(),
    )
}

fn segment_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| manifest::segment_id(n).is_some())
        .collect();
    names.sort();
    names
}

fn dirs(name: &str) -> (TempDir, PathBuf, PathBuf) {
    let scratch = TempDir::new(name);
    let (src, dst) = (scratch.0.join("src"), scratch.0.join("dst"));
    (scratch, src, dst)
}

/// A first sync copies every file; one with nothing new copies nothing
/// and leaves the manifest; one after a save copies only the new files,
/// and `prune` then leaves the source's files exactly.
#[test]
fn copies_a_directory_and_then_only_what_changed() {
    let mut rng = Rng(0xC0FF_EE15);
    let (_scratch, src, dst) = dirs("replica-sync");
    let mut store = CatalogStore::create(&src).expect("a store");
    store.set_spill_postings(0);
    for _ in 0..12 {
        store.add(rows(&mut rng)).expect("an addition");
    }
    store.save().expect("a save");
    let first = sync(&src, &dst).expect("a sync");
    let files = segment_files(&src);
    assert_eq!(first.files_copied, files.len());
    assert!(first.manifest_replaced);
    assert_eq!(first.generation, 1);
    assert_eq!(segment_files(&dst), files);
    let mapped = Catalog::map_dir_trusted(&dst).expect("the replica");
    assert_eq!(state(&mapped), state(store.catalog()));

    let again = sync(&src, &dst).expect("a second sync");
    assert_eq!((again.files_copied, again.bytes_copied), (0, 0));
    assert!(!again.manifest_replaced);

    for _ in 0..5 {
        store.add(rows(&mut rng)).expect("an addition");
    }
    store.remove(3);
    store.compact_deltas().expect("a compaction");
    store.save().expect("a save");
    let before = segment_files(&dst);
    let after = sync(&src, &dst).expect("a third sync");
    assert!(after.manifest_replaced);
    assert_eq!(after.generation, 2);
    let new: Vec<_> = segment_files(&src)
        .into_iter()
        .filter(|n| !before.contains(n))
        .collect();
    assert_eq!(after.files_copied, new.len());
    let mapped = Catalog::map_dir(&dst).expect("the replica");
    assert_eq!(state(&mapped), state(store.catalog()));
    // The old files stay until a prune, which removes only those.
    assert!(segment_files(&dst).len() >= segment_files(&src).len());
    let stale = segment_files(&dst).len() - segment_files(&src).len();
    // The verifier names them, and nothing else, until they are pruned.
    let report = crate::verify::dir(&dst);
    assert_eq!(report.faults.len(), stale, "{:?}", report.faults);
    assert!(
        report
            .faults
            .iter()
            .all(|fault| fault.kind == crate::verify::FaultKind::Unnamed),
        "{:?}",
        report.faults
    );
    assert_eq!(prune(&dst).expect("a prune"), stale);
    assert_eq!(segment_files(&dst), segment_files(&src));
    let report = crate::verify::dir(&dst);
    assert!(report.is_clean(), "{:?}", report.faults);
    assert_eq!(
        state(&Catalog::map_dir(&dst).expect("the replica")),
        state(&mapped)
    );
}

/// A source created again from nothing names its files as the first one
/// did; the replica copies them again and holds the new catalog.
#[test]
fn copies_a_recreated_source_again() {
    let mut rng = Rng(0x5EED_0001);
    let (_scratch, src, dst) = dirs("replica-recreated");
    let mut store = CatalogStore::create(&src).expect("a store");
    let batch: Vec<_> = (0..6).map(|_| rows(&mut rng)).collect();
    store.add_many(batch).expect("a batch");
    store.save().expect("a save");
    let first_id = store.store_id();
    drop(store);
    let first = sync(&src, &dst).expect("a sync");
    assert_eq!(first.store_id, Some(first_id));
    let old = segment_files(&dst);

    fs::remove_dir_all(&src).expect("the source gone");
    let mut store = CatalogStore::create(&src).expect("a new store");
    let batch: Vec<_> = (0..6).map(|_| rows(&mut rng)).collect();
    store.add_many(batch).expect("a batch");
    store.save().expect("a save");
    assert_eq!(segment_files(&src), old, "the same names");
    let synced = sync(&src, &dst).expect("a sync");
    assert_eq!(synced.files_copied, old.len());
    assert!(synced.manifest_replaced);
    // The generation started over; the store id says why.
    assert_eq!(synced.generation, first.generation);
    assert_eq!(synced.store_id, Some(store.store_id()));
    assert_ne!(synced.store_id, first.store_id);
    let mapped = Catalog::map_dir(&dst).expect("the replica");
    assert_eq!(state(&mapped), state(store.catalog()));
}

/// A source manifest whose liveness contradicts its key files (a
/// replaced reference marked live again) is refused before it is
/// written, so the replica keeps a catalog that opens.
#[test]
fn refuses_keys_that_contradict_the_manifest() {
    let mut rng = Rng(0x4B45_5953_0006);
    let (_scratch, src, dst) = dirs("replica-keys");
    let mut store = CatalogStore::create(&src).expect("a store");
    let key = [7u8; 16];
    store.upsert(key, 1, rows(&mut rng)).expect("an upsert");
    store.save().expect("a save");
    sync(&src, &dst).expect("a sync");
    let before = std::fs::read(dst.join(MANIFEST)).expect("the replica's manifest");
    let crate::Upsert::Replaced { old, .. } =
        store.upsert(key, 2, rows(&mut rng)).expect("an upsert")
    else {
        panic!("the key is replaced");
    };
    store.save().expect("a save");
    drop(store);

    // The replaced reference live again, under a valid checksum.
    let mut manifest = Manifest::read(&src).expect("the manifest");
    manifest.live[old as usize / 8] |= 1 << (old % 8);
    let mut bytes = Vec::new();
    manifest.write(&mut bytes).expect("a manifest");
    std::fs::write(src.join(MANIFEST), bytes).expect("the manifest is replaced");
    let err = sync(&src, &dst).expect_err("the sync refuses");
    assert!(matches!(err, StorageError::Corrupt(m) if m.contains("later record")));
    assert_eq!(
        std::fs::read(dst.join(MANIFEST)).expect("the replica's manifest"),
        before
    );
    crate::MappedDir::map_trusted(&dst).expect("the replica opens");
}

/// A damaged segment file of the source is refused before it gets its
/// name, and the replica keeps the catalog it had.
#[test]
fn refuses_a_damaged_source_file() {
    let mut rng = Rng(0xBAD5_EED5);
    let (_scratch, src, dst) = dirs("replica-damaged");
    let mut store = CatalogStore::create(&src).expect("a store");
    store.add(rows(&mut rng)).expect("an addition");
    store.save().expect("a save");
    sync(&src, &dst).expect("a sync");
    let had = state(&Catalog::map_dir(&dst).expect("the replica"));

    store.add(rows(&mut rng)).expect("an addition");
    store.save().expect("a save");
    let held = segment_files(&dst);
    let new = segment_files(&src)
        .into_iter()
        .find(|n| !held.contains(n))
        .expect("a new segment file");
    // Windows refuses to rewrite a file while a mapping of it is open.
    drop(store);
    let path = src.join(&new);
    let mut bytes = fs::read(&path).expect("the file");
    let at = bytes.len() / 2;
    bytes[at] ^= 0x40;
    fs::write(&path, &bytes).expect("a rewrite");

    assert!(sync(&src, &dst).is_err());
    assert_eq!(segment_files(&dst), held, "nothing half-copied");
    assert!(!dst.join(MANIFEST_TEMP).exists());
    assert_eq!(state(&Catalog::map_dir(&dst).expect("the replica")), had);

    // A file longer or shorter than its entry says is refused by its
    // length, which is looked at before the file is copied.
    for len in [bytes.len() + 8, bytes.len() - 8] {
        let mut wrong = bytes.clone();
        wrong.resize(len, 0);
        fs::write(&path, &wrong).expect("a rewrite");
        assert!(matches!(
            sync(&src, &dst),
            Err(StorageError::Corrupt(what)) if what.contains("length")
        ));
        assert_eq!(segment_files(&dst), held, "nothing copied");
        assert_eq!(state(&Catalog::map_dir(&dst).expect("the replica")), had);
    }
}

/// A store holding a directory keeps a sync and a prune out of it, and a
/// prune removes nothing from a directory without a manifest.
#[test]
fn keeps_out_of_a_locked_or_empty_directory() {
    let (_scratch, src, dst) = dirs("replica-locked");
    let mut store = CatalogStore::create(&src).expect("a store");
    store.add([(1, 2), (3, 4)]).expect("an addition");
    store.save().expect("a save");
    let held = CatalogStore::create(&dst).expect("a store on the replica");
    let busy = |e: StorageError| matches!(e, StorageError::Locked);
    assert!(busy(sync(&src, &dst).unwrap_err()));
    assert!(busy(prune(&dst).unwrap_err()));
    drop(held);

    let stray = dst.join(manifest::segment_name(0));
    fs::write(&stray, b"not yet named").expect("a stray file");
    assert!(matches!(
        prune(&dst),
        Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound
    ));
    assert!(stray.exists());
}

/// Source files without write permission (a read-only backup or
/// mount) still sync: the copies are files of the replica's own, which
/// it can sync, and later replace or remove.
#[cfg(unix)]
#[test]
fn copies_read_only_source_files() {
    use std::os::unix::fs::PermissionsExt;
    let mut rng = Rng(0x0EAD_0717);
    let (_scratch, src, dst) = dirs("replica-read-only");
    let mut store = CatalogStore::create(&src).expect("a store");
    for _ in 0..3 {
        store.add(rows(&mut rng)).expect("an addition");
    }
    store.save().expect("a save");
    let files = segment_files(&src);
    let set_mode = |mode: u32| {
        for name in &files {
            fs::set_permissions(src.join(name), fs::Permissions::from_mode(mode))
                .expect("the mode");
        }
    };
    set_mode(0o444);
    let synced = sync(&src, &dst);
    set_mode(0o644);
    assert_eq!(synced.expect("a sync").files_copied, files.len());
    for name in &files {
        let mode = fs::metadata(dst.join(name))
            .expect("a copy")
            .permissions()
            .mode();
        assert_ne!(mode & 0o200, 0, "{name} is the replica's to write");
    }
    let mapped = Catalog::map_dir(&dst).expect("the replica");
    assert_eq!(state(&mapped), state(store.catalog()));
}

/// A replica's directory is a catalog directory: a store opens it and
/// takes over as its writer.
#[test]
fn a_replica_can_be_promoted() {
    let mut rng = Rng(0x0123_4567);
    let (_scratch, src, dst) = dirs("replica-promote");
    let mut store = CatalogStore::create(&src).expect("a store");
    for _ in 0..4 {
        store.add(rows(&mut rng)).expect("an addition");
    }
    store.save().expect("a save");
    sync(&src, &dst).expect("a sync");
    let mut promoted = CatalogStore::open(&dst).expect("the replica opened");
    assert_eq!(state(promoted.catalog()), state(store.catalog()));
    let id = promoted.add(rows(&mut rng)).expect("an addition");
    assert_eq!(id, 4);
    promoted.save().expect("a save");
    assert_eq!(Manifest::read(&dst).expect("a manifest").generation(), 2);
}

/// A keyed store of ten references, in several segment files, saved.
fn keyed_store(src: &Path, rng: &mut Rng) -> CatalogStore {
    let mut store = CatalogStore::create(src).expect("a store");
    store.set_spill_postings(0);
    for n in 0..10u8 {
        store.upsert([n; 16], 1, rows(rng)).expect("an upsert");
    }
    store.set_metadata(b"position 10".to_vec());
    store.save().expect("a save");
    store
}

fn named(dir: &Path) -> Vec<String> {
    let manifest = Manifest::read(dir).expect("the manifest");
    let mut names: Vec<String> = manifest
        .entries()
        .iter()
        .map(crate::ManifestEntry::file_name)
        .chain(manifest.key_files.iter().map(keys::KeyFile::file_name))
        .collect();
    names.sort();
    names
}

/// The files of `dir` that belong to a catalog: segment and key files,
/// temporary files and the manifest, not the lock file.
fn catalog_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| manifest::named_id(n).is_some() || manifest::is_temp(n) || n == MANIFEST)
        .collect();
    names.sort();
    names
}

/// The service's way to pin a checkpoint: a finished one is linked, and
/// the link outlives what the store does to its directory afterwards.
#[test]
fn links_a_finished_checkpoint_and_the_link_outlives_its_source() {
    let mut rng = Rng(0x71B4_ED01);
    let (_scratch, src, dst) = dirs("replica-link");
    let mut store = keyed_store(&src, &mut rng);
    // A checkpoint, with a change between its freeze and its finish
    // that is not in it.
    for n in 0..4u8 {
        store
            .upsert([n; 16], 2, rows(&mut rng))
            .expect("a replacement");
    }
    store.set_metadata(b"position 14".to_vec());
    let checkpoint = store.checkpoint().expect("a checkpoint");
    let (frozen, frozen_keys) = (state(store.catalog()), store.keys().clone());
    store
        .upsert([99u8; 16], 1, rows(&mut rng))
        .expect("a later upsert");
    let written = checkpoint.write().expect("a write");
    let saved = store.finish(written).expect("a finish");

    let linked = link(&src, &dst).expect("a link");
    let files = named(&src);
    assert_eq!(linked.generation, saved.generation);
    assert_eq!(linked.store_id, Some(store.store_id()));
    assert_eq!(linked.files_linked, files.len());
    let bytes: u64 = files
        .iter()
        .map(|name| fs::metadata(src.join(name)).expect("a file").len())
        .sum();
    assert_eq!(linked.bytes_linked, bytes);
    assert_eq!(named(&dst), files);
    assert_eq!(
        catalog_files(&dst).len(),
        files.len() + 1,
        "and the manifest"
    );
    assert_eq!(
        fs::read(dst.join(MANIFEST)).expect("the pin's manifest"),
        fs::read(src.join(MANIFEST)).expect("the source's manifest")
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        for name in &files {
            let (from, to) = (
                fs::metadata(src.join(name)).expect("a file"),
                fs::metadata(dst.join(name)).expect("a link"),
            );
            assert_eq!((from.dev(), from.ino()), (to.dev(), to.ino()), "{name}");
            assert!(to.nlink() >= 2, "{name}");
        }
        let (from, to) = (
            fs::metadata(src.join(MANIFEST)).expect("the manifest"),
            fs::metadata(dst.join(MANIFEST)).expect("the copy"),
        );
        assert_ne!(from.ino(), to.ino(), "the manifest is not a link");
    }
    let report = crate::verify::dir(&dst);
    assert!(report.is_clean(), "{:?}", report.faults);
    let pinned = crate::MappedDir::map(&dst).expect("the pin maps");
    assert_eq!(state(&pinned.catalog), frozen, "the catalog as it froze");
    assert_eq!(pinned.keys, frozen_keys);
    assert_eq!(pinned.manifest.metadata(), b"position 14");

    // The source goes on: everything is merged and saved, which removes
    // the files the pin's manifest names from the source.
    store.compact().expect("a compaction");
    store.save().expect("a save");
    let gone: Vec<&String> = files.iter().filter(|n| !src.join(n).exists()).collect();
    assert!(!gone.is_empty(), "the save removed files");
    for name in &gone {
        assert!(dst.join(name).exists(), "{name} is held by the pin");
    }
    let report = crate::verify::dir(&dst);
    assert!(report.is_clean(), "{:?}", report.faults);
    assert_eq!(
        state(&crate::Catalog::map_dir(&dst).expect("the pin")),
        frozen
    );
    // A catalog mapped from the pin is not disturbed either.
    let mapped = crate::Catalog::map_dir(&dst).expect("the pin");
    drop(store);
    fs::remove_dir_all(&src).expect("the source is gone");
    assert_eq!(state(&mapped), frozen);
    let report = crate::verify::dir(&dst);
    assert!(report.is_clean(), "{:?}", report.faults);
    let reopened = CatalogStore::open(&dst).expect("a store opens the pin");
    assert_eq!(state(reopened.catalog()), frozen);
    assert_eq!(reopened.keys(), &frozen_keys);
    assert_eq!(reopened.metadata(), b"position 14");
}

/// Every link is made before the manifest, which is the last thing
/// written.
#[test]
fn writes_the_manifest_last() {
    let mut rng = Rng(0x71B4_ED02);
    let (_scratch, src, dst) = dirs("replica-link-last");
    let store = keyed_store(&src, &mut rng);
    let calls = std::cell::Cell::new(0);
    let linked = link_with(&src, &dst, |from, to| {
        assert!(!dst.join(MANIFEST).exists(), "the manifest before a link");
        assert!(!dst.join(MANIFEST_TEMP).exists());
        calls.set(calls.get() + 1);
        fs::hard_link(from, to)
    })
    .expect("a link");
    assert_eq!(calls.get(), linked.files_linked);
    assert!(linked.files_linked > 2);
    assert!(dst.join(MANIFEST).exists());
    assert!(!dst.join(MANIFEST_TEMP).exists());
    drop(store);
}

/// A writer that saves between the read of the manifest and the links
/// removes files the manifest names: the call starts over from the new
/// manifest and leaves no link of the old.
#[test]
fn starts_over_when_the_source_saves_meanwhile() {
    let mut rng = Rng(0x71B4_ED03);
    let (_scratch, src, dst) = dirs("replica-link-race");
    let store = std::cell::RefCell::new(keyed_store(&src, &mut rng));
    let first = named(&src);
    let more = rows(&mut rng);
    let saving = std::cell::Cell::new(true);
    let linked = link_with(&src, &dst, |from, to| {
        if saving.replace(false) {
            let mut store = store.borrow_mut();
            store.upsert([3u8; 16], 2, more.clone()).expect("an upsert");
            store.compact().expect("a compaction");
            store.save().expect("a save");
        }
        fs::hard_link(from, to)
    })
    .expect("a link");
    let store = store.into_inner();
    assert_eq!(linked.generation, 2, "the manifest the call ended with");
    // Every segment file the first manifest named is gone from the
    // source; its key files stay named by the second.
    let segments = |names: Vec<String>| -> Vec<String> {
        names
            .into_iter()
            .filter(|n| n.starts_with("seg-"))
            .collect()
    };
    assert!(segments(named(&src)).iter().all(|n| !first.contains(n)));
    assert!(segments(first).iter().all(|n| !src.join(n).exists()));
    assert_eq!(named(&dst), named(&src));
    let report = crate::verify::dir(&dst);
    assert!(
        report.is_clean(),
        "no link of the first manifest stays: {:?}",
        report.faults
    );
    assert_eq!(
        state(&crate::Catalog::map_dir(&dst).expect("the pin")),
        state(store.catalog())
    );
}

/// A link the file system refuses, or a source that is not a catalog,
/// leaves no manifest and no link, and the call can be made again.
#[test]
fn a_failed_link_leaves_nothing_behind() {
    let mut rng = Rng(0x71B4_ED04);
    let (scratch, src, dst) = dirs("replica-link-fail");
    let store = keyed_store(&src, &mut rng);
    let files = named(&src);
    assert!(files.len() > 3);
    for kind in [
        io::ErrorKind::Unsupported,
        io::ErrorKind::CrossesDevices,
        io::ErrorKind::PermissionDenied,
    ] {
        // Every link from the third on fails. On Windows
        // `PermissionDenied` is also how a file being removed answers,
        // so there the call starts over until its attempts are spent.
        let calls = std::cell::Cell::new(0);
        let err = link_with(&src, &dst, |from, to| {
            calls.set(calls.get() + 1);
            if calls.get() >= 3 {
                return Err(io::Error::from(kind));
            }
            fs::hard_link(from, to)
        })
        .expect_err("the links from the third on fail");
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == kind),
            "{kind}: {err}"
        );
        assert_eq!(catalog_files(&dst), Vec::<String>::new(), "{kind}");
    }
    let linked = link(&src, &dst).expect("a link");
    assert_eq!(linked.files_linked, files.len());
    assert_eq!(catalog_files(&dst).len(), files.len() + 1);

    // A file of a source that is gone: the call looks again, then says
    // which file.
    let (lost_src, lost_dst) = (scratch.0.join("lost-src"), scratch.0.join("lost-dst"));
    sync(&src, &lost_src).expect("a copy of the source");
    fs::remove_file(lost_src.join(&files[1])).expect("a file goes");
    let err = link(&lost_src, &lost_dst).expect_err("a missing file");
    assert!(
        matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
        "{err}"
    );
    assert_eq!(catalog_files(&lost_dst), Vec::<String>::new());

    // A file that is not the length its entry declares.
    let (cut_src, cut_dst) = (scratch.0.join("cut-src"), scratch.0.join("cut-dst"));
    sync(&src, &cut_src).expect("a copy of the source");
    let path = cut_src.join(&files[0]);
    let bytes = fs::read(&path).expect("a file");
    fs::write(&path, &bytes[..bytes.len() - 8]).expect("a cut file");
    let err = link(&cut_src, &cut_dst).expect_err("a cut file");
    assert!(matches!(err, StorageError::Corrupt(what) if what.contains("length")));
    assert_eq!(catalog_files(&cut_dst), Vec::<String>::new());
    // Nothing of the source was changed by any of it.
    assert_eq!(named(&src), files);

    let err = link(scratch.0.join("nothing"), scratch.0.join("nowhere")).expect_err("no manifest");
    assert!(
        matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
        "{err}"
    );
    drop(store);
}

/// A catalog already in the destination, or a file of a name to be
/// linked, is not replaced.
#[test]
fn replaces_nothing_in_the_destination() {
    let mut rng = Rng(0x71B4_ED05);
    let (scratch, src, dst) = dirs("replica-link-exists");
    let store = keyed_store(&src, &mut rng);
    let exists = |err: StorageError| matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::AlreadyExists);
    link(&src, &dst).expect("a link");
    let before = fs::read(dst.join(MANIFEST)).expect("the manifest");
    assert!(exists(link(&src, &dst).expect_err("a second link")));
    assert_eq!(fs::read(dst.join(MANIFEST)).expect("the manifest"), before);
    assert_eq!(named(&dst), named(&src));
    // The source's own directory holds a manifest too, and is held by
    // its store while the store lives.
    assert!(matches!(link(&src, &src), Err(StorageError::Locked)));
    drop(store);
    assert!(exists(link(&src, &src).expect_err("a link into itself")));

    // A file of the name of one to be linked, and no manifest: it stays
    // as it is, and so does nothing else.
    let other = scratch.0.join("other");
    fs::create_dir_all(&other).expect("a directory");
    let files = named(&src);
    let mine = other.join(&files[files.len() - 1]);
    fs::write(&mine, b"not the source's").expect("a file");
    assert!(exists(link(&src, &other).expect_err("a file in the way")));
    assert_eq!(fs::read(&mine).expect("the file"), b"not the source's");
    assert_eq!(catalog_files(&other), [files[files.len() - 1].clone()]);

    let held = CatalogStore::create(scratch.0.join("held")).expect("a store");
    assert!(matches!(
        link(&src, scratch.0.join("held")),
        Err(StorageError::Locked)
    ));
    drop(held);
}
