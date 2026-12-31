//! The compact command run as the program over a store made by the library.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

use hashtally::{CatalogStore, Manifest, Query, Scratch, SearchOptions, verify};

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-compact-{name}-{}-{n}",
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

fn compact(dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
        .args(["compact", "--dir"])
        .arg(dir)
        .output()
        .expect("run compact")
}

/// The rows of reference `key`: `count` postings.
fn rows(key: u32, count: u32) -> Vec<(u32, u32)> {
    (0..count).map(|t| ((key * 31 + t) % 5_000, t)).collect()
}

/// A store of several segments, one reference of it removed, with metadata
/// beside them.
fn store_of_segments(dir: &Path) {
    let mut store = CatalogStore::create(dir).expect("a store");
    // Each far smaller than the one before, so that no merge joins them.
    for (key, count) in [(1, 20_000), (2, 2_000), (3, 200), (4, 20)] {
        store
            .upsert([key; 16], 1, rows(u32::from(key), count))
            .expect("an upsert");
    }
    store.remove_key([3; 16], 2).expect("a removal");
    store.set_metadata(b"position".to_vec());
    store.save().expect("a save");
    assert!(store.catalog().segment_count() > 1, "one segment already");
}

/// What a search of each reference's own rows answers.
fn answers(store: &CatalogStore) -> Vec<String> {
    [(1, 20_000), (2, 2_000), (3, 200), (4, 20)]
        .into_iter()
        .map(|(key, count)| {
            let query = Query::from_pairs(rows(key, count), Some(64));
            let found = store
                .catalog()
                .search(&query, &SearchOptions::default(), &mut Scratch::new())
                .expect("a search");
            format!("{found:?}")
        })
        .collect()
}

#[test]
fn compaction_leaves_one_segment_and_changes_no_answer() {
    let temp = TempDir::new("one");
    store_of_segments(&temp.0);
    let store = CatalogStore::open(&temp.0).expect("the store");
    let (before, postings) = (answers(&store), store.catalog().posting_count());
    drop(store);

    let done = compact(&temp.0);
    assert!(done.status.success(), "{done:?}");
    assert!(String::from_utf8_lossy(&done.stdout).contains("\"compacted\""));
    assert!(verify::dir(&temp.0).is_clean());

    let mut store = CatalogStore::open(&temp.0).expect("the compacted store");
    assert_eq!(store.catalog().segment_count(), 1);
    assert_eq!(store.catalog().posting_count(), postings - 200);
    assert_eq!(answers(&store), before);
    assert_eq!(
        Manifest::read(&temp.0).expect("a manifest").metadata(),
        b"position"
    );
    // The keys are kept: an older version of one is still ignored.
    let ignored = store.upsert([2; 16], 0, rows(2, 10)).expect("an upsert");
    assert_eq!(format!("{ignored:?}"), "Ignored");
    drop(store);

    // Again: nothing left to merge, and nothing lost.
    assert!(compact(&temp.0).status.success());
    let store = CatalogStore::open(&temp.0).expect("the store");
    assert_eq!(answers(&store), before);
}

#[test]
fn a_store_in_use_a_wrong_path_and_a_damaged_segment_are_refused() {
    let temp = TempDir::new("refused");
    store_of_segments(&temp.0);
    let manifest = std::fs::read(temp.0.join("MANIFEST")).expect("the manifest");

    let held = CatalogStore::open(&temp.0).expect("the store");
    assert_eq!(compact(&temp.0).status.code(), Some(1));
    drop(held);

    let missing = temp.0.join("nothing-here");
    assert_eq!(compact(&missing).status.code(), Some(1));
    assert!(!missing.exists(), "a store was made of a wrong path");

    let segment = std::fs::read_dir(&temp.0)
        .expect("the directory")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|e| e == "afs"))
        .max_by_key(|path| path.metadata().map_or(0, |m| m.len()))
        .expect("a segment file");
    let mut bytes = std::fs::read(&segment).expect("the segment");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    std::fs::write(&segment, bytes).expect("the damage");
    assert_eq!(compact(&temp.0).status.code(), Some(1));
    assert_eq!(
        std::fs::read(temp.0.join("MANIFEST")).expect("the manifest"),
        manifest,
        "a refused store was changed"
    );
}
