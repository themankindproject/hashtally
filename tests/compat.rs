//! Files written by hashtally 0.1, kept in `tests/data/v1`: every later
//! version must read them and find in them what 0.1 put there. Snapshots
//! and segment files are still written byte for byte as 0.1 wrote them;
//! manifests are written in format 2, which holds what format 1 did and
//! more.
//!
//! The catalog in the files is `fixture()`'s. To add the files of a new
//! format version, write them into a directory of their own and keep the
//! old ones:
//!
//! ```bash
//! HASHTALLY_FIXTURES=tests/data/v2 cargo test --all-features --test compat -- --ignored
//! ```

#![cfg(feature = "std")]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use hashtally::{Catalog, Query, RefCoding, Scratch, SearchOptions, Segment};

fn data(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/v1")
        .join(name)
}

/// A reference's rows: a hundred, over a few hundred hashes.
fn rows(seed: u32) -> impl Iterator<Item = (u32, u32)> {
    (0..100u32).map(move |j| {
        (
            seed.wrapping_mul(2_654_435_761).wrapping_add(j * 7) % 400,
            j * 5 + seed % 13,
        )
    })
}

/// The catalog in the files: a built base of 24 references and two delta
/// segments, references coded as `coding` says, three removed.
fn fixture(coding: RefCoding) -> Catalog {
    let mut builder = Catalog::builder();
    builder.ref_coding(coding);
    for seed in 0..24 {
        builder.add(rows(seed));
    }
    let mut catalog = builder.build();
    catalog.add_many((24..30).map(rows));
    catalog.add_many((30..34).map(rows));
    for id in [2, 25, 31] {
        assert!(catalog.remove(id));
    }
    catalog
}

/// What a catalog holds, as far as a reader can tell: its counts, its
/// liveness, and what three queries find in it.
fn content(catalog: &Catalog) -> String {
    let mut out = format!(
        "{} references, {} live, {} postings, coded {:?}\n",
        catalog.reference_count(),
        catalog.live_count(),
        catalog.posting_count(),
        catalog.ref_coding(),
    );
    let live: Vec<u32> = (0..catalog.reference_count() as u32)
        .filter(|&id| catalog.is_live(id))
        .collect();
    writeln!(out, "live {live:?}").unwrap();
    let mut options = SearchOptions::default();
    options.min_total_votes = 1;
    let mut scratch = Scratch::new();
    for seed in [5, 25, 33] {
        let query = Query::from_pairs(rows(seed).skip(40).map(|(h, t)| (h, t - 3)), Some(64));
        for c in catalog.search(&query, &options, &mut scratch).unwrap() {
            writeln!(
                out,
                "{seed}: {} {} {} {} {}..{} {} {:.6} {:.6} {}",
                c.reference,
                c.total_votes,
                c.delta,
                c.votes,
                c.first_time,
                c.last_time,
                c.noise.bins,
                c.noise.mean,
                c.noise.std_dev,
                c.noise.max,
            )
            .unwrap();
        }
    }
    out
}

/// The segment snapshot in the files.
fn fixture_segment() -> Segment {
    fixture(RefCoding::Gaps)
        .segment(0)
        .expect("a base segment")
        .clone()
}

#[test]
fn a_catalog_snapshot_of_0_1_reads() {
    for (name, coding) in [
        ("packed.afc", RefCoding::Packed),
        ("gaps.afc", RefCoding::Gaps),
    ] {
        let want = fixture(coding);
        let bytes = std::fs::read(data(name)).unwrap();
        let read = Catalog::read_from(bytes.as_slice()).unwrap();
        assert_eq!(content(&read), content(&want), "{name}");
        assert_eq!(read.segment_count(), want.segment_count(), "{name}");
        let trusted = Catalog::read_from_trusted(bytes.as_slice()).unwrap();
        assert_eq!(content(&trusted), content(&want), "{name}: trusted");
        // Until the format changes, the same catalog writes the same bytes.
        let mut written = Vec::new();
        want.write_to(&mut written).unwrap();
        assert!(written == bytes, "{name}: the bytes written changed");
    }
}

#[test]
fn a_segment_snapshot_of_0_1_reads() {
    let want = fixture_segment();
    let bytes = std::fs::read(data("segment.afx")).unwrap();
    assert_eq!(Segment::read_from(bytes.as_slice()).unwrap(), want);
    assert_eq!(Segment::read_from_trusted(bytes.as_slice()).unwrap(), want);
    let mut written = Vec::new();
    want.write_to(&mut written).unwrap();
    assert!(written == bytes, "the bytes written changed");
}

#[cfg(feature = "mmap")]
mod directory {
    use super::*;
    use hashtally::{CatalogStore, Manifest, MappedDir, replica};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("hashtally-compat-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The catalog directory in the files, saved three times: once with
    /// the base, once with a delta and a removal, once with another delta
    /// merged to a file.
    pub(super) fn write_store(dir: &Path) {
        let mut store = CatalogStore::create(dir).unwrap();
        store.set_ref_coding(RefCoding::Gaps);
        store.add_many((0..24).map(rows)).unwrap();
        store.compact().unwrap();
        store.save().unwrap();
        store.add_many((24..30).map(rows)).unwrap();
        assert!(store.remove(2));
        store.save().unwrap();
        store.set_spill_postings(0);
        store.add_many((30..34).map(rows)).unwrap();
        assert!(store.remove(25) && store.remove(31));
        store.save().unwrap();
        drop(store);
        let _ = std::fs::remove_file(dir.join("LOCK"));
    }

    /// The files of a directory, by name, with their bytes.
    fn files(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| {
                (
                    e.file_name().into_string().unwrap(),
                    std::fs::read(e.path()).unwrap(),
                )
            })
            .filter(|(name, _)| name != "LOCK")
            .collect();
        out.sort();
        out
    }

    #[test]
    fn a_catalog_directory_of_0_1_opens() {
        let dir = data("store");
        let want = content(&fixture(RefCoding::Gaps));
        let manifest = Manifest::read(&dir).unwrap();
        assert_eq!(manifest.generation(), 3);
        assert_eq!(manifest.reference_count(), 34);
        assert_eq!(manifest.live_count(), 31);
        assert_eq!(content(&Catalog::map_dir(&dir).unwrap()), want);
        assert_eq!(content(&Catalog::map_dir_trusted(&dir).unwrap()), want);
        let report = hashtally::verify::dir(&dir);
        assert!(report.is_clean(), "{:?}", report.faults);
        assert_eq!(
            report.manifest.as_ref().map(Manifest::format_version),
            Some(1)
        );

        // A store opens a copy (it takes the directory's lock) and goes on.
        let scratch = TempDir::new("open");
        let copy = scratch.0.join("store");
        let synced = replica::sync(&dir, &copy).unwrap();
        assert_eq!(synced.generation, 3);
        assert_eq!(content(&Catalog::map_dir(&copy).unwrap()), want);
        let report = hashtally::verify::dir(&copy);
        assert!(report.is_clean(), "{:?}", report.faults);
        assert_eq!(synced.store_id, None, "format 1 has no store id");
        // A pin of a directory of 0.1 is one too: it verifies and reads.
        let pin = scratch.0.join("pin");
        let linked = replica::link(&copy, &pin).unwrap();
        assert_eq!((linked.generation, linked.store_id), (3, None));
        let report = hashtally::verify::dir(&pin);
        assert!(report.is_clean(), "{:?}", report.faults);
        assert_eq!(content(&Catalog::map_dir(&pin).unwrap()), want);
        let mut store = CatalogStore::open(&copy).unwrap();
        assert_eq!(content(store.catalog()), want);
        assert_eq!(store.metadata(), b"");
        assert_eq!(store.generation(), Some(3));
        assert_eq!(store.add(rows(99)).unwrap(), 34);
        store.compact().unwrap();
        store.set_metadata(*b"after 0.1");
        store.save().unwrap();
        let id = store.store_id();
        drop(store);
        // Its first save writes format 2, with the id the store drew.
        let MappedDir {
            catalog: reopened,
            manifest,
            ..
        } = MappedDir::map(&copy).unwrap();
        assert_eq!(reopened.live_count(), 32);
        assert_eq!(manifest.format_version(), 2);
        assert_eq!(manifest.store_id(), Some(id));
        assert_eq!(manifest.metadata(), b"after 0.1");
        assert_eq!(manifest.generation(), 4);
        assert_eq!(CatalogStore::open(&copy).unwrap().store_id(), id);
    }

    /// The same calls write the same segment files as in 0.1, and a
    /// manifest of format 2 that holds what 0.1's did.
    #[test]
    fn a_store_writes_the_catalog_it_wrote_in_0_1() {
        let scratch = TempDir::new("write");
        let dir = scratch.0.join("store");
        write_store(&dir);
        let (got, want) = (files(&dir), files(&data("store")));
        let names = |f: &[(String, Vec<u8>)]| f.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>();
        assert_eq!(names(&got), names(&want));
        for ((name, got), (_, want)) in got.iter().zip(&want) {
            if name != Manifest::FILE_NAME {
                assert!(got == want, "{name}: the bytes written changed");
            }
        }
        let (got, want) = (
            Manifest::read(&dir).unwrap(),
            Manifest::read(data("store")).unwrap(),
        );
        assert_eq!((got.format_version(), want.format_version()), (2, 1));
        assert!(got.store_id().is_some() && got.metadata().is_empty());
        assert_eq!(got.generation(), want.generation());
        assert_eq!(got.reference_count(), want.reference_count());
        assert_eq!(got.ref_coding(), want.ref_coding());
        assert_eq!(got.entries(), want.entries());
        for id in 0..=want.reference_count() as u32 {
            assert_eq!(got.is_live(id), want.is_live(id), "id {id}");
        }
    }
}

/// Write the files into `$HASHTALLY_FIXTURES`; see the top of the file.
#[test]
#[ignore = "writes the fixture files"]
fn write_fixtures() {
    let Ok(out) = std::env::var("HASHTALLY_FIXTURES") else {
        panic!("set HASHTALLY_FIXTURES to the directory to write");
    };
    let out = Path::new(env!("CARGO_MANIFEST_DIR")).join(out);
    std::fs::create_dir_all(&out).unwrap();
    for (name, coding) in [
        ("packed.afc", RefCoding::Packed),
        ("gaps.afc", RefCoding::Gaps),
    ] {
        let mut bytes = Vec::new();
        fixture(coding).write_to(&mut bytes).unwrap();
        std::fs::write(out.join(name), bytes).unwrap();
    }
    let mut bytes = Vec::new();
    fixture_segment().write_to(&mut bytes).unwrap();
    std::fs::write(out.join("segment.afx"), bytes).unwrap();
    #[cfg(feature = "mmap")]
    {
        let _ = std::fs::remove_dir_all(out.join("store"));
        directory::write_store(&out.join("store"));
    }
}
