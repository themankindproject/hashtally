use super::*;
use crate::storage::manifest::{KEEP, REQUIRED, Section};
use crate::util::test_util::{Rng, TempDir};
use crate::{Catalog, CatalogStore, Key, MappedDir};
use std::path::PathBuf;

fn key(n: u64) -> Key {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&n.to_le_bytes());
    key
}

fn rows(rng: &mut Rng) -> Vec<(u32, u32)> {
    let n = 20 + rng.below(80) as usize;
    (0..n)
        .map(|_| (rng.below(60) as u32, rng.below(500) as u32))
        .collect()
}

/// A saved directory of keyed references in three saves: several
/// segment files (every merge goes to a file), three key files, a
/// replaced key, a removed one and metadata. The store is gone, so
/// nothing holds the directory.
fn saved_dir(scratch: &TempDir, keys: u64) -> PathBuf {
    let mut rng = Rng(0x7E41_F100 + keys);
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store.set_spill_postings(0);
    for n in 0..keys {
        store.upsert(key(n), 1, rows(&mut rng)).expect("an upsert");
    }
    store.set_metadata(b"position 1".to_vec());
    store.save().expect("the first save");
    for n in keys..keys + 3 {
        store.upsert(key(n), 1, rows(&mut rng)).expect("an upsert");
    }
    store.save().expect("the second save");
    store
        .upsert(key(2), 2, rows(&mut rng))
        .expect("a replacement");
    assert!(store.remove_key(key(3), 2).expect("a removal"));
    store.save().expect("the third save");
    dir
}

fn verify(dir: &Path) -> Report {
    super::dir(dir)
}

/// The file and kind of each fault, for comparing.
fn found(report: &Report) -> Vec<(&str, &FaultKind)> {
    report
        .faults
        .iter()
        .map(|fault| (fault.file.as_str(), &fault.kind))
        .collect()
}

fn named(dir: &Path, prefix: &str) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.starts_with(prefix))
        .collect();
    names.sort();
    names
}

/// Replace `name` in `dir` with what `damage` makes of its bytes, and
/// put it back as it was when `check` is done.
fn damaged<T>(
    dir: &Path,
    name: &str,
    damage: impl FnOnce(&mut Vec<u8>),
    check: impl FnOnce() -> T,
) -> T {
    let path = dir.join(name);
    let good = fs::read(&path).expect("the file");
    let mut bad = good.clone();
    damage(&mut bad);
    fs::write(&path, &bad).expect("the damaged file");
    let out = check();
    fs::write(&path, &good).expect("the file again");
    out
}

/// The bytes and modification time of every file of `dir`.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>, std::time::SystemTime)> {
    let mut all: Vec<_> = fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .map(|entry| {
            let meta = entry.metadata().expect("metadata");
            let name = entry.file_name().to_string_lossy().into_owned();
            // On Windows a lock file cannot be read while a store holds
            // its lock; its name and time are enough.
            let bytes = if name == manifest::LOCK {
                Vec::new()
            } else {
                fs::read(entry.path()).expect("a file")
            };
            (name, bytes, meta.modified().expect("a modification time"))
        })
        .collect();
    all.sort();
    all
}

#[test]
fn a_clean_directory_reports_no_faults() {
    let scratch = TempDir::new("verify-clean");
    let dir = saved_dir(&scratch, 12);
    let segments = named(&dir, "seg-");
    let key_files = named(&dir, "keys-");
    assert!(
        segments.len() > 1 && key_files.len() > 1,
        "{segments:?} {key_files:?}"
    );
    let report = verify(&dir);
    assert_eq!(found(&report), [], "a clean directory");
    assert!(report.is_clean());
    let manifest = report.manifest.as_ref().expect("the manifest it read");
    assert_eq!(manifest, &Manifest::read(&dir).expect("the manifest"));
    assert_eq!(manifest.metadata(), b"position 1");
    let files: Vec<&String> = segments.iter().chain(&key_files).collect();
    let bytes: u64 = files
        .iter()
        .map(|name| fs::metadata(dir.join(name)).expect("a file").len())
        .sum::<u64>()
        + fs::metadata(dir.join(MANIFEST))
            .expect("the manifest")
            .len();
    assert_eq!(report.files_verified, files.len() + 1);
    assert_eq!(report.bytes_verified, bytes);
    MappedDir::map(&dir).expect("a directory that verifies maps");
    CatalogStore::open(&dir).expect("a directory that verifies opens");
}

#[test]
fn verifying_takes_no_lock_and_changes_nothing() {
    let scratch = TempDir::new("verify-readonly");
    let dir = saved_dir(&scratch, 8);
    // A store that holds the directory, with nothing unsaved.
    let mut store = CatalogStore::open(&dir).expect("the store");
    let before = contents(&dir);
    assert_eq!(found(&verify(&dir)), []);
    assert_eq!(contents(&dir), before, "the files and their times");
    // The store has the directory still: a second one is refused, and
    // the store saves.
    assert!(matches!(
        CatalogStore::open(&dir),
        Err(StorageError::Locked)
    ));
    store
        .upsert(key(99), 1, [(1, 1), (2, 2)])
        .expect("an upsert");
    store.save().expect("a save after the verification");
    drop(store);

    // Without a lock file there is none afterwards either, and read-only
    // files verify.
    fs::remove_file(dir.join(manifest::LOCK)).expect("the lock file");
    let files: Vec<PathBuf> = fs::read_dir(&dir)
        .expect("the directory")
        .flatten()
        .map(|entry| entry.path())
        .collect();
    for path in &files {
        let mut permissions = fs::metadata(path).expect("metadata").permissions();
        permissions.set_readonly(true);
        fs::set_permissions(path, permissions).expect("read-only");
    }
    let report = verify(&dir);
    for path in &files {
        let mut permissions = fs::metadata(path).expect("metadata").permissions();
        #[expect(clippy::permissions_set_readonly_false, reason = "a test directory")]
        permissions.set_readonly(false);
        fs::set_permissions(path, permissions).expect("writable again");
    }
    assert_eq!(found(&report), []);
    assert!(!dir.join(manifest::LOCK).exists(), "no lock file is made");
}

#[test]
fn a_directory_without_a_catalog_has_the_one_fault() {
    let scratch = TempDir::new("verify-none");
    let empty = scratch.0.join("empty");
    fs::create_dir_all(&empty).expect("an empty directory");
    for dir in [&empty, &scratch.0.join("absent")] {
        let report = verify(dir);
        assert_eq!(found(&report), [(MANIFEST, &FaultKind::Missing)]);
        assert_eq!(report.manifest, None);
        assert_eq!((report.files_verified, report.bytes_verified), (0, 0));
    }
    assert!(!empty.join(manifest::LOCK).exists(), "no lock file is made");
    // A file where the directory should be.
    let file = scratch.0.join("file");
    fs::write(&file, b"not a directory").expect("a file");
    let report = verify(&file);
    assert!(
        matches!(
            found(&report)[..],
            [(MANIFEST, FaultKind::Unreadable(_) | FaultKind::Missing)]
        ),
        "{:?}",
        report.faults
    );
    // A manifest that cannot be read: a directory of its name.
    let odd = scratch.0.join("odd");
    fs::create_dir_all(odd.join(MANIFEST)).expect("a directory for a manifest");
    let report = verify(&odd);
    assert!(
        matches!(found(&report)[..], [(MANIFEST, FaultKind::Unreadable(_))]),
        "{:?}",
        report.faults
    );
}

#[test]
fn a_fault_reads_as_the_file_and_what_is_wrong() {
    let fault = |file: &str, kind: FaultKind| Fault {
        file: file.into(),
        kind,
    };
    let later = "a live reference has a key with a later record";
    for (fault, want) in [
        (fault(MANIFEST, FaultKind::Missing), "MANIFEST: missing"),
        (
            fault(
                "seg-00000001.afs",
                FaultKind::Unreadable(io::ErrorKind::PermissionDenied),
            ),
            "seg-00000001.afs: cannot be read: permission denied",
        ),
        (
            fault(
                "seg-00000003.afs",
                FaultKind::WrongLength {
                    declared: 96,
                    found: 88,
                },
            ),
            "seg-00000003.afs: is 88 bytes, its manifest entry declares 96",
        ),
        (
            fault(MANIFEST, FaultKind::Truncated),
            "MANIFEST: the file ends early",
        ),
        (
            fault("keys-00000005.afk", FaultKind::Checksum),
            "keys-00000005.afk: checksum mismatch",
        ),
        (
            fault(
                MANIFEST,
                FaultKind::Invalid("unsupported format version 9".into()),
            ),
            "MANIFEST: unsupported format version 9",
        ),
        (
            fault(".", FaultKind::Disagrees(later.into())),
            ".: a live reference has a key with a later record",
        ),
        (
            fault("seg-0000ffff.afs", FaultKind::Unnamed),
            "seg-0000ffff.afs: not named by the manifest",
        ),
        (
            fault("MANIFEST.tmp", FaultKind::Leftover),
            "MANIFEST.tmp: left by a write that did not finish",
        ),
    ] {
        assert_eq!(fault.to_string(), want);
    }
}

/// Damage, truncate, remove and add a file of each kind: the report
/// names the file and what is wrong, and nothing else.
#[test]
fn each_kind_of_file_is_checked() {
    let scratch = TempDir::new("verify-kinds");
    let dir = saved_dir(&scratch, 12);
    let segment = named(&dir, "seg-").remove(0);
    let key_file = named(&dir, "keys-").remove(0);
    for name in [MANIFEST, segment.as_str(), key_file.as_str()] {
        let len = fs::metadata(dir.join(name)).expect("a file").len();
        // One byte flipped, in the middle of the contents.
        let report = damaged(&dir, name, |b| b[len as usize / 2] ^= 0x10, || verify(&dir));
        let [fault] = &report.faults[..] else {
            panic!("{name} flipped: {:?}", report.faults)
        };
        assert_eq!(fault.file, name);
        assert!(
            matches!(
                fault.kind,
                FaultKind::Checksum | FaultKind::Invalid(_) | FaultKind::Disagrees(_)
            ),
            "{name} flipped: {fault}"
        );
        let report = damaged(&dir, name, |b| b.truncate(b.len() - 9), || verify(&dir));
        let [fault] = &report.faults[..] else {
            panic!("{name} cut: {:?}", report.faults)
        };
        assert_eq!(fault.file, name);
        if name == MANIFEST {
            assert_ne!(fault.kind, FaultKind::Missing, "{fault}");
        } else {
            let declared = len;
            let found = len - 9;
            assert_eq!(fault.kind, FaultKind::WrongLength { declared, found });
        }
        let report = damaged(
            &dir,
            name,
            |b| b.extend_from_slice(&[0; 8]),
            || verify(&dir),
        );
        let [fault] = &report.faults[..] else {
            panic!("{name} grown: {:?}", report.faults)
        };
        assert_eq!(fault.file, name);
        if name != MANIFEST {
            let (declared, found) = (len, len + 8);
            assert_eq!(fault.kind, FaultKind::WrongLength { declared, found });
        }
        let report = damaged(&dir, name, Vec::clear, || verify(&dir));
        let [fault] = &report.faults[..] else {
            panic!("{name} emptied: {:?}", report.faults)
        };
        assert_eq!(fault.file, name);
        let path = dir.join(name);
        let good = fs::read(&path).expect("the file");
        fs::remove_file(&path).expect("the file goes");
        let report = verify(&dir);
        fs::write(&path, good).expect("the file comes back");
        assert_eq!(
            found(&report),
            [(name, &FaultKind::Missing)],
            "{name} removed"
        );
        // Damage does not outlive the test of it.
        assert_eq!(found(&verify(&dir)), [], "{name} put back");
    }
}

#[test]
fn a_file_that_is_not_the_one_its_entry_describes_is_named() {
    let scratch = TempDir::new("verify-entry");
    let dir = saved_dir(&scratch, 12);
    let mut manifest = Manifest::read(&dir).expect("the manifest");
    let entry = manifest.entries[1];
    let name = entry.file_name();
    let write_manifest = |manifest: &Manifest| {
        let mut bytes = Vec::new();
        manifest.write(&mut bytes).expect("the manifest");
        fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
    };
    // Each thing the entry declares of the file, declared otherwise.
    let say = |change: &dyn Fn(&mut manifest::ManifestEntry)| {
        let mut other = manifest.clone();
        change(&mut other.entries[1]);
        write_manifest(&other);
        verify(&dir)
    };
    let report = say(&|e| e.keys += 1);
    let [fault] = &report.faults[..] else {
        panic!("{:?}", report.faults)
    };
    assert_eq!(fault.file, name);
    assert!(
        matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("hashes")),
        "{fault}"
    );
    let report = say(&|e| e.postings += 1);
    let [fault] = &report.faults[..] else {
        panic!("{:?}", report.faults)
    };
    assert!(
        matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("postings")),
        "{fault}"
    );
    let report = say(&|e| {
        e.ids = e
            .ids
            .map(|(min, max)| (min, max.saturating_sub(1).max(min)));
    });
    if entry.ids.is_some_and(|(min, max)| max > min) {
        let [fault] = &report.faults[..] else {
            panic!("{:?}", report.faults)
        };
        assert!(
            matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("references")),
            "{fault}"
        );
    }
    manifest.entries[1] = entry;
    write_manifest(&manifest);
    assert_eq!(found(&verify(&dir)), []);
}

/// Every fault is reported, not the first: files of each kind damaged
/// at once, and files added.
#[test]
fn every_fault_is_reported() {
    let scratch = TempDir::new("verify-all");
    let dir = saved_dir(&scratch, 12);
    let segments = named(&dir, "seg-");
    let key_files = named(&dir, "keys-");
    let manifest = Manifest::read(&dir).expect("the manifest");
    let in_order: Vec<String> = manifest
        .entries()
        .iter()
        .map(manifest::ManifestEntry::file_name)
        .collect();
    // Two segments damaged in different ways, a key file removed.
    let (first, last) = (&in_order[0], &in_order[in_order.len() - 1]);
    let flip = |name: &str| {
        let path = dir.join(name);
        let mut bytes = fs::read(&path).expect("a file");
        let at = bytes.len() / 2;
        bytes[at] ^= 0x04;
        fs::write(path, bytes).expect("a damaged file");
    };
    flip(first);
    let path = dir.join(last);
    let bytes = fs::read(&path).expect("a file");
    fs::write(&path, &bytes[..bytes.len() - 8]).expect("a cut file");
    fs::remove_file(dir.join(&key_files[1])).expect("a key file goes");
    // Files that are not the manifest's, and files that are no one's.
    fs::write(dir.join("seg-0000ffff.afs"), b"another store's").expect("a segment");
    fs::write(dir.join("keys-0000fffe.afk"), b"a key file").expect("a key file");
    fs::write(dir.join("seg-0000fffd.tmp"), b"half a segment").expect("a temporary");
    fs::write(dir.join("MANIFEST.tmp"), b"half a manifest").expect("a temporary");
    fs::write(dir.join("notes.txt"), b"the operator's").expect("a note");
    fs::write(dir.join(manifest::LOCK), b"").expect("a lock file");
    let len = fs::metadata(&path).expect("the cut file").len();
    let report = verify(&dir);
    assert!(segments.len() >= 2 && first != last);
    let mut want: Vec<(String, FaultKind)> = vec![
        (first.clone(), FaultKind::Checksum),
        (
            last.clone(),
            FaultKind::WrongLength {
                declared: len + 8,
                found: len,
            },
        ),
        (key_files[1].clone(), FaultKind::Missing),
        ("MANIFEST.tmp".into(), FaultKind::Leftover),
        ("keys-0000fffe.afk".into(), FaultKind::Unnamed),
        ("seg-0000fffd.tmp".into(), FaultKind::Leftover),
        ("seg-0000ffff.afs".into(), FaultKind::Unnamed),
    ];
    // The first segment's fault may be any of the checks that the flip
    // trips; the rest are exact.
    let got: Vec<(String, FaultKind)> = report
        .faults
        .iter()
        .map(|fault| (fault.file.clone(), fault.kind.clone()))
        .collect();
    assert_eq!(got.len(), want.len(), "{:?}", report.faults);
    want[0].1 = got[0].1.clone();
    assert_eq!(got, want);
    assert_eq!(got[0].0, *first);
    assert!(!report.is_clean());
    // The files that passed are counted, the others are not: the
    // manifest, the segments but two, and the key files but one.
    assert_eq!(
        report.files_verified,
        1 + (segments.len() - 2) + (key_files.len() - 1)
    );
    // The manifest is still the one read.
    assert_eq!(report.manifest, Some(manifest));
}

/// A faulty file is named, and the checks that need it are not made.
#[test]
fn the_keys_are_checked_against_the_liveness() {
    let scratch = TempDir::new("verify-keys");
    let dir = scratch.0.join("store");
    let mut store = CatalogStore::create(&dir).expect("a fresh directory");
    store
        .upsert(key(1), 1, [(1, 1), (2, 2)])
        .expect("an upsert");
    store
        .upsert(key(1), 2, [(1, 1), (3, 3)])
        .expect("a replacement");
    store.save().expect("a save");
    drop(store);
    assert_eq!(found(&verify(&dir)), []);
    // Reference 0 is the key's older record, removed. A manifest that
    // calls it live contradicts the key file.
    let mut manifest = Manifest::read(&dir).expect("the manifest");
    assert!(!manifest.is_live(0) && manifest.is_live(1));
    manifest.live[0] |= 1;
    let mut bytes = Vec::new();
    manifest.write(&mut bytes).expect("the manifest");
    fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
    let report = verify(&dir);
    let [fault] = &report.faults[..] else {
        panic!("{:?}", report.faults)
    };
    assert_eq!(fault.file, ".");
    assert!(
        matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("later record")),
        "{fault}"
    );
    assert!(MappedDir::map(&dir).is_err());

    // With the key file gone the check is not made: the one fault is
    // the missing file.
    let key_file = named(&dir, "keys-").remove(0);
    fs::remove_file(dir.join(&key_file)).expect("the key file goes");
    assert_eq!(
        found(&verify(&dir)),
        [(key_file.as_str(), &FaultKind::Missing)]
    );
}

#[test]
fn a_section_a_store_could_not_keep_is_a_fault() {
    let scratch = TempDir::new("verify-sections");
    let dir = saved_dir(&scratch, 6);
    let manifest = Manifest::read(&dir).expect("the manifest");
    let with = |flags: u32| {
        let mut manifest = manifest.clone();
        manifest.unknown.push(Section {
            tag: 77,
            flags,
            bytes: b"a later version's".to_vec(),
        });
        let mut bytes = Vec::new();
        manifest.write(&mut bytes).expect("the manifest");
        fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
        verify(&dir)
    };
    // One to keep is read and kept by every store.
    assert_eq!(found(&with(KEEP)), []);
    // One a store could not keep: a mapping reads it, a store refuses.
    let report = with(0);
    assert!(
        matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(why))] if why.contains("77")),
        "{:?}",
        report.faults
    );
    assert!(MappedDir::map(&dir).is_ok());
    assert!(CatalogStore::open(&dir).is_err());
    // One a reader needs is refused by every reader.
    let report = with(REQUIRED);
    assert!(
        matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(_))]),
        "{:?}",
        report.faults
    );
    assert!(MappedDir::map(&dir).is_err());
    let mut bytes = fs::read(dir.join(MANIFEST)).expect("the manifest");
    bytes[4] = 9;
    fs::write(dir.join(MANIFEST), bytes).expect("a later version's manifest");
    let report = verify(&dir);
    assert!(
        matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(why))] if why.contains("version 9")),
        "{:?}",
        report.faults
    );
}

/// What the verifier calls clean is what a full map reads, byte by
/// byte: every flip and every cut of each kind of file.
#[test]
fn a_directory_is_clean_exactly_when_it_maps() {
    let scratch = TempDir::new("verify-agree");
    let dir = saved_dir(&scratch, 4);
    let smallest = |prefix: &str| {
        named(&dir, prefix)
            .into_iter()
            .min_by_key(|name| fs::metadata(dir.join(name)).expect("a file").len())
            .expect("a file")
    };
    let (segment, key_file) = (smallest("seg-"), smallest("keys-"));
    for name in [MANIFEST, segment.as_str(), key_file.as_str()] {
        let good = fs::read(dir.join(name)).expect("the file");
        let agree = |bytes: Vec<u8>, what: String| {
            fs::write(dir.join(name), bytes).expect("the damaged file");
            let clean = verify(&dir).is_clean();
            let mapped = MappedDir::map(&dir).is_ok();
            assert_eq!(clean, mapped, "{name}: {what}");
            clean
        };
        let mut unnoticed = 0;
        for at in 0..good.len() {
            for bit in [0x01u8, 0x80] {
                let mut bad = good.clone();
                bad[at] ^= bit;
                unnoticed += usize::from(agree(bad, format!("bit {bit:#x} of byte {at} flipped")));
            }
        }
        for len in 0..good.len() {
            assert!(!agree(good[..len].to_vec(), format!("cut to {len} bytes")));
        }
        fs::write(dir.join(name), &good).expect("the file again");
        // Bytes no check reads exist (a manifest's removals words); a
        // flip that nothing notices is the exception.
        assert!(
            unnoticed < good.len() / 4 + 16,
            "{name}: {unnoticed} of {}",
            good.len()
        );
    }
    assert_eq!(found(&verify(&dir)), []);
    Catalog::map_dir(&dir).expect("the directory");
}
