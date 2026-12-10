//! A saved catalog directory with one of its files changed, mapped,
//! opened, verified, and copied or linked to a replica.

#![no_main]

use arbitrary::Arbitrary;
use hashtally::{Catalog, CatalogStore, Manifest, MappedDir, replica, verify};
use hashtally_fuzz::{Edits, Shape, exercise, temp};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    shape: Shape,
    metadata: Vec<u8>,
    /// Upserts (key byte, version) and removals (key byte, version), in
    /// order, so the directory has key files to damage.
    upserts: Vec<(u8, u8, bool)>,
    file: u8,
    edits: Edits,
}

fuzz_target!(|input: Input| {
    let dir = temp("store");
    let _ = std::fs::remove_dir_all(&dir);
    let mut store = CatalogStore::create_from(&dir, input.shape.catalog()).expect("a new store");
    store.set_metadata(input.metadata.clone());
    for (i, &(key, version, remove)) in input.upserts.iter().take(32).enumerate() {
        let key = [key % 8; 16];
        if remove {
            store
                .remove_key(key, u64::from(version))
                .expect("a removal");
        } else {
            let rows = (0..4u32).map(|t| ((i as u32).wrapping_mul(0x9E37_79B1), t));
            store
                .upsert(key, u64::from(version), rows)
                .expect("an upsert");
        }
    }
    store.save().expect("a save");
    drop(store);

    // The manifest and the segment files, in a fixed order.
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("the directory")
        .map(|e| e.expect("an entry").path())
        .filter(|p| p.file_name().is_some_and(|n| n != "LOCK"))
        .collect();
    files.sort();
    let target = &files[usize::from(input.file) % files.len()];
    let mut bytes = std::fs::read(target).expect("a file");
    input.edits.apply(&mut bytes);
    std::fs::write(target, &bytes).expect("a rewrite");

    if let Ok(catalog) = Catalog::map_dir(&dir) {
        exercise(&catalog);
    }
    if let Ok(store) = CatalogStore::open(&dir) {
        exercise(store.catalog());
    }
    let _ = Catalog::map_dir_trusted(&dir);
    if let Ok(manifest) = Manifest::read(&dir) {
        let _ = (
            manifest.store_id(),
            manifest.metadata().len(),
            format!("{manifest:?}"),
        );
    }
    if let Ok(mapped) = MappedDir::map(&dir) {
        let _ = (
            mapped.keys.len(),
            mapped.keys.known(),
            format!("{:?}", mapped.keys),
        );
    }
    // The verifier names every fault without a panic, and a directory it
    // calls clean maps.
    let report = verify::dir(&dir);
    for fault in &report.faults {
        let _ = fault.to_string();
    }
    if report.is_clean() {
        MappedDir::map(&dir).expect("a directory that verifies maps");
    }
    // A link shares the files of the directory, damaged or not, and checks
    // no byte of them.
    let pin = temp("store-pin");
    let _ = std::fs::remove_dir_all(&pin);
    if replica::link(&dir, &pin).is_ok() {
        let _ = verify::dir(&pin);
    }
    let _ = std::fs::remove_dir_all(&pin);
    // A sync checks every file it copies as a full load does, so what it
    // copied maps trusted and survives the same work.
    let copy = temp("store-replica");
    let _ = std::fs::remove_dir_all(&copy);
    if replica::sync(&dir, &copy).is_ok() {
        let catalog = Catalog::map_dir_trusted(&copy).expect("a synced replica");
        exercise(&catalog);
        drop(catalog);
        let _ = replica::prune(&copy);
    }
    let _ = std::fs::remove_dir_all(&copy);
    let _ = std::fs::remove_dir_all(&dir);
});
