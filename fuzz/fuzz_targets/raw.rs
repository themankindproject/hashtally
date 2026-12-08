//! Any bytes, read as a catalog and a segment snapshot and as a manifest.

#![no_main]

use hashtally::{Catalog, Manifest, Segment};
use hashtally_fuzz::exercise;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(catalog) = Catalog::read_from(data) {
        exercise(&catalog);
    }
    // A segment may hold any id but `u32::MAX`, which no catalog assigns
    // and `Catalog::from_segment` refuses.
    if let Ok(segment) = Segment::read_from(data)
        && segment.max_reference() != Some(u32::MAX)
    {
        exercise(&Catalog::from_segment(segment));
    }
    // A trusted load may take a damaged file, and what is done with it
    // after may then panic; the load itself may not.
    let _ = Catalog::read_from_trusted(data);
    let _ = Segment::read_from_trusted(data);
    if let Ok(manifest) = Manifest::from_bytes(data) {
        let _ = (
            manifest.live_count(),
            manifest.posting_count(),
            manifest.store_id(),
            manifest.metadata().len(),
            manifest.format_version(),
            format!("{manifest:?}"),
        );
        for id in [0, 1, 7, 8, u32::MAX] {
            let _ = manifest.is_live(id);
        }
        for entry in manifest.entries() {
            let _ = (entry.file_name(), entry.references());
        }
    }
});
