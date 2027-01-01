use super::*;
use crate::Posting;

/// Write the last checksum of a segment snapshot again, over the header
/// as it now stands and the section checksums the file stores: what an
/// edit of the header needs to get past the checksum.
fn reseal(bytes: &mut [u8]) {
    let head = Head::read(&mut &bytes[..]).unwrap();
    let at = bytes.len() - FOOTER;
    let sum = |i: usize| u64::from_le_bytes(bytes[at + 8 * i..at + 8 * i + 8].try_into().unwrap());
    let footer = head.footer([sum(0), sum(1), sum(2)]);
    bytes[at..].copy_from_slice(&footer);
}

/// Structural checks sit behind the checksum, so corrupt-but-consistent
/// snapshots are made by writing invalid arrays through the writer.
fn roundtrip(seg: &Segment) -> Result<Segment, StorageError> {
    let mut bytes = Vec::new();
    seg.write_to(&mut bytes).unwrap();
    Segment::read_from(bytes.as_slice())
}

#[test]
fn structural_validation_rejects_bad_arrays() {
    let bad_keys = Segment::from_arrays(&[5, 3], &[0, 1, 2], &[0, 0], &[0, 1]);
    assert!(matches!(roundtrip(&bad_keys), Err(StorageError::Corrupt(m)) if m.contains("keys")));
    let bad_offsets = Segment::from_arrays(&[1, 2], &[0, 2, 2], &[0, 0], &[0, 1]);
    assert!(
        matches!(roundtrip(&bad_offsets), Err(StorageError::Corrupt(m)) if m.contains("offsets"))
    );
    // (A span mismatch cannot come from the writer: the last offset is
    // always the posting count; the reader's check is defence only.)
    // A coded run cannot hold a reference below the one before it (a
    // gap is never negative), so a run out of order is one whose times
    // are.
    let bad_run = Segment::from_arrays(&[1], &[0, 2], &[0, 0], &[1, 0]);
    assert!(matches!(roundtrip(&bad_run), Err(StorageError::Corrupt(m)) if m.contains("run")));
    let dup_run = Segment::from_arrays(&[1], &[0, 2], &[0, 0], &[3, 3]);
    assert!(matches!(roundtrip(&dup_run), Err(StorageError::Corrupt(m)) if m.contains("run")));
    let good = Segment::from_postings(vec![Posting::new(1, 0, 3), Posting::new(1, 1, 0)]);
    assert_eq!(roundtrip(&good).unwrap(), good);
    // A run coded wider than it needs: it decodes, but it is not the
    // coding a writer makes, which is what lets a merge copy a run's
    // bits and code another again alike.
    let mut wide = crate::codec::packed::PackedBuilder::with_capacity(0, 1);
    wide.push_bits(8, 5);
    wide.push_bits(3, 8);
    let ref_offsets = [0, wide.len() as u64];
    let index = (&[0u64, 1][..], &ref_offsets[..], &[1u8][..]);
    let times = Packed::from_values(&[0]);
    let wide = Refs::new(wide.finish(), Layout::Gaps);
    let wide = Segment::from_parts(vec![1], index, wide, times, Some((3, 3)));
    assert!(
        matches!(roundtrip(&wide), Err(StorageError::Corrupt(m)) if m.contains("width")),
        "{:?}",
        roundtrip(&wide)
    );
}

/// Runs that span several blocks of gaps are checked at every
/// position: their multiplicities, with streaks that cross blocks, and
/// a posting out of order or repeated anywhere in a run.
#[test]
fn long_runs_are_checked_at_every_position() {
    // Two runs. The second starts below where the first ends, which
    // is valid: the order holds within a run only.
    let streaks = [1u32, 3, 1, 1, 12, 2, 1, 9, 1, 1, 1, 4, 20, 1, 3];
    let run: Vec<u32> = streaks
        .iter()
        .enumerate()
        .flat_map(|(r, &n)| (0..n).map(move |_| 7 * r as u32))
        .collect();
    let n = run.len();
    let refs: Vec<u32> = run.iter().chain(&run[5..]).copied().collect();
    let times: Vec<u32> = (0..refs.len() as u32).map(|i| 3 * i).collect();
    let offsets = [0, n as u64, refs.len() as u64];
    let good = Segment::from_arrays(&[4, 9], &offsets, &refs, &times);
    let back = roundtrip(&good).unwrap();
    assert_eq!(back, good);
    assert_eq!(back.range_mult(4), Some((0, n, 20)));
    assert_eq!(back.range_mult(9), Some((n, refs.len(), 20)));
    assert_eq!(good.range_mult(9), back.range_mult(9));
    for at in (1..refs.len()).filter(|&at| at != n) {
        // The posting at `at` moved before its predecessor by its time.
        let mut t = times.clone();
        if refs[at] == refs[at - 1] {
            t[at] = t[at - 1] - 1;
            let bad = Segment::from_arrays(&[4, 9], &offsets, &refs, &t);
            assert!(
                matches!(roundtrip(&bad), Err(StorageError::Corrupt(m)) if m.contains("run")),
                "time out of order at {at}"
            );
            t[at] = t[at - 1];
            let bad = Segment::from_arrays(&[4, 9], &offsets, &refs, &t);
            assert!(
                matches!(roundtrip(&bad), Err(StorageError::Corrupt(m)) if m.contains("run")),
                "posting repeated at {at}"
            );
        }
    }
}

/// A segment large enough to be checked on every core: the pieces'
/// multiplicities and reference ranges join up to those of a check in
/// order, and an unsorted run is found whichever piece it is in.
#[test]
fn large_segments_are_checked_in_parallel_pieces() {
    let (n_keys, per_key) = (600u32, 20u32);
    let mut refs = Vec::new();
    let mut offsets = vec![0u64];
    for k in 0..n_keys {
        // Key `k` repeats one reference `k % 5 + 1` times, so the
        // multiplicities differ from piece to piece.
        let first = k % 7;
        refs.extend((0..per_key).map(|i| first + i / (k % 5 + 1)));
        offsets.push(refs.len() as u64);
    }
    let times: Vec<u32> = (0..refs.len() as u32).collect();
    assert!(refs.len() >= 4 * PARALLEL_MIN);
    let keys: Vec<u32> = (0..n_keys).map(|k| 3 * k).collect();
    let good = Segment::from_arrays(&keys, &offsets, &refs, &times);
    let back = roundtrip(&good).unwrap();
    assert_eq!(back, good);
    for &key in &keys {
        assert_eq!(back.range_mult(key), good.range_mult(key), "key {key}");
    }
    for k in [0, 1, n_keys / 2, n_keys - 2, n_keys - 1] {
        // The run's last posting repeats the one before it.
        let (mut bad, mut bad_times) = (refs.clone(), times.clone());
        let at = offsets[k as usize + 1] as usize - 1;
        bad[at] = bad[at - 1];
        bad_times[at] = bad_times[at - 1];
        let bad = Segment::from_arrays(&keys, &offsets, &bad, &bad_times);
        assert!(
            matches!(roundtrip(&bad), Err(StorageError::Corrupt(m)) if m.contains("run")),
            "unsorted run {k}"
        );
    }
}

/// The mapped path sums the packed arrays while the runs are checked:
/// a flipped data byte is a checksum error, not a structural one, and
/// an intact file maps to the segment it was written from.
#[cfg(feature = "mmap")]
#[test]
fn mapped_large_segments_are_summed_alongside_the_check() {
    let refs: Vec<u32> = (0..8_000u32).map(|i| i % 50).collect();
    let offsets: Vec<u64> = (0..=400u64).map(|k| k * 20).collect();
    let times: Vec<u32> = (0..8_000u32).map(|i| i / 50).collect();
    let keys: Vec<u32> = (0..400).collect();
    let mut sorted = refs.clone();
    for run in sorted.chunks_mut(20) {
        run.sort_unstable();
    }
    let seg = Segment::from_arrays(&keys, &offsets, &sorted, &times);
    let mut bytes = Vec::new();
    seg.write_to(&mut bytes).unwrap();
    let path = std::env::temp_dir().join(format!("hashtally-parallel-{}.afx", std::process::id()));
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(Segment::map_from(&path).unwrap(), seg);
    // A byte after the end: a file that is more than the snapshot.
    let mut longer = bytes.clone();
    longer.push(0);
    std::fs::write(&path, &longer).unwrap();
    let got = Segment::map_from(&path);
    assert!(matches!(got, Err(StorageError::Corrupt(_))), "{got:?}");
    let mut catalog = Vec::new();
    crate::Catalog::from_segment(seg.clone())
        .write_to(&mut catalog)
        .unwrap();
    catalog.extend_from_slice(&[0; 8]);
    std::fs::write(&path, &catalog).unwrap();
    let got = crate::Catalog::map_from(&path);
    assert!(matches!(got, Err(StorageError::Corrupt(_))), "{got:?}");
    bytes[HEADER] ^= 0x10;
    std::fs::write(&path, &bytes).unwrap();
    let got = Segment::map_from(&path);
    std::fs::remove_file(&path).unwrap();
    assert!(matches!(got, Err(StorageError::Checksum)), "{got:?}");
}

/// A trusted load finds the multiplicities and reference ranges a
/// full one does: streaks that cross blocks of eight, a saturated
/// multiplicity, a segment walked in parallel pieces, and none at all.
#[test]
fn trusted_loads_agree_with_full_ones() {
    let streaks = [1u32, 3, 1, 1, 12, 2, 1, 9, 1, 1, 1, 4, 20, 1, 3, 300, 1];
    let run: Vec<u32> = streaks
        .iter()
        .enumerate()
        .flat_map(|(r, &n)| (0..n).map(move |_| 7 * r as u32 + 2))
        .collect();
    let times: Vec<u32> = (0..run.len() as u32).collect();
    let long = Segment::from_arrays(&[4], &[0, run.len() as u64], &run, &times);
    let (mut refs, mut offsets) = (Vec::new(), vec![0u64]);
    for k in 0..600u32 {
        refs.extend((0..20).map(|i| k % 7 + i / (k % 5 + 1)));
        offsets.push(refs.len() as u64);
    }
    assert!(refs.len() >= 4 * PARALLEL_MIN);
    let times: Vec<u32> = (0..refs.len() as u32).collect();
    let keys: Vec<u32> = (0..600).map(|k| 3 * k).collect();
    let large = Segment::from_arrays(&keys, &offsets, &refs, &times);
    let small = Segment::from_postings(vec![Posting::new(1, 9, 3), Posting::new(2, 4, 1)]);
    for seg in [long, large, small, Segment::from_postings(Vec::new())] {
        let mut bytes = Vec::new();
        seg.write_to(&mut bytes).unwrap();
        let (full, full_ids) = read_segment(&mut bytes.as_slice(), Check::Full).unwrap();
        let (trusted, ids) = read_segment(&mut bytes.as_slice(), Check::Trusted).unwrap();
        assert_eq!(trusted, full);
        assert_eq!(ids, full_ids);
        for &key in seg.hashes() {
            assert_eq!(trusted.range_mult(key), full.range_mult(key), "key {key}");
        }
    }
}

/// A full load refuses a file whose stored multiplicities or reference
/// range are not what its runs hold; a trusted load takes them.
#[test]
fn full_loads_check_the_values_the_file_stores() {
    let loaded = |seg: &Segment, check: Check| {
        let mut bytes = Vec::new();
        seg.write_to(&mut bytes).unwrap();
        read_segment(&mut bytes.as_slice(), check)
    };
    // A wrong multiplicity, as only a writer fed inconsistent arrays
    // can produce: the run holds a streak of two and the file says one.
    let keys = [1u32];
    let offsets = [0u64, 2];
    let mut coded = crate::codec::packed::PackedBuilder::with_capacity(0, 1);
    refs::push_run(&mut coded, &[3, 3]);
    let ref_offsets = [0, coded.len() as u64];
    let refs = Refs::new(coded.finish(), Layout::Gaps);
    let times = Packed::from_values(&[0, 1]);
    let index = (&offsets[..], &ref_offsets[..], &[1u8][..]);
    let lying = Segment::from_parts(keys.to_vec(), index, refs, times, Some((3, 3)));
    assert!(
        matches!(
            loaded(&lying, Check::Full),
            Err(StorageError::Corrupt(m)) if m.contains("stored")
        ),
        "a wrong multiplicity"
    );
    let (trusted, _) = loaded(&lying, Check::Trusted).unwrap();
    assert_eq!(trusted.range_mult(1), Some((0, 2, 1)), "the file's value");

    // A range that leaves a reference out: only a file edited behind
    // the writer's back holds one, so the test patching the header
    // has to patch the checksum over it too. A full load compares the
    // range with its walk; a trusted load takes it.
    let seg = Segment::from_postings(vec![
        Posting::new(1, 4, 0),
        Posting::new(2, 7, 0),
        Posting::new(3, 2, 0),
    ]);
    let mut bytes = Vec::new();
    seg.write_to(&mut bytes).unwrap();
    let range = (4, 7);
    bytes[32..40].copy_from_slice(&range_word(range).to_le_bytes());
    reseal(&mut bytes);
    assert!(
        matches!(
            Segment::read_from(bytes.as_slice()),
            Err(StorageError::Corrupt(m)) if m.contains("stored")
        ),
        "a range that misses a reference"
    );
    let (trusted, ids) = read_segment(&mut bytes.as_slice(), Check::Trusted).unwrap();
    assert_eq!(ids, Some(range), "the file's range");
    assert_eq!(trusted.len(), seg.len());

    // The header is summed, so an edit alone is a checksum error.
    let mut bytes = Vec::new();
    Segment::from_postings(vec![Posting::new(1, 0, 0), Posting::new(1, 1, 0)])
        .write_to(&mut bytes)
        .unwrap();
    bytes[36..40].copy_from_slice(&3u32.to_le_bytes());
    assert!(matches!(
        Segment::read_from_trusted(bytes.as_slice()),
        Err(StorageError::Checksum)
    ));
    // An inverted range is refused without a posting read.
    bytes[36..40].copy_from_slice(&1u32.to_le_bytes());
    bytes[32..36].copy_from_slice(&2u32.to_le_bytes());
    reseal(&mut bytes);
    assert!(matches!(
        Segment::read_from_trusted(bytes.as_slice()),
        Err(StorageError::Corrupt(m)) if m.contains("inverted")
    ));
}

/// A header whose arrays have no bits cannot name more postings than
/// one a key: found by fuzzing, where a few hundred bytes naming 2^29
/// postings of one key kept a full load walking them for seconds.
#[test]
fn zero_width_arrays_cannot_name_more_postings_than_pairs() {
    let seg = Segment::from_postings(vec![Posting::new(7, 0, 0), Posting::new(9, 0, 0)]);
    assert_eq!((seg.time_bits(), seg.bits().0), (0, 0), "zero-width arrays");
    let mut bytes = Vec::new();
    seg.write_to(&mut bytes).unwrap();
    assert_eq!(Segment::read_from(bytes.as_slice()).unwrap(), seg);
    bytes[24..32].copy_from_slice(&(1u64 << 29).to_le_bytes());
    for check in [Check::Full, Check::Trusted] {
        let got = read_segment(&mut bytes.as_slice(), check);
        assert!(
            matches!(got, Err(StorageError::Corrupt(m)) if m.contains("distinct pairs")),
            "trusted {}: {got:?}",
            check == Check::Trusted
        );
    }
}

/// A trusted load skips the checksum and the order of the runs, and
/// nothing else.
#[test]
fn trusted_loads_skip_only_the_checks_that_read_every_posting() {
    let trusted = |seg: &Segment| {
        let mut bytes = Vec::new();
        seg.write_to(&mut bytes).unwrap();
        Segment::read_from_trusted(bytes.as_slice())
    };
    // Unsorted within a run by its times: only the order check tells
    // this file apart from a valid one.
    let unsorted = Segment::from_arrays(&[1], &[0, 3], &[0, 0, 1], &[5, 3, 0]);
    assert!(roundtrip(&unsorted).is_err());
    assert_eq!(trusted(&unsorted).unwrap(), unsorted);
    let bad_keys = Segment::from_arrays(&[5, 3], &[0, 1, 2], &[0, 0], &[0, 1]);
    assert!(matches!(trusted(&bad_keys), Err(StorageError::Corrupt(m)) if m.contains("keys")));
    let bad_offsets = Segment::from_arrays(&[1, 2], &[0, 2, 2], &[0, 0], &[0, 1]);
    assert!(
        matches!(trusted(&bad_offsets), Err(StorageError::Corrupt(m)) if m.contains("offsets"))
    );

    let good = Segment::from_postings((0..50).map(|i| Posting::new(i % 7, i, i)).collect());
    let mut bytes = Vec::new();
    good.write_to(&mut bytes).unwrap();
    let mut flipped = bytes.clone();
    flipped[HEADER] ^= 0x10;
    assert!(matches!(
        Segment::read_from(flipped.as_slice()),
        Err(StorageError::Checksum)
    ));
    let loaded = Segment::read_from_trusted(flipped.as_slice()).unwrap();
    assert_eq!(loaded.len(), good.len());
    assert_ne!(loaded, good);
    // The keys, the offsets and the multiplicities are summed by a
    // trusted load too: they are read either way. The last word before
    // the checksums holds the seven multiplicities.
    let index_at = HEADER
        + good.times().data().len().next_multiple_of(8)
        + good.refs().data().len().next_multiple_of(8);
    for at in [index_at, bytes.len() - FOOTER - 8] {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        assert!(
            matches!(
                Segment::read_from_trusted(flipped.as_slice()),
                Err(StorageError::Checksum)
            ),
            "byte {at}"
        );
    }
    for at in bytes.len() - FOOTER..bytes.len() {
        let mut flipped = bytes.clone();
        flipped[at] ^= 1;
        assert!(
            matches!(
                Segment::read_from_trusted(flipped.as_slice()),
                Err(StorageError::Checksum)
            ),
            "checksum byte {at}"
        );
    }
    assert!(matches!(
        Segment::read_from_trusted(&bytes[..bytes.len() - 1]),
        Err(StorageError::Truncated)
    ));
    let mut wrong = bytes.clone();
    wrong[4] = 9;
    assert!(matches!(
        Segment::read_from_trusted(wrong.as_slice()),
        Err(StorageError::UnsupportedVersion(9))
    ));

    #[cfg(feature = "mmap")]
    {
        let path =
            std::env::temp_dir().join(format!("hashtally-trusted-{}.afx", std::process::id()));
        std::fs::write(&path, &flipped).unwrap();
        let full = Segment::map_from(&path);
        let mapped = Segment::map_from_trusted(&path);
        std::fs::remove_file(&path).unwrap();
        assert!(matches!(full, Err(StorageError::Checksum)), "{full:?}");
        assert_eq!(mapped.unwrap(), loaded);
    }
}

#[test]
fn padding_keeps_every_section_aligned() {
    for n in 0..9u32 {
        let seg = Segment::from_postings((0..n).map(|i| Posting::new(i, 0, i)).collect());
        let mut bytes = Vec::new();
        seg.write_to(&mut bytes).unwrap();
        assert_eq!(bytes.len() % 8, 0, "{n} keys");
        let keys_end = HEADER + 4 * n as usize;
        let offsets_at = keys_end.next_multiple_of(8);
        assert_eq!(offsets_at % 8, 0);
        assert_eq!(roundtrip(&seg).unwrap(), seg);
    }
}

#[test]
fn catalog_reader_rejects_ids_outside_the_id_space() {
    let seg = Segment::from_postings(vec![Posting::new(1, 5, 0)]);
    let cat = Catalog::from_parts(
        vec![(seg, Some((5, 5)))],
        vec![true],
        RefCoding::Packed,
        Removals::default(),
    );
    let mut bytes = Vec::new();
    cat.write_to(&mut bytes).unwrap();
    assert!(matches!(
        Catalog::read_from(bytes.as_slice()),
        Err(StorageError::Corrupt(m)) if m.contains("id space")
    ));
    assert!(matches!(
        Catalog::read_from_trusted(bytes.as_slice()),
        Err(StorageError::Corrupt(m)) if m.contains("id space")
    ));
}

#[test]
fn checksum_is_order_sensitive() {
    let mut a = Checksum::new();
    a.word(1);
    a.word(2);
    let mut b = Checksum::new();
    b.word(2);
    b.word(1);
    assert_ne!(a.finish(), b.finish());
    assert_ne!(Checksum::new().finish(), 0);
}

/// The sum of a packed array is the same however its bytes arrive:
/// cut at any word boundary into `WordSum`, or anywhere into
/// `ByteSum`, and it moves when any byte does.
#[test]
fn lane_sums_do_not_depend_on_the_cuts() {
    let bytes: Vec<u8> = (0..1_003u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    let whole = packed_sum(&bytes);
    for cuts in [
        &[0usize][..],
        &[8],
        &[8, 16],
        &[24, 40, 64, 1_000],
        &[32, 96, 104],
    ] {
        let mut sum = WordSum::new();
        let mut at = 0;
        for &cut in cuts {
            sum.words(&bytes[at..cut]);
            at = cut;
        }
        sum.words(&bytes[at..]);
        assert_eq!(sum.finish(), whole, "cut at {cuts:?}");
    }
    #[cfg(feature = "mmap")]
    for step in [1usize, 3, 7, 8, 13, 31, 32, 33, 500] {
        let mut sum = ByteSum::new();
        for piece in bytes.chunks(step) {
            sum.feed(piece);
        }
        assert_eq!(sum.finish(), whole, "pieces of {step}");
    }
    for i in [0usize, 7, 8, 31, 32, 1_002] {
        let mut changed = bytes.clone();
        changed[i] ^= 1;
        assert_ne!(packed_sum(&changed), whole, "byte {i}");
    }
    assert_ne!(packed_sum(&bytes[..1_000]), packed_sum(&bytes[..1_002]));
}
