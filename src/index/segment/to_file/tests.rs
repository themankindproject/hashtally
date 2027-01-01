use super::*;
use crate::Posting;

use crate::util::test_util::TempDir;

use crate::util::test_util::Rng;

/// `rows` postings over `hashes` hashes and `refs` references.
fn segment(rng: &mut Rng, rows: usize, hashes: u64, refs: u32, max_time: u64) -> Segment {
    Segment::from_postings(
        (0..rows)
            .map(|_| {
                Posting::new(
                    (rng.below(hashes) as u32).wrapping_mul(2_654_435_761),
                    rng.below(u64::from(refs)) as u32,
                    rng.below(max_time) as u32,
                )
            })
            .collect(),
    )
}

type Keep<'a> = &'a (dyn Fn(u32) -> bool + Sync);

/// What `Segment::merge_all` gives, written by `Segment::write_to`:
/// the bytes every merge to a file must match.
fn expected<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    coding: RefCoding,
) -> (Vec<u8>, Segment) {
    let merged = Segment::merge_all(sides, coding);
    let mut bytes = Vec::new();
    merged.write_to(&mut bytes).expect("writing to memory");
    (bytes, merged)
}

/// Merge to a file, references packed and coded as gaps, and check it
/// against the bytes of the same merge in memory; return the packed
/// merge.
fn check<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    settings: Settings,
    what: &str,
) -> Segment {
    let mut packed = None;
    for coding in [RefCoding::Gaps, RefCoding::Packed] {
        let (want, merged) = expected(sides, coding);
        let scratch = TempDir::new(what);
        let path = scratch.0.join("out.afs");
        let written = merge_to_file(sides, &path, coding, settings).expect("the merge writes");
        let got = std::fs::read(&path).expect("the file it wrote");
        assert_eq!(got, want, "{what}, {coding:?}: bytes");
        let refs = || merged.postings().map(|p| p.reference);
        assert_eq!(
            written.ids,
            refs().min().zip(refs().max()),
            "{what}: the range"
        );
        let back = Segment::read_from(got.as_slice()).expect("a valid snapshot");
        assert_eq!(back, merged, "{what}: the file reads back");
        packed = Some(merged);
    }
    packed.expect("a merge of each coding")
}

/// The settings a test merges with: `threads` threads and pieces of
/// `piece` postings.
fn settings(threads: usize, piece: usize) -> Settings {
    Settings {
        threads,
        piece,
        fail_after: None,
        sync: false,
        sync_every: None,
    }
}

/// [`check`] for sources that really are cut into several pieces.
fn check_cut<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    settings: Settings,
    what: &str,
) -> Segment {
    assert!(
        postings(sides) > settings.piece,
        "{what}: {} postings in pieces of {} is one piece",
        postings(sides),
        settings.piece
    );
    check(sides, settings, what)
}

/// Random sources, one to six of them, some with a `keep`: a keep that
/// drops some references, one that leaves whole runs empty, and one
/// that keeps nothing. Every thread count and piece size gives the
/// bytes `Segment::write_to` writes for the same merge.
#[test]
fn random_sources_agree_with_a_merge_in_memory() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let a = segment(&mut rng, 9_000, 600, 400, 40_000);
    let b = segment(&mut rng, 3_000, 600, 300, 70);
    let c = segment(&mut rng, 1_500, 40, 900, 40_000);
    let one = Segment::from_postings(vec![Posting::new(5, 1, 1)]);
    let empty = Segment::default();
    let keeps: [Keep<'_>; 5] = [
        &|_| true,
        &|r| r % 3 != 0,
        &|r| r >= 290,
        &|r| r < 40,
        &|_| false,
    ];
    let sets: [&[&Segment]; 6] = [
        &[&a],
        &[&a, &b],
        &[&a, &b, &c],
        &[&c, &a],
        &[&one, &empty],
        &[&a, &empty, &b],
    ];
    for set in &sets {
        for keep in &keeps {
            let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                set.iter().map(|&s| (s, Some(keep))).collect();
            // Pieces of 300 postings cut the 13 500 rows into 45 of
            // them, so a piece ends inside a byte at many phases.
            for (threads, piece) in [(1, 300), (3, 700), (4, 2_500), (2, 4_500)] {
                let settings = settings(threads, piece);
                if postings(&sides) > settings.piece {
                    check_cut(&sides, settings, "keep");
                } else {
                    check(&sides, settings, "keep, one piece");
                }
            }
        }
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = set.iter().map(|&s| (s, None)).collect();
        let settings = settings(1, 800);
        if postings(&sides) > settings.piece {
            check_cut(&sides, settings, "no keep");
        } else {
            check(&sides, settings, "no keep, one piece");
        }
    }
}

/// References and times of widths 0, 1, 17 and 32, and runs of one
/// hash whose references interleave, so that pieces end inside bytes at
/// every phase.
#[test]
fn every_width_and_interleaved_runs_agree_with_a_merge_in_memory() {
    // Width 0: one reference of time 0, the result of a single posting
    // of reference 0 at time 0.
    let zero = Segment::from_postings(vec![Posting::new(3, 0, 0)]);
    assert_eq!((zero.max_reference(), zero.time_bits()), (Some(0), 0));
    let one = Segment::from_postings(vec![
        Posting::new(3, 1, 1),
        Posting::new(4, 0, 0),
        Posting::new(5, 1, 0),
    ]);
    assert_eq!((one.max_reference(), one.time_bits()), (Some(1), 1));
    let seventeen = Segment::from_postings(vec![
        Posting::new(7, 70_000, 90_000),
        Posting::new(7, 70_000, 31),
        Posting::new(8, 65_537, 65_536),
    ]);
    assert_eq!(seventeen.time_bits(), 17);
    let full = Segment::from_postings(vec![
        Posting::new(9, u32::MAX, u32::MAX),
        Posting::new(9, u32::MAX - 1, 1),
    ]);
    assert_eq!(
        (full.max_reference(), full.time_bits()),
        (Some(u32::MAX), 32)
    );
    // Runs of one hash that interleave: every reference of each source
    // sits between two of the other's.
    let a = Segment::from_postings(vec![
        Posting::new(1, 0, 0),
        Posting::new(1, 2, 2),
        Posting::new(1, 4, 4),
    ]);
    let b = Segment::from_postings(vec![
        Posting::new(1, 1, 1),
        Posting::new(1, 3, 3),
        Posting::new(1, 5, 5),
    ]);
    let sets: [&[&Segment]; 5] = [
        &[&zero],
        &[&one, &zero],
        &[&seventeen, &one],
        &[&full, &seventeen, &zero],
        &[&a, &b],
    ];
    for set in sets {
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
            set.iter().copied().map(|s| (s, None)).collect();
        for (threads, piece) in [(1, 1), (2, 2), (3, 3)] {
            let merged = check(&sides, settings(threads, piece), "widths");
            assert!(!merged.is_empty() || set.iter().all(|s| s.is_empty()));
        }
        let kept = |_| true;
        let keep: Keep<'_> = &kept;
        let filtered: Vec<(&Segment, Option<&Keep<'_>>)> =
            set.iter().copied().map(|s| (s, Some(&keep))).collect();
        check(&filtered, settings(2, 2), "widths, kept");
    }
}

/// A merge whose result is empty, and one a `keep` empties: the file is
/// the one an empty segment writes, with no reference range.
#[test]
fn an_empty_result_writes_an_empty_segment() {
    let scratch = TempDir::new("empty");
    let nothing: [(&Segment, Option<&Keep<'_>>); 0] = [];
    for (sides, what) in [
        (nothing.as_slice(), "no source"),
        (&[(&Segment::default(), None)][..], "an empty source"),
    ] {
        let path = scratch.0.join("empty.afs");
        let written = merge_to_file(sides, &path, RefCoding::Packed, Settings::default())
            .expect("the merge writes");
        assert_eq!(written.ids, None, "{what}");
        let mut want = Vec::new();
        Segment::default()
            .write_to(&mut want)
            .expect("writing to memory");
        assert_eq!(std::fs::read(&path).expect("the file"), want, "{what}");
        let back = Segment::read_from(want.as_slice()).expect("a valid snapshot");
        assert!(back.is_empty());
    }
    // A keep that rejects every reference empties a segment of its
    // postings, at every piece size.
    let mut rng = Rng(0x4146);
    let source = segment(&mut rng, 2_000, 200, 100, 500);
    let none = |_: u32| false;
    let keep: Keep<'_> = &none;
    let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&source, Some(&keep))];
    for (threads, piece) in [(1, 100), (3, 300), (2, 5_000)] {
        let settings = settings(threads, piece);
        let merged = check(&sides, settings, "everything rejected");
        assert!(merged.is_empty(), "{threads} threads, pieces of {piece}");
    }
}

/// A source mapped from a file rather than owned merges to the same
/// bytes, and the result maps back equal to the merge in memory.
#[cfg(feature = "mmap")]
#[test]
fn a_mapped_source_agrees_with_a_merge_in_memory() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let owned = segment(&mut rng, 12_000, 900, 300, 9_000);
    let other = segment(&mut rng, 4_000, 900, 150, 3_000);
    let scratch = TempDir::new("mapped-source");
    let source = scratch.0.join("source.afs");
    let mut bytes = Vec::new();
    owned.write_to(&mut bytes).expect("writing to memory");
    std::fs::write(&source, &bytes).expect("writing the source file");
    let mapped = Segment::map_from(&source).expect("a valid snapshot");
    assert_eq!(mapped, owned);

    let kept = |r: u32| !r.is_multiple_of(3);
    let keep: Keep<'_> = &kept;
    for (threads, piece) in [(1, 500), (3, 900), (4, 7_000)] {
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
            vec![(&mapped, Some(&keep)), (&other, None)];
        let (want, merged) = expected(&sides, RefCoding::Gaps);
        let path = scratch.0.join("merged-by-pieces.afs");
        let settings = settings(threads, piece);
        merge_to_file(&sides, &path, RefCoding::Gaps, settings).expect("the merge writes");
        assert_eq!(
            std::fs::read(&path).expect("the file it wrote"),
            want,
            "{threads} threads, pieces of {piece}"
        );
        // The result maps back to what the merge in memory is, and its
        // pages are the file's.
        let back = Segment::map_from(&path).expect("a valid snapshot");
        assert_eq!(back, merged, "the file maps back");
        for &hash in merged.hashes() {
            assert_eq!(
                back.range_mult(hash),
                merged.range_mult(hash),
                "the run of {hash}"
            );
        }
    }
    // A source that is itself a file a merge wrote.
    let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&mapped, None)];
    let path = scratch.0.join("twice.afs");
    merge_to_file(&sides, &path, RefCoding::Gaps, settings(2, 300)).expect("the merge writes");
    let once = Segment::map_from(&path).expect("a valid snapshot");
    let again = scratch.0.join("thrice.afs");
    let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&once, None)];
    merge_to_file(&sides, &again, RefCoding::Gaps, settings(3, 400))
        .expect("the second merge writes");
    let (want, _) = expected(&sides, RefCoding::Gaps);
    assert_eq!(std::fs::read(&again).expect("the second file"), want);
}

/// A merge of many small pieces on several threads holds no more than
/// the window plus one piece per thread.
#[test]
fn the_pieces_held_stay_inside_the_window() {
    let mut rng = Rng(0x0DDB_A110_5EED_1234);
    let a = segment(&mut rng, 20_000, 2_000, 500, 5_000);
    let b = segment(&mut rng, 8_000, 2_000, 200, 5_000);
    let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, None), (&b, None)];
    let scratch = TempDir::new("window");
    for threads in [1usize, 2, 4] {
        // Pieces of 32 postings: 875 of them, so threads run well
        // ahead of the file if the merge lets them.
        let written = merge_to_file(
            &sides,
            &scratch.0.join("window.afs"),
            RefCoding::Gaps,
            settings(threads, 32),
        )
        .expect("the merge writes");
        assert!(
            written.held <= WINDOW * threads + threads,
            "{threads} threads held {} pieces",
            written.held
        );
    }
}

/// A path in a directory that does not exist is an error and leaves no
/// file, and a write that fails after the file was created removes it.
#[test]
fn a_failed_merge_removes_its_file() {
    let mut rng = Rng(0x4146_4958_0000_0001);
    let a = segment(&mut rng, 6_000, 800, 200, 3_000);
    let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, None)];
    let scratch = TempDir::new("failed-merge");
    let missing = scratch.0.join("no-such-directory").join("out.afs");
    let err = merge_to_file(&sides, &missing, RefCoding::Gaps, Settings::default())
        .expect_err("no such directory");
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    assert!(
        !missing.exists(),
        "no file in a directory that is not there"
    );

    // A limit below the first byte that reaches a handle: the file is
    // created and then removed.
    // Every handle counts its own bytes, so these limits fail the
    // header, one of the packed arrays, and the keys and offsets
    // written after the pass.
    for limit in [1u64, 64, 1_000, 5_000] {
        let path = scratch.0.join("doomed.afs");
        let settings = Settings {
            threads: 2,
            piece: 500,
            fail_after: Some(limit),
            sync: true,
            sync_every: None,
        };
        let err =
            merge_to_file(&sides, &path, RefCoding::Gaps, settings).expect_err("the write fails");
        assert_eq!(err.kind(), std::io::ErrorKind::Other, "{limit}");
        assert!(!path.exists(), "the file went with the error at {limit}");
    }
    let path = scratch.0.join("fine.afs");
    merge_to_file(&sides, &path, RefCoding::Gaps, Settings::default()).expect("the merge writes");
    assert!(path.exists());
}

/// A piece whose merge panics stops the others, the panic reaches the
/// caller and the file is removed, on every thread count: the threads
/// waiting for room behind the lost piece are woken rather than left
/// to wait for it.
#[test]
fn a_panicking_piece_stops_the_merge() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicUsize, Ordering};
    for threads in [1usize, 2, 4] {
        let (done, outcome) = std::sync::mpsc::channel();
        let scratch = TempDir::new("panicking-piece");
        let path = scratch.0.join("panic.afs");
        let worker_path = path.clone();
        std::thread::spawn(move || {
            let mut rng = Rng(0x5EED_0FA1_1000_0001);
            let a = segment(&mut rng, 20_000, 2_000, 500, 5_000);
            let calls = AtomicUsize::new(0);
            // Fails a few pieces in, with many pieces of 32 postings
            // still to come, so other threads are waiting for room.
            let failing = |_: u32| {
                assert!(
                    calls.fetch_add(1, Ordering::Relaxed) != 2_000,
                    "a keep that fails"
                );
                true
            };
            let keep: Keep<'_> = &failing;
            let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, Some(&keep))];
            let merged = catch_unwind(AssertUnwindSafe(|| {
                merge_to_file(&sides, &worker_path, RefCoding::Gaps, settings(threads, 32))
            }));
            let _ = done.send(merged.is_err());
        });
        let panicked = outcome
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the merge returns instead of waiting forever");
        assert!(panicked, "{threads} threads: the panic reaches the caller");
        assert!(!path.exists(), "{threads} threads: the file is removed");
    }
}

/// A merge that syncs its file as it writes, every few bytes, writes
/// the bytes of one that does not.
#[test]
fn syncing_as_it_writes_changes_no_byte() {
    let mut rng = Rng(0x5EC0_0001);
    let a = segment(&mut rng, 5_000, 900, 40, 1 << 12);
    let b = segment(&mut rng, 3_000, 900, 40, 1 << 20);
    let keep = |r: u32| !r.is_multiple_of(3);
    let keep: Keep<'_> = &keep;
    for every in [1, 64, 4_096] {
        let settings = Settings {
            piece: 512,
            sync_every: Some(every),
            ..Settings::default()
        };
        check(
            &[(&a, None), (&b, Some(&keep))],
            settings,
            &format!("sync every {every}"),
        );
    }
}
