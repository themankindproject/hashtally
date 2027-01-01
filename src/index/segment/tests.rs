use super::*;
use crate::util::test_util::Rng;

const CODING_PAIRS: [(RefCoding, RefCoding); 4] = [
    (RefCoding::Packed, RefCoding::Packed),
    (RefCoding::Gaps, RefCoding::Gaps),
    (RefCoding::Packed, RefCoding::Gaps),
    (RefCoding::Gaps, RefCoding::Packed),
];
use alloc::vec;

fn p(h: u32, r: u32, t: u32) -> Posting {
    Posting::new(h, r, t)
}

/// Locates `hashes` in a segment through whatever decoder it is given.
struct Lookups<'a, 'b> {
    seg: &'a Segment,
    hashes: &'a [u32],
    batch: usize,
    out: &'b mut Vec<(usize, usize, usize, u64, u8)>,
}

impl crate::codec::simd::Pass for Lookups<'_, '_> {
    type Out = ();

    #[inline(always)]
    fn run<D: Decoder>(self, decoder: D) {
        self.seg
            .locate_each(decoder, self.hashes, self.batch, |i, run| {
                self.out.push((i, run.lo, run.hi, run.at, run.mult));
            });
    }
}

/// A batch of lookups finds what single lookups do, in order, through
/// the scalar decoder (batches of loads) and the one a CPU picks
/// (prefetches `LOOKUP_AHEAD` hashes ahead): hashes the segment holds
/// and hashes it does not, repeats, none at all and fewer or more than
/// a batch, in both codings of the references.
#[test]
fn lookups_agree_across_decoders_and_with_single_ones() {
    use crate::codec::simd::{self, Pass, Scalar};

    let mut rng = Rng(0x00C0_FFEE_1234);
    let mut rows = Vec::new();
    for k in 0..400u32 {
        for r in 0..=k % 5 {
            rows.push(p(k * 7919, r * 3 + k % 11, k % 4));
        }
    }
    for coding in [RefCoding::Packed, RefCoding::Gaps] {
        let seg = Segment::from_postings_coded(rows.clone(), coding);
        let pool: Vec<u32> = (0..900u32)
            .map(|k| {
                if k % 2 == 0 {
                    (k % 400) * 7919
                } else {
                    k * 104_729 + 1
                }
            })
            .collect();
        for n in [0, 1, 2, 31, 32, 33, 34, 64, 65, 200, 900] {
            let hashes: Vec<u32> = (0..n).map(|_| pool[rng.below(900) as usize]).collect();
            let want: Vec<_> = hashes
                .iter()
                .enumerate()
                .filter_map(|(i, &h)| seg.locate(h).map(|r| (i, r.lo, r.hi, r.at, r.mult)))
                .collect();
            for batch in [1, 7, 32, 64] {
                let (mut scalar, mut picked) = (Vec::new(), Vec::new());
                Lookups {
                    seg: &seg,
                    hashes: &hashes,
                    batch,
                    out: &mut scalar,
                }
                .run(Scalar);
                simd::run(Lookups {
                    seg: &seg,
                    hashes: &hashes,
                    batch,
                    out: &mut picked,
                });
                assert_eq!(scalar, want, "{coding:?}, {n} hashes, batch {batch}");
                assert_eq!(picked, want, "{coding:?}, {n} hashes, picked");
            }
        }
    }
}

#[test]
fn empty_segment_has_no_runs() {
    let s = Segment::default();
    assert!(s.is_empty());
    assert_eq!(s.hash_count(), 0);
    assert!(s.run(0).is_none());
    assert!(s.run(5).is_none());
    assert!(s.run(u32::MAX).is_none());
    assert_eq!(s.postings().count(), 0);
    assert!(s.max_reference().is_none());
    let s = Segment::from_postings(Vec::new());
    assert!(s.run(7).is_none());
    assert_eq!(s, Segment::default());
}

#[test]
fn sorts_dedups_and_groups_runs() {
    let s: Segment = vec![
        p(5, 1, 30),
        p(5, 0, 10),
        p(2, 7, 1),
        p(5, 1, 20),
        p(5, 1, 20),
        p(u32::MAX, 3, 0),
        p(0, 3, 9),
    ]
    .into_iter()
    .collect();
    assert_eq!(s.len(), 6);
    assert_eq!(s.hashes(), &[0, 2, 5, u32::MAX]);
    let run = s.run(5).unwrap();
    assert_eq!(run.len(), 3);
    assert!(!run.is_empty());
    assert_eq!(run.iter().len(), 3);
    assert_eq!(
        run.iter().collect::<Vec<_>>(),
        vec![(0, 10), (1, 20), (1, 30)]
    );
    assert_eq!(s.run(0).unwrap().iter().collect::<Vec<_>>(), vec![(3, 9)]);
    assert_eq!(
        s.run(u32::MAX).unwrap().iter().collect::<Vec<_>>(),
        vec![(3, 0)]
    );
    assert!(s.run(1).is_none());
    assert!(s.run(6).is_none());
    assert_eq!(s.max_reference(), Some(7));
    let all: Vec<Posting> = s.postings().collect();
    assert_eq!(
        all,
        vec![
            p(0, 3, 9),
            p(2, 7, 1),
            p(5, 0, 10),
            p(5, 1, 20),
            p(5, 1, 30),
            p(u32::MAX, 3, 0)
        ]
    );
    assert_eq!(s.postings().len(), 6);
    let mut it = s.postings();
    for _ in 0..6 {
        it.next();
    }
    assert!(it.next().is_none());
    assert!(it.next().is_none());
}

#[test]
fn lookup_agrees_with_linear_scan_across_the_hash_space() {
    let rows: Vec<Posting> = (0..5_000u32)
        .map(|i| p(i.wrapping_mul(0x9E37_79B1), i % 13, i))
        .chain([p(0, 1, 1), p(u32::MAX, 2, 2)])
        .collect();
    let s = Segment::from_postings(rows.clone());
    for r in &rows {
        let run = s.run(r.hash).expect("present hash");
        assert!(run.iter().any(|(rr, t)| rr == r.reference && t == r.time));
    }
    for probe in [1u32, 2, 3, 0x8000_0000, u32::MAX - 1] {
        assert_eq!(s.run(probe).is_some(), rows.iter().any(|r| r.hash == probe));
    }
}

#[test]
fn directory_load_switches_at_the_sparse_threshold() {
    // Four slots per key below `SPARSE_KEYS`, and fewer than two from
    // there: a lookup that misses walks to an empty slot, so the load
    // is what decides how far it walks.
    for keys in [0usize, 1, 7, 1_000, SPARSE_KEYS - 1] {
        let slots = slots_for(keys);
        assert_eq!(slots, 4 * keys + 1, "{keys} keys");
        // Three empty slots per key, which ends a miss in under two
        // probes.
        assert_eq!(slots - keys, 3 * keys + 1, "{keys} keys");
    }
    for keys in [SPARSE_KEYS, SPARSE_KEYS + 1, 3 * SPARSE_KEYS + 2] {
        let slots = slots_for(keys);
        assert_eq!(slots, keys + keys / 3 * 2 + 1, "{keys} keys");
        assert!(
            slots < 2 * keys,
            "{keys} keys: fewer than two slots per key"
        );
        assert!(slots > keys, "{keys} keys: a key needs a free slot");
    }
}

#[test]
fn directory_spreads_keys_that_vary_in_few_bits() {
    // Keys below 2^16, keys with a constant top byte, and multiples of
    // 2^16: each set must resolve, miss cleanly, and probe briefly at
    // the sparse load a segment this small gets, and at the dense one
    // every large segment uses.
    let sets: [Vec<u32>; 3] = [
        (0..4_000u32).map(|i| i * 7 % 65_536).collect(),
        (0..3_000u32).map(|i| 0xAB00_0000 | (i * 1_031)).collect(),
        (0..3_000u32).map(|i| i << 16).collect(),
    ];
    for keys in sets {
        let rows: Vec<Posting> = keys
            .iter()
            .enumerate()
            .map(|(i, &h)| p(h, 0, i as u32))
            .collect();
        let mut s = Segment::from_postings(rows.clone());
        let n = s.hash_count();
        assert_eq!(s.table.len(), slots_for(n));
        // The sparse load this size gets, then the dense one of a
        // large segment.
        for slots in [sparse_slots(n), dense_slots(n)] {
            s.retable(slots);
            assert_eq!(s.table.len(), slots);
            let mut probes = 0;
            for r in &rows {
                assert!(s.run(r.hash).is_some());
                assert_eq!(s.range(r.hash).unwrap().1, s.end_by_search(r.hash));
                probes += s.probes(r.hash);
            }
            assert!(
                probes <= rows.len() * 2,
                "{} probes for {} keys in {slots} slots",
                probes,
                rows.len()
            );
            assert!(s.table.len() > s.hash_count());
            for probe in [1u32, 65_537, 1 << 20, 0xAB00_0000 | 1, u32::MAX] {
                assert_eq!(s.run(probe).is_some(), rows.iter().any(|r| r.hash == probe));
            }
        }
    }
    assert!(Segment::default().run(0).is_none());
}

#[test]
fn slot_packs_length_multiplicity_and_start() {
    let s = Slot::new(7, (1 << 40) - 1, u64::from(LONG) - 1, 255, u32::MAX);
    assert_eq!(
        (s.key, s.start(), s.len(), s.mult(), s.refs),
        (7, (1 << 40) - 1, LONG - 1, 255, u32::MAX)
    );
    assert_eq!(Slot::new(1, 0, 1 << 20, 0, 0).len(), LONG);
    assert_eq!(size_of::<Slot>(), 16);
    assert_eq!(size_of::<Short>(), 12);
    let short = Short::of(s);
    assert_eq!((short.key(), short.len()), (7, LONG - 1));
    assert_eq!(short.slot().order(), s.order());
    assert_eq!(Slot::default().len(), 0);
}

#[test]
fn slots_record_the_run_multiplicity() {
    // Hash 1: one posting per reference. Hash 2: reference 5 three
    // times. Hash 3: 300 postings of one reference, past the byte.
    let mut rows = vec![
        p(1, 0, 0),
        p(1, 1, 0),
        p(2, 4, 0),
        p(2, 5, 0),
        p(2, 5, 1),
        p(2, 5, 2),
        p(2, 6, 0),
    ];
    rows.extend((0..300).map(|t| p(3, 9, t)));
    let s = Segment::from_postings(rows);
    assert_eq!(s.range_mult(1).map(|r| r.2), Some(1));
    assert_eq!(s.range_mult(2).map(|r| r.2), Some(3));
    assert_eq!(s.range_mult(3).map(|r| r.2), Some(255));
    assert_eq!(s.range_mult(4), None);
    let m = Segment::merge(&s, &Segment::from_postings(vec![p(2, 5, 3)]), |_| true);
    assert_eq!(m.range_mult(2).map(|r| r.2), Some(4));
}

#[test]
fn overlong_slots_resolve_through_the_sorted_keys() {
    let rows: Vec<Posting> = (0..600u32).map(|i| p(i / 3, i % 3, i)).collect();
    let mut s = Segment::from_postings(rows.clone());
    let expected: Vec<Option<(usize, usize)>> = (0..=200u32).map(|h| s.range(h)).collect();
    for h in 0..200u32 {
        s.mark_long(h);
    }
    for h in 0..=200u32 {
        assert_eq!(s.range(h), expected[h as usize], "hash {h}");
    }
    assert_eq!(s.postings().collect::<Vec<_>>(), rows);
}

#[test]
fn merge_interleaves_dedups_and_filters() {
    let a = Segment::from_postings(vec![p(1, 0, 5), p(3, 0, 1), p(3, 2, 2), p(9, 0, 0)]);
    let b = Segment::from_postings(vec![p(2, 1, 0), p(3, 1, 7), p(3, 2, 2), p(3, 2, 3)]);
    let m = Segment::merge(&a, &b, |_| true);
    let got: Vec<Posting> = m.postings().collect();
    assert_eq!(
        got,
        vec![
            p(1, 0, 5),
            p(2, 1, 0),
            p(3, 0, 1),
            p(3, 1, 7),
            p(3, 2, 2),
            p(3, 2, 3),
            p(9, 0, 0)
        ]
    );
    let m = Segment::merge(&a, &b, |r| r != 2);
    let got: Vec<Posting> = m.postings().collect();
    assert_eq!(
        got,
        vec![p(1, 0, 5), p(2, 1, 0), p(3, 0, 1), p(3, 1, 7), p(9, 0, 0)]
    );
    let m = Segment::merge(&a, &Segment::default(), |_| true);
    assert_eq!(m, a);
    let f = a.filter(|r| r == 2);
    assert_eq!(f.postings().collect::<Vec<_>>(), vec![p(3, 2, 2)]);
    assert!(a.filter(|_| false).is_empty());
    assert_ne!(a, b);
}

/// Merges and filters against the sorted, deduplicated union, over
/// reference layouts that take each path of the run merge (left before
/// right, right before left, interleaved with shared postings) and
/// hash ranges that leave runs on one side only.
#[test]
fn merge_and_filter_agree_with_the_sorted_union() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15u64);
    let mut below = move |n: u32| rng.below(u64::from(n)) as u32;
    let keeps: [fn(u32) -> bool; 4] = [|_| true, |r| r % 3 != 0, |r| r >= 25, |_| false];
    for (left, right) in [(0..20u32, 20..40u32), (20..40, 0..20), (0..30, 10..40)] {
        let mut rows = |hashes: core::ops::Range<u32>, refs: &core::ops::Range<u32>, n| {
            (0..n)
                .map(|_| {
                    p(
                        hashes.start + below(hashes.end - hashes.start),
                        refs.start + below(refs.end - refs.start),
                        below(50),
                    )
                })
                .collect::<Vec<Posting>>()
        };
        let a_rows = rows(0..40, &left, 3_000);
        let b_rows = rows(20..60, &right, 1_500);
        // Every pair of codings: merged into the left one's, so runs of
        // the other are decoded and coded again.
        for (ca, cb) in CODING_PAIRS {
            let a = Segment::from_postings_coded(a_rows.clone(), ca);
            let b = Segment::from_postings_coded(b_rows.clone(), cb);
            for keep in keeps {
                let sorted = |rows: &mut dyn Iterator<Item = Posting>| {
                    let mut v: Vec<Posting> = rows.collect();
                    v.sort_unstable();
                    v.dedup();
                    v
                };
                let kept = |p: &Posting| keep(p.reference);
                let union = sorted(&mut a_rows.iter().chain(&b_rows).copied().filter(kept));
                // A reference only the left side holds: rejecting it (and
                // what `keep` rejects there) leaves the right side with
                // nothing to filter, so it may go without a `keep`.
                let only_left = |r: u32| left.contains(&r) && !right.contains(&r);
                let keep_left = |r: u32| !only_left(r) || (keep(r) && r.is_multiple_of(2));
                let one_sided = sorted(
                    &mut a_rows
                        .iter()
                        .copied()
                        .filter(|p| keep_left(p.reference))
                        .chain(b_rows.iter().copied()),
                );
                let unfiltered = sorted(&mut a_rows.iter().chain(&b_rows).copied());
                for (got, want) in [
                    (Segment::merge(&a, &b, keep), union.clone()),
                    (Segment::merge(&b, &a, keep).to_ref_coding(ca), union),
                    (
                        a.filter(keep),
                        sorted(&mut a_rows.iter().copied().filter(kept)),
                    ),
                    (
                        Segment::merge_all(&[(&a, Some(&keep_left)), (&b, None)], ca),
                        one_sided.clone(),
                    ),
                    (
                        Segment::merge_all(&[(&b, None), (&a, Some(&keep_left))], ca),
                        one_sided,
                    ),
                    (
                        Segment::merge_all::<fn(u32) -> bool>(&[(&a, None), (&b, None)], ca),
                        unfiltered.clone(),
                    ),
                    (
                        Segment::merge_all::<fn(u32) -> bool>(
                            &[
                                (&b, None),
                                (&a, None),
                                (&Segment::default(), None),
                                (&b, None),
                            ],
                            ca,
                        ),
                        unfiltered,
                    ),
                ] {
                    assert_eq!(got.postings().collect::<Vec<_>>(), want);
                    assert_eq!(got.ref_coding(), ca);
                    // The directory agrees with a segment built from rows,
                    // multiplicities included, and so do the bits.
                    let fresh = Segment::from_postings_coded(want, ca);
                    assert_eq!(got, fresh);
                    if ca == RefCoding::Gaps {
                        assert!(got.refs == fresh.refs, "the canonical coding");
                    }
                    for h in 0..60 {
                        assert_eq!(got.range_mult(h), fresh.range_mult(h), "hash {h}");
                    }
                }
            }
        }
    }
}

/// A walk in key order crosses many directory batches and agrees with
/// lookups one key at a time.
#[test]
fn walks_in_key_order_agree_with_lookups() {
    let rows: Vec<Posting> = (0..10_000u32)
        .map(|i| p(i.wrapping_mul(0x9E37_79B1) >> 8, i % 7, i % 5))
        .collect();
    let s = Segment::from_postings(rows);
    assert!(s.hash_count() > 4 * AHEAD);
    let mut source = s.source::<fn(u32) -> bool>(None);
    let mut at = 0;
    for &hash in s.hashes() {
        assert_eq!(source.head(), u64::from(hash));
        let run = source.take();
        assert_eq!((run.lo, run.hi, run.mult), s.range_mult(hash).unwrap());
        assert_eq!(run.lo, at);
        at = run.hi;
    }
    assert_eq!(source.head(), u64::MAX);
    assert_eq!(at, s.len());
    let offsets: Vec<u64> = s.offsets().collect();
    assert_eq!(offsets.len(), s.hash_count() + 1);
    assert!(offsets.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(offsets.last(), Some(&(s.len() as u64)));
    let mut walked = s.postings();
    assert_eq!(walked.len(), s.len());
    for &hash in s.hashes() {
        for (reference, time) in s.run(hash).unwrap().iter() {
            assert_eq!(walked.next(), Some(p(hash, reference, time)));
        }
    }
    assert_eq!(walked.next(), None);
    assert!(alloc::format!("{walked:?}").contains("remaining: 0"));
}

/// A real segment of `SPARSE_KEYS` keys, the smallest that takes the
/// dense load: every key resolves to its run, hashes it does not hold
/// miss, and the directory has the dense size rather than the sparse
/// one a smaller segment gets.
#[test]
fn a_segment_at_the_sparse_threshold_uses_the_dense_directory() {
    // A bijection of `0..SPARSE_KEYS` over the hash space, one posting
    // of reference 0 per key, its ordinal as the time.
    let mut keys: Vec<(u32, u32)> = (0..SPARSE_KEYS as u32)
        .map(|i| (i.wrapping_mul(0x9E37_79B1), i))
        .collect();
    let rows: Vec<Posting> = keys.iter().map(|&(hash, t)| p(hash, 0, t)).collect();
    let s = Segment::from_postings(rows);
    assert_eq!(s.hash_count(), SPARSE_KEYS);
    assert_eq!(s.len(), SPARSE_KEYS);
    // Three keys per five slots, not the four per key a smaller segment
    // gets: the dense directory is the one every large segment has.
    assert_eq!(s.table.len(), dense_slots(SPARSE_KEYS));
    assert!(s.table.len() < sparse_slots(SPARSE_KEYS));
    keys.sort_unstable();
    for (rank, &(hash, t)) in keys.iter().enumerate() {
        let (lo, hi, mult) = s.range_mult(hash).expect("a key the segment holds");
        assert_eq!((lo, hi, mult), (rank, rank + 1, 1), "hash {hash}");
        assert_eq!(s.times().get(rank), t, "time of hash {hash}");
    }
    // Hashes the keys miss. They cover the image of a bijection, so a
    // sorted copy answers the lookups as the directory must.
    let probes = (0..4_096u32).map(|j| j.wrapping_mul(0x85EB_CA6B) | 1);
    for probe in probes.chain([u32::MAX, 0x8000_0001]) {
        assert_eq!(
            s.run(probe).is_some(),
            keys.binary_search_by_key(&probe, |&(hash, _)| hash).is_ok(),
            "hash {probe}"
        );
    }
}

#[test]
fn heap_bytes_counts_every_array_and_finish_trims_capacity() {
    let rows = vec![p(1, 0, 0), p(2, 0, 0)];
    let s = Segment::from_postings(rows.clone());
    // Two keys get a nine-slot directory, the sparse load of a small
    // segment, of 12-byte slots over packed references; the references
    // and the times are all zero, so they pack to no data bytes plus
    // slack.
    assert_eq!(s.bits(), (0, 0));
    assert!(s.heap_bytes() >= 2 * 4 + 8 + 8 + 9 * 12);
    // Coded as gaps, each run codes its one reference in a width field
    // of 5 bits, and the directory's slots are 16 bytes and count from
    // a page start of 8.
    let gaps = Segment::from_postings_coded(rows, RefCoding::Gaps);
    assert_eq!(gaps.bits(), (10, 0));
    assert_eq!(gaps.heap_bytes() - s.heap_bytes(), 9 * 4 + 8 + 2);
    // Ten duplicates of one posting: the hint was 10, the segment holds 1
    // reference, of one bit packed, and a width field and one bit as
    // gaps.
    let s = Segment::from_postings(vec![p(1, 1, 0); 10]);
    assert_eq!(s.len(), 1);
    assert_eq!(s.bits(), (1, 0));
    assert_eq!(s.refs.heap_bytes(), 1 + Packed::SLACK);
    let gaps = Segment::from_postings_coded(vec![p(1, 1, 0); 10], RefCoding::Gaps);
    assert_eq!(gaps.bits(), (6, 0));
    assert_eq!(gaps.refs.heap_bytes(), 1 + Packed::SLACK);
    assert!(alloc::format!("{s:?}").starts_with("Segment { postings: 1"));
}

/// The walk over a stretch of hashes calls back with the postings of
/// those hashes' runs in order, whatever the coding of the references:
/// the stretches of a segment together are the segment.
#[cfg(feature = "mmap")]
#[test]
fn a_walk_over_stretches_of_hashes_gives_the_postings() {
    let mut rng = Rng(0x57_52_45_54_43_48);
    for coding in [RefCoding::Packed, RefCoding::Gaps] {
        let rows: Vec<Posting> = (0..6_000)
            .map(|_| {
                // A few popular hashes with long runs among many with
                // short ones.
                let hash = if rng.below(8) == 0 {
                    rng.below(5)
                } else {
                    rng.below(1_500) * 7
                };
                p(hash as u32, rng.below(300) as u32, rng.below(5_000) as u32)
            })
            .collect();
        let s = Segment::from_postings_coded(rows, coding);
        let n = s.hash_count();
        let all: Vec<Posting> = s.postings().collect();
        let walk = |from: usize, to: usize| {
            let mut seen = Vec::new();
            s.for_each_posting(from..to, |h, r, t| seen.push(p(h, r, t)));
            seen
        };
        assert_eq!(walk(0, n), all, "{coding:?}: the whole segment");
        assert_eq!(walk(0, 0), Vec::<Posting>::new());
        assert_eq!(walk(n, n), Vec::<Posting>::new());
        let cuts = [0, 1, 2, n / 3, n / 3 + 1, n / 2, n - 1, n];
        let mut joined = Vec::new();
        for pair in cuts.windows(2) {
            let stretch = walk(pair[0], pair[1]);
            let hashes = &s.hashes()[pair[0]..pair[1]];
            assert!(
                stretch
                    .iter()
                    .all(|x| hashes.binary_search(&x.hash).is_ok()),
                "{coding:?}: stretch {pair:?} holds only its hashes"
            );
            joined.extend(stretch);
        }
        assert_eq!(joined, all, "{coding:?}: the stretches together");
    }
    let empty = Segment::default();
    empty.for_each_posting(0..0, |_, _, _| panic!("an empty segment has no posting"));
}

#[cfg(feature = "mmap")]
#[test]
#[should_panic(expected = "range end index")]
fn a_walk_past_the_hashes_panics() {
    let s = Segment::from_postings(vec![p(1, 0, 0), p(2, 0, 0)]);
    s.for_each_posting(0..3, |_, _, _| {});
}
