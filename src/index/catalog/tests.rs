use super::*;

fn rows(seed: u32, n: u32) -> Vec<(u32, u32)> {
    (0..n)
        .map(|i| (seed.wrapping_mul(31).wrapping_add(i * 7), i))
        .collect()
}

/// Deltas past their share of the largest segment, or removals past
/// theirs, call for a full compaction, and too many deltas for merging
/// them; each compaction leaves nothing due.
#[test]
fn compaction_due_follows_the_policy() {
    let policy = CompactionPolicy::default();
    assert_eq!(Catalog::new().compaction_due(&policy), None);
    let mut b = Catalog::builder();
    for i in 0..200 {
        b.add(rows(i, 100));
    }
    let mut cat = b.build();
    assert_eq!(cat.compaction_due(&policy), None);
    // 5 % of 20,000 postings is 1,000: ten more references reach it.
    for i in 200..210 {
        cat.add(rows(i, 100));
        assert_eq!(cat.compaction_due(&policy), None, "{i}");
    }
    cat.add(rows(210, 100));
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
    cat.compact();
    assert_eq!(cat.compaction_due(&policy), None);

    // Ten removals stay under 5 % of the 211 ids; the eleventh passes it.
    for id in 0..10 {
        assert!(cat.remove(id));
    }
    assert_eq!(cat.compaction_due(&policy), None);
    assert!(cat.remove(10));
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
    cat.compact();
    assert_eq!(cat.compaction_due(&policy), None);
    // A clean largest segment starts the count again.
    assert!(cat.remove(11));
    assert_eq!(cat.compaction_due(&policy), None);

    // With room for any size of delta but only one of them.
    let policy = CompactionPolicy {
        delta_share: f64::INFINITY,
        deltas: 1,
        ..CompactionPolicy::default()
    };
    let mut i = 300;
    while cat.segment_count() <= 2 {
        assert_eq!(cat.compaction_due(&policy), None);
        cat.add(rows(i, 100));
        i += 1;
    }
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Deltas));
    cat.compact_deltas();
    assert_eq!(cat.compaction_due(&policy), None);
}

/// A snapshot keeps what the catalog knew of its largest segment's
/// removals: read back, it calls for the compactions the catalog would.
#[cfg(feature = "std")]
#[test]
fn a_snapshot_keeps_the_removals_of_its_largest_segment() {
    let policy = CompactionPolicy::default();
    let round_trip = |cat: &Catalog| {
        let mut bytes = Vec::new();
        cat.write_to(&mut bytes).expect("a snapshot");
        Catalog::read_from(bytes.as_slice()).expect("it reads")
    };
    let mut cat = Catalog::new();
    for i in 0..100 {
        cat.add(rows(i, 20));
    }
    cat.compact();
    for id in 10..30 {
        assert!(cat.remove(id));
    }
    cat.compact();
    let mut cat = round_trip(&cat);
    assert_eq!(cat.compaction_due(&policy), None, "nothing to drop");
    for id in 40..45 {
        assert!(cat.remove(id));
        cat = round_trip(&cat);
        assert_eq!(cat.compaction_due(&policy), None, "{id}");
    }
    assert!(cat.remove(45));
    let cat = round_trip(&cat);
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
}

/// A policy of no deltas allows one: a single delta with nothing to
/// drop is what [`Catalog::compact_deltas`] leaves, so a policy that
/// called for that compaction would call for it after every one.
#[test]
fn a_policy_of_no_deltas_allows_one() {
    let policy = CompactionPolicy {
        delta_share: f64::INFINITY,
        deltas: 0,
        ..CompactionPolicy::default()
    };
    let mut b = Catalog::builder();
    for i in 0..200 {
        b.add(rows(i, 100));
    }
    let mut cat = b.build();
    let mut i = 200;
    while cat.segment_count() < 2 {
        cat.add(rows(i, 100));
        i += 1;
    }
    assert_eq!(cat.compaction_due(&policy), None);
    while cat.segment_count() < 3 {
        cat.add(rows(i, 100));
        i += 1;
    }
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Deltas));
    cat.compact_deltas();
    assert_eq!(cat.segment_count(), 2);
    assert_eq!(cat.compaction_due(&policy), None);
}

/// No catalog assigns the id `u32::MAX`, so a segment that holds it is
/// refused before an id space one past it is allocated.
#[test]
#[should_panic(expected = "reference ids exhausted")]
fn a_segment_holding_the_last_id_is_refused() {
    let seg = Segment::from_postings(alloc::vec![Posting::new(1, u32::MAX, 0)]);
    let _ = Catalog::from_segment(seg);
}

/// A merge keeps the range of the references its segment holds, not the
/// union of the ranges it merged: once removed references are compacted
/// away, later removals are weighed against the references left.
#[test]
fn a_merge_keeps_the_range_its_segment_holds() {
    let policy = CompactionPolicy::default();
    let mut cat = Catalog::new();
    for i in 0..100 {
        cat.add(rows(i, 20));
    }
    for id in 0..90 {
        assert!(cat.remove(id));
    }
    cat.compact();
    assert_eq!(cat.stats().segments[0].references, Some((90, 99)));
    assert_eq!(cat.compaction_due(&policy), None);
    // One of the ten references left holds a tenth of the postings.
    assert!(cat.remove(90));
    assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
    cat.compact();
    assert_eq!(cat.stats().segments[0].references, Some((91, 99)));
    assert_eq!(cat.compaction_due(&policy), None);
}

#[test]
fn ids_are_dense_and_never_reused() {
    let mut cat = Catalog::new();
    assert_eq!(cat.add(rows(1, 10)), 0);
    assert_eq!(cat.add(rows(2, 10)), 1);
    assert!(cat.remove(0));
    assert!(!cat.remove(0));
    assert!(!cat.remove(9));
    assert_eq!(cat.add(rows(3, 10)), 2);
    assert_eq!(cat.live_count(), 2);
    assert_eq!(cat.reference_count(), 3);
    assert!(!cat.is_live(0));
    assert!(cat.is_live(1));
    assert!(!cat.is_live(3));
}

#[test]
fn segment_sizes_stay_geometric() {
    let mut cat = Catalog::new();
    for i in 0..200 {
        cat.add(rows(i, 100));
        let sizes: Vec<usize> = cat.segments().map(Segment::len).collect();
        assert!(sizes.windows(2).all(|w| w[1] * 2 < w[0]), "sizes {sizes:?}");
    }
    assert!(cat.segment_count() <= 9, "{} segments", cat.segment_count());
    assert_eq!(cat.posting_count(), 200 * 100);
}

#[test]
fn compaction_drops_dead_postings_and_keeps_live_ones() {
    let mut cat = Catalog::new();
    for i in 0..20 {
        cat.add(rows(i, 50));
    }
    for id in [0, 5, 19] {
        assert!(cat.remove(id));
    }
    let before = cat.posting_count();
    cat.compact_deltas();
    assert!(cat.segment_count() >= 1);
    cat.compact();
    assert_eq!(cat.segment_count(), 1);
    assert_eq!(cat.posting_count(), 17 * 50);
    assert!(cat.posting_count() < before);
    assert!(
        cat.segment(0)
            .unwrap()
            .postings()
            .all(|p| cat.is_live(p.reference))
    );
    // Compacting again is a no-op: the segment is the same allocation.
    // A clone keeps the old segment alive, so a rewrite cannot land on
    // the same address through allocator reuse.
    let keep = cat.clone();
    let before: *const Segment = cat.segment(0).unwrap();
    cat.compact();
    assert!(core::ptr::eq(before, cat.segment(0).unwrap()));
    // A removal makes the next compaction rewrite it once, not forever.
    assert!(cat.remove(7));
    cat.compact();
    assert!(!core::ptr::eq(before, cat.segment(0).unwrap()));
    drop(keep);
    let keep = cat.clone();
    let after: *const Segment = cat.segment(0).unwrap();
    cat.compact();
    assert!(core::ptr::eq(after, cat.segment(0).unwrap()));
    drop(keep);
    for id in 0..20 {
        cat.remove(id);
    }
    cat.compact();
    assert_eq!(cat.segment_count(), 0);
    assert_eq!(cat.live_count(), 0);
}

#[test]
fn compact_deltas_leaves_the_snapshot_alone() {
    // A snapshot far larger than the deltas, so `add` never merges into it.
    let mut b = Catalog::builder();
    for i in 0..400 {
        b.add(rows(i, 50));
    }
    let mut cat = b.build();
    let keep = cat.clone();
    let snapshot: *const Segment = cat.segment(0).unwrap();
    for i in 400..420 {
        cat.add(rows(i, 50));
    }
    cat.remove(401);
    assert!(cat.segment_count() > 2);
    cat.compact_deltas();
    assert_eq!(cat.segment_count(), 2);
    assert!(core::ptr::eq(snapshot, cat.segment(0).unwrap()));
    assert_eq!(cat.segment(1).unwrap().len(), 19 * 50);
    assert!(
        cat.segment(1)
            .unwrap()
            .postings()
            .all(|p| p.reference != 401)
    );
    drop(keep);
}

#[test]
fn clone_shares_segments() {
    let mut cat = Catalog::new();
    cat.add(rows(1, 10));
    let copy = cat.clone();
    assert!(core::ptr::eq(
        cat.segment(0).unwrap(),
        copy.segment(0).unwrap()
    ));
    cat.add(rows(2, 10));
    assert_eq!(copy.segment_count(), 1);
    assert_eq!(copy.reference_count(), 1);
}

#[test]
fn builder_and_incremental_agree_on_ids_and_postings() {
    let mut b = Catalog::builder();
    let mut inc = Catalog::new();
    for i in 0..7 {
        assert_eq!(b.add(rows(i, 30)), inc.add(rows(i, 30)));
    }
    assert_eq!(b.posting_count(), 7 * 30);
    let built = b.build();
    inc.compact();
    assert_eq!(built.segment(0), inc.segment(0));
}

/// The same references through `add_many` and through repeated `add`
/// calls give equal ids, counts and (after compaction, which puts them
/// in one segment either way) equal segments.
#[test]
fn add_many_agrees_with_repeated_add() {
    let references: Vec<Vec<(u32, u32)>> = (0..30u32).map(|i| rows(i, 40 + i % 7)).collect();
    let mut many = Catalog::new();
    let mut one = Catalog::new();
    let range = many.add_many(references.iter().map(|r| r.iter().copied()));
    assert_eq!(range, 0..30);
    for (i, r) in references.iter().enumerate() {
        assert_eq!(one.add(r.iter().copied()), i as u32);
    }
    assert_eq!(many.reference_count(), one.reference_count());
    assert_eq!(many.live_count(), one.live_count());
    assert_eq!(many.posting_count(), one.posting_count());
    many.compact();
    one.compact();
    assert_eq!(many.segment_count(), 1);
    assert_eq!(many.segment(0), one.segment(0));

    let more: Vec<Vec<(u32, u32)>> = (0..5u32).map(|i| rows(100 + i, 30)).collect();
    assert_eq!(
        many.add_many(more.iter().map(|r| r.iter().copied())),
        30..35
    );
    for (i, r) in more.iter().enumerate() {
        assert_eq!(one.add(r.iter().copied()), 30 + i as u32);
    }
    many.compact();
    one.compact();
    assert_eq!(many.segment(0), one.segment(0));
}

/// An empty batch changes nothing and takes no id, but its range still
/// starts at the id the next reference would get; a batch of empty
/// references takes their ids and adds no postings, as repeated `add`
/// calls would.
#[test]
fn add_many_covers_empty_batches_and_empty_references() {
    let mut cat = Catalog::new();
    let nothing: Vec<Vec<(u32, u32)>> = Vec::new();
    assert_eq!(cat.add_many(nothing), 0..0);
    assert_eq!(cat.reference_count(), 0);
    assert_eq!(cat.segment_count(), 0);
    assert_eq!(cat.live_count(), 0);

    assert_eq!(cat.add_many([Vec::new(), rows(1, 5), Vec::new()]), 0..3);
    assert_eq!(cat.reference_count(), 3);
    assert_eq!(cat.live_count(), 3);
    assert!(cat.is_live(0) && cat.is_live(2));
    assert_eq!(cat.posting_count(), 5);
    assert_eq!(cat.segment_count(), 1);
    assert_eq!(cat.segment(0).unwrap().max_reference(), Some(1));

    let before = cat.segment_count();
    assert_eq!(cat.add_many([Vec::new(), Vec::new()]), 3..5);
    assert_eq!(cat.segment_count(), before);
    assert_eq!(cat.reference_count(), 5);

    // An empty batch now starts its range at the next id, 5, and the
    // next `add` still gets that id.
    assert_eq!(cat.add_many(Vec::<Vec<(u32, u32)>>::new()), 5..5);
    assert_eq!(cat.reference_count(), 5);
    assert_eq!(cat.add(rows(2, 3)), 5);
    assert_eq!(cat.add_many(Vec::<Vec<(u32, u32)>>::new()), 6..6);
}

#[test]
fn from_segment_marks_every_id_live() {
    let seg = Segment::from_postings(alloc::vec![Posting::new(1, 4, 0), Posting::new(2, 1, 0)]);
    let mut cat = Catalog::from_segment(seg);
    assert_eq!(cat.reference_count(), 5);
    assert_eq!(cat.live_count(), 5);
    assert!(cat.is_live(2));
    assert_eq!(cat.add(rows(1, 3)), 5);
    let empty = Catalog::from_segment(Segment::default());
    assert_eq!(empty.reference_count(), 0);
    assert_eq!(empty.segment_count(), 0);
}

#[test]
fn empty_references_take_an_id_but_no_segment() {
    let mut cat = Catalog::new();
    assert_eq!(cat.add(Vec::<(u32, u32)>::new()), 0);
    assert_eq!(cat.segment_count(), 0);
    assert_eq!(cat.live_count(), 1);
    assert!(cat.heap_bytes() >= 1);
    let dbg = alloc::format!("{cat:?}");
    assert!(dbg.contains("references: 1"));
}

#[test]
fn compact_deltas_dedups_overlapping_segments() {
    // The public API keeps a reference in one segment; a crafted
    // snapshot need not. Overlapping deltas must compact to one copy
    // of each posting rather than a run with duplicates.
    let big = Segment::from_postings((0..100u32).map(|i| Posting::new(i, 0, i)).collect());
    let d1 = Segment::from_postings(alloc::vec![
        Posting::new(7, 1, 1),
        Posting::new(7, 1, 2),
        Posting::new(9, 2, 5),
    ]);
    let d2 = Segment::from_postings(alloc::vec![
        Posting::new(7, 1, 2),
        Posting::new(9, 2, 5),
        Posting::new(9, 2, 6),
    ]);
    let mut cat = Catalog {
        parts: [big, d1, d2]
            .into_iter()
            .map(|segment| Part::new(segment, (0, 2)))
            .collect(),
        live: alloc::vec![true; 3],
        live_count: 3,
        coding: RefCoding::Packed,
        base_removed: 0,
        deferral: Deferral::default(),
        buffer: Buffer::default(),
    };
    cat.compact_deltas();
    assert_eq!(cat.segment_count(), 2);
    let delta: Vec<Posting> = cat.segment(1).unwrap().postings().collect();
    assert_eq!(
        delta,
        [
            Posting::new(7, 1, 1),
            Posting::new(7, 1, 2),
            Posting::new(9, 2, 5),
            Posting::new(9, 2, 6),
        ]
    );
    assert_eq!(cat.posting_count(), 104);
}

/// A compaction that panics part-way, as one over a damaged catalog
/// loaded without its checks does, leaves the segments where they
/// were instead of a catalog with none.
#[cfg(feature = "std")]
#[test]
fn a_panicking_compaction_leaves_the_segments_in_place() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    // References 0 to 39 in a catalog of ten ids, one of them removed,
    // so the merge filters and reads past the liveness table.
    let rows: Vec<crate::Posting> = (0..40u32).map(|r| crate::Posting::new(1, r, 0)).collect();
    let mut live = alloc::vec![true; 10];
    live[3] = false;
    let mut catalog = Catalog::from_parts(
        alloc::vec![(Segment::from_postings(rows), Some((0, 9)))],
        live,
        RefCoding::Packed,
        Removals::default(),
    );
    let postings = catalog.posting_count();
    for compaction in [Catalog::compact, Catalog::compact_deltas] {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            // `compact_deltas` leaves the first segment alone, so give
            // it a second one to merge.
            catalog.parts.push(catalog.parts[0].clone());
            compaction(&mut catalog);
        }));
        assert!(outcome.is_err(), "the damaged catalog panics");
        assert_eq!(catalog.segment_count(), 2);
        assert_eq!(catalog.posting_count(), 2 * postings);
        catalog.parts.truncate(1);
    }
}

/// Warming reads the references of every segment and reports their
/// bytes, on a catalog of several segments and on an empty one.
#[cfg(feature = "mmap")]
#[test]
fn warming_reads_every_segments_references() {
    assert_eq!(Catalog::new().warm_references(), 0);
    let mut catalog = Catalog::builder();
    for r in 0..50u32 {
        catalog.add((0..40u32).map(|i| (i * 7 + r, i)));
    }
    let mut catalog = catalog.build();
    catalog.add([(3, 1), (4, 2)]);
    assert!(catalog.segment_count() > 1);
    let bytes: usize = catalog.segments().map(|s| s.refs().data().len()).sum();
    assert!(bytes > 0);
    assert_eq!(catalog.warm_references(), bytes);
}
/// `stats` gathers the counters the catalog keeps and the shape of
/// each segment, largest first.
#[test]
fn stats_gather_the_counters_and_each_segment() {
    let empty = Catalog::new().stats();
    assert_eq!(empty.reference_count, 0);
    assert_eq!(empty.posting_count, 0);
    assert_eq!(empty.segments, Vec::<SegmentStats>::new());

    let mut builder = Catalog::builder();
    for r in 0..30u32 {
        builder.add((0..20u32).map(|i| (i * 5 + r, i)));
    }
    let mut catalog = builder.build();
    catalog.set_ref_coding(RefCoding::Gaps);
    catalog.add([(3, 1), (4, 2)]);
    catalog.remove(2);
    let stats = catalog.stats();
    assert_eq!(stats.reference_count, catalog.reference_count());
    assert_eq!(stats.live_count, catalog.live_count());
    assert_eq!(stats.live_count, 30);
    assert_eq!(stats.posting_count, catalog.posting_count());
    assert_eq!(stats.heap_bytes, catalog.heap_bytes());
    assert_eq!(stats.segments.len(), catalog.segment_count());
    for (s, segment) in stats.segments.iter().zip(catalog.segments()) {
        assert_eq!(s.posting_count, segment.len());
        assert_eq!(s.hash_count, segment.hash_count());
        assert_eq!(s.heap_bytes, segment.heap_bytes());
        assert_eq!(s.ref_coding, segment.ref_coding());
    }
    assert_eq!(stats.segments[0].references, Some((0, 29)));
    assert_eq!(stats.segments[1].references, Some((30, 30)));
    assert_eq!(stats.segments[1].ref_coding, RefCoding::Gaps);
}

/// The live postings of `cat`, whatever segments hold them.
fn live_postings(cat: &Catalog) -> alloc::collections::BTreeSet<(u32, u32, u32)> {
    cat.parts
        .iter()
        .flat_map(|part| part.segment.postings())
        .filter(|p| cat.is_live(p.reference))
        .map(|p| (p.hash, p.reference, p.time))
        .collect()
}

/// Adds, removals and merges left pending, then run and installed some
/// changes later, give the catalog that merging inline gives; no change
/// rewrites more postings than the limit, and the segments a pending
/// merge joins stay as they are until it is installed.
#[test]
fn deferred_merges_give_the_catalog_inline_merges_give() {
    let limit = 1_500;
    let mut rng = crate::util::test_util::Rng(0x5EED_CAFE);
    let mut inline = Catalog::new();
    let mut deferred = Catalog::new();
    deferred.set_merge_limit(Some(limit));
    let mut running: Option<DeferredMerge> = None;
    let mut installed = 0;
    for i in 0..600u32 {
        let added = rows(i, 20 + rng.below(80) as u32);
        let before: Vec<Shared<Segment>> = deferred
            .parts
            .iter()
            .map(|p| Shared::clone(&p.segment))
            .collect();
        assert_eq!(inline.add(added.clone()), deferred.add(added));
        for part in &deferred.parts {
            if !before.iter().any(|b| Shared::ptr_eq(b, &part.segment)) {
                assert!(
                    part.segment.len() <= limit,
                    "change {i} merged {} postings",
                    part.segment.len()
                );
            }
        }
        // Beyond a pending merge, what is added gathers into segments of
        // about the limit's size: a few per limit's worth, not one a
        // change.
        let beyond: usize = deferred.parts[deferred.deferral.floor()..]
            .iter()
            .map(|p| p.segment.len())
            .sum();
        let tail = deferred.parts.len() - deferred.deferral.floor();
        assert!(
            tail <= 2 * beyond.div_ceil(limit) + 16,
            "change {i}: {tail} segments hold {beyond} postings beyond the pending merge"
        );
        if let Some(range) = running.as_ref().map(|m| m.ticket.range.clone()) {
            let held = deferred.parts[range.clone()].iter().zip(&before[range]);
            assert!(
                held.into_iter()
                    .all(|(part, was)| Shared::ptr_eq(&part.segment, was)),
                "change {i} merged into a pending merge"
            );
        }
        if rng.below(7) == 0 {
            let id = rng.below(u64::from(i) + 1) as u32;
            assert_eq!(inline.remove(id), deferred.remove(id));
        }
        match running.take() {
            None => running = deferred.take_merge(),
            Some(merge) if rng.below(40) == 0 => {
                assert!(deferred.install_merge(merge.run()), "change {i}");
                installed += 1;
            }
            Some(merge) => running = Some(merge),
        }
        if i % 50 == 0 {
            assert_eq!(
                live_postings(&inline),
                live_postings(&deferred),
                "after {i}"
            );
        }
    }
    if let Some(merge) = running.take() {
        assert!(deferred.install_merge(merge.run()));
    }
    assert!(installed > 5, "{installed} merges installed");
    assert_eq!(live_postings(&inline), live_postings(&deferred));
    assert_eq!(inline.live_count(), deferred.live_count());
    inline.compact();
    deferred.compact();
    let all = |c: &Catalog| c.segment(0).unwrap().postings().collect::<Vec<_>>();
    assert_eq!(all(&inline), all(&deferred));
}

/// One merge is pending at a time, and a compaction makes its result
/// out of date: it is not installed, and the catalog is the compaction's.
#[test]
fn a_compaction_makes_a_taken_merge_out_of_date() {
    let mut cat = Catalog::new();
    cat.set_merge_limit(Some(300));
    let mut i = 0;
    let merge = loop {
        cat.add(rows(i, 50));
        i += 1;
        if let Some(merge) = cat.take_merge() {
            break merge;
        }
    };
    assert!(cat.merge_pending());
    assert!(cat.take_merge().is_none(), "one at a time");
    let before = live_postings(&cat);
    cat.compact();
    assert!(!cat.merge_pending());
    assert!(!cat.install_merge(merge.run()));
    assert_eq!(live_postings(&cat), before);
    assert_eq!(cat.segment_count(), 1);
}

/// A reference removed while a merge runs may keep postings in its
/// result, which is marked so; the next merge over it drops them.
#[test]
fn a_removal_while_a_merge_runs_is_dropped_by_a_later_merge() {
    let mut cat = Catalog::new();
    cat.set_merge_limit(Some(300));
    let mut i = 0;
    let merge = loop {
        cat.add(rows(i, 50));
        i += 1;
        if let Some(merge) = cat.take_merge() {
            break merge;
        }
    };
    let range = merge.ticket.range.clone();
    let id = cat.parts[range.start].ids.0;
    assert!(cat.remove(id));
    let merged = merge.run();
    assert!(
        merged
            .part
            .as_ref()
            .unwrap()
            .segment
            .postings()
            .any(|p| p.reference == id)
    );
    assert!(cat.install_merge(merged));
    assert!(
        cat.parts[range.start].stale,
        "the result may hold a removed reference"
    );
    cat.compact();
    assert!(
        cat.segment(0)
            .unwrap()
            .postings()
            .all(|p| p.reference != id)
    );
}

/// A merge given up is out of date, and the next change may leave
/// another.
#[test]
fn a_cancelled_merge_is_not_installed() {
    let mut cat = Catalog::new();
    cat.set_merge_limit(Some(300));
    let mut i = 0;
    let merge = loop {
        cat.add(rows(i, 50));
        i += 1;
        if let Some(merge) = cat.take_merge() {
            break merge;
        }
    };
    cat.cancel_merge();
    assert!(!cat.install_merge(merge.run()));
    let again = loop {
        cat.add(rows(i, 50));
        i += 1;
        if let Some(merge) = cat.take_merge() {
            break merge;
        }
    };
    assert!(cat.install_merge(again.run()));
}

/// The live postings of every segment and of the write buffer.
fn held(cat: &Catalog) -> alloc::collections::BTreeSet<(u32, u32, u32)> {
    let mut flushed = cat.clone();
    flushed.flush();
    assert_eq!(flushed.buffered_postings(), 0);
    live_postings(&flushed)
}

/// Catalogs with and without a write buffer, changed alike by adds of
/// every size (some past the limit), batches, removals, flushes and
/// compactions: every search finds the same candidates in both, and
/// they hold the same live postings.
#[test]
fn a_buffered_catalog_finds_what_an_unbuffered_one_finds() {
    use crate::{Query, Scratch, SearchOptions};
    let mut rng = crate::util::test_util::Rng(0xB0FF_E401);
    let limit = 2_000;
    let mut plain = Catalog::new();
    let mut buffered = Catalog::new();
    buffered.set_buffer_limit(Some(limit));
    let mut refs: Vec<Vec<(u32, u32)>> = Vec::new();
    let options = SearchOptions::default();
    let (mut s1, mut s2) = (Scratch::new(), Scratch::new());
    let mut searched_with_a_buffer = 0;
    let row = |rng: &mut crate::util::test_util::Rng| (rng.bits(10), rng.below(600) as u32);
    for step in 0..500 {
        match rng.below(20) {
            0..=11 => {
                let n = if rng.below(15) == 0 {
                    limit as u64 + rng.below(800)
                } else {
                    rng.below(300)
                };
                let r: Vec<(u32, u32)> = (0..n).map(|_| row(&mut rng)).collect();
                assert_eq!(
                    plain.add(r.iter().copied()),
                    buffered.add(r.iter().copied())
                );
                refs.push(r);
            }
            12..=13 => {
                let batch: Vec<Vec<(u32, u32)>> = (0..rng.below(6))
                    .map(|_| (0..rng.below(400)).map(|_| row(&mut rng)).collect())
                    .collect();
                let each = || batch.iter().map(|r| r.iter().copied());
                assert_eq!(plain.add_many(each()), buffered.add_many(each()));
                refs.extend(batch);
            }
            14..=16 if !refs.is_empty() => {
                let id = rng.below(refs.len() as u64) as u32;
                assert_eq!(plain.remove(id), buffered.remove(id));
            }
            17 => buffered.flush(),
            18 => buffered.compact_deltas(),
            19 if rng.below(4) == 0 => buffered.compact(),
            _ => {}
        }
        assert_eq!(plain.live_count(), buffered.live_count());
        assert_eq!(plain.reference_count(), buffered.reference_count());
        if step % 4 == 0 && !refs.is_empty() {
            let src = &refs[rng.below(refs.len() as u64) as usize];
            let noise: Vec<(u32, u32)> = (0..20).map(|_| row(&mut rng)).collect();
            let q = Query::from_pairs(
                src.iter().take(80).map(|&(h, t)| (h, t + 7)).chain(noise),
                Some(8),
            );
            let want = plain.search(&q, &options, &mut s1).expect("searches");
            let got = buffered.search(&q, &options, &mut s2).expect("searches");
            assert_eq!(got, want, "step {step}");
            searched_with_a_buffer += usize::from(buffered.buffered_postings() > 0);
        }
    }
    assert!(
        searched_with_a_buffer > 20,
        "{searched_with_a_buffer} searches with a buffer"
    );
    assert_eq!(held(&buffered), held(&plain));
    assert!(buffered.segment_count() <= plain.segment_count() + 1);
}

/// A clone keeps finding what it held when it was made while the
/// catalog it came from adds, removes and flushes, and a clone that
/// adds keeps its additions to itself.
#[test]
fn a_clone_keeps_the_buffer_it_was_made_with() {
    let mut cat = Catalog::new();
    cat.set_buffer_limit(Some(10_000));
    for seed in 0..10 {
        cat.add(rows(seed, 300));
    }
    let frozen = cat.clone();
    let want = held(&frozen);
    assert_eq!(want.len(), 3_000);
    for seed in 10..60 {
        cat.add(rows(seed, 300));
    }
    cat.remove(3);
    assert!(cat.buffered_postings() < 10_000 && cat.segment_count() > 0);
    assert_eq!(held(&frozen), want, "the clone saw nothing of it");
    let mut fork = frozen.clone();
    let id = fork.add(rows(100, 50));
    assert_eq!(id, 10);
    let forked = held(&fork);
    assert_eq!(forked.len(), 3_050);
    assert!(want.is_subset(&forked));
    assert_eq!(held(&frozen), want, "nor of the fork's");
    assert!(!held(&cat).iter().any(|&(_, r, _)| r == 3));
}

/// Lowering the limit below what the buffer holds, or taking it away,
/// flushes it; an addition of the limit or more goes to a segment
/// after the buffer, so the ids keep rising along the parts.
#[test]
fn the_limit_decides_what_is_buffered() {
    let mut cat = Catalog::new();
    cat.set_buffer_limit(Some(1_000));
    cat.add(rows(1, 400));
    cat.add(rows(2, 400));
    assert_eq!((cat.buffered_postings(), cat.segment_count()), (800, 0));
    cat.add(rows(3, 400));
    assert_eq!((cat.buffered_postings(), cat.segment_count()), (400, 1));
    cat.add(rows(4, 1_000));
    assert_eq!(cat.buffered_postings(), 0);
    let ids: Vec<(u32, u32)> = cat.parts.iter().map(|p| p.ids).collect();
    assert!(ids.windows(2).all(|w| w[0].1 < w[1].0), "{ids:?}");
    cat.add(rows(5, 300));
    cat.set_buffer_limit(Some(500));
    assert_eq!(cat.buffered_postings(), 300, "still fits");
    cat.set_buffer_limit(Some(200));
    assert_eq!(cat.buffered_postings(), 0);
    cat.add(rows(6, 100));
    cat.set_buffer_limit(None);
    assert_eq!((cat.buffered_postings(), cat.buffer_limit()), (0, None));
    assert_eq!(cat.posting_count(), 400 * 3 + 1_000 + 300 + 100);
    let stats = cat.stats();
    assert_eq!(stats.posting_count, cat.posting_count());
    assert_eq!(stats.buffered_postings, 0);
}

/// A snapshot holds the buffer as one segment more, without the
/// postings of removed references.
#[cfg(feature = "std")]
#[test]
fn a_snapshot_holds_the_buffer() {
    let mut cat = Catalog::new();
    cat.set_buffer_limit(Some(5_000));
    for seed in 0..30 {
        cat.add(rows(seed, 400));
    }
    cat.remove(29);
    assert!(cat.buffered_postings() > 0);
    let mut bytes = Vec::new();
    cat.write_to(&mut bytes).expect("writes to memory");
    let back = Catalog::read_from(bytes.as_slice()).expect("reads back");
    assert_eq!(back.buffered_postings(), 0);
    assert_eq!(back.segment_count(), cat.segment_count() + 1);
    assert_eq!(live_postings(&back), held(&cat));
    assert_eq!(back.reference_count(), cat.reference_count());
    assert!(!back.is_live(29));
}
