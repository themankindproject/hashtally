use super::*;
use crate::Posting;
use crate::util::test_util::Rng;
use alloc::vec;

fn bin(delta: i64, votes: u32) -> Bin {
    Bin {
        delta,
        votes,
        first_time: 0,
        last_time: 0,
    }
}

#[test]
fn vote_floor_matches_the_documented_values() {
    assert_eq!(vote_floor(0, 16, 0.02), 16);
    assert_eq!(vote_floor(4_200, 16, 0.02), 84);
    assert_eq!(vote_floor(100, 16, 0.02), 16);
    assert_eq!(vote_floor(1_000, 16, 0.02), 20);
    assert_eq!(vote_floor(50, 1, 0.02), 1);
    assert_eq!(vote_floor(51, 1, 0.02), 2);
    assert_eq!(vote_floor(10, 3, 0.0), 3);
    assert_eq!(vote_floor(10, 3, f64::NAN), 3);
    assert_eq!(vote_floor(10, 3, -1.0), 3);
    assert_eq!(vote_floor(10, 0, 1.0), 10);
    assert_eq!(vote_floor(10, 0, 5.0), 50);
    assert_eq!(vote_floor(10, 0, f64::INFINITY), u32::MAX);
    assert_eq!(vote_floor(10, 0, 1e30), u32::MAX);
    assert_eq!(vote_floor(usize::MAX, 0, 1.0), u32::MAX);
    // Every answer is the smallest integer meeting the density.
    for rows in 1..300usize {
        for density in [0.01, 0.02, 0.1, 0.333, 0.5] {
            let v = vote_floor(rows, 0, density);
            assert!(f64::from(v) / rows as f64 >= density);
            assert!(v == 0 || f64::from(v - 1) / (rows as f64) < density);
        }
    }
}

/// The bins of votes given as `(time, query_time)`, from a map.
fn bins_slowly(pairs: &[(u32, u32)]) -> Vec<Bin> {
    let mut bins = alloc::collections::BTreeMap::<i64, Bin>::new();
    for &(t, qt) in pairs {
        let delta = i64::from(t) - i64::from(qt);
        let bin = bins.entry(delta).or_insert(Bin::new(delta, 0, qt, qt));
        bin.votes += 1;
        bin.first_time = bin.first_time.min(qt);
        bin.last_time = bin.last_time.max(qt);
    }
    bins.into_values().collect()
}

/// A vote keeps 32 bits of its Δ and gives all of it back, and the
/// bins come out in the order of their Δ at every time a posting or a
/// query can have: sorted by those 32 bits while no time reaches 2³¹,
/// and by the whole Δ at any time.
#[test]
fn bins_come_out_by_delta_at_every_time() {
    let mut rng = Rng(0x0B17_5EED);
    let edges = [
        0,
        1,
        2,
        (1 << 31) - 1,
        1 << 31,
        (1 << 31) + 1,
        u32::MAX - 1,
        u32::MAX,
    ];
    let mut time = |early: bool| match rng.bits(2) {
        0 if early => (1 << 31) - 1 - rng.bits(3),
        0 => edges[rng.bits(3) as usize],
        1 => rng.bits(if early { 31 } else { 32 }),
        2 => rng.bits(3),
        _ => (1 << 31) - 12 + rng.bits(3),
    };
    let (mut narrow_rounds, mut wide_votes) = (0, 0);
    for round in 0..400 {
        let early = round % 2 == 0;
        let pairs: Vec<(u32, u32)> = (0..round % 60)
            .map(|_| (time(early), time(early)))
            .collect();
        for &(t, qt) in &pairs {
            let delta = i64::from(t) - i64::from(qt);
            assert_eq!(delta_of(vote(t, qt)), delta);
            assert_eq!(vote(t, qt).1, qt);
            wide_votes += usize::from(i32::try_from(delta).is_err());
        }
        let want = bins_slowly(&pairs);
        let mut votes: Vec<Vote> = pairs.iter().map(|&(t, qt)| vote(t, qt)).collect();
        let mut bins = vec![Bin::new(9, 9, 9, 9)];
        bins_of(&mut votes, false, &mut bins);
        assert_eq!(bins, want, "round {round}");
        if pairs.iter().all(|&(t, qt)| t.max(qt) < 1 << 31) {
            votes.reverse();
            bins_of(&mut votes, true, &mut bins);
            assert_eq!(bins, want, "round {round}, narrow");
            narrow_rounds += 1;
        }
    }
    assert!(
        narrow_rounds >= 200 && wide_votes > 100,
        "{narrow_rounds}, {wide_votes}"
    );
}

/// A search bins as exactly with times at 2³¹ and past it, in the
/// catalog, in the query or in both, where a Δ needs 33 bits, as with
/// the small ones a vote is laid out for.
#[test]
fn a_search_bins_exactly_at_every_time() {
    let late = [0, 5, (1 << 31) - 1, 1 << 31, u32::MAX - 5, u32::MAX];
    let early = [0, 5, 9, (1 << 31) - 1];
    let o = SearchOptions {
        fanout: None,
        ..SearchOptions::default()
    };
    for (times, query_times) in [(late, &early[..]), (late, &late[..])].into_iter().chain(
        [(early, &late[..]), (early, &early[..])].map(|(t, q)| ([t[0], t[1], t[2], t[3], 7, 8], q)),
    ) {
        let rows: Vec<Posting> = times.iter().map(|&t| Posting::new(1, 0, t)).collect();
        let cat = Catalog::from_segment(Segment::from_postings(rows));
        let q = Query::from_pairs(query_times.iter().map(|&qt| (1, qt)), None);
        let pairs: Vec<(u32, u32)> = times
            .iter()
            .flat_map(|&t| query_times.iter().map(move |&qt| (t, qt)))
            .collect();
        let mut got = Vec::new();
        cat.search_with(&q, &o, &mut Scratch::new(), |s| {
            got.extend_from_slice(s.bins);
        })
        .unwrap();
        assert_eq!(
            got,
            bins_slowly(&pairs),
            "{times:?} against {query_times:?}"
        );
    }
}

#[test]
fn best_bin_ties_go_to_the_smaller_delta() {
    let o = SearchOptions::default();
    let bins = [bin(-5, 2), bin(0, 3), bin(4, 3), bin(100, 1)];
    let c = Candidate::from_bins(7, 9, &bins, &o).unwrap();
    assert_eq!((c.reference, c.total_votes, c.delta, c.votes), (7, 9, 0, 3));
    // Bins at -5, 4 and 100 lie outside ±2 of 0; below the 10-bin
    // minimum they are counted but not summarised.
    assert_eq!(
        c.noise,
        NoiseStats {
            bins: 3,
            ..NoiseStats::default()
        }
    );
    assert!(Candidate::from_bins(0, 0, &[], &o).is_none());
    // Extreme deltas do not overflow the distance.
    let bins = [bin(i64::MIN, 1), bin(i64::MAX, 1)];
    let c = Candidate::from_bins(0, 2, &bins, &o).unwrap();
    assert_eq!(c.delta, i64::MIN);
    assert_eq!(c.noise.bins, 1);
}

#[test]
fn noise_statistics_above_the_minimum() {
    let o = SearchOptions {
        min_noise_bins: 3,
        offset_tolerance: 0,
        ..SearchOptions::default()
    };
    let bins = [bin(0, 10), bin(1, 1), bin(2, 2), bin(3, 3)];
    let c = Candidate::from_bins(1, 16, &bins, &o).unwrap();
    assert_eq!(c.delta, 0);
    assert_eq!(c.noise.bins, 3);
    assert!((c.noise.mean - 2.0).abs() < 1e-12);
    assert!((c.noise.std_dev - libm::sqrt(2.0 / 3.0)).abs() < 1e-12);
    assert_eq!(c.noise.max, 3);
    let o = SearchOptions {
        min_noise_bins: 0,
        ..o
    };
    let c = Candidate::from_bins(1, 10, &[bin(0, 10)], &o).unwrap();
    assert_eq!(c.noise, NoiseStats::default());
}

#[test]
fn options_default_is_the_documented_one() {
    let o = SearchOptions::default();
    assert_eq!(o.fanout, Some(64));
    assert_eq!(o.min_total_votes, 1);
    assert_eq!(o.min_best_votes, 0);
    assert_eq!(o.offset_tolerance, 2);
    assert_eq!(o.min_noise_bins, 10);
    assert_eq!(o.max_votes, 1 << 26);
    assert_eq!(o.near_bins, None);
    assert!(!o.second_peak);
    assert_eq!(o.top_k, None);
}

/// The scoring extras: the votes within `near_bins` of the best Δ, the
/// best bin included, and the second peak, the bin with the most votes
/// more than the tolerance from the best Δ, ties to the smaller Δ.
/// Nothing else about the candidate changes, and nothing is reported
/// unless asked for.
#[test]
fn the_scoring_extras_come_from_the_bins() {
    let bins = [
        Bin::new(-5, 4, 40, 41),
        Bin::new(-1, 6, 10, 11),
        Bin::new(0, 9, 20, 29),
        Bin::new(1, 7, 12, 13),
        Bin::new(2, 2, 14, 15),
        Bin::new(6, 8, 50, 58),
        Bin::new(7, 8, 51, 57),
        Bin::new(30, 1, 60, 60),
    ];
    let off = SearchOptions::default();
    let plain = Candidate::from_bins(3, 45, &bins, &off).unwrap();
    assert_eq!((plain.near_votes, plain.second_peak), (None, None));
    let with = |near_bins, second_peak, offset_tolerance| SearchOptions {
        offset_tolerance,
        near_bins,
        second_peak,
        ..off
    };
    for (k, want) in [
        (0, 9),
        (1, 22),
        (2, 24),
        (5, 28),
        (6, 36),
        (30, 45),
        (u32::MAX, 45),
    ] {
        let c = Candidate::from_bins(3, 45, &bins, &with(Some(k), false, 2)).unwrap();
        assert_eq!(c.near_votes, Some(want), "near_bins {k}");
        assert_eq!(c.second_peak, None);
        assert_eq!(
            Candidate {
                near_votes: None,
                ..c
            },
            plain
        );
    }
    for (tolerance, want) in [
        (0, Some(bins[5])),
        (2, Some(bins[5])),
        (6, Some(bins[6])),
        (7, Some(bins[7])),
        (30, None),
    ] {
        let c = Candidate::from_bins(3, 45, &bins, &with(None, true, tolerance)).unwrap();
        assert_eq!(c.second_peak, want, "tolerance {tolerance}");
        assert_eq!(c.near_votes, None);
        assert_eq!(
            Candidate {
                second_peak: None,
                ..c
            }
            .near_votes,
            None
        );
    }
    let both = Candidate::from_bins(3, 45, &bins, &with(Some(1), true, 2)).unwrap();
    assert_eq!(
        (both.near_votes, both.second_peak),
        (Some(22), Some(bins[5]))
    );
    assert_eq!(
        Candidate {
            near_votes: None,
            second_peak: None,
            ..both
        },
        plain
    );
    // A lone bin has no second peak and is all of its own window.
    let lone =
        Candidate::from_bins(0, 5, &[Bin::new(9, 5, 1, 2)], &with(Some(0), true, 2)).unwrap();
    assert_eq!((lone.near_votes, lone.second_peak), (Some(5), None));
    // Votes add up without overflowing, and Δs at the ends of `i64` are
    // as far apart as they are.
    let huge = [bin(0, u32::MAX), bin(1, 5)];
    let c = Candidate::from_bins(0, u32::MAX, &huge, &with(Some(1), true, 0)).unwrap();
    assert_eq!(
        (c.near_votes, c.second_peak),
        (Some(u32::MAX), Some(huge[1]))
    );
    let ends = [bin(i64::MIN, 3), bin(i64::MAX, 2)];
    let c = Candidate::from_bins(0, 5, &ends, &with(Some(u32::MAX), true, 2)).unwrap();
    assert_eq!((c.near_votes, c.second_peak), (Some(3), Some(ends[1])));
}

/// Totals through every path of the plain pass: the fixed ring, a
/// fanout past the ring, and no fanout; the saturating path is covered
/// by the overflow tests in `tests/model.rs`.
#[test]
fn totals_agree_across_fanouts_and_paths() {
    let mut rows: Vec<Posting> = (0..150).map(|t| Posting::new(7, 0, t)).collect();
    rows.extend((0..10).map(|t| Posting::new(7, 1, t)));
    let cat = Catalog::from_segment(Segment::from_postings(rows));
    let q = Query::from_pairs((0..3).map(|t| (7, t)), None);
    let mut s = Scratch::new();
    for (fanout, want0, want1) in [
        (Some(3), 9, 9),
        (Some(64), 192, 30),
        (Some(100), 300, 30),
        (None, 450, 30),
    ] {
        let o = SearchOptions {
            fanout,
            ..SearchOptions::default()
        };
        let got = cat.search(&q, &o, &mut s).unwrap();
        let totals: Vec<(u32, u32)> = got.iter().map(|c| (c.reference, c.total_votes)).collect();
        assert_eq!(totals, [(0, want0), (1, want1)], "fanout {fanout:?}");
    }
    // Many query times per hash: the weight is applied once per posting.
    let many = Query::from_pairs((0..1 << 19).map(|t| (7, t)), None);
    let o = SearchOptions {
        fanout: Some(3),
        max_votes: usize::MAX,
        ..SearchOptions::default()
    };
    let got = cat.search(&many, &o, &mut s).unwrap();
    assert_eq!(got[0].total_votes, 3 << 19);
    assert_eq!(got[1].total_votes, 3 << 19);
}

/// A run where no reference reaches the fanout counts every posting on
/// the plain path and agrees with the capped paths.
#[test]
fn plain_path_agrees_with_capped_paths_below_the_fanout() {
    let rows = vec![
        Posting::new(5, 0, 0),
        Posting::new(5, 0, 1),
        Posting::new(5, 1, 0),
        Posting::new(5, 2, 3),
        Posting::new(5, 2, 9),
        Posting::new(6, 0, 0),
        Posting::new(6, 1, 0),
        Posting::new(6, 2, 0),
    ];
    let cat = Catalog::from_segment(Segment::from_postings(rows));
    let q = Query::from_pairs([(5, 0), (5, 1), (5, 2), (5, 3), (6, 0)], None);
    let mut s = Scratch::new();
    for (fanout, want) in [
        (Some(1), [5, 5, 5]),
        (Some(2), [9, 5, 9]),
        (Some(64), [9, 5, 9]),
        (None, [9, 5, 9]),
    ] {
        let o = SearchOptions {
            fanout,
            ..SearchOptions::default()
        };
        let got = cat.search(&q, &o, &mut s).unwrap();
        let totals: Vec<u32> = got.iter().map(|c| c.total_votes).collect();
        assert_eq!(totals, want, "fanout {fanout:?}");
    }
}

#[test]
fn totals_over_many_references() {
    let n = 3 * 8192 + 5;
    let rows: Vec<Posting> = (0..n as u32).map(|r| Posting::new(1, r, r % 7)).collect();
    let cat = Catalog::from_segment(Segment::from_postings(rows));
    let q = Query::from_pairs([(1, 0), (1, 10)], Some(64));
    let o = SearchOptions {
        min_total_votes: 2,
        ..SearchOptions::default()
    };
    let mut s = Scratch::new();
    let got = cat.search(&q, &o, &mut s).unwrap();
    assert_eq!(got.len(), n);
    assert!(
        got.iter()
            .enumerate()
            .all(|(i, c)| c.reference as usize == i && c.total_votes == 2)
    );
}

/// Room for as many groups as a pass finds, when `allow` says yes.
fn open_room<'a>(query: &'a Query, allow: &'a mut dyn FnMut(usize) -> bool) -> Room<'a> {
    Room {
        query,
        allow,
        runs: 0,
        votes: 0,
        most: usize::MAX,
        dropped: 0,
        refused: None,
    }
}

/// The totals and the groups are the same through the scalar decoder
/// and through whatever `simd::run` picks, and the groups are the ones
/// a walk of every run finds: over runs of 1 to 700 postings, with and
/// without repeated references, for one survivor up to all of them.
#[test]
fn passes_agree_across_decoders() {
    use crate::codec::simd::Scalar;

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15u64);
    let mut below = move |n: u64| rng.below(n) as u32;
    let mut rows = Vec::new();
    for hash in 0..48u32 {
        let len = [1, 3, 4, 7, 8, 9, 31, 32, 33, 64, 100, 700][hash as usize % 12];
        let mut reference = below(4);
        for _ in 0..len {
            // Odd hashes repeat some references, a few past the fanouts
            // below.
            let burst = if hash % 2 == 1 && below(4) == 0 {
                1 + below(6)
            } else {
                1
            };
            rows.extend((0..burst).map(|t| Posting::new(hash, reference, t)));
            reference += 1 + below(5);
        }
    }
    let seg = Segment::from_postings(rows);
    let n_refs = seg.max_reference().unwrap() as usize + 1;
    let segments = [seg.reads()];
    // One, two and three times per hash, so the runs counted a vote at a
    // time and those counted with a weight come in every order.
    let query = Query::from_pairs(
        (0..48).flat_map(|h| (0..1 + h % 3 + h / 24).map(move |t| (h, t * 5))),
        None,
    );
    let mut runs = Vec::new();
    locate(core::iter::once(&seg), &query, &mut runs);
    assert_eq!(runs.len(), 48);
    assert!(
        [1, 2, 3, 4]
            .iter()
            .all(|w| runs.iter().any(|r| r.weight == *w))
    );

    for fanout in [Some(64), Some(3), Some(1), None] {
        let (mut scalar, mut picked) = (OwnedTally::new(n_refs), OwnedTally::new(n_refs));
        let pass = |tally| CountPlain {
            segments: &segments,
            fanout,
            runs: &runs,
            counters: Counters::<ScanAll> { tally, marks: () },
        };
        pass(scalar.tally()).run(Scalar);
        simd::run(pass(picked.tally()));
        assert_eq!(
            scalar.totals(),
            picked.totals(),
            "totals, fanout {fanout:?}"
        );

        for step in [1, 2, 7, 50, 400, n_refs] {
            let survivors: Vec<u32> = (0..n_refs as u32).rev().step_by(step).rev().collect();
            let mut bits = vec![0u64; n_refs.div_ceil(64)];
            let mut index = vec![0u32; n_refs];
            for (i, &r) in survivors.iter().enumerate() {
                bits[(r >> 6) as usize] |= 1u64 << (r & 63);
                index[r as usize] = i as u32 + 1;
            }
            let mut want = Vec::new();
            for run in &runs {
                let refs: Vec<u32> = run.refs(&segments).cursor().collect();
                let get = |i: usize| refs[i - run.lo];
                let mut i = run.lo;
                while i < run.hi {
                    let r = get(i);
                    let j = (i..run.hi).find(|&j| get(j) != r).unwrap_or(run.hi);
                    if index[r as usize] != 0 {
                        want.push(Group {
                            segment: 0,
                            hash: run.hash,
                            survivor: index[r as usize] - 1,
                            lo: i,
                            hi: fanout.map_or(j, |f| j.min(i + f)),
                        });
                    }
                    i = j;
                }
            }
            let (mut scalar, mut picked) = (Vec::new(), Vec::new());
            let (mut yes, mut always) = (|_| true, |_| true);
            let mut rooms = [open_room(&query, &mut yes), open_room(&query, &mut always)];
            let [first, second] = &mut rooms;
            let pass = |groups, room| FindGroups {
                segments: &segments,
                fanout,
                runs: &runs,
                survivors: &survivors,
                survivor_bits: &bits,
                index: &index,
                groups,
                room,
            };
            pass(&mut scalar, first).run(Scalar);
            simd::run(pass(&mut picked, second));
            assert_eq!(
                scalar, want,
                "scalar groups, fanout {fanout:?}, step {step}"
            );
            assert_eq!(picked, want, "groups, fanout {fanout:?}, step {step}");
        }
    }
}

#[test]
fn scratch_reports_and_releases_memory() {
    let mut s = Scratch::new();
    assert_eq!(s.heap_bytes(), 0);
    s.fit(100);
    // A counter per reference and a bit per reference.
    assert!(s.heap_bytes() >= 400 + 16);
    assert!(alloc::format!("{s:?}").contains("reference_capacity: 100"));
    s.shrink_to_fit();
    assert_eq!(s.heap_bytes(), 0);
}

/// A scratch that a catalog outgrew has clean counters for every id again,
/// and some to spare; one that is large enough is left alone.
#[test]
fn a_scratch_grows_by_a_quarter_and_stays_clean() {
    let mut s = Scratch::new();
    s.fit(1_000);
    assert_eq!(s.totals.len(), 1_000, "the first time as many as asked");
    s.fit(1_001);
    assert_eq!(s.totals.len(), 1_251);
    for n in [1_002, 1_251, 10] {
        s.fit(n);
        assert_eq!(s.totals.len(), 1_251, "enough for {n}");
    }
    s.fit(5_000);
    assert_eq!((s.totals.len(), s.counts.len()), (6_250, 6_250));
    assert_eq!(s.touched.len(), 6_250usize.div_ceil(SCAN_BLOCK));
    assert_eq!(s.survivor_bits.len(), 6_250usize.div_ceil(64));
    assert!(s.totals.iter().all(|&t| t == 0) && s.counts.iter().all(|&c| c == 0));
}

/// The block filter is an OR, so a block can pass it with no counter at
/// the floor: 16 and 4 OR to 20 while neither reaches it. Nothing comes
/// out, and the counters are still reset.
#[test]
fn block_or_at_the_floor_without_a_survivor() {
    let rows = vec![Posting::new(1, 0, 0), Posting::new(1, 1, 0)];
    let cat = Catalog::from_segment(Segment::from_postings(rows));
    assert_eq!(scan_all(&cat, &[16, 4], 20), Ok(vec![]));
    // The same block with one counter that reaches the floor keeps it.
    assert_eq!(scan_all(&cat, &[20, 4], 20), Ok(vec![(0, 20)]));
}

/// A tally that owns its parts, for the tests that hand one to a pass
/// or a scan.
struct OwnedTally {
    low: Vec<u8>,
    high: Vec<u32>,
    carried: Vec<u32>,
}

impl OwnedTally {
    fn new(n: usize) -> Self {
        Self {
            low: vec![0; n],
            high: vec![0; n],
            carried: Vec::new(),
        }
    }

    /// One holding `totals`, as a pass that added them leaves it.
    fn from_totals(totals: &[u32]) -> Self {
        let mut owned = Self::new(totals.len());
        let mut tally = owned.tally();
        for (r, &v) in totals.iter().enumerate() {
            tally.add_saturating(r as u32, v);
        }
        owned
    }

    fn tally(&mut self) -> Tally<'_> {
        Tally {
            low: &mut self.low,
            high: &mut self.high,
            carried: &mut self.carried,
        }
    }

    fn totals(&mut self) -> Vec<u32> {
        let tally = self.tally();
        (0..tally.low.len() as u32)
            .map(|r| tally.total(r))
            .collect()
    }
}

/// The survivors, with their totals, that a scan of every block takes
/// out of `totals` at `floor`, or its error; the tally is checked to
/// be clean afterwards either way.
fn scan_all(cat: &Catalog, totals: &[u32], floor: u32) -> Result<Vec<(u32, u32)>, SearchError> {
    let mut owned = OwnedTally::from_totals(totals);
    let (mut survivors, mut survivor_totals, mut hits) = (Vec::new(), Vec::new(), Vec::new());
    let taken = cat.take_survivors(
        owned.tally(),
        floor,
        SurvivorScan::new(&mut survivors, &mut survivor_totals, &mut hits),
    );
    assert!(owned.low.iter().all(|&c| c == 0), "low bytes reset");
    assert!(owned.high.iter().all(|&c| c == 0), "high parts reset");
    assert!(owned.carried.is_empty(), "carried list cleared");
    taken.map(|()| survivors.into_iter().zip(survivor_totals).collect())
}

/// Totals past a byte carry into the high part, and the scan reads
/// them whole: at the edges of a byte and of 16 bits, above and below
/// floors under and over 255, among totals a byte holds, with a
/// removed reference and with an overflow, which is the smallest
/// reference's that overflows.
#[test]
fn totals_past_a_byte_are_taken_whole() {
    let n = 4 * SCAN_BLOCK + 5;
    let mut cat = empty_catalog(n);
    let mut totals = vec![0u32; n];
    let set = [
        (0, 255),
        (1, 256),
        (2, 257),
        (3, 511),
        (64, 65_535),
        (65, 65_536),
        (130, 20),
        (131, 300),
        (200, 1_000_000),
    ];
    for (r, t) in set {
        totals[r] = t;
    }
    let want = |floor: u32| -> Vec<(u32, u32)> {
        set.iter()
            .filter(|&&(_, t)| t >= floor)
            .map(|&(r, t)| (r as u32, t))
            .collect()
    };
    for floor in [1, 20, 255, 256, 257, 300, 65_536, 1_000_001] {
        assert_eq!(
            scan_all(&cat, &totals, floor),
            Ok(want(floor)),
            "floor {floor}"
        );
    }
    assert!(cat.remove(131));
    let mut gone = want(20);
    gone.retain(|&(r, _)| r != 131);
    assert_eq!(scan_all(&cat, &totals, 20), Ok(gone));
    totals[66] = u32::MAX;
    totals[200] = u32::MAX - 1;
    totals[201] = u32::MAX;
    assert_eq!(
        scan_all(&cat, &totals, 20),
        Err(SearchError::TotalsOverflow { reference: 66 })
    );
}

/// Adds that carry, one by one and in sums, saturating and not, leave
/// the totals the sums say.
#[test]
fn adds_carry_into_the_high_part() {
    let mut owned = OwnedTally::new(4);
    let mut tally = owned.tally();
    for _ in 0..1_000 {
        tally.add(0, 1);
    }
    tally.add(1, 255);
    tally.add(1, 1);
    tally.add(2, 70_000);
    tally.add(2, 255);
    tally.add_saturating(3, u32::MAX - 10);
    tally.add_saturating(3, 9);
    assert_eq!(owned.totals(), [1_000, 256, 70_255, u32::MAX - 1]);
    assert_eq!(owned.carried, [0, 1, 2, 3], "each listed once, in order");
    owned.tally().add_saturating(3, 1);
    assert_eq!(owned.totals()[3], u32::MAX);
    owned.tally().add_saturating(3, u32::MAX);
    assert_eq!(owned.totals()[3], u32::MAX, "saturates");
}

/// [`Catalog::search`] with the block record forced on or off.
fn candidates(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
    track: bool,
) -> Result<Vec<Candidate>, SearchError> {
    scratch.track = Some(track);
    let found = cat.search(query, options, scratch);
    scratch.track = None;
    found
}

/// Every search of a pair below runs with the block record on and off,
/// so both survivor scans see the same catalog, and the pair agrees on
/// the candidates. Each search runs on the other one's scratch too, so
/// a search after a search must see clean counters.
fn both_paths(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
) -> (Vec<Candidate>, Vec<Candidate>) {
    let mut first = Scratch::new();
    let mut second = Scratch::new();
    let with = |track, scratch: &mut Scratch| {
        candidates(cat, query, options, scratch, track).expect("the search succeeds")
    };
    with(true, &mut first);
    assert_scratch_clean(cat, &first);
    let scanned = with(false, &mut first);
    assert_scratch_clean(cat, &first);
    with(false, &mut second);
    assert_scratch_clean(cat, &second);
    let tracked = with(true, &mut second);
    assert_scratch_clean(cat, &second);
    (tracked, scanned)
}

/// The block record and the full scan agree on `query` through every
/// arm of `count_run!`: the whole run (multiplicity below the fanout),
/// the fixed ring, a fanout past the ring, and no fanout.
fn agree_across_fanouts(cat: &Catalog, query: &Query) {
    for fanout in [Some(64), Some(32), Some(1), None] {
        let o = SearchOptions {
            fanout,
            ..SearchOptions::default()
        };
        let (tracked, scanned) = both_paths(cat, query, &o);
        assert_eq!(tracked, scanned, "fanout {fanout:?}");
    }
}

/// Both errors a search can report, on a catalog whose reference 0 has
/// 70,000 postings of hash 5, each by both survivor scans and each
/// leaving the scratch clean for the search that follows.
fn check_error_paths(cat: &Catalog) {
    // The saturating path, and the totals error it reports: 70,000
    // postings of one hash against 65,000 query times need 4.55
    // billion votes, past what a 32-bit counter holds.
    let wide = Query::from_pairs((0..65_000u32).map(|t| (5, t)), None);
    let o = SearchOptions {
        fanout: None,
        max_votes: usize::MAX,
        ..SearchOptions::default()
    };
    let mut s = Scratch::new();
    for track in [true, false] {
        assert_eq!(
            candidates(cat, &wide, &o, &mut s, track).unwrap_err(),
            SearchError::TotalsOverflow { reference: 0 },
            "overflow, tracking {track}"
        );
        assert_scratch_clean(cat, &s);
    }
    assert_eq!(
        cat.search(&wide, &o, &mut s).unwrap_err(),
        SearchError::TotalsOverflow { reference: 0 },
        "the same scratch still sees clean counters"
    );
    // A best-bin floor does not leave the totals pass out of a search
    // in which a total can overflow, so the error is the same.
    let best = SearchOptions {
        min_total_votes: 2,
        min_best_votes: 2,
        ..o
    };
    s.all_live = Some(true);
    assert_eq!(
        cat.search(&wide, &best, &mut s).unwrap_err(),
        SearchError::TotalsOverflow { reference: 0 },
        "overflow with a best-bin floor"
    );
    s.all_live = None;
    assert_scratch_clean(cat, &s);

    // The other error: hash 5 gives reference 0 64 × 65,000 votes.
    let mut pairs: Vec<(u32, u32)> = (0..65_000u32).map(|t| (5, t)).collect();
    pairs.extend((0..65u32).map(|t| (6, t)));
    let q = Query::from_pairs(pairs, None);
    let tight = SearchOptions {
        fanout: Some(64),
        max_votes: 1_000,
        ..SearchOptions::default()
    };
    for track in [true, false] {
        assert!(
            matches!(
                candidates(cat, &q, &tight, &mut s, track),
                Err(SearchError::TooManyVotes { max: 1_000, .. })
            ),
            "too many votes, tracking {track}"
        );
        assert_scratch_clean(cat, &s);
    }
    let small = Query::from_pairs([(5, 0), (6, 0)], Some(64));
    let got = cat
        .search(&small, &SearchOptions::default(), &mut s)
        .unwrap();
    let (tracked, scanned) = both_paths(cat, &small, &SearchOptions::default());
    assert_eq!(got, tracked);
    assert_eq!(got, scanned);
}

/// The counters and the block marks a search's totals pass writes, as
/// the pass leaves them and before the survivor scan reads them: what
/// [`Catalog::take_touched`] is handed.
fn marked(cat: &Catalog, query: &Query, options: &SearchOptions) -> (Vec<u32>, Vec<u8>) {
    let n = cat.reference_count();
    let blocks = n.div_ceil(SCAN_BLOCK);
    let mut owned = OwnedTally::new(n);
    let mut touched = alloc::vec![0u8; blocks];
    let segments: Vec<Reads<'_>> = cat.segments().map(Segment::reads).collect();
    let mut runs = Vec::new();
    locate(cat.segments(), query, &mut runs);
    totals_pass(
        Counters::<MarkBlocks> {
            tally: owned.tally(),
            marks: &mut touched,
        },
        &segments,
        options.fanout,
        &runs,
    );
    (owned.totals(), touched)
}

/// A catalog of 3,001 references in four segments whose searches mark
/// every block of counters: every reference has a posting of hash 1, so
/// a query of hash 1 touches all of them, and the even ones also have
/// hash 2, so a floor of two keeps them and drops the odd ones. The
/// last block holds 57 counters, so the marks fill five whole words and
/// seven bytes past them, and every byte position of a word carries a
/// mark.
fn many_block_catalog() -> Catalog {
    let mut catalog = Catalog::new();
    let mut next = 0u32;
    // Sizes that do not merge, so four segments stay.
    for batch in [1_800usize, 800, 300, 101] {
        let rows: Vec<Vec<(u32, u32)>> = (0..batch)
            .map(|_| {
                let id = next;
                next += 1;
                let mut rows = vec![(1, id)];
                if id.is_multiple_of(2) {
                    rows.push((2, id));
                }
                // One reference with many postings of one hash, so the
                // fanout caps its contribution and the ring answers
                // the test. It sits in the first batch so the extra
                // postings do not grow the last segment enough to
                // merge the tail.
                if id == 1_799 {
                    rows.extend((0..200u32).map(|t| (7, t)));
                }
                rows
            })
            .collect();
        catalog.add_many(rows);
    }
    assert_eq!(catalog.reference_count(), 3_001);
    assert!(catalog.segment_count() > 2, "several segments");
    // A removed reference at the floor: it has hash 1 and hash 2, two
    // votes, and no longer surfaces.
    assert!(catalog.remove(1_000));
    catalog
}

/// The block record and the full scan agree on [`many_block_catalog`],
/// whose references span many blocks: over survivors, a removed
/// reference at the floor and references touched below it, through every
/// arm of the totals pass and both of the errors it can report.
#[test]
fn both_survivor_scans_agree_across_many_blocks() {
    let catalog = many_block_catalog();
    let n_blocks = catalog.reference_count().div_ceil(SCAN_BLOCK);
    assert_eq!(n_blocks, 47, "five words and seven trailing bytes");
    assert_ne!(n_blocks % size_of::<u64>(), 0, "trailing bytes");

    // A floor of one keeps every live reference and a floor of two the even
    // ones, as in `many_block_catalog`; both are spread over every block.
    let query = Query::from_pairs([(1, 0), (2, 0)], Some(64));
    for floor in [1u32, 2, 3] {
        let o = SearchOptions {
            min_total_votes: floor,
            ..SearchOptions::default()
        };
        // The marks reach every block the counters have, byte positions
        // and trailing bytes alike.
        let (totals, touched) = marked(&catalog, &query, &o);
        assert_eq!(touched, alloc::vec![1u8; n_blocks], "floor {floor}");
        assert_eq!(totals[..2], [2, 1], "floor {floor}");
        let (tracked, scanned) = both_paths(&catalog, &query, &o);
        assert_eq!(tracked, scanned, "floor {floor}");
        let want = match floor {
            1 => 3_000,
            2 => 1_500,
            _ => 0,
        };
        assert_eq!(tracked.len(), want, "floor {floor}");
        assert!(tracked.iter().all(|c| c.reference != 1_000));
        if floor == 2 {
            assert!(tracked.iter().all(|c| c.reference.is_multiple_of(2)));
        }
    }

    agree_across_fanouts(
        &catalog,
        &Query::from_pairs([(1, 0), (2, 0), (7, 0), (7, 5)], None),
    );

    // Both errors, on a catalog of many blocks: reference 0 has 70,000
    // postings of hash 5 and every reference one of hash 6.
    let mut rows: Vec<Posting> = (0..70_000u32).map(|t| Posting::new(5, 0, t)).collect();
    rows.extend((0..70_000u32).map(|r| Posting::new(6, r, 0)));
    let sat = Catalog::from_segment(Segment::from_postings(rows));
    assert!(sat.reference_count().div_ceil(SCAN_BLOCK) > 1_000);
    check_error_paths(&sat);
}

/// A catalog searched with the block record forced on and forced off
/// gives the same candidates, through several segments, a removed
/// reference at the floor, every arm of the totals pass and both of the
/// errors it can report.
#[test]
fn both_survivor_scans_agree() {
    let mut rng = Rng(0x2F6E_2B1D_9C4E_7A31u64);
    let mut below = move |n: u64| rng.below(n);
    // Four segments of growing size, so a search looks in all of them.
    let mut catalog = Catalog::new();
    for n_rows in [40u32, 90, 200, 400] {
        catalog.add((0..n_rows).map(|_| {
            let hash = below(48) as u32;
            (hash, below(3_000) as u32)
        }));
    }
    // A reference with many postings of one hash, so the fanout caps
    // its contribution and the ring answers the test.
    catalog.add((0..200u32).map(|t| (7, t)));
    // A removed reference whose counter still reaches the floor.
    let doomed = catalog.add((0..40u32).map(|t| (11, t)));
    assert!(catalog.remove(doomed));
    assert!(
        catalog.segment_count() > 2,
        "several segments, {}",
        catalog.segment_count()
    );

    let o = SearchOptions::default();
    for qrows in [1usize, 30, 800] {
        let pairs: Vec<(u32, u32)> = (0..qrows)
            .map(|_| (below(48) as u32, below(3_000) as u32))
            .collect();
        let query = Query::from_pairs(pairs, Some(64));
        let (tracked, scanned) = both_paths(&catalog, &query, &o);
        assert_eq!(tracked, scanned, "{qrows} rows");
    }

    agree_across_fanouts(
        &catalog,
        &Query::from_pairs((0..48u32).flat_map(|h| [(h, 0), (h, 5)]), None),
    );

    // Both errors: 70,000 postings of hash 5 for reference 0 and ten
    // for reference 1.
    let mut rows: Vec<Posting> = (0..70_000u32).map(|i| Posting::new(5, 0, i)).collect();
    rows.extend((0..10u32).map(|i| Posting::new(5, 1, i)));
    check_error_paths(&Catalog::from_segment(Segment::from_postings(rows)));
}

/// A random catalog of `refs` references over `hashes` hashes in
/// several `add_many` batches, with some references removed. Every
/// reference has a posting of hash 3, so a query of hash 3 lights up
/// every counter and marks every block.
fn random_catalog(rng: &mut Rng, refs: usize, hashes: u32) -> Catalog {
    let mut catalog = Catalog::new();
    let mut next = 0usize;
    while next < refs {
        // Batches of unrelated sizes, so the segments stay apart.
        let batch = (1 + rng.below(700) as usize).min(refs - next);
        let rows: Vec<Vec<(u32, u32)>> = (0..batch)
            .map(|_| {
                let mut rows: Vec<(u32, u32)> = (0..=rng.below(4))
                    .map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(4_000) as u32))
                    .collect();
                rows.push((3, rng.below(4_000) as u32));
                rows
            })
            .collect();
        catalog.add_many(rows);
        next += batch;
    }
    assert_eq!(catalog.reference_count(), refs);
    assert!(catalog.segment_count() > 1, "several segments");
    for _ in 0..refs / 40 {
        let id = rng.below(refs as u64) as u32;
        let _ = catalog.remove(id);
    }
    catalog
}

/// For a few seeds, a random catalog of a few thousand references in
/// several segments with some removed, searched with random queries and
/// floors: the recorded path and the full scan give identical
/// candidates, and afterwards every counter, mark and survivor bit of
/// the scratch is zero.
#[test]
fn both_survivor_scans_agree_on_random_catalogs() {
    for seed in [0x5EED_0001u64, 0x5EED_0002, 0x5EED_0003] {
        let mut rng = Rng(seed);
        let refs = 2_500 + rng.below(2_000) as usize;
        let hashes = 40 + rng.below(60) as u32;
        let catalog = random_catalog(&mut rng, refs, hashes);
        assert!(refs.div_ceil(SCAN_BLOCK) > 8, "many blocks of counters");
        let mut scratch = Scratch::new();
        for _ in 0..12 {
            let qrows = 1 + rng.below(60) as usize;
            let mut pairs: Vec<(u32, u32)> = (0..qrows)
                .map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(4_000) as u32))
                .collect();
            pairs.push((3, rng.below(4_000) as u32));
            let query = Query::from_pairs(pairs, Some(64));
            let o = SearchOptions {
                min_total_votes: 1 + rng.below(4) as u32,
                fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                ..SearchOptions::default()
            };
            let tracked =
                candidates(&catalog, &query, &o, &mut scratch, true).expect("recorded path");
            assert_scratch_clean(&catalog, &scratch);
            let scanned =
                candidates(&catalog, &query, &o, &mut scratch, false).expect("scanned path");
            assert_scratch_clean(&catalog, &scratch);
            assert_eq!(tracked, scanned, "seed {seed:#x}");
        }
    }
}

/// A catalog of `n` references with no postings, so that a scratch
/// sized for it has exactly `n.div_ceil(SCAN_BLOCK)` blocks of counters
/// and the marks can be set by hand.
fn empty_catalog(n: usize) -> Catalog {
    let mut b = Catalog::builder();
    for _ in 0..n {
        b.add(Vec::<(u32, u32)>::new());
    }
    b.build()
}

/// Set the counters and the marks of a hand-built scan: every block of
/// `marked` holds a survivor at its first counter, one vote below
/// `floor` at its second and zero elsewhere, and its mark is set; every
/// other block holds a counter that would be a survivor if the scan
/// read it. Returns the survivors a scan of the marked blocks must
/// find.
fn mark_blocks(
    totals: &mut [u32],
    touched: &mut [u8],
    marked: &[usize],
    floor: u32,
) -> Vec<(u32, u32)> {
    touched.fill(0);
    for (b, byte) in touched.iter_mut().enumerate() {
        let lo = b * SCAN_BLOCK;
        if marked.contains(&b) {
            *byte = 1;
            totals[lo] = floor + b as u32 % 3;
            totals[lo + 1] = floor - 1;
        } else {
            totals[lo] = floor + 100;
        }
    }
    marked
        .iter()
        .map(|&b| ((b * SCAN_BLOCK) as u32, totals[b * SCAN_BLOCK]))
        .collect()
}

/// [`Catalog::take_touched`] alone: marks set at the first block, the
/// last, each byte position of a word and the trailing bytes after the
/// last whole word name exactly the counters the scan reads and resets;
/// the counters of unmarked blocks are neither read nor reset.
#[test]
fn take_touched_reads_exactly_the_marked_blocks() {
    // 47 blocks of 64 counters: five whole words of marks (blocks 0 to
    // 39) and seven bytes past them (blocks 40 to 46), so both loops of
    // the scan run. The last block is cut to 57 counters.
    let n_blocks = 47usize;
    let n = (n_blocks - 1) * SCAN_BLOCK + 57;
    let mut cat = empty_catalog(n);
    assert_eq!(cat.reference_count(), n);

    let floor = 7u32;
    // Every byte position of word 0, the first bytes of the next words,
    // the last byte of a word, and three of the trailing bytes.
    let marked = [0, 1, 2, 3, 4, 5, 6, 7, 8, 15, 16, 32, 39, 40, 43, 46];
    let mut totals = alloc::vec![0u32; n];
    let mut touched = alloc::vec![0u8; n_blocks];
    let want = mark_blocks(&mut totals, &mut touched, &marked, floor);
    // The survivors with their totals, or the error, of one scan.
    // The totals go in as a tally and come back out of it.
    let take = |cat: &Catalog, totals: &mut [u32], touched: &mut [u8]| {
        let mut owned = OwnedTally::from_totals(totals);
        let (mut survivors, mut survivor_totals, mut hits) = (Vec::new(), Vec::new(), Vec::new());
        let taken = cat.take_touched(
            owned.tally(),
            touched,
            floor,
            SurvivorScan::new(&mut survivors, &mut survivor_totals, &mut hits),
        );
        totals.copy_from_slice(&owned.totals());
        taken.map(|()| {
            survivors
                .into_iter()
                .zip(survivor_totals)
                .collect::<Vec<(u32, u32)>>()
        })
    };
    // Every counter of a marked block is zero again.
    let assert_reset = |totals: &[u32]| {
        for &b in &marked {
            let lo = b * SCAN_BLOCK;
            let hi = (lo + SCAN_BLOCK).min(n);
            assert_eq!(
                totals[lo..hi],
                alloc::vec![0u32; hi - lo],
                "block {b} reset"
            );
        }
    };
    let got = take(&cat, &mut totals, &mut touched).expect("no counter overflows");
    assert_eq!(got, want, "the survivors of the marked blocks, ascending");
    assert_eq!(touched, alloc::vec![0u8; n_blocks], "every mark cleared");
    assert_reset(&totals);
    for b in (0..n_blocks).filter(|b| !marked.contains(b)) {
        assert_eq!(totals[b * SCAN_BLOCK], floor + 100, "block {b} left alone");
    }

    // A removed reference at the floor in a marked block is not a
    // survivor, and its counter is still reset.
    let gone = 8 * SCAN_BLOCK + 1;
    assert!(cat.remove(gone as u32));
    mark_blocks(&mut totals, &mut touched, &marked, floor);
    totals[gone] = floor + 1;
    let got = take(&cat, &mut totals, &mut touched).expect("no counter overflows");
    assert_eq!(got.len(), marked.len());
    assert!(got.iter().all(|&(r, _)| r as usize != gone));
    assert_eq!(totals[gone], 0, "a removed reference's counter is reset");
    assert_eq!(touched, alloc::vec![0u8; n_blocks]);

    // An overflowing counter in a marked block is the error the scan
    // reports, and the marks and counters are still clean afterwards.
    mark_blocks(&mut totals, &mut touched, &marked, floor);
    totals[16 * SCAN_BLOCK + 5] = u32::MAX;
    assert_eq!(
        take(&cat, &mut totals, &mut touched).unwrap_err(),
        SearchError::TotalsOverflow {
            reference: (16 * SCAN_BLOCK + 5) as u32
        }
    );
    assert_eq!(touched, alloc::vec![0u8; n_blocks]);
    assert_reset(&totals);
}

/// The counters, the block marks and the survivor bits of `scratch`
/// are as a fresh scratch leaves them: the search that ran before it
/// left nothing behind. The counters and marks are checked over the ids
/// and blocks the catalog uses.
fn assert_scratch_clean(cat: &Catalog, scratch: &Scratch) {
    let n = cat.reference_count();
    assert_eq!(scratch.totals[..n], alloc::vec![0u32; n]);
    assert_eq!(scratch.counts[..n], alloc::vec![0u8; n]);
    assert!(scratch.carried.is_empty() && scratch.carried_hits.is_empty());
    let blocks = n.div_ceil(SCAN_BLOCK);
    assert_eq!(scratch.touched[..blocks], alloc::vec![0u8; blocks]);
    assert!(scratch.survivor_bits.iter().all(|&b| b == 0));
    assert!(scratch.bin_counts.iter().all(|&c| c == 0));
}

/// A catalog whose references share a few hashes at times close
/// together, so that a query casts several votes into many of their
/// bins: references in several segments, with some removed.
fn dense_catalog(rng: &mut Rng, refs: usize) -> Catalog {
    dense_catalog_coded(rng, refs, crate::RefCoding::Packed)
}

/// [`dense_catalog`] with the references of its segments stored as
/// `coding` says.
fn dense_catalog_coded(rng: &mut Rng, refs: usize, coding: crate::RefCoding) -> Catalog {
    let mut catalog = Catalog::new();
    catalog.set_ref_coding(coding);
    let mut next = 0usize;
    while next < refs {
        let batch = (1 + rng.below(300) as usize).min(refs - next);
        let rows: Vec<Vec<(u32, u32)>> = (0..batch)
            .map(|_| {
                (0..=rng.below(40))
                    .map(|_| (rng.below(12) as u32, rng.below(150) as u32))
                    .collect()
            })
            .collect();
        catalog.add_many(rows);
        next += batch;
    }
    for _ in 0..refs / 30 {
        let _ = catalog.remove(rng.below(refs as u64) as u32);
    }
    catalog
}

/// The best-bin floor leaves out exactly the candidates whose best bin
/// is below it, and changes nothing about the others: on catalogs whose
/// references get several votes in many bins, with the counters as a
/// search sizes them and with two counters, which every bin shares, and
/// with floors past what a one-byte counter holds, on one thread and
/// on several, each with counters of its own. The scratch is clean
/// after every search.
#[test]
fn the_best_bin_floor_leaves_out_exactly_the_weaker_candidates() {
    for seed in [0xB1_0001u64, 0xB1_0002, 0xB1_0003] {
        let mut rng = Rng(seed);
        let refs = 1_000 + rng.below(1_500) as usize;
        let catalog = dense_catalog(&mut rng, refs);
        let mut scratch = Scratch::new();
        let mut kept = 0;
        for _ in 0..20 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some([64, 2][rng.below(2) as usize]));
            let mut o = SearchOptions {
                min_total_votes: 1 + rng.below(6) as u32,
                fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                ..SearchOptions::default()
            };
            let all = catalog.search(&query, &o, &mut scratch).expect("search");
            for floor in [2, 3, 5, 9, 300] {
                let want: Vec<Candidate> =
                    all.iter().filter(|c| c.votes >= floor).copied().collect();
                o.min_best_votes = floor;
                for (pass, counters, threads) in [
                    (None, None, None),
                    (Some(true), None, None),
                    (Some(true), Some(2), None),
                    (Some(true), Some(1 << 4), None),
                    (Some(false), None, None),
                    (Some(true), None, Some(2)),
                    (Some(true), Some(2), Some(3)),
                    (Some(true), Some(1 << 4), Some(7)),
                ] {
                    for all_live in [None, Some(true), Some(false)] {
                        scratch.bin_pass = pass;
                        scratch.bin_counters = counters;
                        scratch.bin_threads = threads;
                        scratch.all_live = all_live;
                        let got = catalog.search(&query, &o, &mut scratch).expect("search");
                        scratch.bin_pass = None;
                        scratch.bin_counters = None;
                        scratch.bin_threads = None;
                        scratch.all_live = None;
                        assert_scratch_clean(&catalog, &scratch);
                        assert_eq!(
                            got, want,
                            "seed {seed:#x} floor {floor} pass {pass:?} counters {counters:?} threads {threads:?} all live {all_live:?}"
                        );
                    }
                }
                kept += want.len();
                o.min_best_votes = 0;
            }
        }
        assert!(kept > 0, "some candidates reach a floor");
    }
}

/// What a search hands out: each survivor's reference, total and bins.
#[cfg(feature = "std")]
fn handed_out(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
) -> Result<Vec<(u32, u32, Vec<Bin>)>, SearchError> {
    let mut out = Vec::new();
    cat.search_with(query, options, scratch, |s| {
        out.push((s.reference, s.total_votes, s.bins.to_vec()));
    })?;
    Ok(out)
}

fn asked_for(scratch: &Scratch) -> usize {
    scratch.runs.capacity() * size_of::<RunLoc>()
        + scratch.groups.capacity() * size_of::<Group>()
        + scratch.votes.len() * size_of::<Vote>()
}

/// A search asks for every byte its runs, groups and votes come to hold
/// before they hold it, and finds what it finds unasked. Refused at any
/// of its questions it holds no more than it was let, and leaves the
/// scratch clean for a search that finds the same again: with the totals
/// pass and without it, over references packed and coded as gaps, and
/// keeping every candidate or the best few.
#[test]
fn a_search_asks_before_it_takes_memory_and_can_be_refused() {
    use crate::RefCoding;
    let (mut asked_most, mut refusals) = (0, 0);
    for (seed, coding) in [
        (0xC1_0001u64, RefCoding::Packed),
        (0xC1_0002, RefCoding::Gaps),
    ] {
        let mut rng = Rng(seed);
        let refs = 1_000 + rng.below(1_000) as usize;
        let catalog = dense_catalog_coded(&mut rng, refs, coding);
        for round in 0..12 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let options = SearchOptions {
                min_total_votes: 2,
                min_best_votes: [0, 2, 5][rng.below(3) as usize],
                fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                top_k: [None, Some(3)][rng.below(2) as usize],
                ..SearchOptions::default()
            };
            let fresh = || {
                let mut scratch = Scratch::new();
                scratch.all_live = Some(round % 2 == 0);
                scratch
            };
            let context = alloc::format!("{coding:?} round {round}, {options:?}");
            let want = catalog
                .search(&query, &options, &mut fresh())
                .expect("a search");

            let mut scratch = fresh();
            let mut asked = Vec::new();
            let got = catalog.search_within(&query, &options, &mut scratch, |bytes| {
                asked.push(bytes);
                true
            });
            assert_eq!(got.as_ref(), Ok(&want), "{context}");
            assert!(asked.is_sorted(), "{context}: {asked:?}");
            assert!(!asked.is_empty() || want.is_empty(), "{context}");
            if let Some(&last) = asked.last() {
                let held = asked_for(&scratch);
                assert!(held <= last, "{context}: {held} held, {asked:?}");
            }
            asked_most = asked_most.max(asked.len());

            for refused in 0..asked.len() {
                let mut scratch = fresh();
                let mut n = 0;
                let got = catalog.search_within(&query, &options, &mut scratch, |_| {
                    n += 1;
                    n <= refused
                });
                assert_eq!(
                    got,
                    Err(SearchError::Refused {
                        bytes: asked[refused]
                    }),
                    "{context}: question {refused}"
                );
                let let_ = if refused == 0 {
                    scratch.runs.capacity() * size_of::<RunLoc>()
                } else {
                    asked[refused - 1]
                };
                assert!(asked_for(&scratch) <= let_, "{context}: question {refused}");
                assert_scratch_clean(&catalog, &scratch);
                let again = catalog.search(&query, &options, &mut scratch);
                assert_eq!(again.as_ref(), Ok(&want), "{context}: after a refusal");
                refusals += 1;
            }
        }
    }
    assert!(
        asked_most > 2 && refusals > 0,
        "{asked_most} questions, {refusals} refusals"
    );
}

/// `max_votes` bounds the groups of a search that left its totals pass
/// out, whose votes are counted from them: it holds the groups of
/// `max_votes` votes and of one run at most, however many the survivors
/// have, and its error still says how many votes they would scatter.
#[test]
fn max_votes_bounds_the_groups_of_a_search_without_the_totals_pass() {
    let mut rng = Rng(0xC2_0001);
    let catalog = dense_catalog(&mut rng, 2_000);
    let query = Query::from_pairs((0..14).map(|hash| (hash, hash)), None);
    let mut options = SearchOptions {
        min_total_votes: 2,
        min_best_votes: 2,
        fanout: None,
        ..SearchOptions::default()
    };
    let mut scratch = Scratch::new();
    scratch.all_live = Some(true);
    catalog
        .search(&query, &options, &mut scratch)
        .expect("a search");
    let all = scratch.groups.len();
    options.max_votes = 0;
    let Err(SearchError::TooManyVotes { votes, .. }) =
        catalog.search(&query, &options, &mut scratch)
    else {
        panic!("no votes are allowed");
    };
    for max in [10, 500] {
        options.max_votes = max;
        let mut scratch = Scratch::new();
        scratch.all_live = Some(true);
        assert_eq!(
            catalog.search(&query, &options, &mut scratch),
            Err(SearchError::TooManyVotes { votes, max })
        );
        assert_scratch_clean(&catalog, &scratch);
        let run = scratch.runs.iter().map(|run| run.hi - run.lo).max();
        let most = max + run.expect("a run");
        assert!(all > 2 * most, "{all} groups are not many beside {most}");
        let held = scratch.groups.capacity();
        assert!(held <= most, "{held} groups held, {most} allowed");
    }
}

/// A search that leaves its totals pass out and takes every live
/// reference as a survivor hands out the survivors, totals and bins the
/// search with the pass does: over references packed and coded as gaps
/// in several segments, removed references, fanouts that cut runs,
/// query hashes at several times, total floors at and below the best-bin
/// floor, best-bin floors past what a one-byte counter holds, and one
/// thread or several. Whether `max_votes` refuses it, and with what
/// error, is the same on every thread count, and the scratch is clean
/// after every search.
#[cfg(feature = "std")]
#[test]
fn leaving_out_the_totals_pass_finds_the_same() {
    use crate::RefCoding;
    let (mut found, mut refused) = (0, 0);
    for (seed, coding) in [
        (0xA1_0001u64, RefCoding::Packed),
        (0xA1_0002, RefCoding::Gaps),
        (0xA1_0003, RefCoding::Packed),
    ] {
        let mut rng = Rng(seed);
        let refs = 1_000 + rng.below(1_500) as usize;
        let catalog = dense_catalog_coded(&mut rng, refs, coding);
        assert!(
            catalog.live_count() < catalog.reference_count(),
            "some removed"
        );
        let mut scratch = Scratch::new();
        let mut runs = Vec::new();
        for _ in 0..12 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some([64, 2][rng.below(2) as usize]));
            locate(catalog.segments(), &query, &mut runs);
            for floor in [2u32, 5, 9, 300] {
                let mut o = SearchOptions {
                    min_total_votes: 1 + rng.below(u64::from(floor)) as u32,
                    min_best_votes: floor,
                    fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                    ..SearchOptions::default()
                };
                assert!(may_take_all_live(&o, &runs), "seed {seed:#x} floor {floor}");
                scratch.all_live = Some(false);
                let want = handed_out(&catalog, &query, &o, &mut scratch).expect("with the pass");
                found += want.len();
                scratch.all_live = Some(true);
                for threads in [1, 2, 7] {
                    o.threads = threads;
                    let got = handed_out(&catalog, &query, &o, &mut scratch).expect("without it");
                    assert_scratch_clean(&catalog, &scratch);
                    assert_eq!(got, want, "seed {seed:#x} floor {floor} threads {threads}");
                }
                // The votes of the survivors binned, which a bound of
                // none reports, refuse the search one under them and
                // let it through at them, on every thread count.
                o.max_votes = 0;
                o.threads = 1;
                if let Err(SearchError::TooManyVotes { votes, .. }) =
                    handed_out(&catalog, &query, &o, &mut scratch)
                {
                    let bound = votes as usize;
                    for threads in [1, 2, 3, 7] {
                        o.threads = threads;
                        o.max_votes = bound - 1;
                        assert_eq!(
                            handed_out(&catalog, &query, &o, &mut scratch),
                            Err(SearchError::TooManyVotes {
                                votes,
                                max: bound - 1
                            }),
                            "seed {seed:#x} floor {floor} threads {threads}: under the bound"
                        );
                        assert_scratch_clean(&catalog, &scratch);
                        o.max_votes = bound;
                        assert_eq!(
                            handed_out(&catalog, &query, &o, &mut scratch).as_ref(),
                            Ok(&want),
                            "seed {seed:#x} floor {floor} threads {threads}: at the bound"
                        );
                    }
                    refused += 1;
                }
                scratch.all_live = None;
            }
        }
    }
    assert!(found > 0 && refused > 0, "found {found}, refused {refused}");
}

/// A search chooses to leave its totals pass out only with a best-bin
/// floor at or above its total floor and its runs holding
/// [`ALL_LIVE_POSTINGS`] postings or more per live reference. (A search
/// in which a total could overflow keeps it: [`check_error_paths`].)
#[test]
fn a_search_leaves_the_totals_pass_out_only_where_it_may() {
    let mut catalog = Catalog::new();
    // Every reference has hash 7 at ten times, and hash 8 at one.
    for r in 0..100u32 {
        let mut rows: Vec<(u32, u32)> = (0..10).map(|t| (7, t * 3 + r % 5)).collect();
        rows.push((8, r));
        catalog.add(rows);
    }
    let mut runs = Vec::new();
    let loose = SearchOptions {
        min_total_votes: 16,
        min_best_votes: 16,
        ..SearchOptions::default()
    };
    // 1,000 postings over 100 references: 10 per reference, too few.
    locate(
        catalog.segments(),
        &Query::from_pairs([(7, 0)], None),
        &mut runs,
    );
    assert!(!catalog.all_live(&loose, &runs));
    // 1,100: 11, still too few; with 9 removed, 1,100 over 91 live
    // references is 12 or more.
    locate(
        catalog.segments(),
        &Query::from_pairs([(7, 0), (8, 0)], None),
        &mut runs,
    );
    assert!(!catalog.all_live(&loose, &runs));
    for r in 0..9 {
        assert!(catalog.remove(r));
    }
    assert!(catalog.all_live(&loose, &runs), "1,100 postings, 91 live");
    let strict = SearchOptions {
        min_best_votes: 0,
        ..loose
    };
    assert!(!catalog.all_live(&strict, &runs), "no best-bin floor");
    let above = SearchOptions {
        min_total_votes: 17,
        ..loose
    };
    assert!(!catalog.all_live(&above, &runs), "a total floor above it");
}

/// The survivors a best-bin pass leaves in `scratch`, before their bins
/// are looked at: what the pass flagged, after the totals pass.
#[cfg(feature = "std")]
fn flagged(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
) -> Vec<u32> {
    flagged_among(cat, query, options, scratch, cat.reference_count()).1
}

/// [`flagged`], telling the pass the catalog has `references`
/// references; also the survivors of the totals pass.
#[cfg(feature = "std")]
fn flagged_among(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
    references: usize,
) -> (usize, Vec<u32>) {
    locate(cat.segments(), query, &mut scratch.runs);
    let segments: Vec<Reads<'_>> = cat.segments().map(Segment::reads).collect();
    scratch.fit(cat.reference_count());
    cat.count_phase(&segments, options, scratch)
        .expect("the totals pass");
    let before = scratch.survivors.len();
    best_bin_filter(&segments, query, options, scratch, references);
    (before, scratch.survivors.clone())
}

/// Where every reference of the catalog survives the totals pass, the
/// best-bin pass leaves out its look at the survivor bits, and flags
/// exactly the survivors the pass with it flags, on any threads and
/// counters, over references packed and coded as gaps.
#[cfg(feature = "std")]
#[test]
fn a_pass_where_every_reference_survives_flags_what_the_bits_would() {
    use crate::RefCoding;
    for (seed, coding) in [
        (0xB1_0401u64, RefCoding::Packed),
        (0xB1_0402, RefCoding::Gaps),
    ] {
        let mut rng = Rng(seed);
        // As `dense_catalog_coded` makes them, but with none removed.
        let mut catalog = Catalog::new();
        catalog.set_ref_coding(coding);
        for _ in 0..3 {
            let rows: Vec<Vec<(u32, u32)>> = (0..300)
                .map(|_| {
                    (0..=rng.below(40))
                        .map(|_| (rng.below(12) as u32, rng.below(150) as u32))
                        .collect()
                })
                .collect();
            catalog.add_many(rows);
        }
        let n = catalog.reference_count();
        let mut scratch = Scratch::new();
        let mut every = 0;
        for _ in 0..6 {
            // Every hash the catalog holds, at many times: every
            // reference gets votes.
            let pairs: Vec<(u32, u32)> = (0..14u32)
                .flat_map(|h| (0..4).map(move |k| (h, k * 37)))
                .chain((0..=rng.below(60)).map(|_| (rng.below(14) as u32, rng.below(150) as u32)))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let o = SearchOptions {
                min_total_votes: 1,
                min_best_votes: [3u32, 6, 40][rng.below(3) as usize],
                fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                ..SearchOptions::default()
            };
            scratch.bin_pass = Some(true);
            for counters in [2, 1 << 4, 1 << 12] {
                scratch.bin_counters = Some(counters);
                for threads in [1, 3] {
                    scratch.bin_threads = Some(threads);
                    let (before, fast) = flagged_among(&catalog, &query, &o, &mut scratch, n);
                    assert_scratch_clean(&catalog, &scratch);
                    // One more reference than the catalog has: never
                    // every one, so the pass reads the bits.
                    let (_, bits) = flagged_among(&catalog, &query, &o, &mut scratch, n + 1);
                    assert_scratch_clean(&catalog, &scratch);
                    assert_eq!(
                        fast, bits,
                        "{coding:?} seed {seed:#x}, {counters} counters, {threads} threads"
                    );
                    every += usize::from(before == n);
                }
            }
            scratch.bin_pass = None;
            scratch.bin_counters = None;
            scratch.bin_threads = None;
        }
        assert!(every > 0, "{coding:?}: no pass had every reference survive");
    }
}

/// The pass on several threads flags every survivor that has a bin at
/// the floor, as the pass on one thread does, over references packed
/// and coded as gaps, with counters shared by every bin and by some
/// (floors that a counter cannot reach included), and the candidates
/// that come out are the same: a thread keeps to its own counters,
/// which are all zero again at the end.
#[cfg(feature = "std")]
#[test]
fn the_best_bin_pass_flags_every_survivor_with_a_bin_at_the_floor_on_any_threads() {
    use crate::RefCoding;
    for (seed, coding) in [
        (0xB1_0201u64, RefCoding::Packed),
        (0xB1_0202, RefCoding::Gaps),
    ] {
        let mut rng = Rng(seed);
        let refs = 1_200 + rng.below(500) as usize;
        let catalog = dense_catalog_coded(&mut rng, refs, coding);
        let mut scratch = Scratch::new();
        let mut checked = 0;
        for _ in 0..4 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let mut o = SearchOptions {
                min_total_votes: 2,
                fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                ..SearchOptions::default()
            };
            let all = catalog.search(&query, &o, &mut scratch).expect("search");
            for floor in [3u32, 9, 300] {
                o.min_best_votes = floor;
                let want: Vec<Candidate> =
                    all.iter().filter(|c| c.votes >= floor).copied().collect();
                scratch.bin_pass = Some(true);
                for counters in [2, 1 << 4, 1 << 12] {
                    scratch.bin_counters = Some(counters);
                    for threads in [1, 2, 3, 8] {
                        scratch.bin_threads = Some(threads);
                        let got = flagged(&catalog, &query, &o, &mut scratch);
                        assert_scratch_clean(&catalog, &scratch);
                        let context = format!(
                            "{coding:?} seed {seed:#x} floor {floor}, {counters} counters, {threads} threads"
                        );
                        assert!(
                            want.iter().all(|c| got.binary_search(&c.reference).is_ok()),
                            "{context}: a survivor with a bin at the floor is not flagged"
                        );
                        checked += got.len();
                        if counters == 1 << 4 {
                            let found = catalog.search(&query, &o, &mut scratch).expect("search");
                            assert_eq!(found, want, "{context}");
                        }
                    }
                }
                scratch.bin_pass = None;
                scratch.bin_counters = None;
                scratch.bin_threads = None;
            }
        }
        assert!(checked > 0, "some survivors are flagged");
    }
}

/// Where no two bins that matter share a counter, the pass flags
/// exactly the survivors with a bin at the floor, so the threads find
/// exactly the survivors one thread finds: a catalog of references of
/// noise, a few of which hold part of the query shifted by a time of
/// their own, searched with a million counters for each thread.
#[cfg(feature = "std")]
#[test]
fn threads_flag_exactly_the_survivors_one_thread_flags_where_no_counters_are_shared() {
    use crate::RefCoding;
    for coding in [RefCoding::Packed, RefCoding::Gaps] {
        let mut rng = Rng(0xB1_0300);
        let query_rows: Vec<(u32, u32)> = (0..100u32)
            .map(|i| (rng.below(4_000) as u32, i * 7))
            .collect();
        let mut catalog = Catalog::new();
        catalog.set_ref_coding(coding);
        let mut copies = Vec::new();
        for r in 0..800u32 {
            let mut rows: Vec<(u32, u32)> = (0..60)
                .map(|_| (rng.below(4_000) as u32, rng.below(3_000) as u32))
                .collect();
            if r % 13 == 5 {
                let shift = 100 + rng.below(2_000) as u32;
                let kept = 40 + rng.below(60) as usize;
                rows.extend(query_rows[..kept].iter().map(|&(h, t)| (h, t + shift)));
                copies.push(r);
            }
            catalog.add(rows);
        }
        let query = Query::from_pairs(query_rows.iter().copied(), Some(64));
        let mut o = SearchOptions {
            min_total_votes: 2,
            min_best_votes: 9,
            ..SearchOptions::default()
        };
        let mut scratch = Scratch::new();
        scratch.bin_pass = Some(true);
        scratch.bin_counters = Some(1 << 12);
        for threads in [1, 2, 3, 5, 8] {
            scratch.bin_threads = Some(threads);
            assert_eq!(
                flagged(&catalog, &query, &o, &mut scratch),
                copies,
                "{coding:?}, {threads} threads"
            );
            assert_scratch_clean(&catalog, &scratch);
        }
        // The same candidates come out of a search on several threads
        // as out of one, and they are the copies.
        scratch.bin_pass = None;
        scratch.bin_counters = None;
        scratch.bin_threads = None;
        let one = catalog
            .search(&query, &o, &mut scratch)
            .expect("one thread");
        let refs: Vec<u32> = one.iter().map(|c| c.reference).collect();
        assert_eq!(refs, copies, "{coding:?}");
        o.threads = 4;
        assert_eq!(
            catalog
                .search(&query, &o, &mut scratch)
                .expect("four threads"),
            one,
            "{coding:?}"
        );
    }
}

/// `layout` cut for `threads` threads: neighbouring groups that cover
/// every block, counter and survivor once, each survivor in a block of
/// its group, and the counters of each block inside its group's.
#[cfg(feature = "std")]
fn check_split(layout: &BinLayout, survivors: &[u32], threads: usize, context: &str) {
    let mut split = layout.clone();
    let groups = split.split(survivors, threads);
    assert!(!groups.is_empty() && groups.len() <= threads, "{context}");
    let (mut block, mut counter, mut survivor) = (0, 0, 0);
    for group in &groups {
        assert_eq!(group.blocks.start, block, "{context}");
        assert_eq!(group.counters.start, counter, "{context}");
        assert_eq!(group.survivors.start, survivor, "{context}");
        for &r in &survivors[group.survivors.clone()] {
            let b = (r >> split.span) as usize;
            assert!(group.blocks.contains(&b), "{context}");
        }
        for b in group.blocks.clone() {
            let (was, now) = (layout.blocks[b], split.blocks[b]);
            assert_eq!(was.shift, now.shift, "{context}");
            assert_eq!(
                was.base as usize - group.counters.start,
                now.base as usize,
                "{context}"
            );
            if layout.votes[b] > 0 {
                let size = 1usize << (u64::BITS - now.shift);
                assert!(
                    now.base as usize + size <= group.counters.len(),
                    "{context}"
                );
            }
        }
        (block, counter, survivor) = (group.blocks.end, group.counters.end, group.survivors.end);
    }
    assert_eq!(block, layout.len, "{context}");
    assert_eq!(counter, layout.counters, "{context}");
    assert_eq!(survivor, survivors.len(), "{context}");
}

/// The layout of the best-bin pass puts each survivor's votes in its own
/// block, gives each block with votes a power of two of counters (a quarter
/// of the floor in votes at least, the fewest at least, and all of them
/// no more than the most), and cuts into groups of neighbouring blocks
/// that cover every block, counter and survivor once, with the counters
/// of each block inside its group's.
#[cfg(feature = "std")]
#[test]
fn the_best_bin_layout_fits_its_counters_and_its_groups() {
    let mut rng = Rng(0xB1_0501);
    for (n_refs, count, heavy) in [
        (10u32, 3usize, false),
        (300, 120, false),
        (50_000, 4_000, false),
        (1 << 24, 1_000, true),
        (u32::MAX, 500, true),
    ] {
        let mut survivors: Vec<u32> = (0..count)
            .map(|_| rng.below(u64::from(n_refs)) as u32)
            .collect();
        survivors.sort_unstable();
        survivors.dedup();
        let totals: Vec<u32> = survivors
            .iter()
            .map(|_| 1 + rng.below(if heavy { 1 << 31 } else { 500 }) as u32)
            .collect();
        let mut layout = BinLayout::new(&survivors, &totals);
        for (b, &votes) in layout.votes.iter().enumerate() {
            let want: usize = survivors
                .iter()
                .zip(&totals)
                .filter(|&(&r, _)| (r >> layout.span) as usize == b)
                // Saturating, as the layout's sums are: on a 32-bit
                // target the heavy totals pass `usize::MAX`.
                .fold(0, |n: usize, (_, &t)| n.saturating_add(t as usize));
            assert_eq!(votes, want, "{n_refs} references: block {b}");
        }
        let last = survivors.last().copied().expect("a survivor");
        assert_eq!(layout.len, (last >> layout.span) as usize + 1);
        assert!(layout.len <= BIN_BLOCKS, "{n_refs} references");
        for floor in [2u32, 16, 255, 1_000] {
            layout.size(floor, None);
            let mut next = 0;
            for (b, &votes) in layout.votes.iter().enumerate() {
                let block = layout.blocks[b];
                assert_eq!(
                    block.base as usize, next,
                    "block {b} follows the one before"
                );
                if votes == 0 {
                    continue;
                }
                let size = 1usize << (u64::BITS - block.shift);
                assert!(
                    size >= BIN_BLOCK_COUNTERS,
                    "{n_refs} references, floor {floor}"
                );
                if layout.counters < BIN_COUNTERS_MOST / 2 {
                    assert!(
                        size >= votes.saturating_mul(4) / floor as usize,
                        "{n_refs} references, floor {floor}: block {b} has {size} counters for {votes} votes"
                    );
                }
                next += size;
            }
            assert_eq!(layout.counters, next);
            assert!(
                layout.counters <= BIN_COUNTERS_MOST,
                "{n_refs} references, floor {floor}: {} counters",
                layout.counters
            );
            for threads in 1..=8 {
                let context = format!("{n_refs} references, floor {floor}, {threads} threads");
                check_split(&layout, &survivors, threads, &context);
            }
        }
    }
}

/// [`flagged`] with the votes of the survivors it leaves, which is
/// what `max_votes` counts.
#[cfg(feature = "std")]
fn flagged_votes(
    cat: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
) -> (Vec<u32>, usize) {
    let survivors = flagged(cat, query, options, scratch);
    let votes = scratch.survivor_totals.iter().map(|&t| t as usize).sum();
    (survivors, votes)
}

/// A search is refused by `max_votes` or not, with the same error, on
/// every thread count from one to eight, at the bound and one vote
/// under it: over references packed and coded as gaps, with counters
/// that every bin shares and counters that few do, so that the pass
/// flags survivors without a bin at the floor. The votes of the
/// survivors it flags, which `max_votes` counts, are the same on every
/// thread count.
#[cfg(feature = "std")]
#[test]
fn a_search_near_max_votes_is_refused_alike_on_every_thread_count() {
    use crate::RefCoding;
    let (mut refused, mut let_through) = (0, 0);
    for (seed, coding) in [
        (0xB1_0401u64, RefCoding::Packed),
        (0xB1_0402, RefCoding::Gaps),
    ] {
        let mut rng = Rng(seed);
        let refs = 1_200 + rng.below(500) as usize;
        let catalog = dense_catalog_coded(&mut rng, refs, coding);
        let mut scratch = Scratch::new();
        scratch.bin_pass = Some(true);
        // [`flagged_votes`] finds the survivors through the totals pass,
        // so the searches keep it too
        // ([`leaving_out_the_totals_pass_finds_the_same`] holds a search
        // without it to the same).
        scratch.all_live = Some(false);
        for _ in 0..4 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let mut o = SearchOptions {
                min_total_votes: 2,
                fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                ..SearchOptions::default()
            };
            for floor in [3u32, 9] {
                o.min_best_votes = floor;
                for counters in [Some(2), Some(1 << 4), None] {
                    scratch.bin_counters = counters;
                    scratch.bin_threads = Some(1);
                    o.threads = 1;
                    let all = catalog.search(&query, &o, &mut scratch).expect("search");
                    let (one, bound) = flagged_votes(&catalog, &query, &o, &mut scratch);
                    if bound == 0 {
                        continue;
                    }
                    for threads in 1..=8 {
                        scratch.bin_threads = Some(threads);
                        o.threads = threads;
                        let context = format!(
                            "{coding:?} seed {seed:#x} floor {floor}, {counters:?} counters, {threads} threads"
                        );
                        for max in [bound - 1, bound] {
                            o.max_votes = max;
                            let got = catalog.search(&query, &o, &mut scratch);
                            assert_scratch_clean(&catalog, &scratch);
                            if max < bound {
                                let err = SearchError::TooManyVotes {
                                    votes: bound as u64,
                                    max,
                                };
                                assert_eq!(got, Err(err), "{context}: max {max}");
                                refused += 1;
                            } else {
                                assert_eq!(got.as_ref(), Ok(&all), "{context}: max {max}");
                                let_through += 1;
                            }
                        }
                        o.max_votes = SearchOptions::default().max_votes;
                        assert_eq!(
                            flagged_votes(&catalog, &query, &o, &mut scratch),
                            (one.clone(), bound),
                            "{context}: the survivors flagged and their votes"
                        );
                    }
                }
            }
        }
    }
    assert!(
        refused > 0 && let_through > 0,
        "searches at the bound and just under it: {refused} refused, {let_through} let through"
    );
}

/// The floors `0` and `1` leave every survivor in, through the totals
/// pass.
#[test]
fn a_best_bin_floor_of_one_or_less_changes_nothing() {
    let mut rng = Rng(0xB1_0100);
    let catalog = dense_catalog(&mut rng, 800);
    let query = Query::from_pairs((0..40).map(|i| (i % 12, i * 3)), None);
    let mut s = Scratch::new();
    let mut o = SearchOptions::default();
    let all = catalog.search(&query, &o, &mut s).expect("search");
    assert_ne!(all, []);
    for floor in [0, 1] {
        o.min_best_votes = floor;
        assert_eq!(catalog.search(&query, &o, &mut s).expect("search"), all);
    }
}

/// `top_k` keeps the candidates with the most votes in their best bin,
/// most first and ties to the smaller reference, whatever the options
/// that shape the candidates: they are the candidates of a search
/// without it, ranked and cut, with their extras. A search that errs
/// errs as it did, and the scratch is clean.
#[test]
fn a_search_keeps_the_top_k_by_votes() {
    let mut rng = Rng(0xB1_0701);
    let catalog = dense_catalog(&mut rng, 900);
    let mut scratch = Scratch::new();
    let (mut cut, mut ties, mut refused) = (0, 0, 0);
    for _ in 0..12 {
        let pairs: Vec<(u32, u32)> = (0..=rng.below(60))
            .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
            .collect();
        let query = Query::from_pairs(pairs, Some(64));
        let mut o = SearchOptions {
            min_total_votes: 1 + rng.below(4) as u32,
            min_best_votes: [0, 3][rng.below(2) as usize],
            fanout: [Some(64), Some(3), None][rng.below(3) as usize],
            near_bins: [None, Some(1)][rng.below(2) as usize],
            second_peak: rng.below(2) == 0,
            threads: 1 + rng.below(3) as usize,
            ..SearchOptions::default()
        };
        let all = catalog.search(&query, &o, &mut scratch).expect("search");
        let mut ranked = all.clone();
        ranked.sort_by_key(|c| (Reverse(c.votes), c.reference));
        ties += ranked
            .windows(2)
            .filter(|w| w[0].votes == w[1].votes)
            .count();
        for k in [0, 1, 2, 5, all.len(), all.len() + 3] {
            o.top_k = Some(k);
            let got = catalog.search(&query, &o, &mut scratch).expect("top k");
            assert_scratch_clean(&catalog, &scratch);
            assert_eq!(got, ranked[..k.min(ranked.len())], "k {k} of {}", all.len());
            cut += usize::from(k < all.len());
        }
        o.top_k = Some(3);
        o.max_votes = 1;
        let err = catalog.search(&query, &o, &mut scratch);
        o.top_k = None;
        assert_eq!(err, catalog.search(&query, &o, &mut scratch));
        assert_scratch_clean(&catalog, &scratch);
        refused += usize::from(err.is_err());
    }
    assert!(cut > 0, "some searches have more candidates than k");
    assert!(ties > 0, "some candidates tie on their votes");
    assert!(refused > 0, "some searches are refused");
}

/// A search that panics in the totals pass, as one over a damaged
/// catalog loaded without its checks does, leaves counters behind; the
/// next search on the same scratch still counts from zero.
#[cfg(feature = "std")]
#[test]
fn a_panic_in_the_totals_pass_does_not_leak_into_the_next_search() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    // References 0 to 39 in a catalog that says it holds ten ids: what
    // a flipped bit in a trusted snapshot can give.
    let rows: Vec<Posting> = (0..40u32).map(|r| Posting::new(1, r, 0)).collect();
    let damaged = Catalog::from_parts(
        vec![(Segment::from_postings(rows), Some((0, 9)))],
        vec![true; 10],
        crate::RefCoding::Packed,
        crate::index::catalog::Removals::default(),
    );
    let mut healthy = Catalog::new();
    for _ in 0..10 {
        healthy.add([(1, 0), (2, 0)]);
    }
    let query = Query::from_pairs([(1, 0), (2, 0)], None);
    let options = SearchOptions {
        min_total_votes: 1,
        ..SearchOptions::default()
    };
    let expected = healthy
        .search(&query, &options, &mut Scratch::new())
        .expect("healthy search");
    let mut scratch = Scratch::new();
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        damaged.search(&query, &options, &mut scratch)
    }));
    assert!(outcome.is_err(), "the damaged catalog panics");
    let got = healthy
        .search(&query, &options, &mut scratch)
        .expect("search after the panic");
    assert_eq!(got, expected);
}

/// The shares of a search on several threads carry as one thread does:
/// a reference whose total passes 255 within one share, one that
/// passes it only once the shares are added, and one that stays below
/// it, each with the totals and bins one thread finds.
#[cfg(feature = "std")]
#[test]
fn a_search_on_several_threads_carries_as_one_does() {
    let mut catalog = Catalog::new();
    // Reference 0 in all 400 hashes, 1 in every second, 2 in every
    // tenth; at three query times a hash, 1,200, 600 and 120 votes.
    catalog.add((0..400).map(|h| (h, h)));
    catalog.add((0..400).step_by(2).map(|h| (h, h + 1)));
    catalog.add((0..400).step_by(10).map(|h| (h, 7)));
    let query = Query::from_pairs((0..400).flat_map(|h| [(h, h), (h, h + 1), (h, 2)]), None);
    let one = catalog
        .search(&query, &SearchOptions::default(), &mut Scratch::new())
        .expect("one thread");
    let totals: Vec<u32> = one.iter().map(|c| c.total_votes).collect();
    assert_eq!(totals, [1_200, 600, 120]);
    for threads in [2, 3, 4, 7] {
        let o = SearchOptions {
            threads,
            ..SearchOptions::default()
        };
        let mut scratch = Scratch::new();
        assert_eq!(
            catalog.search(&query, &o, &mut scratch).expect("threads"),
            one,
            "{threads} threads"
        );
        assert_scratch_clean(&catalog, &scratch);
        for worker in &scratch.workers {
            assert_scratch_clean(&catalog, &crate::util::par::lock(worker));
        }
    }
}

/// A search on several threads hands out the survivors, totals and
/// bins a search on one thread does, in the same order, and fails with
/// the same error: over several segments, with removed references, a
/// fanout that cuts runs, queries of every size, and every thread
/// count from one to seven.
#[cfg(feature = "std")]
#[test]
fn a_search_on_several_threads_finds_what_one_finds() {
    let mut rng = Rng(0x005E_A2C4);
    let mut next = |n: u32| rng.below(u64::from(n)) as u32;
    let mut catalog = Catalog::new();
    for r in 0..400u32 {
        // A clip of each reference, and hashes shared by many.
        let rows: Vec<(u32, u32)> = (0..60)
            .map(|i| {
                (
                    if i % 5 == 0 { next(30) } else { next(3_000) },
                    i * 3 + r % 7,
                )
            })
            .collect();
        catalog.add(rows);
        if r % 37 == 0 {
            catalog.remove(r / 2);
        }
    }
    assert!(catalog.segment_count() > 1);
    let collect = |options: &SearchOptions, query: &Query, scratch: &mut Scratch| {
        let mut out = Vec::new();
        let result = catalog.search_with(query, options, scratch, |s| {
            out.push((s.reference, s.total_votes, s.bins.to_vec()));
        });
        result.map(|()| out)
    };
    let mut one = Scratch::new();
    let mut many = Scratch::new();
    // Whatever the floors below say of the best bin, the pass runs.
    one.bin_pass = Some(true);
    many.bin_pass = Some(true);
    for q in 0..12u32 {
        let r = next(400);
        let mut pairs: Vec<(u32, u32)> = (0..(20 + q * 9)).map(|i| (next(3_000), i)).collect();
        pairs.extend((0..40).map(|i| (next(30), i + 1_000)));
        pairs.push((r, 0));
        let query = Query::from_pairs(pairs, Some(8));
        for (fanout, floor, best) in [(Some(64), 2, 0), (Some(2), 3, 3), (None, 1, 2)] {
            let mut options = SearchOptions {
                fanout,
                min_total_votes: floor,
                min_best_votes: best,
                ..SearchOptions::default()
            };
            let want = collect(&options, &query, &mut one).expect("one thread");
            for threads in [2, 3, 7] {
                options.threads = threads;
                let got = collect(&options, &query, &mut many).expect("several threads");
                assert_eq!(
                    got, want,
                    "query {q}, {threads} threads, fanout {fanout:?}, best bin {best}"
                );
            }
            options.threads = 1;
            // The bound on the votes holds over all the ranges at once.
            let votes: u64 = want.iter().map(|s| u64::from(s.1)).sum();
            if votes > 1 {
                options.max_votes = (votes - 1) as usize;
                let one_err = collect(&options, &query, &mut one).expect_err("too many");
                options.threads = 4;
                let many_err = collect(&options, &query, &mut many).expect_err("too many");
                assert_eq!(one_err, many_err, "query {q}, best bin {best}");
            }
        }
    }
    // The scratches are clean: a search on one thread with the scratch
    // that served several finds the same.
    let query = Query::from_pairs((0..300).map(|i| (next(3_000), i)), None);
    let options = SearchOptions::default();
    assert_eq!(
        collect(&options, &query, &mut many).unwrap(),
        collect(&options, &query, &mut Scratch::new()).unwrap()
    );
}
