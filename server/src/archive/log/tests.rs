use super::*;
use crate::archive::DirArchive;
use crate::test_dir::TempDir;
use crate::wal::Options;

/// A record of position-dependent bytes that are never zero.
fn payload(i: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|j| (i as u8).wrapping_mul(31).wrapping_add(j as u8) | 1)
        .collect()
}

/// A log of `count` records from position `first`: terms rise every five records,
/// payloads vary in length.
async fn log_of(dir: &Path, first: u64, count: u64) -> Wal {
    let wal = Wal::open(dir, Options::default()).expect("a log");
    let payloads: Vec<(u64, Vec<u8>)> = (first..first + count)
        .map(|i| (i, payload(i, 10 + (i % 7) as usize * 9)))
        .collect();
    let records: Vec<Record<'_>> = payloads
        .iter()
        .map(|(i, p)| Record {
            term: 1 + i / 5,
            node: 1 + i % 3,
            kind: (i % 4) as u8,
            payload: p,
        })
        .collect();
    wal.append_at(first, &records)
        .expect("an append")
        .await
        .expect("durable");
    wal
}

fn span(wal: &Wal, from: u64, to_exclusive: u64) -> wal::Span {
    wal.span(from..to_exclusive, u64::MAX).expect("a span")
}

fn chunk(first: u64, last: u64, tail: u32) -> Chunk {
    Chunk { first, last, tail }
}

#[test]
fn a_key_names_the_run_and_the_tail_and_sorts_as_the_last_position_does() {
    let c = chunk(100, 250, 0x00ab_cdef);
    assert_eq!(
        c.key(),
        "log/00000000000000000250-00000000000000000100-00abcdef"
    );
    assert_eq!(Chunk::parse(&c.key()), Some(c));
    assert_eq!(c.len(), 151);
    let one = chunk(0, 0, 0);
    assert_eq!(Chunk::parse(&one.key()), Some(one));
    let big = chunk(1, u64::MAX, u32::MAX);
    assert_eq!(Chunk::parse(&big.key()), Some(big));
    // Keys sort by the last position, then the first: as the numbers do.
    let mut keys: Vec<String> = [
        chunk(9, 10, 1),
        chunk(1, 9, 1),
        chunk(10, 100, 1),
        chunk(2, 100, 1),
        chunk(0, 1_000_000, 1),
    ]
    .iter()
    .map(Chunk::key)
    .collect();
    keys.sort();
    let lasts: Vec<u64> = keys.iter().map(|k| Chunk::parse(k).unwrap().last).collect();
    assert_eq!(lasts, [9, 10, 100, 100, 1_000_000]);
    assert_eq!(Chunk::parse(&keys[2]).unwrap().first, 2);
}

#[test]
fn what_is_not_exactly_a_key_is_not_a_chunk() {
    let good = chunk(5, 9, 0xdead_beef).key();
    assert!(Chunk::parse(&good).is_some());
    for bad in [
        "",
        "log/",
        "log",
        "segments/00000000000000000009-00000000000000000005-deadbeef",
        "log/9-5-deadbeef",
        "log/00000000000000000009-00000000000000000005",
        "log/00000000000000000009-00000000000000000005-deadbeef-1",
        "log/00000000000000000009-00000000000000000005-DEADBEEF",
        "log/00000000000000000009-00000000000000000005-deadbee",
        "log/0000000000000000000x-00000000000000000005-deadbeef",
        // Ends before it begins.
        "log/00000000000000000005-00000000000000000009-deadbeef",
        // Past what 64 bits hold.
        "log/99999999999999999999-00000000000000000005-deadbeef",
        "log/00000000000000000009-00000000000000000005-deadbeef.tmp",
    ] {
        assert_eq!(Chunk::parse(bad), None, "{bad}");
    }
}

#[test]
fn the_end_of_the_archive_is_the_chunk_that_reaches_furthest() {
    assert_eq!(end(&[]), None);
    let chunks = [
        chunk(1, 50, 1),
        chunk(40, 90, 2),
        chunk(60, 70, 3),
        chunk(1, 90, 2),
    ];
    assert_eq!(end(&chunks).unwrap().last, 90);
}

#[test]
fn a_cover_takes_each_position_from_one_chunk_and_names_a_gap() {
    let chunks = [
        chunk(1, 10, 1),
        chunk(11, 20, 2),
        chunk(21, 30, 3),
        chunk(31, 40, 4),
    ];
    let range = |from, to| -> Vec<(u64, u64)> {
        cover(&chunks, from, to)
            .unwrap()
            .iter()
            .map(|c| (c.first, c.last))
            .collect()
    };
    assert_eq!(range(1, 40), [(1, 10), (11, 20), (21, 30), (31, 40)]);
    // Only the chunks the range touches.
    assert_eq!(range(15, 25), [(11, 20), (21, 30)]);
    assert_eq!(range(20, 21), [(11, 20), (21, 30)]);
    assert_eq!(range(12, 12), [(11, 20)]);
    assert_eq!(range(10, 11), [(1, 10), (11, 20)]);
    assert_eq!(range(5, 4), []);
    assert!(matches!(cover(&chunks, 1, 41), Err(Error::Gap { at: 41 })));
    assert!(matches!(cover(&chunks, 0, 5), Err(Error::Gap { at: 0 })));
    assert!(matches!(cover(&chunks, 50, 60), Err(Error::Gap { at: 50 })));
    // A hole in the middle is named at its first position.
    let holed = [chunk(1, 10, 1), chunk(14, 20, 2)];
    assert!(matches!(cover(&holed, 1, 20), Err(Error::Gap { at: 11 })));
    assert_eq!(cover(&holed, 14, 20).unwrap().len(), 1);
}

#[test]
fn overlapping_and_contained_chunks_are_covered_by_the_fewest_whichever_order_they_come_in() {
    // Two leaders that did not know of each other, and a retry: the chunks
    // overlap, and one lies inside another.
    let chunks = [
        chunk(1, 50, 1),
        chunk(30, 80, 2),
        chunk(30, 60, 3),
        chunk(51, 120, 4),
        chunk(100, 130, 5),
        chunk(70, 75, 6),
        chunk(131, 140, 7),
    ];
    let want = |from, to| -> Vec<(u64, u64)> {
        cover(&chunks, from, to)
            .unwrap()
            .iter()
            .map(|c| (c.first, c.last))
            .collect()
    };
    assert_eq!(want(1, 140), [(1, 50), (51, 120), (100, 130), (131, 140)]);
    let mut reversed = chunks;
    reversed.reverse();
    assert_eq!(
        cover(&reversed, 1, 140).unwrap(),
        cover(&chunks, 1, 140).unwrap()
    );
    // A window inside several chunks reads the one that reaches furthest.
    assert_eq!(want(72, 74), [(51, 120)]);
    assert_eq!(want(80, 125), [(51, 120), (100, 130)]);
    assert_eq!(want(35, 45), [(30, 80)]);
    // Every position of every window is covered exactly by what is chosen.
    for from in 1..=140 {
        for to in [from, from + 3, 140] {
            let to = to.min(140);
            let picked = cover(&chunks, from, to).unwrap();
            let mut next = from;
            for c in &picked {
                assert!(
                    c.first <= next && c.last >= next,
                    "{from}..{to}: {c:?} at {next}"
                );
                next = c.last + 1;
            }
            assert!(next > to, "{from}..{to} reaches {next}");
        }
    }
}

/// The archive of a log: chunks of `size` records each, from `first`.
async fn archive_of(
    dir: &TempDir,
    wal: &Wal,
    first: u64,
    end: u64,
    size: u64,
) -> (DirArchive, Vec<Chunk>) {
    let archive = DirArchive::open(dir.join("archive")).expect("an archive");
    std::fs::create_dir_all(dir.join("stage")).unwrap();
    let mut chunks = Vec::new();
    let mut at = first;
    while at < end {
        let staged = stage(
            wal,
            span(wal, at, (at + size).min(end)),
            &dir.join("stage/chunk"),
        )
        .expect("a chunk is staged");
        assert_eq!(staged.chunk.first, at);
        archive
            .put_if_absent(&staged.chunk.key(), &dir.join("stage/chunk"))
            .await
            .expect("a put");
        at = staged.chunk.last + 1;
        chunks.push(staged.chunk);
    }
    (archive, chunks)
}

async fn read_all(
    archive: &DirArchive,
    dir: &TempDir,
    chunks: &[Chunk],
    from: u64,
    to: u64,
) -> Result<Vec<Entry>, Error> {
    std::fs::create_dir_all(dir.join("read")).unwrap();
    let wanted = cover(chunks, from, to)?;
    let mut reader = Reader::new(archive, wanted, from, to, dir.join("read"));
    let mut all = Vec::new();
    while let Some(entries) = reader.next_batch().await? {
        all.extend(entries);
    }
    assert_eq!(
        std::fs::read_dir(dir.join("read")).unwrap().count(),
        0,
        "a chunk's file is removed once it is read"
    );
    Ok(all)
}

#[tokio::test]
async fn a_log_is_staged_shipped_and_read_back_as_it_was_for_any_window() {
    let dir = TempDir::new("roundtrip");
    // A log that starts at position 0, as a group's does.
    let wal = log_of(&dir.join("wal"), 0, 40).await;
    let whole = wal.read(0..100, usize::MAX).unwrap();
    let (archive, chunks) = archive_of(&dir, &wal, 0, 40, 7).await;
    assert_eq!(chunks.len(), 6);
    assert_eq!(chunks.last().unwrap().last, 39);
    for (from, to) in [
        (0, 39),
        (0, 0),
        (6, 7),
        (7, 8),
        (13, 30),
        (39, 39),
        (20, 20),
    ] {
        let got = read_all(&archive, &dir, &chunks, from, to).await.unwrap();
        assert_eq!(got, &whole[from as usize..=to as usize], "{from}..={to}");
    }
    // The chunk is a segment of the log in all but its name.
    let listed = list(&archive, None).await.unwrap();
    assert_eq!(listed, chunks);
    // Listing after a position gives the chunks that reach past it.
    for (after, want) in [(0, 6), (5, 6), (6, 5), (7, 5), (13, 4), (38, 1), (39, 0)] {
        let got = list(&archive, Some(after)).await.unwrap();
        assert_eq!(
            got.len(),
            want,
            "after {after}: a chunk that ends at {after} is not after it"
        );
        assert!(got.iter().all(|c| c.last > after));
    }
    assert_eq!(end(&listed).unwrap().last, 39);
}

#[tokio::test]
async fn a_chunk_over_the_byte_cap_ends_where_the_cap_does_and_a_big_record_is_alone() {
    let dir = TempDir::new("cap");
    let wal = Wal::open(dir.join("wal"), Options::default()).unwrap();
    let big = vec![7u8; 5000];
    let small = vec![9u8; 30];
    let records = [
        Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: &small,
        },
        Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: &small,
        },
        Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: &big,
        },
        Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: &small,
        },
    ];
    wal.append(&records).unwrap().await.unwrap();
    let first = wal.span(1..5, 130).unwrap();
    assert_eq!(
        (first.first, first.end),
        (1, 3),
        "two small ones fit a cap of 130"
    );
    let second = wal.span(3..5, 130).unwrap();
    assert_eq!(
        (second.first, second.end),
        (3, 4),
        "a record over the cap goes alone"
    );
    std::fs::create_dir_all(dir.join("stage")).unwrap();
    let staged = stage(&wal, second, &dir.join("stage/chunk")).unwrap();
    assert_eq!(staged.chunk.len(), 1);
    assert_eq!(
        staged.bytes,
        HEADER_LEN + (HEAD_LEN + 5000) as u64,
        "the bytes are the header and the record"
    );
    assert_eq!(
        std::fs::metadata(dir.join("stage/chunk")).unwrap().len(),
        staged.bytes
    );
}

#[tokio::test]
async fn a_chunk_is_staged_in_the_segment_format_of_the_level_the_log_writes_at() {
    let dir = TempDir::new("chunk-level");
    let level = crate::release::Level::default();
    let wal = Wal::open(
        dir.join("wal"),
        Options {
            level: level.clone(),
            ..Options::default()
        },
    )
    .unwrap();
    let body = vec![5u8; 40];
    let records: Vec<Record<'_>> = (0..4)
        .map(|_| Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: &body,
        })
        .collect();
    wal.append(&records).unwrap().await.unwrap();
    std::fs::create_dir_all(dir.join("stage")).unwrap();
    // The format is the two bytes after the magic: of a group that is not
    // finalized, the one the release before reads, so that what the archive
    // holds can be restored by the release a rollback goes back to.
    let format_of = |name: &str| {
        let bytes = std::fs::read(dir.join(name)).unwrap();
        u16::from_le_bytes([bytes[4], bytes[5]])
    };
    stage(&wal, span(&wal, 1, 5), &dir.join("stage/before")).unwrap();
    assert_eq!(format_of("stage/before"), 1);
    level.raise(crate::release::RELEASE);
    stage(&wal, span(&wal, 1, 5), &dir.join("stage/after")).unwrap();
    assert_eq!(
        format_of("stage/after"),
        crate::release::formats_at(crate::release::RELEASE).wal_segment
    );
    for name in ["stage/before", "stage/after"] {
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(
            decode_header(bytes[..HEADER_LEN as usize].try_into().unwrap()),
            Ok(1),
            "{name} is read back by this release"
        );
    }
}

#[tokio::test]
async fn a_chunk_that_is_not_what_its_key_says_is_refused_wherever_it_is_damaged() {
    let dir = TempDir::new("damage");
    let wal = log_of(&dir.join("wal"), 1, 6).await;
    let (archive, chunks) = archive_of(&dir, &wal, 1, 7, 6).await;
    assert_eq!(chunks.len(), 1);
    let key = chunks[0].key();
    let object = dir.join("archive").join(&key);
    let pristine = std::fs::read(&object).unwrap();
    assert_eq!(
        read_all(&archive, &dir, &chunks, 1, 6).await.unwrap().len(),
        6
    );
    let refused = |why: &str, got: Result<Vec<Entry>, Error>| {
        assert!(matches!(got, Err(Error::Corrupt { .. })), "{why}: {got:?}");
    };
    // A bit flipped anywhere, header and records, fails the chunk: the
    // window is the whole of it, and a position outside the window is
    // checked all the same.
    for at in 0..pristine.len() {
        let mut damaged = pristine.clone();
        damaged[at] ^= 0x01;
        std::fs::write(&object, &damaged).unwrap();
        refused(
            &format!("byte {at}"),
            read_all(&archive, &dir, &chunks, 1, 6).await,
        );
        refused(
            &format!("byte {at}, a window"),
            read_all(&archive, &dir, &chunks, 3, 3).await,
        );
    }
    // Cut short at every length.
    for len in 0..pristine.len() {
        std::fs::write(&object, &pristine[..len]).unwrap();
        refused(
            &format!("cut at {len}"),
            read_all(&archive, &dir, &chunks, 1, 6).await,
        );
    }
    // Bytes after the last record.
    let mut longer = pristine.clone();
    longer.extend_from_slice(&[0; 5]);
    std::fs::write(&object, &longer).unwrap();
    refused(
        "trailing bytes",
        read_all(&archive, &dir, &chunks, 1, 6).await,
    );
    std::fs::write(&object, &pristine).unwrap();
    assert!(read_all(&archive, &dir, &chunks, 1, 6).await.is_ok());

    // A key that says something else about the same bytes.
    for liar in [
        chunk(chunks[0].first, chunks[0].last, chunks[0].tail ^ 1),
        chunk(chunks[0].first, chunks[0].last - 1, chunks[0].tail),
        chunk(chunks[0].first - 1, chunks[0].last, chunks[0].tail),
    ] {
        archive.put(&liar.key(), &object).await.expect("a put");
        refused(
            &format!("{liar:?}"),
            read_all(&archive, &dir, &[liar], liar.first, liar.last).await,
        );
    }
}

#[tokio::test]
async fn a_term_that_goes_back_is_refused_and_chunks_that_do_not_meet_are_a_gap() {
    let dir = TempDir::new("terms");
    let wal = Wal::open(dir.join("wal"), Options::default()).unwrap();
    let records: Vec<Record<'_>> = [1u64, 1, 2, 2, 1, 1]
        .iter()
        .map(|&term| Record {
            term,
            node: 1,
            kind: 1,
            payload: b"x",
        })
        .collect();
    wal.append(&records).unwrap().await.unwrap();
    let (archive, chunks) = archive_of(&dir, &wal, 1, 7, 3).await;
    // The terms go back from 2 to 1 inside the second chunk.
    assert!(matches!(
        read_all(&archive, &dir, &chunks, 1, 6).await,
        Err(Error::Corrupt { .. })
    ));
    // Across two chunks too, when the first is read.
    assert!(matches!(
        read_all(&archive, &dir, &chunks, 1, 3)
            .await
            .map(|e| e.len()),
        Ok(3)
    ));
    // A reader given chunks that do not reach the end says where it stopped.
    let mut reader = Reader::new(&archive, chunks[..1].to_vec(), 1, 6, dir.join("read"));
    std::fs::create_dir_all(dir.join("read")).unwrap();
    assert_eq!(reader.next_batch().await.unwrap().unwrap().len(), 3);
    assert!(matches!(
        reader.next_batch().await,
        Err(Error::Gap { at: 4 })
    ));
}

#[tokio::test]
async fn chunks_that_overlap_are_read_once_from_the_chunk_that_covers_each_position() {
    let dir = TempDir::new("overlap");
    let wal = log_of(&dir.join("wal"), 0, 30).await;
    let whole = wal.read(0..100, usize::MAX).unwrap();
    let archive = DirArchive::open(dir.join("archive")).unwrap();
    std::fs::create_dir_all(dir.join("stage")).unwrap();
    let mut chunks = Vec::new();
    // [0,9] and [0,14] and [5,19] and [20,29]: two leaders and a retry.
    for (from, to) in [(0, 10), (0, 15), (5, 20), (20, 30)] {
        let staged = stage(&wal, span(&wal, from, to), &dir.join("stage/chunk")).unwrap();
        archive
            .put_if_absent(&staged.chunk.key(), &dir.join("stage/chunk"))
            .await
            .unwrap();
        chunks.push(staged.chunk);
    }
    let got = read_all(&archive, &dir, &chunks, 0, 29).await.unwrap();
    assert_eq!(got, whole);
    // A node that ships the same records again finds its chunk stored.
    let again = stage(&wal, span(&wal, 5, 20), &dir.join("stage/chunk")).unwrap();
    assert_eq!(again.chunk, chunks[2]);
    assert_eq!(
        archive
            .put_if_absent(&again.chunk.key(), &dir.join("stage/chunk"))
            .await
            .unwrap(),
        crate::archive::Stored::Existing
    );
    assert_eq!(list(&archive, None).await.unwrap().len(), 4);
}

#[tokio::test]
async fn objects_under_the_prefix_that_are_not_chunks_are_left_out_of_a_listing() {
    let dir = TempDir::new("foreign");
    let wal = log_of(&dir.join("wal"), 1, 4).await;
    let (archive, chunks) = archive_of(&dir, &wal, 1, 5, 2).await;
    std::fs::write(dir.join("junk"), b"not a chunk").unwrap();
    archive.put("log/README", &dir.join("junk")).await.unwrap();
    archive
        .put("log/00000000000000000002", &dir.join("junk"))
        .await
        .unwrap();
    assert_eq!(list(&archive, None).await.unwrap(), chunks);
}
