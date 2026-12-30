use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use super::record::HEAD_LEN;
use super::segment::{HEADER_LEN, file_name};
use super::*;
use crate::release;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-wal-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// An owned record: payload bytes that are never zero, so that zeroing the
/// bytes of a file always changes them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Spec {
    term: u64,
    node: u64,
    kind: u8,
    payload: Vec<u8>,
}

impl Spec {
    fn new(i: usize, len: usize) -> Self {
        Self {
            term: 1 + i as u64 / 3,
            node: 9,
            kind: (i % 4) as u8,
            payload: (0..len)
                .map(|j| (i as u8).wrapping_mul(37).wrapping_add(j as u8) | 1)
                .collect(),
        }
    }

    fn record(&self) -> Record<'_> {
        Record {
            term: self.term,
            node: self.node,
            kind: self.kind,
            payload: &self.payload,
        }
    }

    fn matches(&self, index: u64, entry: &Entry) -> bool {
        entry.id
            == LogId {
                term: self.term,
                node: self.node,
                index,
            }
            && entry.kind == self.kind
            && entry.payload == self.payload
    }
}

fn records(specs: &[Spec]) -> Vec<Record<'_>> {
    specs.iter().map(Spec::record).collect()
}

#[track_caller]
fn assert_empty<T: std::fmt::Debug>(items: impl AsRef<[T]>) {
    let items = items.as_ref();
    assert!(items.is_empty(), "{items:?}");
}

fn open(dir: &Path) -> Wal {
    Wal::open(dir, Options::default()).expect("a log")
}

fn open_small(dir: &Path, segment_bytes: u64) -> Wal {
    let options = Options {
        segment_bytes,
        ..Options::default()
    };
    Wal::open(dir, options).expect("a log")
}

fn all(wal: &Wal) -> Vec<Entry> {
    wal.read(0..u64::MAX, usize::MAX).expect("a read")
}

/// The log holds exactly `specs`, as the indexes from `first`.
#[track_caller]
fn assert_holds(wal: &Wal, first: u64, specs: &[Spec]) {
    let entries = all(wal);
    assert_eq!(entries.len(), specs.len(), "records held");
    for (n, (spec, entry)) in specs.iter().zip(&entries).enumerate() {
        assert!(
            spec.matches(first + n as u64, entry),
            "record {n}: {entry:?}"
        );
    }
}

#[test]
fn what_is_appended_is_read_back_whole() {
    let dir = TempDir::new("roundtrip");
    let wal = open(dir.path());
    assert_eq!(wal.first_index(), None);
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.next_index(), FIRST_INDEX);
    let specs: Vec<Spec> = [0, 1, 33, 4_000, 7]
        .iter()
        .enumerate()
        .map(|(i, &n)| Spec::new(i, n))
        .collect();
    let indexes = wal.append(&records(&specs)).unwrap().wait().unwrap();
    assert_eq!(indexes, 1..6);
    assert_holds(&wal, 1, &specs);
    assert_eq!(wal.first_index(), Some(1));
    assert_eq!(wal.last_index(), Some(5));
    assert_eq!(wal.next_index(), 6);
    let last = specs.last().unwrap();
    assert_eq!(
        wal.last_id(),
        Some(LogId {
            term: last.term,
            node: last.node,
            index: 5
        })
    );

    let more = [Spec::new(5, 10)];
    assert_eq!(wal.append(&records(&more)).unwrap().wait().unwrap(), 6..7);

    // A range is clipped to what the log holds, and a byte cap stops a read
    // after at least one record.
    assert_eq!(wal.read(3..5, usize::MAX).unwrap().len(), 2);
    assert_eq!(wal.read(0..100, usize::MAX).unwrap().len(), 6);
    assert_empty(wal.read(7..100, usize::MAX).unwrap());
    assert_empty(wal.read(4..4, usize::MAX).unwrap());
    assert_eq!(wal.read(1..7, 0).unwrap().len(), 1);
    let two = 2 * HEAD_LEN + 1;
    assert_eq!(wal.read(1..7, two).unwrap().len(), 2, "heads count");
    assert_eq!(wal.read(1..7, two - 1).unwrap().len(), 1);

    drop(wal);
    let wal = open(dir.path());
    assert_eq!(wal.recovery().records, 6);
    assert_eq!(wal.recovery().cut_bytes, 0);
    let mut every = specs.clone();
    every.extend(more);
    assert_holds(&wal, 1, &every);
}

#[test]
fn payloads_of_one_read_share_its_buffer() {
    let dir = TempDir::new("shared");
    let wal = open(dir.path());
    let specs: Vec<Spec> = (0..3).map(|i| Spec::new(i, 100)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    let entries = wal.read(1..4, usize::MAX).unwrap();
    let (a, b) = (&entries[0].payload, &entries[1].payload);
    // Neighbours in one buffer: the second starts where the first ends,
    // after the next record's head.
    assert_eq!(b.as_ptr() as usize - a.as_ptr() as usize, 100 + HEAD_LEN);
}

#[test]
fn append_at_must_follow_the_last_record() {
    let dir = TempDir::new("append-at");
    let wal = open(dir.path());
    let one = [Spec::new(0, 5)];
    // A log with no record takes any first index.
    assert_eq!(
        wal.append_at(10, &records(&one)).unwrap().wait().unwrap(),
        10..11
    );
    assert!(matches!(
        wal.append_at(10, &records(&one)),
        Err(Error::Gap {
            expected: 11,
            got: 10
        })
    ));
    assert!(matches!(
        wal.append_at(12, &records(&one)),
        Err(Error::Gap {
            expected: 11,
            got: 12
        })
    ));
    assert_eq!(
        wal.append_at(11, &records(&one)).unwrap().wait().unwrap(),
        11..12
    );
    assert_eq!(wal.append(&records(&one)).unwrap().wait().unwrap(), 12..13);
    assert_eq!(wal.first_index(), Some(10));
    // Nothing to append is an append of nothing.
    let nothing = wal.append(&[]).unwrap().wait().unwrap();
    assert_eq!(nothing.start, nothing.end);
    assert_eq!(wal.next_index(), 13);
}

#[test]
fn a_payload_over_the_limit_is_refused() {
    let dir = TempDir::new("too-large");
    let wal = open(dir.path());
    let big = vec![1u8; MAX_PAYLOAD + 1];
    let record = Record {
        term: 1,
        node: 1,
        kind: 0,
        payload: &big,
    };
    assert!(matches!(wal.append(&[record]), Err(Error::TooLarge { .. })));
    assert_eq!(wal.last_id(), None);
}

#[test]
fn a_call_is_cut_into_batches_of_at_most_the_cap_and_a_big_record_is_one() {
    let sized = |lens: &[usize]| -> usize {
        let specs: Vec<Spec> = lens
            .iter()
            .enumerate()
            .map(|(i, &n)| Spec::new(i, n))
            .collect();
        // The cap is 100 bytes; every record's head counts.
        batch_len(&records(&specs), 100)
    };
    assert_eq!(sized(&[10, 10, 10]), 2, "3 x 43 = 129 > 100");
    assert_eq!(sized(&[10, 10]), 2, "86 fits");
    assert_eq!(sized(&[67, 1]), 1, "100 fits, the next does not");
    assert_eq!(sized(&[500, 1, 1]), 1, "one record over the cap goes alone");
    assert_eq!(sized(&[]), 0);
}

#[test]
fn a_log_rolls_to_new_segments_and_reads_across_them() {
    let dir = TempDir::new("roll");
    let wal = open_small(dir.path(), 400);
    let specs: Vec<Spec> = (0..30).map(|i| Spec::new(i, 20 + i % 7 * 15)).collect();
    for chunk in specs.chunks(4) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
    }
    let files = recover::list(dir.path()).unwrap();
    assert!(files.len() >= 5, "{files:?}");
    assert_eq!(files[0], 1);
    assert_holds(&wal, 1, &specs);
    assert_eq!(wal.read(9..14, usize::MAX).unwrap().len(), 5);
    drop(wal);
    let wal = open_small(dir.path(), 400);
    assert_eq!(wal.recovery().segments, files.len());
    assert_holds(&wal, 1, &specs);
    // A record larger than a segment is a segment of its own.
    let big = [Spec::new(30, 2_000)];
    wal.append(&records(&big)).unwrap().wait().unwrap();
    let after = [Spec::new(31, 5)];
    wal.append(&records(&after)).unwrap().wait().unwrap();
    let mut every = specs.clone();
    every.extend(big);
    every.extend(after);
    assert_holds(&wal, 1, &every);
}

// ------------------------------------------------------------ damage

/// A log built once: its segment files as bytes, and where each record sits.
struct Built {
    specs: Vec<Spec>,
    /// Each segment file: its name and bytes.
    files: Vec<(String, Vec<u8>)>,
    /// For each record, the file it is in and its byte range there.
    spans: Vec<(usize, usize, usize)>,
}

fn build(segment_bytes: u64) -> Built {
    let dir = TempDir::new("built");
    let wal = open_small(dir.path(), segment_bytes);
    let lens = [0, 1, 40, 5, 300, 17, 90];
    let specs: Vec<Spec> = lens
        .iter()
        .enumerate()
        .map(|(i, &n)| Spec::new(i, n))
        .collect();
    for spec in &specs {
        wal.append(&[spec.record()]).unwrap().wait().unwrap();
    }
    drop(wal);
    let names: Vec<String> = recover::list(dir.path())
        .unwrap()
        .into_iter()
        .map(file_name)
        .collect();
    let files: Vec<(String, Vec<u8>)> = names
        .into_iter()
        .map(|name| {
            let bytes = fs::read(dir.path().join(&name)).unwrap();
            (name, bytes)
        })
        .collect();
    // Walk each file by the lengths its records carry.
    let mut spans = Vec::new();
    for (f, (_, bytes)) in files.iter().enumerate() {
        let mut at = HEADER_LEN as usize;
        while at < bytes.len() {
            let len = u32::from_le_bytes(bytes[at + 4..at + 8].try_into().unwrap()) as usize;
            spans.push((f, at, at + HEAD_LEN + len));
            at += HEAD_LEN + len;
        }
    }
    assert_eq!(spans.len(), specs.len());
    Built {
        specs,
        files,
        spans,
    }
}

/// What opening a log with one damaged segment must do.
#[derive(Debug, PartialEq, Eq)]
enum Expect {
    /// Keep exactly the first `n` records of the log.
    Keep(usize),
    /// Stop the node.
    Corrupt,
}

/// Open a copy of `built` with segment `file` replaced by `damaged`.
fn open_damaged(built: &Built, file: usize, damaged: &[u8]) -> (TempDir, Result<Wal, Error>) {
    let dir = TempDir::new("damaged");
    fs::create_dir_all(dir.path()).unwrap();
    for (f, (name, bytes)) in built.files.iter().enumerate() {
        let bytes = if f == file { damaged } else { bytes };
        fs::write(dir.path().join(name), bytes).unwrap();
    }
    // Opening reads every segment whatever the size it was built with.
    let result = Wal::open(dir.path(), Options::default());
    (dir, result)
}

impl Built {
    /// Records in the segments before `file`.
    fn before(&self, file: usize) -> usize {
        self.spans.iter().filter(|s| s.0 < file).count()
    }

    /// What a log whose segment `file` reads as `damaged` must come to.
    fn expect(&self, file: usize, damaged: &[u8]) -> Expect {
        let original = &self.files[file].1;
        let tail = file + 1 == self.files.len();
        let before = self.before(file);
        let header = HEADER_LEN as usize;
        if damaged == original.as_slice() {
            return Expect::Keep(self.specs.len());
        }
        if !tail {
            return Expect::Corrupt;
        }
        if damaged.len() < header || damaged[..header] != original[..header] {
            // A header cut short, or all zeros: a segment being created.
            let created = damaged.len() < header && original[..damaged.len()] == *damaged
                || damaged.iter().all(|&b| b == 0);
            return if created {
                Expect::Keep(before)
            } else {
                Expect::Corrupt
            };
        }
        let kept = self
            .spans
            .iter()
            .filter(|s| s.0 == file)
            .take_while(|&&(_, start, end)| {
                damaged.len() >= end && damaged[start..end] == original[start..end]
            })
            .count();
        Expect::Keep(before + kept)
    }

    /// Open the damaged log and check it against `expect`; then append to it
    /// and open it again.
    #[track_caller]
    fn check(&self, file: usize, damaged: &[u8], what: &str) {
        let expect = self.expect(file, damaged);
        let (dir, opened) = open_damaged(self, file, damaged);
        match (expect, opened) {
            (Expect::Corrupt, Err(Error::Corrupt { .. })) => {}
            (Expect::Keep(n), Ok(wal)) => {
                assert_holds(&wal, 1, &self.specs[..n]);
                let last = n.checked_sub(1).map(|i| LogId {
                    term: self.specs[i].term,
                    node: self.specs[i].node,
                    index: i as u64 + 1,
                });
                assert_eq!(wal.last_id(), last, "{what}");
                assert_eq!(wal.next_index(), n as u64 + 1, "{what}");
                // The torn part is gone from the file, not just ignored.
                if n > 0 {
                    let (f, _, end) = self.spans[n - 1];
                    let kept = self.files[..f].iter().map(|x| x.1.len()).sum::<usize>() + end;
                    let on_disk: u64 = recover::list(dir.path())
                        .unwrap()
                        .into_iter()
                        .map(|first| {
                            fs::metadata(dir.path().join(file_name(first)))
                                .unwrap()
                                .len()
                        })
                        .sum();
                    assert_eq!(on_disk, kept as u64, "{what}: bytes left on disk");
                }
                // And the log goes on from there.
                let next = Spec::new(40, 12);
                assert_eq!(
                    wal.append(&[next.record()]).unwrap().wait().unwrap(),
                    n as u64 + 1..n as u64 + 2,
                    "{what}"
                );
                drop(wal);
                let again = open(dir.path());
                assert_eq!(
                    again.recovery().cut_bytes,
                    0,
                    "{what}: a second open cuts nothing"
                );
                let mut specs = self.specs[..n].to_vec();
                specs.push(next);
                assert_holds(&again, 1, &specs);
            }
            (expect, opened) => panic!(
                "{what}: expected {expect:?}, opened {:?}",
                opened.map(|_| ())
            ),
        }
    }
}

/// Bytes of a pseudo-random fill, never equal to what they replace by design:
/// the expectation compares bytes, so a lucky match is counted for.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

#[test]
fn a_log_cut_at_every_byte_keeps_the_whole_records_before_the_cut() {
    let built = build(64 << 20);
    assert_eq!(built.files.len(), 1);
    let original = &built.files[0].1;
    for cut in 0..=original.len() {
        built.check(
            0,
            &original[..cut],
            &format!("cut at byte {cut} of {}", original.len()),
        );
    }
}

#[test]
fn a_log_damaged_at_every_byte_keeps_the_whole_records_before_the_damage() {
    let built = build(64 << 20);
    let original = &built.files[0].1;
    for at in 0..original.len() {
        // One byte flipped.
        let mut flipped = original.clone();
        flipped[at] ^= 0xFF;
        built.check(0, &flipped, &format!("byte {at} flipped"));
        // The rest of the file zeros: a file a crash extended and did not write.
        let mut zeroed = original.clone();
        zeroed[at..].fill(0);
        built.check(0, &zeroed, &format!("zeros from byte {at}"));
        // The rest of the file garbage: blocks of an older file, or a torn write.
        let mut noisy = original.clone();
        let fill = noise(original.len() - at, at as u64);
        noisy[at..].copy_from_slice(&fill);
        built.check(0, &noisy, &format!("noise from byte {at}"));
    }
}

#[test]
fn the_last_segment_of_a_longer_log_is_cut_and_the_others_stop_the_node() {
    let built = build(260);
    assert!(built.files.len() >= 3, "{} segments", built.files.len());
    let last = built.files.len() - 1;
    // Every byte of every segment, cut and flipped: the last segment's torn
    // tail is cut, any damage before it stops the node.
    for (file, (_, original)) in built.files.iter().enumerate() {
        for cut in 0..original.len() {
            built.check(
                file,
                &original[..cut],
                &format!("segment {file} of {last}, cut at {cut}"),
            );
        }
        for at in 0..original.len() {
            let mut flipped = original.clone();
            flipped[at] ^= 0x01;
            built.check(
                file,
                &flipped,
                &format!("segment {file} of {last}, byte {at} flipped"),
            );
        }
    }
}

#[test]
fn a_hole_between_segments_stops_the_node() {
    let built = build(260);
    let dir = TempDir::new("hole");
    fs::create_dir_all(dir.path()).unwrap();
    // Every segment but the second.
    for (f, (name, bytes)) in built.files.iter().enumerate() {
        if f != 1 {
            fs::write(dir.path().join(name), bytes).unwrap();
        }
    }
    assert!(matches!(
        Wal::open(dir.path(), Options::default()),
        Err(Error::Corrupt { .. })
    ));
}

#[test]
fn leftovers_of_an_interrupted_write_are_cleaned_up() {
    let dir = TempDir::new("leftovers");
    let wal = open(dir.path());
    let specs = [Spec::new(0, 10), Spec::new(1, 10)];
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    drop(wal);
    // A purge record being replaced, and a segment created and never given a record.
    fs::write(dir.path().join("purged.tmp"), b"half").unwrap();
    fs::write(dir.path().join(file_name(3)), segment::encode_header(3, 1)).unwrap();
    let wal = open(dir.path());
    assert!(!dir.path().join("purged.tmp").exists());
    assert!(!dir.path().join(file_name(3)).exists());
    assert_holds(&wal, 1, &specs);
    assert_eq!(
        wal.append(&[Spec::new(2, 1).record()])
            .unwrap()
            .wait()
            .unwrap(),
        3..4
    );
}

// ------------------------------------------------------------ purge, seed, truncate

fn id_of(wal: &Wal, index: u64) -> LogId {
    wal.read(index..index + 1, usize::MAX).unwrap()[0].id
}

#[test]
fn a_purge_drops_records_keeps_the_purged_id_and_leaves_a_first_index() {
    let dir = TempDir::new("purge");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..20).map(|i| Spec::new(i, 40)).collect();
    for chunk in specs.chunks(3) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
    }
    let files_before = recover::list(dir.path()).unwrap();
    let cut = id_of(&wal, 9);
    wal.purge(cut).unwrap();
    assert_eq!(wal.purged(), Some(cut));
    assert_eq!(wal.first_index(), Some(10));
    assert_eq!(wal.last_index(), Some(20));
    // Reads are clipped to the first index; the purged records are not returned.
    let entries = wal.read(0..100, usize::MAX).unwrap();
    assert_eq!(entries.len(), 11);
    assert_eq!(entries[0].id.index, 10);
    assert_empty(wal.read(1..10, usize::MAX).unwrap());
    assert!(
        recover::list(dir.path()).unwrap().len() < files_before.len(),
        "files wholly purged are removed"
    );
    // A purge below the purge point does nothing.
    wal.purge(id_of(&wal, 12)).unwrap();
    wal.purge(LogId { index: 5, ..cut }).unwrap();
    assert_eq!(wal.purged().unwrap().index, 12);

    drop(wal);
    let wal = open_small(dir.path(), 300);
    assert_eq!(wal.purged().unwrap().index, 12);
    assert_eq!(wal.first_index(), Some(13));
    assert_holds(&wal, 13, &specs[12..]);
    assert_eq!(
        wal.append(&[Spec::new(20, 3).record()])
            .unwrap()
            .wait()
            .unwrap(),
        21..22
    );
}

#[test]
fn a_span_says_where_a_read_ends_and_how_large_it_is_without_reading() {
    let dir = TempDir::new("span");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..20).map(|i| Spec::new(i, 40 + i)).collect();
    for chunk in specs.chunks(3) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
    }
    let size = |i: usize| (HEAD_LEN + 40 + i) as u64;
    // Everything, over several segments: the heads and payloads of the records.
    let whole = wal.span(0..u64::MAX, u64::MAX).unwrap();
    assert_eq!((whole.first, whole.end), (1, 21));
    assert_eq!(whole.bytes, (0..20).map(size).sum::<u64>());
    // A cap that falls inside a record stops before it, as a read does.
    let capped = wal.span(1..21, size(0) + size(1) + size(2) - 1).unwrap();
    assert_eq!((capped.first, capped.end), (1, 3));
    assert_eq!(capped.bytes, size(0) + size(1));
    let read = wal
        .read(1..21, (size(0) + size(1) + size(2) - 1) as usize)
        .unwrap();
    assert_eq!(read.len() as u64, capped.end - capped.first);
    // One record at least, however small the cap.
    let one = wal.span(5..21, 1).unwrap();
    assert_eq!((one.first, one.end, one.bytes), (5, 6, size(4)));
    // A middle range, and one clipped to what the log holds.
    let middle = wal.span(7..12, u64::MAX).unwrap();
    assert_eq!((middle.first, middle.end), (7, 12));
    assert_eq!(middle.bytes, (6..11).map(size).sum::<u64>());
    assert_eq!(wal.span(18..100, u64::MAX).unwrap().end, 21);
    assert_eq!(wal.span(21..30, u64::MAX), None);
    assert_eq!(wal.span(5..5, u64::MAX), None);
    // After a purge the range starts at the first record left.
    let cut = id_of(&wal, 9);
    wal.purge(cut).unwrap();
    let after = wal.span(0..u64::MAX, u64::MAX).unwrap();
    assert_eq!((after.first, after.end), (10, 21));
    assert_eq!(after.bytes, (9..20).map(size).sum::<u64>());
    assert_eq!(wal.span(1..10, u64::MAX), None);
}

#[test]
fn purging_every_record_leaves_an_empty_log_that_takes_the_next_index() {
    let dir = TempDir::new("purge-all");
    let wal = open(dir.path());
    let specs: Vec<Spec> = (0..4).map(|i| Spec::new(i, 9)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    let last = wal.last_id().unwrap();
    wal.purge(last).unwrap();
    assert_eq!(wal.first_index(), None);
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.purged(), Some(last));
    assert_eq!(wal.next_index(), 5);
    assert_empty(recover::list(dir.path()).unwrap());
    assert_empty(all(&wal));
    assert!(matches!(
        wal.append_at(2, &[Spec::new(0, 1).record()]),
        Err(Error::Gap {
            expected: 5,
            got: 2
        })
    ));
    let next = [Spec::new(4, 9)];
    assert_eq!(wal.append(&records(&next)).unwrap().wait().unwrap(), 5..6);
    drop(wal);
    let wal = open(dir.path());
    assert_eq!(wal.purged(), Some(last));
    assert_holds(&wal, 5, &next);
}

#[test]
fn a_purge_past_the_last_record_empties_the_log_and_moves_its_end() {
    let dir = TempDir::new("purge-past");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..8).map(|i| Spec::new(i, 40)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    let ahead = LogId {
        term: 9,
        node: 4,
        index: 20,
    };
    wal.purge(ahead).unwrap();
    assert_eq!(wal.purged(), Some(ahead));
    assert_eq!(wal.first_index(), None);
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.next_index(), 21);
    assert_empty(recover::list(dir.path()).unwrap());
    assert_empty(all(&wal));
    // The gauges follow: the log ends at the purge point, which is durable.
    let extent = wal.extent();
    assert_eq!(
        (
            extent.first(),
            extent.last(),
            extent.durable(),
            extent.bytes()
        ),
        (21, 20, 20, 0)
    );
    // The next record is the one after the purge point, and nothing else.
    assert!(matches!(
        wal.append_at(9, &[Spec::new(0, 1).record()]),
        Err(Error::Gap {
            expected: 21,
            got: 9
        })
    ));
    let next = [Spec::new(8, 9), Spec::new(9, 9)];
    assert_eq!(
        wal.append_at(21, &records(&next)).unwrap().wait().unwrap(),
        21..23
    );
    drop(wal);
    let wal = open_small(dir.path(), 300);
    assert_eq!(wal.purged(), Some(ahead));
    assert_holds(&wal, 21, &next);

    // On a log that holds nothing at all, too.
    let dir = TempDir::new("purge-past-empty");
    let wal = open(dir.path());
    wal.purge(ahead).unwrap();
    assert_eq!(wal.purged(), Some(ahead));
    assert_eq!(wal.next_index(), 21);
    drop(wal);
    assert_eq!(open(dir.path()).purged(), Some(ahead));
}

#[test]
fn a_crash_after_a_purge_record_past_the_end_is_finished_on_open() {
    let dir = TempDir::new("purge-past-crash");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..8).map(|i| Spec::new(i, 40)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    drop(wal);
    // The purge record written, no file unlinked.
    let ahead = LogId {
        term: 9,
        node: 4,
        index: 20,
    };
    purged::write(dir.path(), ahead).unwrap();
    let wal = open_small(dir.path(), 300);
    assert_eq!(wal.purged(), Some(ahead));
    assert_eq!(wal.first_index(), None);
    assert_eq!(wal.next_index(), 21);
    assert_empty(recover::list(dir.path()).unwrap());
}

#[test]
fn a_crash_between_the_purge_record_and_the_unlinks_is_finished_on_open() {
    let dir = TempDir::new("purge-crash");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..20).map(|i| Spec::new(i, 40)).collect();
    for chunk in specs.chunks(3) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
    }
    let cut = id_of(&wal, 15);
    drop(wal);
    let files = recover::list(dir.path()).unwrap().len();
    // The purge record written, no file unlinked.
    purged::write(dir.path(), cut).unwrap();
    let wal = open_small(dir.path(), 300);
    assert!(recover::list(dir.path()).unwrap().len() < files);
    assert_eq!(wal.first_index(), Some(16));
    assert_holds(&wal, 16, &specs[15..]);
}

#[test]
fn a_purge_record_that_is_damaged_or_leaves_a_hole_stops_the_node() {
    let dir = TempDir::new("purge-damage");
    let wal = open(dir.path());
    let specs: Vec<Spec> = (0..6).map(|i| Spec::new(i, 9)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    wal.purge(id_of(&wal, 2)).unwrap();
    drop(wal);
    let path = dir.path().join("purged");
    let good = fs::read(&path).unwrap();
    for at in 0..good.len() {
        let mut bad = good.clone();
        bad[at] ^= 0x10;
        fs::write(&path, &bad).unwrap();
        assert!(
            matches!(
                Wal::open(dir.path(), Options::default()),
                Err(Error::Corrupt { .. })
            ),
            "byte {at}"
        );
    }
    fs::write(&path, &good[..10]).unwrap();
    assert!(matches!(
        Wal::open(dir.path(), Options::default()),
        Err(Error::Corrupt { .. })
    ));
    // A purge point past the start of the first segment: records are missing.
    let wal_dir = TempDir::new("purge-hole");
    Wal::seed(
        wal_dir.path(),
        LogId {
            term: 1,
            node: 1,
            index: 3,
        },
    )
    .unwrap();
    fs::copy(
        dir.path().join(file_name(1)),
        wal_dir.path().join(file_name(9)),
    )
    .unwrap();
    assert!(matches!(
        Wal::open(wal_dir.path(), Options::default()),
        Err(Error::Corrupt { .. })
    ));
}

#[test]
fn a_seeded_log_starts_after_its_purge_point() {
    let dir = TempDir::new("seed");
    let seed = LogId {
        term: 4,
        node: 2,
        index: 1_003,
    };
    Wal::seed(dir.path(), seed).unwrap();
    assert!(
        Wal::seed(dir.path(), seed).is_err(),
        "a log is not seeded twice"
    );
    let wal = open(dir.path());
    assert_eq!(wal.purged(), Some(seed));
    assert_eq!(wal.first_index(), None);
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.next_index(), 1_004);
    assert_empty(all(&wal));
    assert!(matches!(
        wal.append_at(5, &[Spec::new(0, 1).record()]),
        Err(Error::Gap {
            expected: 1_004,
            got: 5
        })
    ));
    let specs = [Spec::new(0, 20), Spec::new(1, 20)];
    assert_eq!(
        wal.append_at(1_004, &records(&specs))
            .unwrap()
            .wait()
            .unwrap(),
        1_004..1_006
    );
    assert_holds(&wal, 1_004, &specs);
    drop(wal);
    assert!(
        Wal::seed(dir.path(), seed).is_err(),
        "a log with records is not seeded"
    );
    assert_holds(&open(dir.path()), 1_004, &specs);
}

#[test]
fn a_truncation_cuts_the_tail_durably_and_the_log_goes_on_from_there() {
    let dir = TempDir::new("truncate");
    let wal = open_small(dir.path(), 300);
    let specs: Vec<Spec> = (0..20).map(|i| Spec::new(i, 40)).collect();
    for chunk in specs.chunks(5) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
    }
    let segments = recover::list(dir.path()).unwrap().len();
    assert!(segments >= 4);
    // Nothing to cut.
    wal.truncate_after(Some(20)).unwrap();
    wal.truncate_after(Some(99)).unwrap();
    assert_eq!(wal.last_index(), Some(20));
    // Inside a segment, then across several.
    wal.truncate_after(Some(18)).unwrap();
    assert_eq!(wal.last_id(), Some(id_of(&wal, 18)));
    assert_eq!(wal.next_index(), 19);
    wal.truncate_after(Some(7)).unwrap();
    assert_eq!(wal.last_index(), Some(7));
    assert!(recover::list(dir.path()).unwrap().len() < segments);
    assert_holds(&wal, 1, &specs[..7]);

    // A new leader's records follow, under a higher term.
    let fresh: Vec<Spec> = (0..6)
        .map(|i| Spec {
            term: 50,
            ..Spec::new(100 + i, 33)
        })
        .collect();
    assert_eq!(wal.append(&records(&fresh)).unwrap().wait().unwrap(), 8..14);
    drop(wal);
    let wal = open_small(dir.path(), 300);
    assert_eq!(wal.recovery().cut_bytes, 0);
    let mut expected = specs[..7].to_vec();
    expected.extend(fresh);
    assert_holds(&wal, 1, &expected);

    // All of it.
    wal.truncate_after(None).unwrap();
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.first_index(), None);
    assert_empty(all(&wal));
    assert_empty(recover::list(dir.path()).unwrap());
    assert_eq!(
        wal.append(&records(&specs[..2])).unwrap().wait().unwrap(),
        1..3
    );
}

#[test]
fn a_truncation_cannot_go_below_the_purge_point() {
    let dir = TempDir::new("truncate-purged");
    let wal = open(dir.path());
    let specs: Vec<Spec> = (0..8).map(|i| Spec::new(i, 9)).collect();
    wal.append(&records(&specs)).unwrap().wait().unwrap();
    wal.purge(id_of(&wal, 4)).unwrap();
    assert!(matches!(
        wal.truncate_after(Some(2)),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(wal.truncate_after(None), Err(Error::Invalid(_))));
    wal.truncate_after(Some(4)).unwrap();
    assert_eq!(wal.last_id(), None);
    assert_eq!(wal.next_index(), 5);
    assert_eq!(wal.purged().unwrap().index, 4);
    wal.append(&records(&specs[4..6])).unwrap().wait().unwrap();
    assert_eq!(wal.first_index(), Some(5));
}

#[test]
fn the_committed_position_is_kept_in_memory_only() {
    let dir = TempDir::new("committed");
    let wal = open(dir.path());
    assert_eq!(wal.committed(), None);
    wal.append(&[Spec::new(0, 9).record()])
        .unwrap()
        .wait()
        .unwrap();
    let id = wal.last_id();
    wal.set_committed(id);
    assert_eq!(wal.committed(), id);
    // Nothing of it reaches the directory, whatever the log does next.
    let before: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    wal.set_committed(id);
    let after: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(before.len(), after.len());
    assert!(
        !before
            .iter()
            .any(|n| n.to_string_lossy().contains("commit"))
    );
    drop(wal);
    assert_eq!(open(dir.path()).committed(), None);
}

// ------------------------------------------------------------ syncing

/// A sync hook that waits at a gate, and counts what it is asked to sync.
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
    syncs: AtomicUsize,
    /// The file's length when the last sync began.
    synced_len: AtomicU64,
}

impl Gate {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(open),
            changed: Condvar::new(),
            syncs: AtomicUsize::new(0),
            synced_len: AtomicU64::new(0),
        })
    }

    fn release(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }

    /// Opens the gate when dropped, so that a test that fails with it shut
    /// fails, rather than waits for a sync thread that waits for the gate.
    fn guard(self: &Arc<Self>) -> impl Drop {
        struct Guard(Arc<Gate>);
        impl Drop for Guard {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        Guard(self.clone())
    }

    fn options(self: &Arc<Self>, reports: &Arc<Mutex<Vec<SyncReport>>>) -> Options {
        let gate = self.clone();
        let reports = reports.clone();
        Options {
            sync_hook: Some(Arc::new(move |handle| {
                gate.syncs.fetch_add(1, SeqCst);
                let mut open = gate.open.lock().unwrap();
                while !*open {
                    open = gate.changed.wait(open).unwrap();
                }
                drop(open);
                gate.synced_len.store(handle.file.metadata()?.len(), SeqCst);
                handle.file.sync_data()
            })),
            observer: Some(Arc::new(move |report| {
                reports.lock().unwrap().push(*report);
            })),
            ..Options::default()
        }
    }
}

fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..2_000 {
        if ready() {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for {what}");
}

/// The extent says what the log and its files say.
#[track_caller]
fn assert_extent(wal: &Wal, dir: &Path) {
    let extent = wal.extent();
    let last = wal.last_id().or(wal.purged()).map_or(0, |id| id.index);
    assert_eq!(extent.last(), last, "last");
    assert_eq!(
        extent.first(),
        wal.first_index().unwrap_or_else(|| wal.next_index()),
        "first"
    );
    let on_disk: u64 = recover::list(dir)
        .unwrap()
        .into_iter()
        .map(|first| fs::metadata(dir.join(file_name(first))).unwrap().len())
        .sum();
    assert_eq!(extent.bytes(), on_disk, "bytes");
}

#[test]
fn the_extent_follows_appends_rolls_purges_and_truncations() {
    let dir = TempDir::new("extent");
    let wal = open_small(dir.path(), 300);
    let extent = wal.extent();
    // A log that holds nothing: its first record is index 1.
    assert_eq!(
        (
            extent.first(),
            extent.last(),
            extent.durable(),
            extent.bytes()
        ),
        (1, 0, 0, 0)
    );
    let specs: Vec<Spec> = (0..20).map(|i| Spec::new(i, 40)).collect();
    for chunk in specs.chunks(3) {
        wal.append(&records(chunk)).unwrap().wait().unwrap();
        // Answered, so a sync has covered what was appended.
        assert_eq!(extent.durable(), wal.last_index().unwrap());
        assert_extent(&wal, dir.path());
    }
    assert!(recover::list(dir.path()).unwrap().len() >= 3, "it rolled");
    wal.purge(id_of(&wal, 9)).unwrap();
    assert_eq!(extent.first(), 10);
    assert_extent(&wal, dir.path());
    // A cut takes the durable position down with the last.
    wal.truncate_after(Some(15)).unwrap();
    assert_eq!((extent.last(), extent.durable()), (15, 15));
    assert_extent(&wal, dir.path());
    // A log whose every record is purged starts after the last.
    wal.purge(id_of(&wal, 15)).unwrap();
    assert_eq!((extent.first(), extent.last(), extent.bytes()), (16, 15, 0));
    assert_extent(&wal, dir.path());
    drop(wal);

    // Opened again, it counts what it found as durable, and holds the same.
    let wal = open_small(dir.path(), 300);
    let extent = wal.extent();
    assert_eq!(
        (
            extent.first(),
            extent.last(),
            extent.durable(),
            extent.bytes()
        ),
        (16, 15, 15, 0)
    );
    wal.append(&records(&specs[..4])).unwrap().wait().unwrap();
    assert_eq!((extent.last(), extent.durable()), (19, 19));
    assert_extent(&wal, dir.path());
    drop(wal);
    let wal = open_small(dir.path(), 300);
    assert_eq!(wal.extent().first(), 16);
    assert_extent(&wal, dir.path());
    // The handle outlives the log, at its last values.
    let extent = wal.extent();
    drop(wal);
    assert_eq!((extent.first(), extent.last()), (16, 19));
}

#[test]
fn a_caller_is_answered_only_after_a_sync_that_covers_its_records() {
    let dir = TempDir::new("ack");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let wal = Wal::open(dir.path(), gate.options(&reports)).unwrap();
    let _open_on_drop = gate.guard();
    let spec = Spec::new(0, 5_000);
    let (told, answer) = mpsc::channel();
    let writer = {
        let wal = wal.clone();
        let spec = spec.clone();
        thread::spawn(move || {
            told.send(wal.append(&[spec.record()]).unwrap().wait())
                .unwrap();
        })
    };
    wait_until("the sync to start", || gate.syncs.load(SeqCst) == 1);
    // Written, so a read sees the record, but the sync has not returned: the
    // extent has the record appended and not durable.
    assert_eq!(wal.last_index(), Some(1));
    assert_eq!((wal.extent().last(), wal.extent().durable()), (1, 0));
    assert_holds(&wal, 1, std::slice::from_ref(&spec));
    assert!(
        answer.recv_timeout(Duration::from_millis(150)).is_err(),
        "answered before its sync"
    );
    gate.release();
    assert_eq!(
        answer
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap(),
        1..2
    );
    writer.join().unwrap();
    assert_eq!(wal.extent().durable(), 1);
    // The sync began after the record was written.
    assert!(gate.synced_len.load(SeqCst) >= HEADER_LEN + (HEAD_LEN + 5_000) as u64);
}

#[test]
fn appends_that_arrive_during_a_sync_share_the_next_one() {
    let dir = TempDir::new("group");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let wal = Wal::open(dir.path(), gate.options(&reports)).unwrap();
    let _open_on_drop = gate.guard();
    let first = {
        let wal = wal.clone();
        thread::spawn(move || wal.append(&[Spec::new(0, 100).record()]).unwrap().wait())
    };
    wait_until("the first sync to start", || gate.syncs.load(SeqCst) == 1);
    let others: Vec<_> = (1..=8)
        .map(|i| {
            let wal = wal.clone();
            thread::spawn(move || {
                wal.append(&[Spec::new(i, 100).record()])
                    .unwrap()
                    .wait()
                    .unwrap()
            })
        })
        .collect();
    wait_until("the eight appends to be written", || {
        wal.last_index() == Some(9)
    });
    gate.release();
    assert_eq!(first.join().unwrap().unwrap(), 1..2);
    let mut got: Vec<u64> = others
        .into_iter()
        .map(|t| t.join().unwrap().start)
        .collect();
    got.sort_unstable();
    assert_eq!(
        got,
        (2..=9).collect::<Vec<_>>(),
        "each caller learns its own index"
    );
    // Two syncs: the first alone, one for all eight.
    assert_eq!(gate.syncs.load(SeqCst), 2);
    let reports = reports.lock().unwrap();
    assert_eq!(
        reports.iter().map(|r| r.batches).collect::<Vec<_>>(),
        [1, 8]
    );
    assert_eq!(reports[1].bytes, 8 * (HEAD_LEN as u64 + 100));
}

/// The name of the thread a call was made on, sent with what it was told.
type Told = (Option<String>, Result<(), Error>);

fn told_to(sender: mpsc::Sender<Told>) -> impl FnOnce(Result<(), Error>) + Send + 'static {
    move |result| {
        let name = thread::current().name().map(str::to_owned);
        sender.send((name, result)).unwrap();
    }
}

#[test]
fn a_callback_is_made_on_the_sync_thread_only_after_a_sync_covers_the_records() {
    let dir = TempDir::new("then");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let wal = Wal::open(dir.path(), gate.options(&reports)).unwrap();
    let _open_on_drop = gate.guard();
    let spec = Spec::new(0, 5_000);
    let (told, answer) = mpsc::channel();
    // The indexes come at once, the record is written, the call waits.
    let indexes = wal
        .append_at_then(1, &[spec.record()], told_to(told))
        .unwrap();
    assert_eq!(indexes, 1..2);
    wait_until("the sync to start", || gate.syncs.load(SeqCst) == 1);
    assert_eq!((wal.extent().last(), wal.extent().durable()), (1, 0));
    assert_holds(&wal, 1, std::slice::from_ref(&spec));
    assert!(
        answer.recv_timeout(Duration::from_millis(150)).is_err(),
        "called before its sync"
    );
    gate.release();
    let (thread, result) = answer.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(result.is_ok());
    assert_eq!(thread.as_deref(), Some("wal-flusher"));
    assert_eq!(wal.extent().durable(), 1);
    assert!(gate.synced_len.load(SeqCst) >= HEADER_LEN + (HEAD_LEN + 5_000) as u64);
    // Once, and a later append is called back for itself.
    let (told, answer) = mpsc::channel();
    wal.append_at_then(2, &[Spec::new(1, 7).record()], told_to(told))
        .unwrap();
    assert!(
        answer
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .1
            .is_ok()
    );
    assert!(answer.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn a_callback_shares_the_sync_with_the_waiters_that_arrive_with_it() {
    let dir = TempDir::new("then-group");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let wal = Wal::open(dir.path(), gate.options(&reports)).unwrap();
    let _open_on_drop = gate.guard();
    let first = {
        let wal = wal.clone();
        thread::spawn(move || wal.append(&[Spec::new(0, 100).record()]).unwrap().wait())
    };
    wait_until("the first sync to start", || gate.syncs.load(SeqCst) == 1);
    let (told, answer) = mpsc::channel();
    wal.append_at_then(2, &[Spec::new(1, 100).record()], told_to(told))
        .unwrap();
    let waiter = {
        let wal = wal.clone();
        thread::spawn(move || wal.append(&[Spec::new(2, 100).record()]).unwrap().wait())
    };
    wait_until("both to be written", || wal.last_index() == Some(3));
    gate.release();
    assert_eq!(first.join().unwrap().unwrap(), 1..2);
    assert_eq!(waiter.join().unwrap().unwrap(), 3..4);
    assert!(
        answer
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .1
            .is_ok()
    );
    // Two syncs: the first alone, one for the callback's and the waiter's.
    assert_eq!(gate.syncs.load(SeqCst), 2);
    assert_eq!(
        reports
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.batches)
            .collect::<Vec<_>>(),
        [1, 2]
    );
}

#[test]
fn a_long_call_with_a_callback_is_called_back_once_after_its_last_batch() {
    let dir = TempDir::new("then-long");
    let options = Options {
        max_batch_bytes: 100,
        ..Options::default()
    };
    let wal = Wal::open(dir.path(), options).unwrap();
    let specs: Vec<Spec> = (0..10).map(|i| Spec::new(i, 30)).collect();
    let (told, answer) = mpsc::channel();
    let indexes = wal
        .append_at_then(5, &records(&specs), told_to(told))
        .unwrap();
    assert_eq!(indexes, 5..15);
    assert!(
        answer
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .1
            .is_ok()
    );
    // Everything is durable by then.
    assert_eq!(wal.extent().durable(), 14);
    assert!(answer.recv_timeout(Duration::from_millis(100)).is_err());
    assert_holds(&wal, 5, &specs);
}

#[test]
fn a_callback_is_told_of_a_failed_sync_and_never_of_a_refused_append() {
    let dir = TempDir::new("then-failed");
    let calls = Arc::new(AtomicUsize::new(0));
    let options = {
        let calls = calls.clone();
        Options {
            sync_hook: Some(Arc::new(move |handle| {
                if calls.fetch_add(1, SeqCst) == 0 {
                    return Err(io::Error::other("the disk went away"));
                }
                handle.file.sync_data()
            })),
            ..Options::default()
        }
    };
    let wal = Wal::open(dir.path(), options).unwrap();
    let (told, answer) = mpsc::channel();
    wal.append_at_then(1, &[Spec::new(0, 30).record()], told_to(told))
        .unwrap();
    let (_, result) = answer.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(matches!(result, Err(Error::Failed { .. })), "{result:?}");
    // The log has stopped: an append is refused, and its callback is dropped
    // without being called.
    let (told, answer) = mpsc::channel();
    let refused = wal.append_at_then(2, &[Spec::new(1, 30).record()], told_to(told));
    assert!(matches!(refused, Err(Error::Failed { .. })));
    assert!(answer.recv_timeout(Duration::from_millis(100)).is_err());

    // A gap is refused the same way.
    let dir = TempDir::new("then-gap");
    let wal = open(dir.path());
    wal.append(&[Spec::new(0, 30).record()])
        .unwrap()
        .wait()
        .unwrap();
    let (told, answer) = mpsc::channel();
    let refused = wal.append_at_then(5, &[Spec::new(1, 30).record()], told_to(told));
    assert!(matches!(refused, Err(Error::Gap { .. })));
    assert!(answer.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn an_empty_call_with_a_callback_is_called_back_at_once() {
    let dir = TempDir::new("then-empty");
    let wal = open(dir.path());
    let (told, answer) = mpsc::channel();
    assert_eq!(wal.append_at_then(7, &[], told_to(told)).unwrap(), 7..7);
    // On the calling thread, not the sync thread's.
    let (thread, result) = answer.try_recv().unwrap();
    assert!(result.is_ok());
    assert_ne!(thread.as_deref(), Some("wal-flusher"));
}

#[test]
fn a_failed_sync_stops_every_write_and_leaves_reads() {
    let dir = TempDir::new("failed");
    let calls = Arc::new(AtomicUsize::new(0));
    let options = {
        let calls = calls.clone();
        Options {
            sync_hook: Some(Arc::new(move |handle| {
                if calls.fetch_add(1, SeqCst) == 1 {
                    return Err(io::Error::other("the disk went away"));
                }
                handle.file.sync_data()
            })),
            ..Options::default()
        }
    };
    let wal = Wal::open(dir.path(), options).unwrap();
    let specs: Vec<Spec> = (0..4).map(|i| Spec::new(i, 30)).collect();
    wal.append(&[specs[0].record()]).unwrap().wait().unwrap();
    assert!(!wal.is_failed());
    let lost = wal.append(&[specs[1].record()]).unwrap().wait();
    assert!(matches!(lost, Err(Error::Failed { .. })), "{lost:?}");
    assert!(wal.is_failed());
    // Not retried: a second sync could succeed without the first's bytes on disk.
    assert!(matches!(
        wal.append(&[specs[2].record()]),
        Err(Error::Failed { .. })
    ));
    assert!(matches!(wal.append_at(3, &[]), Err(Error::Failed { .. })));
    assert!(matches!(
        wal.truncate_after(Some(1)),
        Err(Error::Failed { .. })
    ));
    assert!(matches!(
        wal.purge(id_of(&wal, 1)),
        Err(Error::Failed { .. })
    ));
    assert_eq!(calls.load(SeqCst), 2, "the failed sync is not retried");
    assert_eq!(wal.read(1..3, usize::MAX).unwrap().len(), 2);
    drop(wal);
    // What the failure left is an ordinary log on restart.
    assert_eq!(open(dir.path()).last_index(), Some(2));
}

#[test]
fn a_roll_waits_for_the_sync_of_the_segment_it_leaves_before_creating_the_next() {
    let dir = TempDir::new("roll-sync");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let mut options = gate.options(&reports);
    options.segment_bytes = 200;
    let wal = Wal::open(dir.path(), options).unwrap();
    let _open_on_drop = gate.guard();
    let first = {
        let wal = wal.clone();
        thread::spawn(move || wal.append(&[Spec::new(0, 60).record()]).unwrap().wait())
    };
    wait_until("the first sync to start", || gate.syncs.load(SeqCst) == 1);
    // The second record does not fit: the append rolls, and syncs the old
    // segment first, here while the flusher's own sync of it is held.
    let second = {
        let wal = wal.clone();
        thread::spawn(move || wal.append(&[Spec::new(1, 60).record()]).unwrap().wait())
    };
    wait_until("the roll to sync", || gate.syncs.load(SeqCst) == 2);
    // (The log's own state is not read here: the roll holds its lock while it syncs.)
    assert_eq!(
        recover::list(dir.path()).unwrap(),
        [1],
        "the next segment exists before the last is synced"
    );
    gate.release();
    assert_eq!(first.join().unwrap().unwrap(), 1..2);
    assert_eq!(second.join().unwrap().unwrap(), 2..3);
    assert_eq!(recover::list(dir.path()).unwrap(), [1, 2]);
}

#[test]
fn concurrent_writers_get_distinct_indexes_in_log_order() {
    let dir = TempDir::new("writers");
    let wal = open_small(dir.path(), 4_096);
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let wal = wal.clone();
            thread::spawn(move || {
                (0..40)
                    .map(|i| {
                        let spec = Spec::new(w * 1_000 + i, 10 + i % 30);
                        let got = wal.append(&[spec.record()]).unwrap().wait().unwrap();
                        (got.start, spec)
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let mut written: Vec<(u64, Spec)> = writers
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    written.sort_by_key(|w| w.0);
    let indexes: HashSet<u64> = written.iter().map(|w| w.0).collect();
    assert_eq!(indexes.len(), 320);
    assert_eq!(written.first().unwrap().0, 1);
    assert_eq!(written.last().unwrap().0, 320);
    let specs: Vec<Spec> = written.into_iter().map(|w| w.1).collect();
    assert_holds(&wal, 1, &specs);
    drop(wal);
    assert_holds(&open_small(dir.path(), 4_096), 1, &specs);
}

#[tokio::test]
async fn an_append_can_be_awaited() {
    let dir = TempDir::new("async");
    let wal = open(dir.path());
    let spec = Spec::new(0, 100);
    let indexes = wal.append(&[spec.record()]).unwrap().await.unwrap();
    assert_eq!(indexes, 1..2);
    let tasks: Vec<_> = (1..5)
        .map(|i| {
            let wal = wal.clone();
            tokio::spawn(async move {
                wal.append(&[Spec::new(i, 50).record()])
                    .unwrap()
                    .await
                    .unwrap()
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(wal.last_index(), Some(5));
}

// ------------------------------------------------------------ reads against writers

/// A payload that names its own record, so that a reader can tell a record
/// from another one at the same index.
fn body(term: u64, index: u64) -> Vec<u8> {
    let len = 8 + (index * 7 % 40) as usize;
    (0..len)
        .map(|j| ((term * 31 + index * 17 + j as u64) as u8) | 1)
        .collect()
}

#[test]
fn reads_stay_whole_while_the_log_is_appended_cut_and_purged() {
    let dir = TempDir::new("stress");
    let wal = open_small(dir.path(), 1_500);
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|r| {
            let (wal, stop) = (wal.clone(), stop.clone());
            thread::spawn(move || {
                let mut reads = 0u64;
                while !stop.load(SeqCst) {
                    let from = (reads * 5 + r * 3) % 60;
                    let entries = wal
                        .read(from..from + 25, 700)
                        .expect("a read, whatever the writer does");
                    for pair in entries.windows(2) {
                        assert_eq!(pair[1].id.index, pair[0].id.index + 1, "a gap in one read");
                    }
                    for e in &entries {
                        assert_eq!(
                            e.payload.as_ref(),
                            body(e.id.term, e.id.index),
                            "{:?}",
                            e.id
                        );
                    }
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    let mut term = 1;
    for round in 0..120u64 {
        let first = wal.next_index();
        let batch: Vec<Spec> = (0..6)
            .map(|i| Spec {
                term,
                node: 1,
                kind: 0,
                payload: body(term, first + i),
            })
            .collect();
        wal.append(&records(&batch)).unwrap().wait().unwrap();
        if round % 7 == 6 {
            // A new leader replaces the tail.
            let keep = wal.last_index().unwrap() - 4;
            wal.truncate_after(Some(keep)).unwrap();
            term += 1;
        }
        if round % 5 == 4 {
            let last = wal.last_index().unwrap();
            if last > 12 {
                wal.purge(id_of(&wal, last - 8)).unwrap();
            }
        }
    }
    stop.store(true, SeqCst);
    let reads: u64 = readers.into_iter().map(|t| t.join().unwrap()).sum();
    assert!(reads > 0);
}

/// The format byte of the segment file that starts at `first`.
fn format_of(dir: &Path, first: u64) -> u16 {
    let bytes = fs::read(dir.join(file_name(first))).unwrap();
    u16::from_le_bytes([bytes[4], bytes[5]])
}

#[test]
fn a_segment_is_made_in_the_format_the_level_asks_for_when_it_is_made() {
    let dir = TempDir::new("levels");
    let level = Level::default();
    let options = Options {
        segment_bytes: 200,
        level: level.clone(),
        ..Options::default()
    };
    let wal = Wal::open(dir.path(), options.clone()).unwrap();
    let specs: Vec<Spec> = (0..6).map(|i| Spec::new(i, 60)).collect();
    for spec in &specs[..3] {
        wal.append(&[spec.record()]).unwrap().wait().unwrap();
    }
    // Not finalized: release 1's format, the one a node of release 1 reads.
    assert_eq!(wal.segment_format(), 1);
    let before = recover::list(dir.path()).unwrap();
    assert!(before.len() >= 2, "the records roll: {before:?}");
    for first in &before {
        assert_eq!(format_of(dir.path(), *first), 1, "segment {first}");
    }
    // Finalized: the segments made from here on are in this release's format,
    // and the ones that are there stay as they were.
    level.raise(release::RELEASE);
    assert_eq!(
        wal.segment_format(),
        release::formats_at(release::RELEASE).wal_segment
    );
    for spec in &specs[3..] {
        wal.append(&[spec.record()]).unwrap().wait().unwrap();
    }
    let after = recover::list(dir.path()).unwrap();
    assert!(after.len() > before.len(), "{after:?}");
    for first in &before {
        assert_eq!(
            format_of(dir.path(), *first),
            1,
            "segment {first} is as it was"
        );
    }
    let wrote = release::formats_at(release::RELEASE).wal_segment;
    for first in &after[before.len()..] {
        assert_eq!(format_of(dir.path(), *first), wrote, "segment {first}");
    }
    // A log of both reads whole, from a node that has not heard of the
    // finalize yet and from one that has.
    drop(wal);
    for opened in [Level::default(), Level::new(release::RELEASE)] {
        let wal = Wal::open(
            dir.path(),
            Options {
                level: opened,
                ..options.clone()
            },
        )
        .unwrap();
        assert_holds(&wal, 1, &specs);
    }
}

#[test]
fn a_segment_in_a_format_no_build_reads_stops_the_node_and_is_not_cut_as_a_torn_tail() {
    // What a release after this one's last segment looks like to this build,
    // or what this build's looks like to the release before: a good header of
    // a format that is not read. The node must stop, with the file whole.
    let dir = TempDir::new("unread-format");
    {
        let wal = open(dir.path());
        wal.append(&[Spec::new(0, 40).record()])
            .unwrap()
            .wait()
            .unwrap();
    }
    let path = dir.path().join(file_name(1));
    let mut bytes = fs::read(&path).unwrap();
    bytes[4..6].copy_from_slice(&9u16.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..16]);
    bytes[16..20].copy_from_slice(&crc.to_le_bytes());
    fs::write(&path, &bytes).unwrap();
    let error = Wal::open(dir.path(), Options::default()).unwrap_err();
    assert!(
        matches!(&error, Error::Corrupt { reason, .. } if reason.contains("format this version does not read")),
        "{error:?}"
    );
    assert_eq!(
        fs::read(&path).unwrap(),
        bytes,
        "the segment is left as it was"
    );
}

/// The header of a segment of format 1 whose first record is 77, as release 1
/// wrote it (magic, format, two zeros, the index, the checksum): the format a
/// group writes until it is finalized, and the one the release before reads.
const RELEASE_1_HEADER: [u8; 20] = [
    b'H', b'T', b'W', b'L', 1, 0, 0, 0, // magic, format, zeros
    77, 0, 0, 0, 0, 0, 0, 0, // the first index
    219, 238, 54, 0, // the checksum of the sixteen before
];

#[test]
fn a_segment_header_of_format_1_is_what_release_1_wrote_and_is_read() {
    assert_eq!(segment::encode_header(77, 1), RELEASE_1_HEADER);
    assert_eq!(segment::decode_header(&RELEASE_1_HEADER), Ok(77));
}

#[test]
fn a_header_names_the_first_index_it_was_made_for() {
    let header = segment::encode_header(77, 1);
    assert_eq!(segment::decode_header(&header), Ok(77));
    for at in 0..header.len() {
        let mut bad = header;
        bad[at] ^= 1;
        assert!(segment::decode_header(&bad).is_err(), "byte {at}");
    }
    assert_eq!(segment::parse_file_name(&file_name(5)), Some(5));
    assert_eq!(segment::parse_file_name("5.wal"), None);
    assert_eq!(segment::parse_file_name("00000000000000000005.tmp"), None);
    assert_eq!(segment::parse_file_name("purged"), None);
    assert!(file_name(5) < file_name(40) && file_name(40) < file_name(u64::MAX));
}
