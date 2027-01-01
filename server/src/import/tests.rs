use std::path::Path;
use std::sync::{Arc, Mutex};

use hashtally::{Candidate, Catalog, Query, Scratch, SearchOptions};
use serde_json::Value as Json;

use super::*;
use crate::test_dir::TempDir;

const MANIFEST: &str = "MANIFEST";

/// The text and ClickHouse's bytes of the UUID in its documentation.
const DOCS_TEXT: &str = "61f0c404-5cb3-11e7-907b-a6006ad3dba0";
const DOCS_WIRE: [u8; 16] = [
    0xE7, 0x11, 0xB3, 0x5C, 0x04, 0xC4, 0xF0, 0x61, 0xA0, 0xDB, 0xD3, 0x6A, 0x00, 0xA6, 0x7B, 0x90,
];

/// The bytes ClickHouse writes for `key`: the inverse of [`key_of`],
/// from the same page of its documentation.
fn wire_of(key: &Key) -> [u8; 16] {
    let mut wire = *key;
    wire[..8].reverse();
    wire[8..].reverse();
    wire
}

fn string(out: &mut Vec<u8>, text: &str) {
    assert!(text.len() < 128, "a one-byte length");
    out.push(text.len() as u8);
    out.extend_from_slice(text.as_bytes());
}

/// The header of `RowBinaryWithNamesAndTypes` of `columns`.
fn header_of(columns: &[(&str, &str)]) -> Vec<u8> {
    let mut out = vec![columns.len() as u8];
    for (name, _) in columns {
        string(&mut out, name);
    }
    for (_, kind) in columns {
        string(&mut out, kind);
    }
    out
}

/// The rows of one `audio_id` at one `index_version`.
#[derive(Clone, Debug)]
struct Group {
    key: Key,
    version: u64,
    rows: Vec<(u32, u32)>,
}

fn push_group(out: &mut Vec<u8>, group: &Group) {
    for &(hash, time) in &group.rows {
        out.extend_from_slice(&wire_of(&group.key));
        out.extend_from_slice(&hash.to_le_bytes());
        out.extend_from_slice(&time.to_le_bytes());
        out.extend_from_slice(&group.version.to_le_bytes());
    }
}

/// An export of `groups` in the order given.
fn export(groups: &[Group]) -> Vec<u8> {
    let mut out = header_of(&COLUMNS);
    for group in groups {
        push_group(&mut out, group);
    }
    out
}

/// A small deterministic generator (xorshift64).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The groups of `n` references, each with one to three versions of
/// rows (some of them repeated), the versions of a key ascending and
/// the keys in no order that a sort would give.
fn references(seed: u64, n: usize) -> Vec<Group> {
    let mut rng = Rng(seed);
    let mut groups = Vec::new();
    for _ in 0..n {
        let mut key = [0; 16];
        for byte in &mut key {
            *byte = rng.below(256) as u8;
        }
        let mut version = 1 + rng.below(1_000);
        for _ in 0..=rng.below(3) {
            let mut rows: Vec<(u32, u32)> = (0..=rng.below(60))
                .map(|_| (rng.below(400) as u32, rng.below(300) as u32))
                .collect();
            rows.push(rows[0]);
            groups.push(Group { key, version, rows });
            version += 1 + rng.below(1_000);
        }
    }
    groups
}

/// The group of the highest version of each key, in the order the keys
/// first appear.
fn highest(groups: &[Group]) -> Vec<&Group> {
    let mut best: Vec<&Group> = Vec::new();
    for group in groups {
        match best.last_mut() {
            Some(last) if last.key == group.key => *last = group,
            _ => best.push(group),
        }
    }
    best
}

fn config(dir: &Path) -> Config {
    let mut config = Config::new(Input::Stdin, dir.to_path_buf());
    config.log = Log::off();
    config
}

fn import_bytes(bytes: &[u8], config: &Config) -> Result<Summary, Error> {
    import_from(bytes, None, config)
}

/// Queries made of the rows of `groups`, which find them.
fn queries(groups: &[&Group]) -> Vec<Query> {
    groups
        .iter()
        .step_by((groups.len() / 5).max(1))
        .map(|group| Query::from_pairs(group.rows.iter().copied(), Some(64)))
        .collect()
}

fn search(catalog: &Catalog, query: &Query) -> Vec<Candidate> {
    let mut options = SearchOptions::default();
    options.min_total_votes = 3;
    catalog
        .search(query, &options, &mut Scratch::new())
        .expect("a search")
}

#[test]
fn a_uuid_is_read_as_clickhouse_writes_it() {
    // The example of ClickHouse's documentation, whose text is known.
    assert_eq!(Uuid(key_of(&DOCS_WIRE)).to_string(), DOCS_TEXT);
    // The one of the server's own UUID test, written out by hand: each
    // half of the text's 8 bytes, backwards.
    let wire = [
        0x9F, 0x46, 0xCB, 0xD9, 0x5B, 0xAD, 0x8F, 0x0F, 0x0E, 0x95, 0x28, 0x77, 0x86, 0x70, 0x65,
        0xA1,
    ];
    assert_eq!(
        Uuid(key_of(&wire)).to_string(),
        "0f8fad5b-d9cb-469f-a165-70867728950e"
    );
    assert_eq!(
        Uuid(key_of(&[0; 16])).to_string(),
        Uuid([0; 16]).to_string()
    );
    assert_eq!(key_of(&[0xFF; 16]), [0xFF; 16]);
    // Not the whole 16 bytes reversed, and not as they stand.
    assert_ne!(key_of(&DOCS_WIRE), DOCS_WIRE);
    assert_eq!(wire_of(&key_of(&DOCS_WIRE)), DOCS_WIRE);
}

/// An import of an export equals the same rows written one by one with
/// `CatalogStore::upsert`, which is what the write API does with them: the
/// same keys, versions, ids and rows, and the same answers to searches. The
/// build runs in chunks of 70 rows, so that its merges go three levels deep.
#[test]
fn an_import_equals_the_same_rows_written_one_by_one() {
    let groups = references(0x1357_9BDF, 80);
    assert!(
        groups.len() > 120,
        "{} groups: references with several versions",
        groups.len()
    );
    let kept = highest(&groups);
    let bytes = export(&groups);
    let scratch = TempDir::new("equal");

    let mut want = CatalogStore::create(scratch.join("api")).unwrap();
    for group in &kept {
        want.upsert(group.key, group.version, group.rows.iter().copied())
            .unwrap();
    }
    want.compact().unwrap();

    let mut config = config(&scratch.join("import"));
    config.chunk_rows = Some(70);
    let summary = import_bytes(&bytes, &config).unwrap();
    let got = CatalogStore::open(scratch.join("import")).unwrap();

    assert_eq!(got.keys(), want.keys());
    let (got_catalog, want_catalog) = (got.catalog(), want.catalog());
    assert_eq!(
        got_catalog.reference_count(),
        want_catalog.reference_count()
    );
    assert_eq!(got_catalog.live_count(), want_catalog.live_count());
    assert_eq!(got_catalog.live_count(), kept.len());
    assert_eq!(got_catalog.posting_count(), want_catalog.posting_count());
    assert_eq!(got_catalog.segment_count(), 1);
    for (a, b) in got_catalog.segments().zip(want_catalog.segments()) {
        assert_eq!(a, b, "the postings");
    }
    for query in queries(&kept) {
        let found = search(want_catalog, &query);
        assert_ne!(found.len(), 0);
        assert_eq!(search(got_catalog, &query), found);
    }
    for group in &kept {
        assert_eq!(got.keys().version(&group.key), Some(group.version));
    }

    assert_eq!(summary.references, kept.len() as u64);
    assert_eq!(
        summary.rows_read,
        groups.iter().map(|g| g.rows.len() as u64).sum::<u64>()
    );
    assert_eq!(
        summary.rows_imported(),
        kept.iter().map(|g| g.rows.len() as u64).sum::<u64>()
    );
    assert_eq!(
        summary.versions_superseded,
        (groups.len() - kept.len()) as u64
    );
    assert_eq!(
        summary.max_version,
        groups.iter().map(|g| g.version).max().unwrap()
    );
    assert_eq!(Summary::from_metadata(got.metadata()), Some(summary));
}

/// Every version of every reference written one by one gives the same
/// answers by key: the import keeps the highest version, as upserts do.
#[test]
fn the_highest_version_of_each_key_is_what_upserts_leave() {
    let groups = references(0x2468_ACE0, 60);
    let scratch = TempDir::new("versions");
    let mut api = CatalogStore::create(scratch.join("api")).unwrap();
    for group in &groups {
        api.upsert(group.key, group.version, group.rows.iter().copied())
            .unwrap();
    }
    import_bytes(&export(&groups), &config(&scratch.join("import"))).unwrap();
    let imported = CatalogStore::open(scratch.join("import")).unwrap();
    assert_eq!(imported.keys().len(), api.keys().len());

    // A candidate as the key that names it, whatever its id.
    let by_key = |store: &CatalogStore, query: &Query| {
        let mut found: Vec<(Key, Candidate)> = search(store.catalog(), query)
            .into_iter()
            .map(|mut c| {
                let key = *store.keys().key(c.reference).expect("a key");
                c.reference = 0;
                (key, c)
            })
            .collect();
        found.sort_by_key(|(key, _)| *key);
        found
    };
    let kept = highest(&groups);
    for query in queries(&kept) {
        let found = by_key(&api, &query);
        assert_ne!(found.len(), 0);
        assert_eq!(by_key(&imported, &query), found);
    }
    for group in &kept {
        assert_eq!(
            imported.keys().version(&group.key),
            api.keys().version(&group.key)
        );
    }
}

#[test]
fn an_export_read_in_odd_pieces_is_the_same_export() {
    struct Pieces<'a>(&'a [u8], usize);
    impl Read for Pieces<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            let n = self.0.len().min(out.len()).min(self.1);
            out[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }
    let groups = references(0x0BAD_CAFE, 12);
    let bytes = export(&groups);
    let scratch = TempDir::new("pieces");
    let want = import_bytes(&bytes, &config(&scratch.join("whole"))).unwrap();
    let whole = CatalogStore::open(scratch.join("whole")).unwrap();
    for (i, size) in [1, 7, 31, 32, 33, 1000].into_iter().enumerate() {
        let dir = scratch.join(&format!("pieces-{i}"));
        let got = import_from(Pieces(&bytes, size), None, &config(&dir)).unwrap();
        assert_eq!(got, want, "pieces of {size}");
        let store = CatalogStore::open(&dir).unwrap();
        assert_eq!(store.keys(), whole.keys(), "pieces of {size}");
        for (a, b) in store.catalog().segments().zip(whole.catalog().segments()) {
            assert_eq!(a, b, "pieces of {size}");
        }
    }
}

#[test]
fn a_header_that_is_not_the_exports_is_refused_and_nothing_is_made() {
    let scratch = TempDir::new("header");
    let row = {
        let mut out = Vec::new();
        push_group(
            &mut out,
            &Group {
                key: [1; 16],
                version: 1,
                rows: vec![(1, 2)],
            },
        );
        out
    };
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", Vec::new()),
        ("columns swapped", {
            let mut c = COLUMNS;
            c.swap(1, 2);
            header_of(&c)
        }),
        ("a name that differs", {
            let mut c = COLUMNS;
            c[0].0 = "audio";
            header_of(&c)
        }),
        ("hash is a UInt64", {
            let mut c = COLUMNS;
            c[1].1 = "UInt64";
            header_of(&c)
        }),
        ("a nullable UUID", {
            let mut c = COLUMNS;
            c[0].1 = "Nullable(UUID)";
            header_of(&c)
        }),
        ("three columns", header_of(&COLUMNS[..3])),
        ("five columns", {
            let mut c = COLUMNS.to_vec();
            c.push(("extra", "UInt8"));
            header_of(&c)
        }),
        ("a header cut off", header_of(&COLUMNS)[..20].to_vec()),
        ("plain RowBinary", row.clone()),
        ("a name that is huge", vec![4, 0xFF, 0xFF, 0xFF, 0x7F]),
        ("a length that never ends", vec![0x80; 12]),
    ];
    for (what, bytes) in cases {
        let dir = scratch.join("store");
        let e = import_bytes(&bytes, &config(&dir)).unwrap_err();
        assert!(matches!(e, Error::Header(_)), "{what}: {e}");
        assert!(!dir.exists(), "{what}: no directory is made");
    }
}

/// After each refusal the directory has no manifest, and an import of a
/// good export goes into it.
#[test]
fn an_export_that_breaks_the_order_is_refused() {
    let at = |key: u8, version: u64, rows: usize| Group {
        key: [key; 16],
        version,
        rows: (0..rows as u32).map(|i| (i, i)).collect(),
    };
    let scratch = TempDir::new("order");
    let dir = scratch.join("store");
    let good = export(&[at(1, 5, 2), at(2, 1, 2), at(2, 9, 3)]);

    // A version that goes down, at its first row (row 5, counting from 1).
    let e = import_bytes(
        &export(&[at(1, 5, 2), at(2, 9, 2), at(2, 3, 1)]),
        &config(&dir),
    );
    assert!(
        matches!(
            e,
            Err(Error::Order {
                row: 5,
                version: 3,
                previous: 9,
                ..
            })
        ),
        "{e:?}"
    );
    assert!(!dir.join(MANIFEST).exists());

    // An audio_id that comes again, whatever versions.
    for again in [2, 5, 9] {
        let e = import_bytes(
            &export(&[at(1, 5, 2), at(2, 9, 2), at(1, again, 1)]),
            &config(&dir),
        );
        assert!(
            matches!(e, Err(Error::Grouping { row: 5, .. })),
            "version {again}: {e:?}"
        );
        assert!(!dir.join(MANIFEST).exists());
    }
    let text = import_bytes(
        &export(&[at(1, 5, 1), at(2, 9, 1), at(1, 6, 1)]),
        &config(&dir),
    )
    .unwrap_err()
    .to_string();
    assert!(
        text.contains("01010101-0101-0101-0101-010101010101"),
        "{text}"
    );
    assert!(
        text.contains("ordered by audio_id, index_version"),
        "{text}"
    );

    // A reference over the limit, at the row that goes over it.
    let mut limited = config(&dir);
    limited.max_rows = 3;
    let e = import_bytes(&export(&[at(1, 5, 3), at(2, 1, 4)]), &limited);
    assert!(
        matches!(
            e,
            Err(Error::TooManyRows {
                row: 7,
                limit: 3,
                ..
            })
        ),
        "{e:?}"
    );
    // Rows of versions that are replaced count against the limit too:
    // they are held.
    assert!(import_bytes(&export(&[at(1, 5, 3), at(1, 6, 3)]), &limited).is_ok());
    let _ = std::fs::remove_dir_all(&dir);

    // No rows at all.
    let e = import_bytes(&export(&[]), &config(&dir));
    assert!(matches!(e, Err(Error::Empty)), "{e:?}");
    assert!(!dir.join(MANIFEST).exists());

    // And the directory is free for an export that is in order.
    let summary = import_bytes(&good, &config(&dir)).unwrap();
    assert_eq!((summary.references, summary.rows_read), (2, 7));
    assert_eq!(
        (summary.rows_superseded, summary.versions_superseded),
        (2, 1)
    );
}

/// An export cut inside a row names the row, wherever in the row; one
/// cut between rows is a shorter export.
#[test]
fn an_export_that_ends_inside_a_row_is_refused() {
    let group = Group {
        key: [7; 16],
        version: 3,
        rows: (0..4).map(|i| (i, i)).collect(),
    };
    let bytes = export(&[group]);
    let scratch = TempDir::new("cut");
    let dir = scratch.join("store");
    let header = bytes.len() - 4 * ROW;
    for cut in 1..ROW {
        let e = import_bytes(&bytes[..bytes.len() - cut], &config(&dir));
        assert!(
            matches!(e, Err(Error::Truncated { row: 4 })),
            "cut {cut}: {e:?}"
        );
        assert!(!dir.join(MANIFEST).exists(), "cut {cut}");
    }
    let summary = import_bytes(&bytes[..header + 3 * ROW], &config(&dir)).unwrap();
    assert_eq!(summary.rows_read, 3);
}

#[test]
fn a_directory_with_a_catalog_is_refused_and_left_alone() {
    let scratch = TempDir::new("taken");
    let dir = scratch.join("store");
    let bytes = export(&references(0xFEED, 3));
    import_bytes(&bytes, &config(&dir)).unwrap();
    let before = std::fs::read(dir.join(MANIFEST)).unwrap();
    let e = import_bytes(&bytes, &config(&dir)).unwrap_err();
    assert!(
        matches!(&e, Error::Store { source: StorageError::Io(io), .. }
                if io.kind() == io::ErrorKind::AlreadyExists),
        "{e:?}"
    );
    assert_eq!(std::fs::read(dir.join(MANIFEST)).unwrap(), before);
    assert!(verify::dir(&dir).is_clean());
}

#[test]
fn the_summary_is_saved_in_the_metadata_and_read_back() {
    let summary = Summary {
        rows_read: 488_000_000,
        rows_superseded: 1_234,
        references: 119_600,
        versions_superseded: 77,
        max_version: u64::MAX - 1,
    };
    let json: Json = serde_json::from_slice(&summary.metadata()).unwrap();
    assert_eq!(json["import"]["rows_read"], 488_000_000);
    assert_eq!(json["import"]["max_version"], u64::MAX - 1);
    assert_eq!(Summary::from_metadata(&summary.metadata()), Some(summary));
    // A member beside `import`, such as a later ticket's log position.
    let more = br#"{"lsn": 17, "import": {"rows_read": 1, "rows_superseded": 0,
            "references": 1, "versions_superseded": 0, "max_version": 9, "source": "x"}}"#;
    assert_eq!(Summary::from_metadata(more).map(|s| s.max_version), Some(9));
    assert_eq!(Summary::from_metadata(b""), None);
    assert_eq!(Summary::from_metadata(br#"{"lsn": 17}"#), None);
}

/// A sink the test reads back.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Capture {
    fn lines(&self) -> Vec<Json> {
        let bytes = self.0.lock().unwrap().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("a line of JSON"))
            .collect()
    }
}

#[test]
fn progress_and_the_end_are_logged_as_json_lines() {
    let groups = references(0xAB, 30);
    let bytes = export(&groups);
    let scratch = TempDir::new("log");
    let capture = Capture::default();
    let mut config = config(&scratch.join("store"));
    config.log = Log::to(capture.clone());
    // Due at every buffer.
    config.progress = Duration::from_nanos(1);
    let summary = import_from(&bytes[..], Some(bytes.len() as u64), &config).unwrap();
    let lines = capture.lines();
    let events: Vec<&str> = lines.iter().map(|l| l["event"].as_str().unwrap()).collect();
    assert_eq!(events.first(), Some(&"import_started"));
    assert!(events.contains(&"import_progress"), "{events:?}");
    assert_eq!(
        events[events.len() - 2..],
        ["import_read", "import_finished"],
        "{events:?}"
    );
    let progress = lines
        .iter()
        .find(|l| l["event"] == "import_progress")
        .unwrap();
    assert_eq!(progress["total_bytes"], bytes.len());
    assert!(progress["percent"].as_f64().unwrap() > 0.0);
    let end = lines.last().unwrap();
    assert_eq!(end["level"], "info");
    assert_eq!(end["rows_read"], summary.rows_read);
    assert_eq!(end["references"], summary.references);
    assert_eq!(end["rows_imported"], summary.rows_imported());
    assert!(end["postings"].as_u64().unwrap() > 0);
    assert!(end["files_verified"].as_u64().unwrap() >= 3);

    // Without a total there is no percentage; progress 0 logs none.
    let mut quiet = config.clone();
    quiet.progress = Duration::ZERO;
    let again = Capture::default();
    quiet.log = Log::to(again.clone());
    quiet.dir = scratch.join("again");
    import_from(&bytes[..], None, &quiet).unwrap();
    assert!(
        again
            .lines()
            .iter()
            .all(|l| l["event"] != "import_progress")
    );

    // A refusal is logged as an error, with the reason.
    let failed = Capture::default();
    let mut bad = config.clone();
    bad.log = Log::to(failed.clone());
    bad.dir = scratch.join("bad");
    bad.from = Input::File(scratch.join("not-there"));
    run(&bad).unwrap_err();
    let lines = failed.lines();
    assert_eq!(
        (lines[0]["level"].as_str(), lines[0]["event"].as_str()),
        (Some("error"), Some("failed"))
    );
    assert!(lines[0]["error"].as_str().unwrap().contains("cannot open"));
}

#[test]
fn the_command_line_reads_into_a_config() {
    let args = |line: &str| Config::from_args(line.split_whitespace().map(String::from));
    let config = args(
        "--from /x/export.bin --dir /c --max-rows 5 --chunk-rows 9 --progress-s 0 --no-verify",
    )
    .unwrap()
    .unwrap();
    assert_eq!(config.from, Input::File("/x/export.bin".into()));
    assert_eq!(config.dir, PathBuf::from("/c"));
    assert_eq!((config.max_rows, config.chunk_rows), (5, Some(9)));
    assert!(config.progress.is_zero() && !config.verify);
    let config = args("--from - --dir /c").unwrap().unwrap();
    assert_eq!(config.from, Input::Stdin);
    assert_eq!((config.max_rows, config.chunk_rows), (MAX_ROWS, None));
    assert!(config.verify);
    assert!(args("--help").unwrap().is_none());
    for bad in [
        "--dir /c",
        "--from /x",
        "--from /x --dir /c --max-rows 0",
        "--from /x --dir /c --chunk-rows 0",
        "--from /x --dir /c --max-rows many",
        "--from /x --dir",
        "--from /x --dir /c --frobnicate",
    ] {
        assert!(args(bad).is_err(), "{bad}");
    }
}
