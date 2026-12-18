//! The import command run as the program: an export, on a file or on the
//! standard input, becomes a catalog directory that verifies and that a node
//! serves under the UUIDs the export holds.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally::{CatalogStore, verify};
use hashtally_server::import::Summary;
use hashtally_server::{Config, Log, Node, Source};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

/// The UUID ClickHouse's documentation gives, and the 16 bytes it writes for
/// it: the first of the references of the export.
const DOCS_UUID: &str = "61f0c404-5cb3-11e7-907b-a6006ad3dba0";
const DOCS_WIRE: [u8; 16] = [
    0xE7, 0x11, 0xB3, 0x5C, 0x04, 0xC4, 0xF0, 0x61, 0xA0, 0xDB, 0xD3, 0x6A, 0x00, 0xA6, 0x7B, 0x90,
];

/// References in the export.
const REFS: u32 = 40;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-import-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a fresh directory");
        Self(dir)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The 16 bytes ClickHouse writes for reference `r`'s UUID.
fn wire(r: u32) -> [u8; 16] {
    if r == 0 {
        return DOCS_WIRE;
    }
    let mut wire = [0x40 + r as u8; 16];
    wire[3] = 0x11;
    wire[9] = r as u8;
    wire
}

/// The UUID text of `wire`, as the documentation describes it: each half of
/// 8 bytes backwards.
fn text(wire: [u8; 16]) -> String {
    let mut bytes = wire;
    bytes[..8].reverse();
    bytes[8..].reverse();
    let mut hex = String::new();
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("a string takes text");
    }
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The rows of reference `r` at `salt`: 300 distinct rows.
fn rows(r: u32, salt: u32) -> Vec<(u32, u32)> {
    let mut state = u64::from(r * 7 + salt).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..300)
        .map(|i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state % 20_000) as u32, 100 + i * 30)
        })
        .collect()
}

/// The version reference `r` ends at; every third was first exported at an
/// older version, with other rows.
fn version(r: u32) -> u64 {
    1_000 + u64::from(r)
}

/// The export of references `0..REFS`: RowBinaryWithNamesAndTypes of the
/// four columns, ordered by `audio_id, index_version`.
fn export() -> Vec<u8> {
    let mut out = vec![4];
    for text in [
        "audio_id",
        "hash",
        "t_anchor",
        "index_version",
        "UUID",
        "UInt32",
        "UInt32",
        "UInt64",
    ] {
        out.push(text.len() as u8);
        out.extend_from_slice(text.as_bytes());
    }
    for r in 0..REFS {
        let old = (r % 3 == 0).then(|| (version(r) - 500, rows(r, 1)));
        for (version, rows) in old.into_iter().chain([(version(r), rows(r, 0))]) {
            for (hash, time) in rows {
                out.extend_from_slice(&wire(r));
                out.extend_from_slice(&hash.to_le_bytes());
                out.extend_from_slice(&time.to_le_bytes());
                out.extend_from_slice(&version.to_le_bytes());
            }
        }
    }
    out
}

/// Run `hashtally-server import` with `args`, giving it `stdin`.
fn import(args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
        .arg("import")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the program starts");
    let mut input = child.stdin.take().expect("a pipe");
    let stdin = stdin.to_vec();
    let writer = std::thread::spawn(move || {
        // A child that stops early closes the pipe.
        let _ = input.write_all(&stdin);
    });
    let output = child.wait_with_output().expect("the program ends");
    writer.join().expect("the writer ends");
    output
}

/// The JSON lines of a program's standard output.
fn lines(output: &Output) -> Vec<Value> {
    String::from_utf8(output.stdout.clone())
        .expect("UTF-8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("a line of JSON"))
        .collect()
}

fn path(path: &Path) -> &str {
    path.to_str().expect("a UTF-8 path")
}

/// What the export must give: a reference for each of the UUIDs, at its
/// last version, with the rows of that version only.
fn assert_imported(dir: &Path, output: &Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty(), "nothing on the standard error");
    let lines = lines(output);
    let end = lines.last().expect("a line");
    assert_eq!(
        (end["level"].as_str(), end["event"].as_str()),
        (Some("info"), Some("import_finished"))
    );
    let old = u64::from(REFS.div_ceil(3));
    assert_eq!(end["references"], u64::from(REFS));
    assert_eq!(end["rows_read"], (u64::from(REFS) + old) * 300);
    assert_eq!(end["rows_imported"], u64::from(REFS) * 300);
    assert_eq!(end["max_version"], version(REFS - 1));

    assert!(verify::dir(dir).is_clean());
    let store = CatalogStore::open(dir).expect("a store opens it");
    assert_eq!(store.keys().len(), REFS as usize);
    assert_eq!(store.catalog().live_count(), REFS as usize);
    let summary = Summary::from_metadata(store.metadata()).expect("the import's metadata");
    assert_eq!(summary.references, u64::from(REFS));
    assert_eq!(summary.versions_superseded, old);
    assert_eq!(summary.rows_superseded, old * 300);
    assert_eq!(summary.max_version, version(REFS - 1));
}

#[test]
fn an_export_on_a_file_becomes_a_catalog_that_verifies() {
    let scratch = TempDir::new("file");
    let file = scratch.join("export.bin");
    std::fs::write(&file, export()).unwrap();
    let dir = scratch.join("catalog");
    let output = import(
        &[
            "--from",
            path(&file),
            "--dir",
            path(&dir),
            "--progress-s",
            "0",
        ],
        b"",
    );
    assert_imported(&dir, &output);
    let events: Vec<Value> = lines(&output);
    assert_eq!(events[0]["event"], "import_started");
    assert_eq!(
        events[0]["total_bytes"],
        std::fs::metadata(&file).unwrap().len()
    );
    assert_eq!(events.len(), 3, "started, read, finished");
}

#[test]
fn an_export_on_the_standard_input_is_the_same_catalog() {
    let scratch = TempDir::new("stdin");
    let dir = scratch.join("catalog");
    let output = import(&["--from", "-", "--dir", path(&dir)], &export());
    assert_imported(&dir, &output);
    assert_eq!(lines(&output)[0]["total_bytes"], Value::Null);
}

#[test]
fn a_node_serves_the_catalog_under_the_uuids_of_the_export() {
    let scratch = TempDir::new("serve");
    let dir = scratch.join("catalog");
    let output = import(&["--from", "-", "--dir", path(&dir)], &export());
    assert_imported(&dir, &output);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut config = Config::new(Source::Dir {
            path: dir.clone(),
            sync_from: None,
        });
        config.search_threads = 2;
        config.poll = Duration::from_secs(60);
        config.log = Log::off();
        config.tokens = Some(credentials::credentials().token_source());
        let node = Node::start(config).await.expect("a node starts on it");
        let router = node.router();
        let get = |uri: String| {
            let router = router.clone();
            async move {
                let request =
                    credentials::authorized(Request::get(uri).body(Body::empty()).unwrap());
                let response = router.oneshot(request).await.unwrap();
                let status = response.status();
                let body = response.into_body().collect().await.unwrap().to_bytes();
                (status, serde_json::from_slice::<Value>(&body).unwrap())
            }
        };

        // The UUID ClickHouse's documentation gives, from the bytes it writes.
        let (status, found) = get(format!("/v1/refs/{DOCS_UUID}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(found["live"], true);
        assert_eq!(found["version"], version(0));
        assert_eq!(found["rows"], 300, "the rows of the last version only");
        for r in 1..REFS {
            let (status, found) = get(format!("/v1/refs/{}", text(wire(r)))).await;
            assert_eq!(status, StatusCode::OK, "reference {r}");
            assert_eq!(found["version"], version(r), "reference {r}");
        }

        // A clip of the last version of a reference finds it, by its UUID.
        for r in [0, 3, 4, 39] {
            let clip: Vec<u8> = rows(r, 0)
                .iter()
                .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain((t - 40).to_le_bytes()))
                .collect();
            let request = credentials::authorized(
                Request::post("/v1/search").body(Body::from(clip)).unwrap(),
            );
            let response = router.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let found: Value = serde_json::from_slice(&body).unwrap();
            let best = found["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .max_by_key(|c| c["votes"].as_u64())
                .expect("a candidate");
            assert_eq!(best["key"], text(wire(r)), "reference {r}");
            assert_eq!(best["votes"], 300, "reference {r}: every row votes");
        }
        node.stop().await;
    });
}

#[test]
fn an_import_that_cannot_finish_says_so_and_leaves_no_catalog() {
    let scratch = TempDir::new("fail");
    let dir = scratch.join("catalog");

    // An export of another order: the versions of a key come down.
    let mut bytes = export();
    let row = 32;
    let last = bytes.len() - row;
    bytes[last + 24..last + 32].copy_from_slice(&1u64.to_le_bytes());
    let output = import(&["--from", "-", "--dir", path(&dir)], &bytes);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("ordered by audio_id, index_version"),
        "{stderr}"
    );
    let end = lines(&output).pop().expect("a line");
    assert_eq!(
        (end["level"].as_str(), end["event"].as_str()),
        (Some("error"), Some("failed"))
    );
    assert!(!dir.join("MANIFEST").exists());

    // The same directory takes an export that is right; then it is taken.
    let output = import(&["--from", "-", "--dir", path(&dir)], &export());
    assert_imported(&dir, &output);
    let output = import(&["--from", "-", "--dir", path(&dir)], &export());
    assert_eq!(output.status.code(), Some(1));
    assert!(verify::dir(&dir).is_clean(), "the catalog is as it was");

    // A file that is not there, and a command line that is not understood.
    let output = import(
        &[
            "--from",
            path(&scratch.join("none")),
            "--dir",
            path(&scratch.join("x")),
        ],
        b"",
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("cannot open"));
    let output = import(&["--dir", path(&scratch.join("y"))], b"");
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--from is needed"));
    let output = import(&["--help"], b"");
    assert_eq!(output.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("usage: hashtally-server import"));
}
