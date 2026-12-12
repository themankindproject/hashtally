//! The archive backends: one behavioural suite, run against the directory
//! and against an S3-compatible server, and what is particular to each.
//!
//! The S3 half needs a server to talk to, and no test touches real AWS. Point
//! it at one with `HASHTALLY_TEST_S3_ENDPOINT` (`http://127.0.0.1:9000`), and,
//! if the server's are not `minioadmin`, `HASHTALLY_TEST_S3_ACCESS_KEY` and
//! `HASHTALLY_TEST_S3_SECRET_KEY`; the bucket is `HASHTALLY_TEST_S3_BUCKET`
//! (default `hashtally-test`) and must exist. `tests/s3-local.sh` starts one in
//! Docker. Without an endpoint those tests print `SKIPPED` and pass; with
//! `HASHTALLY_REQUIRE_S3` set, as CI can, they fail instead.
//!
//! Each test works under a prefix of its own and removes what it wrote.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use hashtally_server::archive::{
    AnyArchive, Archive, Credentials, DirArchive, Error, S3Archive, S3Config, Stored,
};
use tokio::task::JoinSet;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-archive-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a fresh directory");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `len` bytes from a seed, all values of a byte among them.
fn pattern(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

/// An archive under test, and a directory of the files it reads and writes.
struct Fixture<A> {
    archive: A,
    scratch: TempDir,
    next: AtomicUsize,
}

impl<A: Archive> Fixture<A> {
    fn new(archive: A, name: &str) -> Self {
        Self::with_scratch(archive, TempDir::new(name))
    }

    fn with_scratch(archive: A, scratch: TempDir) -> Self {
        Self {
            archive,
            scratch,
            next: AtomicUsize::new(0),
        }
    }

    /// A path in the scratch directory.
    fn path(&self, name: &str) -> PathBuf {
        self.scratch.0.join(name)
    }

    /// A new file of `bytes` in the scratch directory.
    fn file(&self, bytes: &[u8]) -> PathBuf {
        let path = self.path(&format!(
            "src-{}",
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, bytes).expect("write a source file");
        path
    }

    async fn put_bytes(&self, key: &str, bytes: &[u8]) {
        let src = self.file(bytes);
        self.archive
            .put(key, &src)
            .await
            .unwrap_or_else(|e| panic!("put {key}: {e}"));
    }

    async fn bytes_of(&self, key: &str) -> Vec<u8> {
        let dest = self.path(&format!(
            "dest-{}",
            self.next.fetch_add(1, Ordering::Relaxed)
        ));
        self.archive
            .get(key, &dest)
            .await
            .unwrap_or_else(|e| panic!("get {key}: {e}"));
        std::fs::read(&dest).expect("read what get wrote")
    }

    async fn keys(&self, prefix: &str, after: Option<&str>) -> Vec<String> {
        let listed = self
            .archive
            .list(prefix, after)
            .await
            .unwrap_or_else(|e| panic!("list {prefix:?}: {e}"));
        listed.into_iter().map(|o| o.key).collect()
    }

    /// What the scratch directory holds besides the test's own files: a
    /// download's temporary file left behind would show.
    fn leftovers(&self) -> Vec<String> {
        std::fs::read_dir(&self.scratch.0)
            .expect("read the scratch directory")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".part"))
            .collect()
    }

    /// Delete every object, so that a shared bucket is left as it was.
    async fn cleanup(&self) {
        for key in self.keys("", None).await {
            let _ = self.archive.delete(&key).await;
        }
    }
}

/// What every backend does. Each is run on both, through the macro below.
mod behaviours {
    use super::*;

    pub async fn put_then_get_round_trips<A: Archive>(fx: &Fixture<A>) {
        let data = pattern(1_000_003, 1);
        fx.put_bytes("data/blob.bin", &data).await;
        let dest = fx.path("out.bin");
        let size = fx.archive.get("data/blob.bin", &dest).await.expect("get");
        assert_eq!(size, data.len() as u64);
        assert!(
            std::fs::read(&dest).expect("read") == data,
            "the bytes differ"
        );
    }

    pub async fn empty_objects<A: Archive>(fx: &Fixture<A>) {
        fx.put_bytes("empty", b"").await;
        let info = fx
            .archive
            .head("empty")
            .await
            .expect("head")
            .expect("present");
        assert_eq!(info.size, 0);
        assert_eq!(fx.bytes_of("empty").await, b"");
    }

    pub async fn put_replaces<A: Archive>(fx: &Fixture<A>) {
        fx.put_bytes("k/v", b"first").await;
        fx.put_bytes("k/v", b"second, and longer").await;
        assert_eq!(fx.bytes_of("k/v").await, b"second, and longer");
        fx.put_bytes("k/v", b"3").await;
        assert_eq!(fx.bytes_of("k/v").await, b"3");
        assert_eq!(fx.keys("k/", None).await, ["k/v"]);
    }

    pub async fn missing_get_is_not_found<A: Archive>(fx: &Fixture<A>) {
        let dest = fx.path("never");
        let err = fx
            .archive
            .get("no/such/key", &dest)
            .await
            .expect_err("no object");
        assert!(err.is_not_found(), "{err}");
        // Not a directory-like prefix of an object either.
        fx.put_bytes("a/b", b"x").await;
        let err = fx
            .archive
            .get("a", &dest)
            .await
            .expect_err("a prefix is not an object");
        assert!(err.is_not_found(), "{err}");
        let err = fx
            .archive
            .get("a/b/c", &dest)
            .await
            .expect_err("below an object");
        assert!(err.is_not_found(), "{err}");
        assert!(!dest.exists(), "a failed get created the file");
        assert_eq!(fx.leftovers(), Vec::<String>::new());
    }

    pub async fn get_replaces_the_file_whole<A: Archive>(fx: &Fixture<A>) {
        fx.put_bytes("obj", &pattern(300_000, 2)).await;
        let dest = fx.path("dest");
        std::fs::write(&dest, b"old contents that are not the object").expect("old file");
        let size = fx.archive.get("obj", &dest).await.expect("get");
        assert_eq!(size, 300_000);
        assert!(std::fs::read(&dest).expect("read") == pattern(300_000, 2));
        assert_eq!(fx.leftovers(), Vec::<String>::new());
    }

    pub async fn head_reports_size_and_time<A: Archive>(fx: &Fixture<A>) {
        assert_eq!(fx.archive.head("h/one").await.expect("head"), None);
        fx.put_bytes("h/one", b"12345").await;
        let info = fx
            .archive
            .head("h/one")
            .await
            .expect("head")
            .expect("present");
        assert_eq!((info.key.as_str(), info.size), ("h/one", 5));
        let skew = SystemTime::now()
            .duration_since(info.modified)
            .unwrap_or_else(|e| e.duration());
        assert!(
            skew < Duration::from_secs(120),
            "modified is {skew:?} from now"
        );
        // A prefix of the key is not an object.
        assert_eq!(fx.archive.head("h").await.expect("head"), None);
        assert_eq!(fx.archive.head("h/one/more").await.expect("head"), None);
        fx.archive.delete("h/one").await.expect("delete");
        assert_eq!(fx.archive.head("h/one").await.expect("head"), None);
    }

    pub async fn list_by_prefix<A: Archive>(fx: &Fixture<A>) {
        let keys = ["a/1", "a/2", "a/b/3", "a.b", "ab", "b/1", "c"];
        for key in keys {
            fx.put_bytes(key, key.as_bytes()).await;
        }
        // The byte order of the keys: "." sorts before "/", which sorts
        // before the letters.
        let all = ["a.b", "a/1", "a/2", "a/b/3", "ab", "b/1", "c"];
        assert_eq!(fx.keys("", None).await, all);
        assert_eq!(
            fx.keys("a", None).await,
            ["a.b", "a/1", "a/2", "a/b/3", "ab"]
        );
        assert_eq!(fx.keys("a/", None).await, ["a/1", "a/2", "a/b/3"]);
        assert_eq!(fx.keys("a/b", None).await, ["a/b/3"]);
        assert_eq!(fx.keys("a/1", None).await, ["a/1"]);
        assert_eq!(fx.keys("b/", None).await, ["b/1"]);
        assert_eq!(fx.keys("x", None).await, Vec::<String>::new());
        assert_eq!(fx.keys("a/b/3/", None).await, Vec::<String>::new());
        // A prefix cuts a part short.
        for key in ["log/0001", "log/0002", "log/0010"] {
            fx.put_bytes(key, b"-").await;
        }
        assert_eq!(
            fx.keys("log/00", None).await,
            ["log/0001", "log/0002", "log/0010"]
        );
        assert_eq!(fx.keys("log/001", None).await, ["log/0010"]);
        assert_eq!(
            fx.keys("lo", None).await,
            ["log/0001", "log/0002", "log/0010"]
        );
    }

    pub async fn list_after_a_key<A: Archive>(fx: &Fixture<A>) {
        for key in ["log/0001", "log/0002", "log/0003", "log/0004", "z/1"] {
            fx.put_bytes(key, b"-").await;
        }
        assert_eq!(
            fx.keys("log/", Some("log/0002")).await,
            ["log/0003", "log/0004"]
        );
        assert_eq!(
            fx.keys("log/", Some("log/0004")).await,
            Vec::<String>::new()
        );
        assert_eq!(
            fx.keys("log/", Some("log/00025")).await,
            ["log/0003", "log/0004"]
        );
        assert_eq!(fx.keys("", Some("log/0004")).await, ["z/1"]);
        assert_eq!(fx.keys("", Some("a")).await.len(), 5);
        assert_eq!(fx.keys("", Some("z/1")).await, Vec::<String>::new());
        // A string that is not a key itself, between directories.
        for key in ["d/x/1", "d/y/1", "e/1"] {
            fx.put_bytes(key, b"-").await;
        }
        assert_eq!(fx.keys("d/", Some("d/x/1")).await, ["d/y/1"]);
        assert_eq!(fx.keys("d/", Some("d/x/")).await, ["d/x/1", "d/y/1"]);
        assert_eq!(fx.keys("d/", Some("d/y")).await, ["d/y/1"]);
        assert_eq!(fx.keys("d/", Some("d/z")).await, Vec::<String>::new());
    }

    pub async fn list_reports_sizes<A: Archive>(fx: &Fixture<A>) {
        fx.put_bytes("s/small", &pattern(7, 3)).await;
        fx.put_bytes("s/big", &pattern(70_000, 4)).await;
        let listed = fx.archive.list("s/", None).await.expect("list");
        let seen: Vec<(&str, u64)> = listed.iter().map(|o| (o.key.as_str(), o.size)).collect();
        assert_eq!(seen, [("s/big", 70_000), ("s/small", 7)]);
        let age = SystemTime::now()
            .duration_since(listed[0].modified)
            .unwrap_or_else(|e| e.duration());
        assert!(
            age < Duration::from_secs(120),
            "modified is {age:?} from now"
        );
    }

    pub async fn delete_is_idempotent<A: Archive>(fx: &Fixture<A>) {
        fx.put_bytes("d/x", b"x").await;
        fx.put_bytes("d/y", b"y").await;
        fx.archive.delete("d/x").await.expect("delete");
        assert_eq!(fx.keys("d/", None).await, ["d/y"]);
        fx.archive.delete("d/x").await.expect("a second delete");
        fx.archive
            .delete("never/was")
            .await
            .expect("deleting what is not there");
        // A key that is a prefix of others is not an object, and there is
        // nothing to delete.
        fx.archive.delete("d").await.expect("deleting a prefix");
        assert_eq!(fx.keys("d/", None).await, ["d/y"]);
        let err = fx
            .archive
            .get("d/x", &fx.path("gone"))
            .await
            .expect_err("deleted");
        assert!(err.is_not_found(), "{err}");
    }

    pub async fn put_if_absent_keeps_the_first<A: Archive>(fx: &Fixture<A>) {
        let (first, second) = (fx.file(b"first"), fx.file(b"second"));
        let claim = async |src: &Path| {
            fx.archive
                .put_if_absent("p/k", src)
                .await
                .expect("put_if_absent")
        };
        assert_eq!(claim(&first).await, Stored::New);
        assert_eq!(claim(&second).await, Stored::Existing);
        assert_eq!(fx.bytes_of("p/k").await, b"first");
        // A plain put still replaces.
        fx.archive.put("p/k", &second).await.expect("put");
        assert_eq!(fx.bytes_of("p/k").await, b"second");
        // Once deleted, the key is free.
        fx.archive.delete("p/k").await.expect("delete");
        assert_eq!(claim(&first).await, Stored::New);
        assert_eq!(fx.bytes_of("p/k").await, b"first");
    }

    pub async fn put_if_absent_has_one_winner<A: Archive + Clone + 'static>(fx: &Fixture<A>) {
        let mut racers = JoinSet::new();
        for i in 0..8 {
            let archive = fx.archive.clone();
            let src = fx.file(format!("writer {i}").as_bytes());
            racers.spawn(async move { archive.put_if_absent("race/key", &src).await });
        }
        let mut new = 0;
        while let Some(done) = racers.join_next().await {
            if done.expect("task").expect("put_if_absent") == Stored::New {
                new += 1;
            }
        }
        assert_eq!(new, 1, "exactly one racer writes");
        let body = fx.bytes_of("race/key").await;
        assert!(body.starts_with(b"writer ") && body.len() == 8, "{body:?}");
    }

    pub async fn invalid_keys_are_refused<A: Archive>(fx: &Fixture<A>) {
        let src = fx.file(b"x");
        let dest = fx.path("never");
        let long = "k".repeat(513);
        let bad = [
            "",
            "/a",
            "a/",
            "a//b",
            ".",
            "..",
            "a/../b",
            ".hidden",
            "a b",
            "a?b",
            "a\\b",
            "caf\u{e9}",
            long.as_str(),
        ];
        for key in bad {
            let refused = |e: Error| matches!(e, Error::InvalidKey { .. });
            assert!(
                refused(fx.archive.put(key, &src).await.expect_err("put")),
                "put {key:?}"
            );
            assert!(
                refused(fx.archive.put_if_absent(key, &src).await.expect_err("pia")),
                "pia {key:?}"
            );
            assert!(
                refused(fx.archive.get(key, &dest).await.expect_err("get")),
                "get {key:?}"
            );
            assert!(
                refused(fx.archive.head(key).await.expect_err("head")),
                "head {key:?}"
            );
            assert!(
                refused(fx.archive.delete(key).await.expect_err("delete")),
                "delete {key:?}"
            );
        }
        for prefix in ["/", "a//", "../", "a b"] {
            let e = fx.archive.list(prefix, None).await.expect_err("list");
            assert!(matches!(e, Error::InvalidKey { .. }), "list {prefix:?}");
        }
        let e = fx
            .archive
            .list("", Some("a b"))
            .await
            .expect_err("start_after");
        assert!(matches!(e, Error::InvalidKey { .. }));
        assert_eq!(fx.keys("", None).await, Vec::<String>::new());
        assert!(!dest.exists());
    }

    pub async fn key_characters_round_trip<A: Archive>(fx: &Fixture<A>) {
        let keys = [
            "checkpoints/2026-12-12T16:15:00Z/MANIFEST",
            "k/a-b_c.d=e:f",
            "UPPER/lower/0123456789",
            "seg_00000000000000000042.hts",
        ];
        for key in keys {
            fx.put_bytes(key, key.as_bytes()).await;
        }
        for key in keys {
            assert_eq!(fx.bytes_of(key).await, key.as_bytes(), "{key}");
            let info = fx.archive.head(key).await.expect("head").expect("present");
            assert_eq!(info.size, key.len() as u64);
        }
        let mut sorted = keys.map(str::to_owned);
        sorted.sort();
        assert_eq!(fx.keys("", None).await, sorted);
    }

    pub async fn missing_source_leaves_nothing<A: Archive>(fx: &Fixture<A>) {
        let err = fx
            .archive
            .put("m/key", &fx.path("no-such-file"))
            .await
            .expect_err("no such file");
        assert!(matches!(err, Error::Io { .. }), "{err}");
        let err = fx
            .archive
            .put("m/key", &fx.scratch.0)
            .await
            .expect_err("a directory");
        assert!(matches!(err, Error::Io { .. }), "{err}");
        assert_eq!(fx.archive.head("m/key").await.expect("head"), None);
        assert_eq!(fx.keys("", None).await, Vec::<String>::new());
    }

    pub async fn large_objects_stream<A: Archive>(fx: &Fixture<A>) {
        // Around the sizes where an S3 upload goes from one request to
        // parts: the part size under test is 5 MiB.
        const MIB: usize = 1024 * 1024;
        for (i, len) in [5 * MIB, 5 * MIB + 1, 10 * MIB, 12 * MIB + 123]
            .into_iter()
            .enumerate()
        {
            let data = pattern(len, 10 + i as u64);
            let key = format!("big/{len}");
            fx.put_bytes(&key, &data).await;
            let dest = fx.path(&format!("big-{i}"));
            let size = fx.archive.get(&key, &dest).await.expect("get");
            assert_eq!(size, len as u64, "{key}");
            assert!(
                std::fs::read(&dest).expect("read") == data,
                "{key}: the bytes differ"
            );
            std::fs::remove_file(&dest).expect("remove");
        }
    }

    pub async fn concurrent_writers_and_readers<A: Archive + Clone + 'static>(fx: &Fixture<A>) {
        let mut writers = JoinSet::new();
        for i in 0..16usize {
            let archive = fx.archive.clone();
            let src = fx.file(&pattern(50_000 + i * 1000, i as u64));
            writers.spawn(async move { archive.put(&format!("c/{i:02}"), &src).await });
        }
        while let Some(done) = writers.join_next().await {
            done.expect("task").expect("put");
        }
        let listed = fx.archive.list("c/", None).await.expect("list");
        assert_eq!(listed.len(), 16);
        let mut readers = JoinSet::new();
        for i in 0..16usize {
            let archive = fx.archive.clone();
            let dest = fx.path(&format!("c-{i}"));
            readers.spawn(async move {
                archive.get(&format!("c/{i:02}"), &dest).await.expect("get");
                (i, std::fs::read(dest).expect("read"))
            });
        }
        while let Some(done) = readers.join_next().await {
            let (i, bytes) = done.expect("task");
            assert!(bytes == pattern(50_000 + i * 1000, i as u64), "object {i}");
        }
    }
}

/// Run the behaviours on the backend that `make` returns, as a test each.
macro_rules! shared_suite {
    ($($name:ident),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            let Some(fx) = make(stringify!($name)) else { return };
            behaviours::$name(&fx).await;
            fx.cleanup().await;
        }
    )*};
}

mod directory {
    use super::*;

    // An `Option` like the S3 one's, which skips when there is no server.
    #[expect(
        clippy::unnecessary_wraps,
        reason = "the same shape as s3::make, for the macro"
    )]
    fn make(name: &str) -> Option<Fixture<DirArchive>> {
        // The archive's directory is inside the scratch one, and goes with it.
        let scratch = TempDir::new(name);
        let archive = DirArchive::open(scratch.0.join("archive")).expect("open the archive");
        Some(Fixture::with_scratch(archive, scratch))
    }

    shared_suite!(
        put_then_get_round_trips,
        empty_objects,
        put_replaces,
        missing_get_is_not_found,
        get_replaces_the_file_whole,
        head_reports_size_and_time,
        list_by_prefix,
        list_after_a_key,
        list_reports_sizes,
        delete_is_idempotent,
        put_if_absent_keeps_the_first,
        put_if_absent_has_one_winner,
        invalid_keys_are_refused,
        key_characters_round_trip,
        missing_source_leaves_nothing,
        large_objects_stream,
        concurrent_writers_and_readers,
    );
}

/// The S3 server under test, from the environment; `None` to skip.
struct S3Env {
    endpoint: String,
    credentials: Credentials,
    bucket: String,
}

fn s3_env() -> Option<S3Env> {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let Some(endpoint) = var("HASHTALLY_TEST_S3_ENDPOINT") else {
        assert!(
            std::env::var_os("HASHTALLY_REQUIRE_S3").is_none(),
            "HASHTALLY_REQUIRE_S3 is set, and HASHTALLY_TEST_S3_ENDPOINT is not: \
             there is no S3 server to test against"
        );
        eprintln!(
            "SKIPPED: the S3 suite runs against a local S3-compatible server, and \
             HASHTALLY_TEST_S3_ENDPOINT is not set (tests/s3-local.sh starts one in Docker)"
        );
        return None;
    };
    assert!(
        !endpoint.contains("amazonaws.com"),
        "HASHTALLY_TEST_S3_ENDPOINT is {endpoint}: no test touches real AWS"
    );
    Some(S3Env {
        endpoint,
        credentials: Credentials::new(
            var("HASHTALLY_TEST_S3_ACCESS_KEY").unwrap_or_else(|| "minioadmin".to_owned()),
            var("HASHTALLY_TEST_S3_SECRET_KEY").unwrap_or_else(|| "minioadmin".to_owned()),
        ),
        bucket: var("HASHTALLY_TEST_S3_BUCKET").unwrap_or_else(|| "hashtally-test".to_owned()),
    })
}

/// A prefix no other test, run or process uses.
fn unique_prefix(name: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "t-{}-{}-{nanos:x}-{}/",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
        name.len()
    )
}

fn s3_archive(env: &S3Env, prefix: &str) -> S3Archive {
    let mut config = S3Config::new(env.bucket.clone());
    config.endpoint = Some(env.endpoint.clone());
    config.credentials = Some(env.credentials.clone());
    config.prefix = prefix.to_owned();
    // Parts at S3's smallest, so that a few megabytes make several.
    config.part_size = 5 * 1024 * 1024;
    config.parallel_parts = 3;
    S3Archive::new(config).expect("a valid configuration")
}

mod s3 {
    use super::*;

    fn make(name: &str) -> Option<Fixture<S3Archive>> {
        let env = s3_env()?;
        Some(Fixture::new(s3_archive(&env, &unique_prefix(name)), name))
    }

    shared_suite!(
        put_then_get_round_trips,
        empty_objects,
        put_replaces,
        missing_get_is_not_found,
        get_replaces_the_file_whole,
        head_reports_size_and_time,
        list_by_prefix,
        list_after_a_key,
        list_reports_sizes,
        delete_is_idempotent,
        put_if_absent_keeps_the_first,
        put_if_absent_has_one_winner,
        invalid_keys_are_refused,
        key_characters_round_trip,
        missing_source_leaves_nothing,
        large_objects_stream,
        concurrent_writers_and_readers,
    );

    /// More objects than one page of a listing holds (1,000): the
    /// continuation tokens, which carry characters a query must encode.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn list_spans_pages() {
        let Some(fx) = make("pages") else { return };
        let src = fx.file(b"-");
        let limit = Arc::new(tokio::sync::Semaphore::new(32));
        let mut puts = JoinSet::new();
        for i in 0..1_010 {
            let (archive, src, permit) = (fx.archive.clone(), src.clone(), limit.clone());
            puts.spawn(async move {
                let _permit = permit.acquire().await.expect("semaphore");
                archive.put(&format!("pages/{i:05}"), &src).await
            });
        }
        while let Some(done) = puts.join_next().await {
            done.expect("task").expect("put");
        }
        let keys = fx.keys("pages/", None).await;
        let want: Vec<String> = (0..1_010).map(|i| format!("pages/{i:05}")).collect();
        assert_eq!(keys, want);
        assert_eq!(fx.keys("pages/", Some("pages/01004")).await.len(), 5);
        // Clean up with some concurrency too.
        let mut deletes = JoinSet::new();
        for key in keys {
            let (archive, permit) = (fx.archive.clone(), limit.clone());
            deletes.spawn(async move {
                let _permit = permit.acquire().await.expect("semaphore");
                archive.delete(&key).await
            });
        }
        while let Some(done) = deletes.join_next().await {
            done.expect("task").expect("delete");
        }
    }

    /// Two archives with prefixes in one bucket do not see each other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn prefixes_keep_archives_apart() {
        let Some(env) = s3_env() else { return };
        let (one, two) = (unique_prefix("one"), unique_prefix("two"));
        let (a, b) = (s3_archive(&env, &one), s3_archive(&env, &two));
        let fx = Fixture::new(a.clone(), "apart");
        fx.put_bytes("k", b"from a").await;
        assert_eq!(b.head("k").await.expect("head"), None);
        assert_eq!(b.list("", None).await.expect("list").len(), 0);
        let src = fx.file(b"from b");
        b.put("k", &src).await.expect("put");
        assert_eq!(fx.bytes_of("k").await, b"from a");
        // A prefix without its slash gets one.
        let trimmed = s3_archive(&env, one.trim_end_matches('/'));
        assert_eq!(trimmed.list("", None).await.expect("list").len(), 1);
        a.delete("k").await.expect("delete");
        b.delete("k").await.expect("delete");
    }

    /// The server checks the signature: wrong credentials are refused, and
    /// without retries, since nothing about a 403 passes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wrong_credentials_are_refused() {
        let Some(env) = s3_env() else { return };
        let mut config = S3Config::new(env.bucket.clone());
        config.endpoint = Some(env.endpoint.clone());
        config.credentials = Some(Credentials::new("minioadmin", "not-the-secret"));
        config.prefix = unique_prefix("denied");
        let archive = S3Archive::new(config).expect("config");
        let started = std::time::Instant::now();
        let err = archive.head("k").await.expect_err("refused");
        assert!(
            matches!(
                &err,
                Error::Remote {
                    status: Some(403 | 401),
                    ..
                }
            ),
            "{err}"
        );
        assert!(started.elapsed() < Duration::from_secs(2), "it was retried");
    }
}

/// What is the directory's own.
mod directory_only {
    use super::*;

    fn open(name: &str) -> (TempDir, DirArchive) {
        let root = TempDir::new(name);
        let archive = DirArchive::open(root.0.join("archive")).expect("open");
        (root, archive)
    }

    #[tokio::test]
    async fn a_key_cannot_also_be_a_directory() {
        let (root, archive) = open("conflict");
        let fx = Fixture::new(archive.clone(), "conflict-files");
        fx.put_bytes("a", b"an object").await;
        let src = fx.file(b"below it");
        let err = archive.put("a/b", &src).await.expect_err("a is an object");
        assert!(matches!(err, Error::Conflict { .. }), "{err}");
        let err = archive
            .put_if_absent("a/b/c", &src)
            .await
            .expect_err("a is an object");
        assert!(matches!(err, Error::Conflict { .. }), "{err}");
        archive.delete("a").await.expect("delete");
        fx.put_bytes("a/b", b"below").await;
        let err = archive.put("a", &src).await.expect_err("a/b is an object");
        assert!(matches!(err, Error::Conflict { .. }), "{err}");
        let err = archive
            .put_if_absent("a", &src)
            .await
            .expect_err("a/b is an object");
        assert!(matches!(err, Error::Conflict { .. }), "{err}");
        assert_eq!(fx.keys("", None).await, ["a/b"]);
        assert_eq!(fx.bytes_of("a/b").await, b"below");
        drop(root);
    }

    #[tokio::test]
    async fn objects_are_files_under_the_root_and_nothing_else_is() {
        let (root, archive) = open("layout");
        let fx = Fixture::new(archive.clone(), "layout-files");
        fx.put_bytes("log/0001", b"one").await;
        fx.put_bytes("log/0002", b"two").await;
        let base = root.0.join("archive");
        assert_eq!(
            std::fs::read(base.join("log/0001")).expect("a plain file"),
            b"one"
        );
        // No temporary file is left, and none is listed if one is.
        let tmp = base.join(".tmp");
        assert_eq!(std::fs::read_dir(&tmp).expect("tmp").count(), 0);
        std::fs::write(tmp.join("half-written"), b"x").expect("stray");
        std::fs::write(base.join(".hidden"), b"x").expect("stray");
        std::fs::write(base.join("log/not a key"), b"x").expect("stray");
        std::fs::create_dir(base.join("empty-dir")).expect("an empty directory");
        assert_eq!(fx.keys("", None).await, ["log/0001", "log/0002"]);
        // A delete leaves no object, and the directory it was in is not one.
        archive.delete("log/0001").await.expect("delete");
        archive.delete("log/0002").await.expect("delete");
        assert_eq!(fx.keys("", None).await, Vec::<String>::new());
        assert_eq!(archive.head("log").await.expect("head"), None);
    }

    #[tokio::test]
    async fn open_sweeps_old_temporary_files_and_keeps_objects() {
        let (root, archive) = open("sweep");
        let fx = Fixture::new(archive.clone(), "sweep-files");
        fx.put_bytes("keep/me", b"kept").await;
        let tmp = root.0.join("archive/.tmp");
        let (old, fresh) = (tmp.join("old"), tmp.join("fresh"));
        std::fs::write(&old, b"x").expect("old");
        std::fs::write(&fresh, b"x").expect("fresh");
        let two_days = SystemTime::now() - Duration::from_secs(2 * 24 * 3600);
        std::fs::File::options()
            .write(true)
            .open(&old)
            .expect("open")
            .set_modified(two_days)
            .expect("set the time");
        let again = DirArchive::open(root.0.join("archive")).expect("reopen");
        assert!(!old.exists(), "a day-old temporary file is swept");
        assert!(fresh.exists(), "a recent one may belong to a writer");
        assert_eq!(fx.bytes_of("keep/me").await, b"kept");
        assert_eq!(again.list("", None).await.expect("list").len(), 1);
    }

    #[tokio::test]
    async fn any_archive_is_either() {
        let (_root, dir) = open("any");
        let any = AnyArchive::from(dir);
        let fx = Fixture::new(any, "any-files");
        fx.put_bytes("k", b"through the enum").await;
        assert_eq!(fx.bytes_of("k").await, b"through the enum");
        assert_eq!(fx.keys("", None).await, ["k"]);
        assert_eq!(
            fx.archive
                .put_if_absent("k", &fx.file(b"x"))
                .await
                .expect("put_if_absent"),
            Stored::Existing
        );
    }
}
