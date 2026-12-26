//! Archived checkpoints: what an upload sends, what a restore reads back, and
//! what the archive holds after a crash, a refusal or two uploaders at once.
//!
//! The checkpoints are made with the library (a store, a position in the
//! manifest's metadata, a save), as a node's are, and uploaded to a
//! directory archive that a probe wraps: it counts the bytes each put sends and
//! can fail or stop a call. The same upload goes to a scripted S3 server in
//! `tests/archived_checkpoints.rs`.
#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use hashtally::{CatalogStore, ReferenceDigest, ReferenceDigests, verify};
use hashtally_server::archive::checkpoints::{
    Description, Error, Outcome, Uploader, describe, fetch, list, point_key,
};
use hashtally_server::archive::{self, Archive, DirArchive, ObjectInfo, Stored};

/// A scratch directory removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base =
            std::env::var_os("HASHTALLY_TEST_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = base.join(format!(
            "hashtally-checkpoints-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a directory");
        Self(dir)
    }

    fn sub(&self, name: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(&path).expect("a directory");
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// What a checkpoint's manifest records: the log position, as a node writes
/// it (see `checkpoint.rs`): `HTCP`, the format, two bytes of zeros, then the
/// term, the node and the index; format 2 adds the group's membership as JSON.
fn metadata(term: u64, node: u64, index: u64, group: bool) -> Vec<u8> {
    let mut bytes = b"HTCP".to_vec();
    bytes.extend_from_slice(&(if group { 2u16 } else { 1u16 }).to_le_bytes());
    bytes.extend_from_slice(&[0, 0]);
    for word in [term, node, index] {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    if group {
        bytes
            .extend_from_slice(br#"{"log_id":null,"membership":{"configs":[[1,2,3]],"nodes":{}}}"#);
    }
    bytes
}

fn key(n: u32) -> [u8; 16] {
    let mut key = [7; 16];
    key[12..].copy_from_slice(&n.to_be_bytes());
    key
}

fn rows(n: u32) -> Vec<(u32, u32)> {
    (0..80).map(|i| (n * 31 + i * 17 % 4093, i * 5)).collect()
}

/// A store in `dir` that holds the references `refs`, saved as a checkpoint at
/// log position `index`.
fn store(dir: &Path, refs: Range<u32>, index: u64, group: bool) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a store");
    store.set_spill_postings(0);
    grow(&mut store, refs, index, group);
    store
}

/// Add the references `refs` and save a checkpoint at `index`.
fn grow(store: &mut CatalogStore, refs: Range<u32>, index: u64, group: bool) {
    for n in refs {
        store.upsert(key(n), 1, rows(n)).expect("an upsert");
    }
    store.set_metadata(metadata(1, 1, index, group));
    store.save().expect("a save");
}

/// What a checkpoint directory holds: the digest of every live reference.
fn digests(dir: &Path) -> Vec<ReferenceDigest> {
    let store = CatalogStore::open(dir).expect("a store opens from the directory");
    ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .collect()
}

/// What a store holds, as `digests` reads a directory: the digest of every live
/// reference.
fn held(store: &CatalogStore) -> Vec<ReferenceDigest> {
    ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .collect()
}

/// A pin of `store`'s directory, as a node makes one: hard links.
fn pin(store: &Path, into: &Path) -> PathBuf {
    hashtally::replica::link(store, into).expect("a pin");
    into.to_owned()
}

// ----------------------------------------------------------------- the probe

/// What a call of the probe's does.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// A 503 the backend gave up on.
    Busy,
    /// A 403.
    Forbidden,
    /// A local file that cannot be read.
    Disk,
    /// The call never returns: the process was killed here.
    Hang,
}

#[derive(Default)]
struct State {
    /// Every object put as new: its key and its length.
    puts: Vec<(String, u64)>,
    /// Calls so far.
    heads: usize,
    put_calls: usize,
    lists: usize,
    /// Fail the n-th call (1 for the first) of an operation.
    fail: Vec<(&'static str, usize, Fault)>,
    /// How many calls were made when a fault fired.
    fired: Vec<&'static str>,
    /// Yield to the scheduler before each call, so that uploads interleave.
    interleave: bool,
}

/// A directory archive that counts and can fail.
#[derive(Clone)]
struct Probe {
    inner: DirArchive,
    state: Arc<Mutex<State>>,
}

impl Probe {
    fn new(root: &Path) -> Self {
        Self {
            inner: DirArchive::open(root).expect("an archive"),
            state: Arc::new(Mutex::new(State::default())),
        }
    }

    fn fail(&self, op: &'static str, nth: usize, fault: Fault) {
        self.state.lock().unwrap().fail.push((op, nth, fault));
    }

    fn interleave(&self) {
        self.state.lock().unwrap().interleave = true;
    }

    fn puts(&self) -> Vec<(String, u64)> {
        self.state.lock().unwrap().puts.clone()
    }

    fn put_bytes(&self) -> u64 {
        self.puts().iter().map(|(_, len)| len).sum()
    }

    fn put_calls(&self) -> usize {
        self.state.lock().unwrap().put_calls
    }

    fn clear(&self) {
        let mut state = self.state.lock().unwrap();
        state.puts.clear();
        state.heads = 0;
        state.put_calls = 0;
        state.lists = 0;
        state.fail.clear();
    }

    /// The call every operation starts with: count it, and fire a fault that
    /// is due.
    async fn enter(&self, op: &'static str) -> Result<(), archive::Error> {
        let (nth, interleave) = {
            let mut state = self.state.lock().unwrap();
            let n = match op {
                "head" => &mut state.heads,
                "list" => &mut state.lists,
                _ => &mut state.put_calls,
            };
            *n += 1;
            let nth = *n;
            (nth, state.interleave)
        };
        if interleave {
            tokio::task::yield_now().await;
        }
        let fault = {
            let mut state = self.state.lock().unwrap();
            let found = state.fail.iter().position(|&(o, n, _)| o == op && n == nth);
            found.map(|i| {
                let (_, _, fault) = state.fail.remove(i);
                state.fired.push(op);
                fault
            })
        };
        match fault {
            None => Ok(()),
            Some(Fault::Busy) => Err(archive::Error::Remote {
                op: "put",
                status: Some(503),
                code: "SlowDown".into(),
                message: "reduce your request rate".into(),
            }),
            Some(Fault::Forbidden) => Err(archive::Error::Remote {
                op: "put",
                status: Some(403),
                code: "AccessDenied".into(),
                message: "access denied".into(),
            }),
            Some(Fault::Disk) => Err(archive::Error::Io {
                op: "open",
                path: PathBuf::from("/the/file"),
                source: std::io::Error::other("an unreadable file"),
            }),
            Some(Fault::Hang) => std::future::pending().await,
        }
    }
}

impl Archive for Probe {
    async fn put(&self, key: &str, path: &Path) -> Result<(), archive::Error> {
        self.enter("put").await?;
        let len = fs::metadata(path).map_or(0, |m| m.len());
        self.inner.put(key, path).await?;
        self.state.lock().unwrap().puts.push((key.to_owned(), len));
        Ok(())
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, archive::Error> {
        self.enter("put").await?;
        let len = fs::metadata(path).map_or(0, |m| m.len());
        let stored = self.inner.put_if_absent(key, path).await?;
        if stored == Stored::New {
            self.state.lock().unwrap().puts.push((key.to_owned(), len));
        }
        Ok(stored)
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, archive::Error> {
        self.inner.get(key, path).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, archive::Error> {
        self.enter("head").await?;
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, archive::Error> {
        self.enter("list").await?;
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, key: &str) -> Result<(), archive::Error> {
        self.inner.delete(key).await
    }
}

/// An uploader to `probe` for `node`, with a scratch directory of its own.
fn uploader(probe: &Probe, node: u64, scratch: &Path) -> Uploader<Probe> {
    Uploader::new(probe.clone(), Some(node), scratch)
}

/// Every object key in the archive.
async fn objects(probe: &Probe) -> BTreeSet<String> {
    probe
        .inner
        .list("", None)
        .await
        .expect("a listing")
        .into_iter()
        .map(|o| o.key)
        .collect()
}

/// The objects under a prefix.
async fn under(probe: &Probe, prefix: &str) -> Vec<ObjectInfo> {
    probe.inner.list(prefix, None).await.expect("a listing")
}

/// Restore: fetch the checkpoint `point` names into a new directory, and check
/// what a restore checks. The directory.
async fn restore(probe: &Probe, key: &str, dir: &Dir, name: &str) -> (Description, PathBuf) {
    let scratch = dir.sub("scratch");
    let description = describe(probe, key, &scratch).await.expect("a description");
    let dest = dir.sub(name);
    let fetched = fetch(probe, &description, &dest, 3).await.expect("a fetch");
    assert_eq!(fetched.files, description.files.len());
    assert_eq!(fetched.bytes, description.total_bytes());
    let report = verify::dir(&dest);
    assert!(report.is_clean(), "{:?}", report.faults);
    assert_eq!(
        report.files_verified,
        description.files.len() + 1,
        "every file and the manifest"
    );
    (description, dest)
}

fn is_remote(e: &Error, status: u16) -> bool {
    matches!(e, Error::Archive(archive::Error::Remote { status: Some(s), .. }) if *s == status)
}

// ------------------------------------------------------------------ the tests

#[tokio::test]
async fn an_archived_checkpoint_restores_into_an_empty_directory() {
    for group in [false, true] {
        let dir = Dir::new("restores");
        let source = dir.sub("source");
        let live = store(&source, 0..40, 500, group);
        let pinned = pin(&source, &dir.0.join("pin"));
        let probe = Probe::new(&dir.sub("archive"));
        let up = uploader(&probe, 2, &dir.sub("work"));
        let outcome = up.archive_dir(&pinned, None).await.expect("an upload");
        assert!(outcome.committed);
        assert_eq!(outcome.kept_files, 0, "an empty archive has none of it");
        assert_eq!(outcome.uploaded_files, outcome.files);

        let points = list(&probe, None).await.expect("a listing");
        assert_eq!(points.len(), 1);
        assert_eq!((points[0].index, points[0].term), (500, 1));
        assert_eq!(points[0].key, outcome.key);

        let (description, dest) = restore(&probe, &points[0].key, &dir, "restored").await;
        assert_eq!(description.position.index, 500);
        assert_eq!(description.group, group);
        assert_eq!(description.membership.is_some(), group);
        assert_eq!(description.node, Some(2));
        assert_eq!(description.live_references, 40);
        assert_eq!(description.references, 40);
        // Opened and compared with what the node holds: the same references.
        assert_eq!(digests(&dest), held(&live));
        assert_eq!(digests(&dest).len(), 40);
    }
}

#[tokio::test]
async fn the_description_names_what_a_restore_needs_to_check() {
    let dir = Dir::new("description");
    let source = dir.sub("source");
    let _live = store(&source, 0..12, 77, true);
    let probe = Probe::new(&dir.sub("archive"));
    let up = uploader(&probe, 3, &dir.sub("work"));
    let outcome = up
        .archive_dir(&pin(&source, &dir.0.join("pin")), None)
        .await
        .expect("an upload");
    let scratch = dir.sub("scratch");
    let d = describe(&probe, &outcome.key, &scratch)
        .await
        .expect("it reads");
    assert_eq!(d.format, 1);
    assert_eq!(point_key(d.position), outcome.key);
    assert!(
        outcome
            .key
            .ends_with("00000000000000000077-00000000000000000001.json")
    );
    assert_eq!(
        d.segments as usize,
        d.files
            .iter()
            .filter(|f| f.name.starts_with("seg-"))
            .count()
    );
    assert!(
        d.files
            .iter()
            .all(|f| f.key.starts_with("checkpoints/files/"))
    );
    assert!(d.manifest.key.starts_with("checkpoints/manifests/"));
    assert!(d.manifest.key.ends_with(&d.manifest.sha256));
    assert_eq!(d.manifest.sha256.len(), 64);
    // Every key it names is an object of the size it says.
    for file in &d.files {
        let held = probe.inner.head(&file.key).await.unwrap().expect("there");
        assert_eq!(held.size, file.bytes);
        assert_eq!(
            fs::metadata(source.join(&file.name)).unwrap().len(),
            file.bytes
        );
    }
    assert_eq!(d.keys().count(), d.files.len() + 1);
    // And nothing else is under the prefix but the description.
    let all = objects(&probe).await;
    let named: BTreeSet<String> = d
        .keys()
        .map(str::to_owned)
        .chain([outcome.key.clone()])
        .collect();
    assert_eq!(all, named);
}

#[tokio::test]
async fn checkpoints_list_in_log_order_and_after_a_key() {
    let dir = Dir::new("order");
    let probe = Probe::new(&dir.sub("archive"));
    let up = uploader(&probe, 1, &dir.sub("work"));
    // Indices that sort differently as numbers and as text without the padding.
    for (n, index) in [(0u32, 100u64), (1, 9), (2, 1000), (3, 10)] {
        let source = dir.sub(&format!("s{n}"));
        let _live = store(&source, 0..3, index, false);
        let pinned = pin(&source, &dir.0.join(format!("p{n}")));
        up.archive_dir(&pinned, None).await.expect("an upload");
    }
    let points = list(&probe, None).await.expect("a listing");
    let indices: Vec<u64> = points.iter().map(|p| p.index).collect();
    assert_eq!(indices, [9, 10, 100, 1000]);
    let after = list(&probe, Some(&points[1].key)).await.expect("a listing");
    assert_eq!(
        after.iter().map(|p| p.index).collect::<Vec<_>>(),
        [100, 1000]
    );
    assert_eq!(list(&probe, Some(&points[3].key)).await.unwrap().len(), 0);
}

#[tokio::test]
async fn uploads_after_the_first_send_only_what_the_archive_lacks() {
    let dir = Dir::new("incremental");
    let source = dir.sub("source");
    let mut live = store(&source, 0..120, 1000, false);
    let probe = Probe::new(&dir.sub("archive"));
    let up = uploader(&probe, 1, &dir.sub("work"));

    let first = up
        .archive_dir(&pin(&source, &dir.0.join("pin1")), None)
        .await
        .expect("the first upload");
    let first_bytes = probe.put_bytes();
    assert_eq!(
        first.uploaded_bytes, first_bytes,
        "every byte the put calls sent is counted"
    );
    assert!(first.files >= 2, "{first:?}");

    // A few more references, checkpointed again: the old files are still the
    // catalog's, and the new ones are a small part of it.
    probe.clear();
    grow(&mut live, 120..126, 1100, false);
    let second = up
        .archive_dir(&pin(&source, &dir.0.join("pin2")), None)
        .await
        .expect("the second upload");
    let second_bytes = probe.put_bytes();
    assert!(second.committed);
    assert_eq!(second.uploaded_bytes, second_bytes);
    assert!(second.kept_files >= 1, "{second:?}");
    assert_eq!(second.uploaded_files + second.kept_files, second.files);
    assert!(second.uploaded_bytes >= second.bytes - second.kept_bytes);
    assert!(
        second_bytes * 2 < first_bytes,
        "the second upload sent {second_bytes} bytes, the first {first_bytes}"
    );
    // What was sent is exactly the objects that are new: the files the
    // second checkpoint has and the first did not, a manifest, a description.
    let count = |prefix: &str| {
        probe
            .puts()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .count()
    };
    assert_eq!(count("checkpoints/files/"), second.uploaded_files);
    assert_eq!(count("checkpoints/manifests/"), 1);
    assert_eq!(count("checkpoints/points/"), 1);

    // A third upload with nothing new sends nothing at all.
    probe.clear();
    let again = up
        .archive_dir(&pin(&source, &dir.0.join("pin3")), None)
        .await
        .expect("a repeat");
    assert!(!again.committed, "the archive has the checkpoint");
    assert_eq!(probe.put_calls(), 0);
    assert_eq!(again.uploaded_bytes, 0);

    // Both checkpoints restore, each to its own state.
    let points = list(&probe, None).await.unwrap();
    assert_eq!(points.len(), 2);
    let (_, a) = restore(&probe, &points[0].key, &dir, "r1").await;
    let (_, b) = restore(&probe, &points[1].key, &dir, "r2").await;
    assert_eq!(digests(&a).len(), 120);
    assert_eq!(digests(&b).len(), 126);
    assert_eq!(digests(&b), held(&live));
}

#[tokio::test]
async fn a_crash_mid_upload_then_a_resume_sends_the_rest() {
    let dir = Dir::new("crash");
    let source = dir.sub("source");
    let live = store(&source, 0..150, 900, true);
    let pinned = pin(&source, &dir.0.join("pin"));
    let probe = Probe::new(&dir.sub("archive"));

    // How much a whole upload is, in a scratch archive of its own.
    let whole = Probe::new(&dir.sub("whole"));
    let full = uploader(&whole, 1, &dir.sub("w0"))
        .archive_dir(&pinned, None)
        .await
        .unwrap();
    let total_puts = whole.puts().len();
    assert!(
        total_puts >= 4,
        "files, a manifest and a description: {total_puts}"
    );

    // The process is killed as it begins the put of the third object.
    probe.fail("put", 3, Fault::Hang);
    let up = Arc::new(uploader(&probe, 1, &dir.sub("w1")));
    let task = {
        let (up, pinned) = (up.clone(), pinned.clone());
        tokio::spawn(async move { up.archive_dir(&pinned, None).await })
    };
    while probe.state.lock().unwrap().fired.is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    task.abort();
    let _ = task.await;
    drop(up);
    assert_eq!(probe.puts().len(), 2, "two objects were whole");
    assert!(
        list(&probe, None).await.unwrap().is_empty(),
        "no description: the checkpoint is not archived"
    );
    let done = objects(&probe).await;
    assert_eq!(done.len(), 2);

    // A new process, with no memory of the first, uploads again.
    probe.clear();
    let outcome = uploader(&probe, 1, &dir.sub("w2"))
        .archive_dir(&pinned, None)
        .await
        .expect("the resumed upload");
    assert!(outcome.committed);
    assert_eq!(outcome.files, full.files);
    // It sent the objects the crash had not made: each of the others once.
    assert_eq!(probe.puts().len(), total_puts - 2);
    for (key, _) in probe.puts() {
        assert!(!done.contains(&key), "{key} was sent again");
    }
    let sent: u64 = probe.put_bytes();
    assert!(sent < whole.put_bytes(), "{sent} of {}", whole.put_bytes());
    let points = list(&probe, None).await.unwrap();
    let (_, restored) = restore(&probe, &points[0].key, &dir, "restored").await;
    assert_eq!(digests(&restored), held(&live));
}

#[tokio::test]
async fn a_backend_error_fails_the_upload_without_a_checkpoint_and_the_next_one_finishes() {
    let dir = Dir::new("errors");
    let source = dir.sub("source");
    let live = store(&source, 0..90, 300, false);
    let pinned = pin(&source, &dir.0.join("pin"));
    let reference = Probe::new(&dir.sub("reference"));
    let whole = uploader(&reference, 1, &dir.sub("w0"))
        .archive_dir(&pinned, None)
        .await
        .unwrap();
    let puts = reference.puts().len();
    let heads = reference.state.lock().unwrap().heads;

    let cases: Vec<(&str, usize, Fault)> = vec![
        ("head", 1, Fault::Forbidden),
        ("head", heads, Fault::Busy),
        ("put", 1, Fault::Busy),
        ("put", 2, Fault::Forbidden),
        ("put", puts - 1, Fault::Disk), // the manifest
        ("put", puts, Fault::Busy),     // the description
    ];
    for (n, (op, nth, fault)) in cases.into_iter().enumerate() {
        let probe = Probe::new(&dir.sub(&format!("archive{n}")));
        probe.fail(op, nth, fault);
        let up = uploader(&probe, 1, &dir.sub(&format!("w{}", n + 1)));
        let e = up
            .archive_dir(&pinned, None)
            .await
            .expect_err("the call fails");
        match fault {
            Fault::Busy => assert!(is_remote(&e, 503), "{e}"),
            Fault::Forbidden => assert!(is_remote(&e, 403), "{e}"),
            Fault::Disk => assert!(
                matches!(e, Error::Archive(archive::Error::Io { .. })),
                "{e}"
            ),
            Fault::Hang => unreachable!(),
        }
        assert!(
            list(&probe, None).await.unwrap().is_empty(),
            "{op} {nth} {fault:?}: a failed upload is not a checkpoint"
        );
        // The same uploader tries again, and the archive is whole.
        probe.clear();
        let outcome = up.archive_dir(&pinned, None).await.expect("the retry");
        assert!(outcome.committed, "{op} {nth}");
        assert_eq!(outcome.files, whole.files);
        let points = list(&probe, None).await.unwrap();
        assert_eq!(points.len(), 1);
        let (_, restored) = restore(&probe, &points[0].key, &dir, &format!("r{n}")).await;
        assert_eq!(digests(&restored), held(&live), "{op} {nth} {fault:?}");
        // What the failure had sent was not sent again: the retry's puts and
        // the failed upload's make the whole once.
        let objects_now = objects(&probe).await.len();
        assert_eq!(objects_now, puts, "{op} {nth}: every object once");
    }
}

#[tokio::test]
async fn an_object_of_the_wrong_size_under_a_files_name_is_an_error_and_stays() {
    let dir = Dir::new("wrong-size");
    let source = dir.sub("source");
    let _live = store(&source, 0..30, 40, false);
    let pinned = pin(&source, &dir.0.join("pin"));
    let probe = Probe::new(&dir.sub("archive"));
    let whole = uploader(&probe, 1, &dir.sub("w0"))
        .archive_dir(&pinned, None)
        .await
        .unwrap();
    let description = describe(&probe, &whole.key, &dir.sub("s")).await.unwrap();
    // A file's object is replaced by one of another size, as nothing should.
    let victim = description.files[0].clone();
    let garbage = dir.0.join("garbage");
    fs::write(&garbage, b"not the file").unwrap();
    probe.inner.put(&victim.key, &garbage).await.unwrap();
    probe.inner.delete(&whole.key).await.unwrap();
    probe.clear();
    let e = uploader(&probe, 1, &dir.sub("w1"))
        .archive_dir(&pinned, None)
        .await
        .expect_err("a name made of the length cannot hold another length");
    assert!(matches!(e, Error::Corrupt { .. }), "{e}");
    assert_eq!(probe.put_calls(), 0, "nothing is written over it");
    let held = probe.inner.head(&victim.key).await.unwrap().unwrap();
    assert_eq!(held.size, 12);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::many_single_char_names,
    reason = "node a and node b, their pins and uploaders"
)]
async fn two_uploaders_of_one_position_leave_one_checkpoint_and_overwrite_nothing() {
    let dir = Dir::new("two");
    // Two nodes' catalogs of the same history at the same position: the same
    // references, saved at a different pace, so in different files.
    let a = dir.sub("a");
    let b = dir.sub("b");
    let mut live_a = CatalogStore::create(&a).unwrap();
    live_a.set_spill_postings(0);
    for n in 0..60 {
        live_a.upsert(key(n), 1, rows(n)).unwrap();
    }
    live_a.set_metadata(metadata(1, 1, 700, true));
    live_a.save().unwrap();
    let mut live_b = CatalogStore::create(&b).unwrap();
    live_b.set_spill_postings(0);
    for n in 0..60 {
        live_b.upsert(key(n), 1, rows(n)).unwrap();
        if n % 7 == 6 {
            live_b.set_metadata(metadata(1, 1, 600 + u64::from(n), true));
            live_b.save().unwrap();
        }
    }
    live_b.set_metadata(metadata(1, 1, 700, true));
    live_b.save().unwrap();
    let (pa, pb) = (pin(&a, &dir.0.join("pa")), pin(&b, &dir.0.join("pb")));

    let probe = Probe::new(&dir.sub("archive"));
    probe.interleave();
    let (x, y) = (
        uploader(&probe, 1, &dir.sub("wx")),
        uploader(&probe, 2, &dir.sub("wy")),
    );
    let (ra, rb) = tokio::join!(x.archive_dir(&pa, None), y.archive_dir(&pb, None));
    let (ra, rb): (Outcome, Outcome) = (ra.expect("a"), rb.expect("b"));
    assert_eq!(ra.key, rb.key, "one position");
    assert_eq!(
        usize::from(ra.committed) + usize::from(rb.committed),
        1,
        "exactly one of them made the checkpoint: {ra:?} {rb:?}"
    );

    // The description is one node's, whole, and restores as that node's catalog.
    let points = list(&probe, None).await.unwrap();
    assert_eq!(points.len(), 1);
    let (description, restored) = restore(&probe, &points[0].key, &dir, "restored").await;
    assert_eq!(description.node, Some(if ra.committed { 1 } else { 2 }));
    assert_eq!(digests(&restored), held(&live_a));
    assert_eq!(held(&live_a), held(&live_b), "the same history either way");

    // Nothing was overwritten with other bytes: every object is a file of one
    // of the two directories, byte for byte, or the manifest of one.
    let sources = [(&a, &pa), (&b, &pb)];
    for object in under(&probe, "checkpoints/files/").await {
        let bytes = fs::read(probe.inner.root().join(&object.key)).unwrap();
        let name = object.key.rsplit('/').next().unwrap();
        let file_name = name.split('.').take(2).collect::<Vec<_>>().join(".");
        let matches = sources
            .iter()
            .filter_map(|(_, pin)| fs::read(pin.join(&file_name)).ok())
            .any(|local| local == bytes);
        assert!(matches, "{name} is a file of one of the nodes");
    }
    // Each node's files are all there (the loser uploaded its own too).
    let held = objects(&probe).await;
    for (_, pin) in sources {
        for entry in fs::read_dir(pin).unwrap().flatten() {
            let n = entry.file_name().into_string().unwrap();
            if n.starts_with("seg-") || n.starts_with("keys-") {
                assert!(
                    held.iter().any(|k| k.contains(&format!("/{n}."))),
                    "{n} is in the archive"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_uploaders_of_one_directory_at_once_send_each_object_once() {
    let dir = Dir::new("same");
    let source = dir.sub("source");
    let live = store(&source, 0..80, 120, false);
    let pinned = pin(&source, &dir.0.join("pin"));
    let probe = Probe::new(&dir.sub("archive"));
    probe.interleave();
    let (x, y) = (
        uploader(&probe, 1, &dir.sub("wx")),
        uploader(&probe, 2, &dir.sub("wy")),
    );
    let (ra, rb) = tokio::join!(x.archive_dir(&pinned, None), y.archive_dir(&pinned, None));
    let (ra, rb) = (ra.unwrap(), rb.unwrap());
    assert_eq!(usize::from(ra.committed) + usize::from(rb.committed), 1);
    let mut sent: Vec<String> = probe.puts().into_iter().map(|(k, _)| k).collect();
    sent.sort();
    let once: BTreeSet<&String> = sent.iter().collect();
    assert_eq!(
        once.len(),
        sent.len(),
        "an object is created once: {sent:?}"
    );
    let points = list(&probe, None).await.unwrap();
    let (_, restored) = restore(&probe, &points[0].key, &dir, "restored").await;
    assert_eq!(digests(&restored), held(&live));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_uploaders_at_two_positions_make_two_checkpoints_that_share_their_files() {
    let dir = Dir::new("positions");
    let source = dir.sub("source");
    let mut live = store(&source, 0..60, 100, false);
    let p1 = pin(&source, &dir.0.join("p1"));
    grow(&mut live, 60..64, 200, false);
    let p2 = pin(&source, &dir.0.join("p2"));
    let probe = Probe::new(&dir.sub("archive"));
    probe.interleave();
    let (x, y) = (
        uploader(&probe, 1, &dir.sub("wx")),
        uploader(&probe, 2, &dir.sub("wy")),
    );
    let (ra, rb) = tokio::join!(x.archive_dir(&p1, None), y.archive_dir(&p2, None));
    assert!(ra.unwrap().committed && rb.unwrap().committed);
    let mut sent: Vec<String> = probe.puts().into_iter().map(|(k, _)| k).collect();
    sent.sort();
    sent.dedup();
    assert_eq!(
        sent.len(),
        probe.puts().len(),
        "no object was created twice"
    );
    let points = list(&probe, None).await.unwrap();
    assert_eq!(points.len(), 2);
    for (i, point) in points.iter().enumerate() {
        let (_, restored) = restore(&probe, &point.key, &dir, &format!("r{i}")).await;
        assert_eq!(digests(&restored).len(), if i == 0 { 60 } else { 64 });
    }
}

#[tokio::test]
async fn a_fetch_refuses_what_is_not_the_checkpoint_and_leaves_no_catalog() {
    let dir = Dir::new("tampered");
    let source = dir.sub("source");
    let _live = store(&source, 0..40, 55, true);
    let pinned = pin(&source, &dir.0.join("pin"));
    let probe = Probe::new(&dir.sub("archive"));
    let outcome = uploader(&probe, 1, &dir.sub("w"))
        .archive_dir(&pinned, None)
        .await
        .unwrap();
    let scratch = dir.sub("scratch");
    let d = describe(&probe, &outcome.key, &scratch).await.unwrap();
    let garbage = dir.0.join("garbage");
    fs::write(&garbage, b"x").unwrap();

    // A file object of another length.
    let file = d.files[0].clone();
    let good = dir.0.join("good-file");
    probe.inner.get(&file.key, &good).await.unwrap();
    probe.inner.put(&file.key, &garbage).await.unwrap();
    let dest = dir.sub("d1");
    let e = fetch(&probe, &d, &dest, 2).await.expect_err("a short file");
    assert!(matches!(e, Error::Corrupt { .. }), "{e}");
    assert!(!dest.join("MANIFEST").exists(), "not a catalog");
    probe.inner.put(&file.key, &good).await.unwrap();

    // A file object that is gone.
    probe.inner.delete(&file.key).await.unwrap();
    let dest = dir.sub("d2");
    let e = fetch(&probe, &d, &dest, 2)
        .await
        .expect_err("a missing file");
    assert!(e.is_not_found(), "{e}");
    assert!(!dest.join("MANIFEST").exists());
    probe.inner.put(&file.key, &good).await.unwrap();

    // A manifest that is not the one the description hashed.
    let manifest = dir.0.join("good-manifest");
    probe.inner.get(&d.manifest.key, &manifest).await.unwrap();
    let mut bytes = fs::read(&manifest).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    let altered = dir.0.join("altered");
    fs::write(&altered, &bytes).unwrap();
    probe.inner.put(&d.manifest.key, &altered).await.unwrap();
    let dest = dir.sub("d3");
    let e = fetch(&probe, &d, &dest, 2)
        .await
        .expect_err("an altered manifest");
    assert!(matches!(e, Error::Corrupt { .. }), "{e}");
    assert!(!dest.join("MANIFEST").exists());
    assert!(
        fs::read_dir(&dest)
            .unwrap()
            .flatten()
            .all(|e| !e.file_name().to_string_lossy().contains("MANIFEST")),
        "no temporary manifest is left"
    );

    // A description that disagrees with its manifest (a count it records).
    probe.inner.put(&d.manifest.key, &manifest).await.unwrap();
    let mut wrong = d.clone();
    wrong.postings += 1;
    let dest = dir.sub("d4");
    let e = fetch(&probe, &wrong, &dest, 2)
        .await
        .expect_err("a wrong count");
    assert!(matches!(e, Error::Corrupt { .. }), "{e}");
    assert!(!dest.join("MANIFEST").exists());

    // And with everything back, a fetch into a directory that has a catalog
    // is refused, and into an empty one it works.
    let dest = dir.sub("d5");
    fetch(&probe, &d, &dest, 2).await.expect("the checkpoint");
    assert!(verify::dir(&dest).is_clean());
    let e = fetch(&probe, &d, &dest, 2)
        .await
        .expect_err("a catalog is there");
    assert!(matches!(e, Error::Checkpoint(_)), "{e}");
}

#[tokio::test]
async fn a_directory_that_is_not_a_checkpoint_is_not_archived() {
    let dir = Dir::new("not-a-checkpoint");
    let probe = Probe::new(&dir.sub("archive"));
    let up = uploader(&probe, 1, &dir.sub("w"));
    // No manifest.
    let empty = dir.sub("empty");
    assert!(matches!(
        up.archive_dir(&empty, None).await,
        Err(Error::Io { .. })
    ));
    // A store no checkpoint wrote: its manifest records no position.
    let source = dir.sub("source");
    let mut plain = CatalogStore::create(&source).unwrap();
    plain.upsert(key(1), 1, rows(1)).unwrap();
    plain.save().unwrap();
    let e = up
        .archive_dir(&source, None)
        .await
        .expect_err("no position");
    assert!(
        matches!(e, Error::Checkpoint(ref why) if why.contains("no log position")),
        "{e}"
    );
    // A stray file.
    let stray = dir.sub("stray");
    let _live = store(&stray, 0..5, 9, false);
    fs::write(stray.join("notes.txt"), b"hello").unwrap();
    let e = up
        .archive_dir(&stray, None)
        .await
        .expect_err("a stray file");
    assert!(
        matches!(e, Error::Checkpoint(ref why) if why.contains("notes.txt")),
        "{e}"
    );
    assert!(objects(&probe).await.is_empty(), "nothing was sent");
}
