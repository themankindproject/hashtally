//! The power cut. `kill -9` keeps the page cache, so it cannot lose a byte
//! that was written and not synced, and a log that answers before its sync
//! would pass every kill. This module makes the files of a killed node what
//! a disk that honours `fsync` would hold after a power cut.
//!
//! The node runs under an `LD_PRELOAD` shim (`shim.c`, built by
//! [`Shim::build`]) that appends a 32-byte record to a journal as each
//! `fsync` or `fdatasync` returns, each truncation, and each removal of a
//! file. After the kill, [`Durable::replay`] folds the journal into the
//! number of bytes of each file that are durable, and [`Durable::revert`]
//! loses the rest.
//!
//! What it models, and what it does not:
//!
//! - Only the bytes of a file. A file's content reverts to its last synced
//!   length; creating, renaming and removing files count as durable at once,
//!   so a missing `fsync` of a directory is not found.
//! - A file is appended to, or written whole before anything names it. A
//!   synced byte that is written over in place stays, where a disk could lose
//!   it: the log never does that, and the library's merge writer goes back to
//!   its file's header (and writes into the middle of it) only before the
//!   file's last sync and before any manifest names it, so what this hides is
//!   a missing last sync of such a file.
//! - Hard links are ignored: a file is its inode, and an inode with two names
//!   is not forgotten when one goes.
//! - The shim sees `open`, `openat`, `fsync`, `fdatasync`, `ftruncate`, `rename`,
//!   `renameat`, `unlink` and `unlinkat` of a dynamically linked glibc
//!   program. A call that goes round libc (`renameat2`, `io_uring`, a static
//!   binary) is invisible to it.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::rng::Rng;

/// The C compiler that builds the shim.
const CC: &str = "cc";

/// Builds started by this process, to give each its own file name.
static BUILDS: AtomicU64 = AtomicU64::new(0);

/// The size of a journal record: a kind, seven zero bytes, then the device,
/// the inode and the length as little-endian `u64`s.
const RECORD: usize = 32;

/// The shim, built: the library to preload into a node.
#[derive(Clone, Debug)]
pub struct Shim {
    /// The built `libhtshim.so`.
    path: PathBuf,
}

/// Which calls are crash points, where the shim kills the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Every call the shim watches, `fdatasync` too: the log's syncs are
    /// crash points.
    All,
    /// Every call but `fdatasync`: the checkpoints' `fsync`, renames and
    /// removals, which the log's much more frequent syncs would drown.
    Meta,
}

impl Class {
    /// The name the shim reads in `HTSHIM_CRASH_CLASS`.
    fn name(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Meta => "meta",
        }
    }
}

/// How a power cut loses the unsynced tail of a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// The tail is gone, and a file that was never synced is gone or empty:
    /// the disk had not yet been written at all.
    Drop,
    /// A random prefix of the tail is kept: a record that is torn in the
    /// middle, the way a disk that writes sectors in any order leaves it.
    Torn,
    /// The file keeps its length and the tail reads as zeros: the size was
    /// logged and the data never written, which is what a file system that
    /// extends before it writes leaves.
    Zeros,
}

impl Cut {
    /// A way to lose the tail: `Drop` half the time, `Torn` and `Zeros` a
    /// quarter each, since a plain cut is what most disks do and the others
    /// are the ones that find a log that trusts its tail.
    pub fn pick(rng: &mut Rng) -> Cut {
        match rng.below(4) {
            0 | 1 => Cut::Drop,
            2 => Cut::Torn,
            _ => Cut::Zeros,
        }
    }
}

impl Shim {
    /// Compile `shim.c` into `dir/libhtshim.so`, unless that file is already
    /// newer than the source. The source is `tests/crash/shim.c` of this
    /// crate, or the file named by `HTSHIM_SOURCE` when a copy of this module
    /// is built elsewhere. The error is the compiler's own output, or says
    /// that there is no compiler.
    pub fn build(dir: &Path) -> Result<Shim, String> {
        Self::build_from(&source_path(), dir)
    }

    /// `build` for the source `source`, so that a test can build a source that
    /// is not the shim.
    fn build_from(source: &Path, dir: &Path) -> Result<Shim, String> {
        let target = dir.join("libhtshim.so");
        let source_time = fs::metadata(source)
            .and_then(|m| m.modified())
            .map_err(|e| format!("cannot read {}: {e}", source.display()))?;
        let fresh = fs::metadata(&target)
            .and_then(|m| m.modified())
            .is_ok_and(|built| built >= source_time);
        if fresh {
            return Ok(Shim { path: target });
        }
        fs::create_dir_all(dir).map_err(|e| format!("cannot make {}: {e}", dir.display()))?;
        // Tests build in parallel into one directory: compile to a name of
        // its own and move it into place, so that nobody loads half a
        // library.
        let scratch = dir.join(format!(
            "libhtshim.so.{}.{}.tmp",
            std::process::id(),
            BUILDS.fetch_add(1, Ordering::Relaxed)
        ));
        let output = Command::new(CC)
            .args([
                "-shared", "-fPIC", "-O2", "-Wall", "-Wextra", "-pthread", "-o",
            ])
            .arg(&scratch)
            .arg(source)
            .arg("-ldl")
            .output()
            .map_err(|e| format!("cannot run {CC}, which builds the shim: {e}"))?;
        if !output.status.success() {
            let _ = fs::remove_file(&scratch);
            return Err(format!(
                "{CC} failed to build {} ({}):\n{}{}",
                source.display(),
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        fs::rename(&scratch, &target)
            .map_err(|e| format!("cannot move the shim to {}: {e}", target.display()))?;
        Ok(Shim { path: target })
    }

    /// The environment to start a child with, so that it runs under the shim
    /// and journals to `journal`. With `crash` the shim also kills the child
    /// at its `n`-th crash point of the class. A `LD_PRELOAD` that is already
    /// set stays, after the shim.
    pub fn env(&self, journal: &Path, crash: Option<(u64, Class)>) -> Vec<(String, String)> {
        let mut preload = self.path.to_string_lossy().into_owned();
        if let Some(existing) = std::env::var_os("LD_PRELOAD")
            && !existing.is_empty()
        {
            preload.push(':');
            preload.push_str(&existing.to_string_lossy());
        }
        let mut env = vec![
            ("LD_PRELOAD".to_owned(), preload),
            (
                "HTSHIM_JOURNAL".to_owned(),
                journal.to_string_lossy().into_owned(),
            ),
        ];
        if let Some((n, class)) = crash {
            env.push(("HTSHIM_CRASH_AT".to_owned(), n.to_string()));
            env.push(("HTSHIM_CRASH_CLASS".to_owned(), class.name().to_owned()));
        }
        env
    }
}

/// Where the shim's source is: the file named by `HTSHIM_SOURCE` if that is
/// set, else the one beside this module.
fn source_path() -> PathBuf {
    std::env::var_os("HTSHIM_SOURCE").map_or_else(
        || PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/crash/shim.c")),
        PathBuf::from,
    )
}

/// What is durable: for each file, by its device and inode, how many leading
/// bytes have been synced.
#[derive(Clone, Debug, Default)]
pub struct Durable {
    /// The synced length of each file the journal or the baseline names. A
    /// file with no entry was created since, and never synced.
    synced: HashMap<(u64, u64), u64>,
}

/// What a revert did to the files.
#[derive(Debug, Default)]
pub struct Reverted {
    /// Files cut short or zeroed, not counting those that were removed.
    pub files_cut: usize,
    /// Files removed because they were never synced.
    pub files_removed: usize,
    /// Bytes that were cut off, zeroed or removed with their file.
    pub bytes_lost: u64,
    /// One line for each file that was touched: its path, its length, its
    /// synced length and what was done to it.
    pub details: Vec<String>,
}

impl Durable {
    /// Every regular file below the directories, recursively, at its whole
    /// length: the state before a run starts, which the revert of the run
    /// before made durable by construction. A directory that does not exist
    /// holds no files.
    pub fn baseline(dirs: &[&Path]) -> io::Result<Durable> {
        let synced = files_below(dirs)?
            .into_iter()
            .map(|(_, meta)| ((meta.dev(), meta.ino()), meta.len()))
            .collect();
        Ok(Durable { synced })
    }

    /// Apply the records of a journal, in order. A sync makes its length
    /// durable, and never less than an earlier one did: two threads that
    /// sync one file measure its size before and journal after, so a record
    /// of the shorter sync can come last. A truncation keeps no more than it
    /// leaves, and a removal forgets the file, so that a new file that is
    /// given the same inode number is not taken for it. A partial record at the end is the one the
    /// kill cut, and is ignored. An unknown kind is an error, found before
    /// anything is applied.
    pub fn replay(&mut self, journal: &[u8]) -> Result<(), String> {
        let (records, _cut_short) = journal.as_chunks::<RECORD>();
        if let Some(i) = records
            .iter()
            .position(|record| !matches!(record[0], b'S'..=b'U'))
        {
            return Err(format!(
                "journal record {i} has the unknown kind {:#04x}",
                records[i][0]
            ));
        }
        for record in records {
            let key = (field(record, 8), field(record, 16));
            let len = field(record, 24);
            match record[0] {
                b'S' => {
                    let synced = self.synced.entry(key).or_insert(0);
                    *synced = (*synced).max(len);
                }
                b'T' => {
                    let kept = self.synced.get(&key).copied().unwrap_or(0).min(len);
                    self.synced.insert(key, kept);
                }
                _ => {
                    self.synced.remove(&key);
                }
            }
        }
        Ok(())
    }

    /// Lose what a power cut loses. Every regular file below the directories
    /// that is longer than its synced length (a file with no entry is new,
    /// and was never synced: its synced length is 0) is cut as `cut` says.
    /// `Cut::Drop` cuts it to the synced length, and removes a file that was
    /// never synced half the time, empties it otherwise; `Cut::Torn` keeps the
    /// synced length and a random part of the rest; `Cut::Zeros` keeps the
    /// length and zeroes the unsynced bytes. Files at or below their synced
    /// length are left alone. The files are visited in name order, so that a
    /// stream of `rng` always touches the same files.
    pub fn revert(&self, dirs: &[&Path], cut: Cut, rng: &mut Rng) -> io::Result<Reverted> {
        let mut report = Reverted::default();
        for (path, meta) in files_below(dirs)? {
            let len = meta.len();
            let entry = self.synced.get(&(meta.dev(), meta.ino())).copied();
            let synced = entry.unwrap_or(0);
            if len <= synced {
                continue;
            }
            let done = match cut {
                Cut::Drop if entry.is_none() && rng.chance(50) => {
                    fs::remove_file(&path)?;
                    report.files_removed += 1;
                    report.bytes_lost += len;
                    "removed".to_owned()
                }
                Cut::Drop => {
                    set_len(&path, synced)?;
                    report.files_cut += 1;
                    report.bytes_lost += len - synced;
                    if entry.is_none() {
                        "emptied".to_owned()
                    } else {
                        format!("cut to {synced}")
                    }
                }
                Cut::Torn => {
                    let kept = synced + rng.below(len - synced + 1);
                    if kept == len {
                        continue;
                    }
                    set_len(&path, kept)?;
                    report.files_cut += 1;
                    report.bytes_lost += len - kept;
                    format!("torn at {kept}")
                }
                Cut::Zeros => {
                    zero(&path, synced, len)?;
                    report.files_cut += 1;
                    report.bytes_lost += len - synced;
                    format!("zeroed from {synced}")
                }
            };
            report.details.push(format!(
                "{}: {len} bytes, {synced} synced, {done}",
                path.display()
            ));
        }
        Ok(report)
    }
}

/// The `u64` at byte `at` of a journal record.
fn field(record: &[u8], at: usize) -> u64 {
    let bytes: [u8; 8] = record[at..at + 8]
        .try_into()
        .expect("a record has 32 bytes");
    u64::from_le_bytes(bytes)
}

/// Every regular file below the directories with its metadata, directory by
/// directory in the order given and by name within one, so that a walk is the
/// same on every run. Links and the like are left out: the store makes none,
/// and following one could leave the directories.
fn files_below(dirs: &[&Path]) -> io::Result<Vec<(PathBuf, fs::Metadata)>> {
    let mut files = Vec::new();
    for dir in dirs {
        match walk(dir, &mut files) {
            Err(e) if e.kind() == io::ErrorKind::NotFound && !dir.exists() => {}
            other => other?,
        }
    }
    Ok(files)
}

/// Add the regular files below `dir` to `files`, entries sorted by name.
fn walk(dir: &Path, files: &mut Vec<(PathBuf, fs::Metadata)>) -> io::Result<()> {
    let mut entries = fs::read_dir(dir)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        // Not through a link: the metadata of the entry itself.
        let meta = entry.metadata()?;
        if meta.is_dir() {
            walk(&entry.path(), files)?;
        } else if meta.is_file() {
            files.push((entry.path(), meta));
        }
    }
    Ok(())
}

/// Cut or extend the file at `path` to `len` bytes.
fn set_len(path: &Path, len: u64) -> io::Result<()> {
    OpenOptions::new().write(true).open(path)?.set_len(len)
}

/// Overwrite the bytes `from..to` of the file at `path` with zeros.
fn zero(path: &Path, from: u64, to: u64) -> io::Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    let zeros = vec![0_u8; 1 << 16];
    let mut at = from;
    while at < to {
        let n = zeros
            .len()
            .min(usize::try_from(to - at).unwrap_or(usize::MAX));
        file.write_all_at(&zeros[..n], at)?;
        at += n as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::ExitStatus;

    use super::*;

    /// A directory under the temporary directory that is removed when it goes
    /// out of scope, so that a test that fails part-way still cleans up.
    struct Scratch(PathBuf);

    impl Scratch {
        /// A new empty directory, named for the test and unique to this call.
        fn new(name: &str) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir()
                .join(format!("hashtally-power-{name}-{}-{n}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("a fresh directory");
            Self(dir)
        }

        /// The directory.
        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        /// Remove the directory, whatever is in it.
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// The device and inode of the file at `path`, as the journal names it.
    fn id(path: &Path) -> (u64, u64) {
        let meta = fs::metadata(path).expect("the file exists");
        (meta.dev(), meta.ino())
    }

    /// Write `bytes` to `path`, making its directories.
    fn put(path: &Path, bytes: &[u8]) {
        fs::create_dir_all(path.parent().expect("a parent")).expect("the directories");
        fs::write(path, bytes).expect("the file");
    }

    /// One journal record.
    fn record(kind: u8, (dev, ino): (u64, u64), len: u64) -> Vec<u8> {
        let mut bytes = vec![kind, 0, 0, 0, 0, 0, 0, 0];
        for n in [dev, ino, len] {
            bytes.extend_from_slice(&n.to_le_bytes());
        }
        bytes
    }

    /// A `Durable` that holds the files `synced` names at the lengths it gives.
    fn durable(synced: &[(&Path, u64)]) -> Durable {
        let mut journal = Vec::new();
        for (path, len) in synced {
            journal.extend(record(b'S', id(path), *len));
        }
        let mut durable = Durable::default();
        durable.replay(&journal).expect("a good journal");
        durable
    }

    /// The paths in a report, without the directory they are under.
    fn names(report: &Reverted, root: &Path) -> Vec<String> {
        let prefix = format!("{}/", root.display());
        report
            .details
            .iter()
            .map(|line| line.strip_prefix(&prefix).unwrap_or(line))
            .map(|line| line.split(':').next().unwrap_or_default().to_owned())
            .collect()
    }

    /// Replay folds syncs, truncations and removals in order.
    #[test]
    fn replay_folds_syncs_truncations_and_removals() {
        let (key, other) = ((7, 9), (7, 10));
        let mut d = Durable::default();
        d.replay(&record(b'S', other, 5)).unwrap();
        let steps = [
            (record(b'S', key, 100), Some(100)),
            (record(b'T', key, 40), Some(40)),
            (record(b'S', key, 70), Some(70)),
            // A truncation never makes more of a file durable.
            (record(b'T', key, 90), Some(70)),
            (record(b'U', key, 0), None),
            // A file the journal has not seen has nothing synced to keep.
            (record(b'T', key, 10), Some(0)),
        ];
        for (i, (record, want)) in steps.iter().enumerate() {
            d.replay(record).unwrap();
            assert_eq!(d.synced.get(&key).copied(), *want, "after step {i}");
        }
        assert_eq!(
            d.synced.get(&other),
            Some(&5),
            "another file is not touched"
        );
    }

    /// Two syncs of one file by two threads may be journaled in either order:
    /// the longer one stands.
    #[test]
    fn a_late_record_of_a_shorter_sync_takes_nothing_back() {
        let key = (3, 4);
        let mut journal = record(b'S', key, 1700);
        journal.extend(record(b'S', key, 185));
        let mut d = Durable::default();
        d.replay(&journal).unwrap();
        assert_eq!(d.synced.get(&key), Some(&1700));
    }

    /// A record that the kill cut short is not read.
    #[test]
    fn replay_ignores_a_torn_tail() {
        let key = (1, 2);
        let mut journal = record(b'S', key, 5);
        journal.extend(&record(b'S', key, 9)[..31]);
        let mut d = Durable::default();
        d.replay(&journal).unwrap();
        assert_eq!(d.synced.get(&key), Some(&5));
        let mut d = Durable::default();
        d.replay(&journal[..31]).unwrap();
        assert!(d.synced.is_empty(), "less than a record holds nothing");
    }

    /// A kind the shim never writes means a journal that is not one, and
    /// nothing before it is applied.
    #[test]
    fn replay_refuses_an_unknown_kind_and_applies_nothing() {
        let mut journal = record(b'S', (1, 2), 5);
        journal.extend(record(b'X', (1, 2), 9));
        let mut d = Durable::default();
        let err = d.replay(&journal).unwrap_err();
        assert!(err.contains("record 1") && err.contains("0x58"), "{err}");
        assert!(d.synced.is_empty());
    }

    /// The baseline holds every file below the directories at its length, and
    /// a directory that is not there holds none.
    #[test]
    fn baseline_takes_every_file_below_whole() {
        let dir = Scratch::new("baseline");
        let root = dir.path();
        put(&root.join("store/a"), &[1; 10]);
        put(&root.join("store/sub/deep/b"), &[1; 20]);
        put(&root.join("wal/c"), &[1; 30]);
        let (store, wal, absent) = (root.join("store"), root.join("wal"), root.join("absent"));
        let d = Durable::baseline(&[&store, &wal, &absent]).unwrap();
        let mut lens: Vec<u64> = d.synced.values().copied().collect();
        lens.sort_unstable();
        assert_eq!(lens, [10, 20, 30]);
        assert_eq!(d.synced[&id(&root.join("wal/c"))], 30);
    }

    /// A cut to the synced length, leaving alone what is not longer.
    #[test]
    fn drop_cuts_a_file_to_its_synced_length() {
        let dir = Scratch::new("drop");
        let root = dir.path();
        let content: Vec<u8> = (0..25).collect();
        put(&root.join("long"), &content);
        put(&root.join("exact"), &[7; 10]);
        put(&root.join("short"), &[7; 5]);
        let d = durable(&[
            (&root.join("long"), 10),
            (&root.join("exact"), 10),
            (&root.join("short"), 10),
        ]);
        // Each file was synced at 10 when it held 25, 10 and 5 bytes.
        let mut rng = Rng::new(1);
        let report = d.revert(&[root], Cut::Drop, &mut rng).unwrap();
        assert_eq!(fs::read(root.join("long")).unwrap(), content[..10]);
        assert_eq!(fs::read(root.join("exact")).unwrap(), [7; 10]);
        assert_eq!(fs::read(root.join("short")).unwrap(), [7; 5]);
        assert_eq!((report.files_cut, report.files_removed), (1, 0));
        assert_eq!(report.bytes_lost, 15);
        assert_eq!(report.details.len(), 1);
        assert!(report.details[0].ends_with("25 bytes, 10 synced, cut to 10"));
    }

    /// A file that was never synced is removed or emptied, by a coin that the
    /// generator flips, and both happen.
    #[test]
    fn drop_removes_or_empties_a_file_that_was_never_synced() {
        let dir = Scratch::new("never");
        let path = dir.path().join("new");
        let (mut removed, mut emptied) = (0, 0);
        for seed in 0..40 {
            put(&path, &[9; 12]);
            let mut rng = Rng::new(seed);
            let report = Durable::default()
                .revert(&[dir.path()], Cut::Drop, &mut rng)
                .unwrap();
            assert_eq!(report.bytes_lost, 12);
            if path.exists() {
                assert_eq!(fs::metadata(&path).unwrap().len(), 0);
                assert_eq!((report.files_cut, report.files_removed), (1, 0));
                emptied += 1;
            } else {
                assert_eq!((report.files_cut, report.files_removed), (0, 1));
                removed += 1;
            }
        }
        assert!(
            removed > 5 && emptied > 5,
            "removed {removed}, emptied {emptied}"
        );
    }

    /// A torn cut keeps the synced bytes and a random prefix of the rest.
    #[test]
    fn torn_keeps_a_random_prefix_of_the_unsynced_tail() {
        let dir = Scratch::new("torn");
        let path = dir.path().join("log");
        let content: Vec<u8> = (0..100).collect();
        put(&path, &content);
        let d = durable(&[(&path, 20)]);
        let mut lens = std::collections::BTreeSet::new();
        for seed in 0..60 {
            put(&path, &content);
            let mut rng = Rng::new(seed);
            let report = d.revert(&[dir.path()], Cut::Torn, &mut rng).unwrap();
            let kept = fs::read(&path).unwrap();
            assert!((20..=100).contains(&kept.len()), "kept {}", kept.len());
            assert_eq!(kept, content[..kept.len()], "a prefix of what was written");
            assert_eq!(report.bytes_lost, 100 - kept.len() as u64);
            lens.insert(kept.len());
        }
        assert!(lens.len() > 20, "the cut falls anywhere: {lens:?}");
    }

    /// A zeroing keeps the length and blanks only what was not synced.
    #[test]
    fn zeros_keeps_the_length_and_blanks_the_tail() {
        let dir = Scratch::new("zeros");
        let path = dir.path().join("log");
        put(&path, &vec![0xAA; 200_000]);
        let d = durable(&[(&path, 24)]);
        let report = d
            .revert(&[dir.path()], Cut::Zeros, &mut Rng::new(3))
            .unwrap();
        let after = fs::read(&path).unwrap();
        assert_eq!(after.len(), 200_000);
        assert!(after[..24].iter().all(|&b| b == 0xAA));
        assert!(after[24..].iter().all(|&b| b == 0));
        assert_eq!((report.files_cut, report.bytes_lost), (1, 200_000 - 24));
    }

    /// A file that is truncated and then synced is durable at the new
    /// length, and one that is truncated and grows again is cut back to it.
    #[test]
    fn a_truncation_then_a_sync_sets_the_synced_length() {
        let dir = Scratch::new("truncate");
        let path = dir.path().join("f");
        put(&path, &[5; 70]);
        let key = id(&path);
        let mut journal = record(b'S', key, 100);
        journal.extend(record(b'T', key, 40));
        let mut d = Durable::default();
        d.replay(&journal).unwrap();
        d.revert(&[dir.path()], Cut::Drop, &mut Rng::new(0))
            .unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().len(),
            40,
            "cut to the truncation"
        );

        put(&path, &[5; 70]);
        d.replay(&record(b'S', key, 70)).unwrap();
        let report = d
            .revert(&[dir.path()], Cut::Drop, &mut Rng::new(0))
            .unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), 70, "synced after it");
        assert_eq!(report.details, Vec::<String>::new());
    }

    /// A removal forgets the file, so that a new file with the same inode
    /// number is new and not taken for the old one.
    #[test]
    fn a_removal_forgets_the_inode() {
        let dir = Scratch::new("reuse");
        let path = dir.path().join("f");
        put(&path, &[5; 150]);
        let key = id(&path);
        let mut kept = Durable::default();
        kept.replay(&record(b'S', key, 100)).unwrap();
        let mut forgot = kept.clone();
        forgot.replay(&record(b'U', key, 0)).unwrap();

        // Without the removal the inode is the old file, synced at 100.
        kept.revert(&[dir.path()], Cut::Drop, &mut Rng::new(0))
            .unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), 100);

        put(&path, &[5; 150]);
        forgot
            .revert(&[dir.path()], Cut::Drop, &mut Rng::new(0))
            .unwrap();
        let len = fs::metadata(&path).ok().map(|m| m.len());
        assert!(matches!(len, None | Some(0)), "a new file: {len:?}");
    }

    /// The files are visited in name order, directory by directory, and a
    /// generator that starts again touches them the same way.
    #[test]
    fn revert_visits_files_in_name_order_and_repeats_from_a_seed() {
        let dir = Scratch::new("order");
        let mut outcomes = Vec::new();
        for run in 0..2 {
            let root = dir.path().join(format!("run{run}"));
            for name in ["b", "a", "z/x", "m", "z/a/y"] {
                put(&root.join(name), &[1; 50]);
            }
            let report = Durable::default()
                .revert(&[&root], Cut::Torn, &mut Rng::new(11))
                .unwrap();
            outcomes.push((
                names(&report, &root),
                report.bytes_lost,
                report.details.len(),
            ));
        }
        assert_eq!(outcomes[0], outcomes[1]);
        let order = &outcomes[0].0;
        let mut sorted = order.clone();
        sorted.sort();
        assert_eq!(order, &sorted, "in name order: {order:?}");
    }

    /// The cuts come up in the proportions asked for.
    #[test]
    fn cut_pick_chooses_drop_half_the_time() {
        let mut rng = Rng::new(5);
        let mut counts = [0_u32; 3];
        for _ in 0..4000 {
            counts[Cut::pick(&mut rng) as usize] += 1;
        }
        let [drop, torn, zeros] = counts;
        assert!((1800..2200).contains(&drop), "{counts:?}");
        assert!((800..1200).contains(&torn), "{counts:?}");
        assert!((800..1200).contains(&zeros), "{counts:?}");
    }

    /// Whether a C compiler is there: the tests of the shim need one, and
    /// say so when they skip.
    fn have_cc() -> bool {
        let found = Command::new(CC).arg("--version").output().is_ok();
        if !found {
            eprintln!("skipping: there is no {CC} to build the shim with");
        }
        found
    }

    /// `env` names the shim, the journal and the crash point, and keeps a
    /// `LD_PRELOAD` that was there.
    #[test]
    fn env_names_the_shim_the_journal_and_the_crash() {
        let shim = Shim {
            path: PathBuf::from("/x/libhtshim.so"),
        };
        let plain = shim.env(Path::new("/j"), None);
        let preload = &plain[0].1;
        assert!(preload.starts_with("/x/libhtshim.so"), "{preload}");
        assert_eq!(plain[1], ("HTSHIM_JOURNAL".to_owned(), "/j".to_owned()));
        assert_eq!(plain.len(), 2);
        let crash = shim.env(Path::new("/j"), Some((17, Class::Meta)));
        assert_eq!(crash[2], ("HTSHIM_CRASH_AT".to_owned(), "17".to_owned()));
        assert_eq!(
            crash[3],
            ("HTSHIM_CRASH_CLASS".to_owned(), "meta".to_owned())
        );
        let all = shim.env(Path::new("/j"), Some((1, Class::All)));
        assert_eq!(all[3].1, "all");
    }

    /// A library that is newer than its source is not built again, and a
    /// source that does not compile is an error that carries the compiler's
    /// words and leaves nothing behind.
    #[test]
    fn build_reuses_a_fresh_library_and_reports_a_failure() {
        if !have_cc() {
            return;
        }
        let dir = Scratch::new("build");
        let out = dir.path().join("out");
        let first = Shim::build(&out).expect("the shim builds");
        let built = fs::metadata(&first.path).unwrap().modified().unwrap();
        let again = Shim::build(&out).expect("the shim is there");
        assert_eq!(first.path, again.path);
        assert_eq!(
            fs::metadata(&again.path).unwrap().modified().unwrap(),
            built
        );

        let bad = dir.path().join("bad.c");
        put(&bad, b"int main( { return nonsense; }\n");
        let broken = dir.path().join("broken");
        let err = Shim::build_from(&bad, &broken).unwrap_err();
        assert!(err.contains("error"), "{err}");
        assert_eq!(fs::read_dir(&broken).unwrap().count(), 0, "no leftovers");
        let err = Shim::build_from(&dir.path().join("none.c"), &broken).unwrap_err();
        assert!(err.contains("cannot read"), "{err}");
    }

    /// One thing a test program does that the shim sees: whether the call is
    /// a crash point, the records it journals once it returns, and what it
    /// does to the directory.
    struct Step {
        /// Which classes count the call as a crash point.
        counted: Counted,
        /// The records the call journals: kind, file, length.
        records: &'static [(u8, &'static str, u64)],
        /// What the real call has done once it returned.
        effect: Effect,
    }

    /// Which classes count a call.
    #[derive(Clone, Copy)]
    enum Counted {
        /// Both: `fsync`, truncations, renames and removals.
        Always,
        /// `Class::All` only: `fdatasync`.
        FdatasyncOnly,
        /// Neither: opens, and the removal of a directory.
        Never,
    }

    impl Counted {
        /// Whether a call of this kind is a crash point of `class`.
        fn counts(self, class: Class) -> bool {
            match self {
                Self::Always => true,
                Self::FdatasyncOnly => class == Class::All,
                Self::Never => false,
            }
        }
    }

    /// What a finished call has done to the directory, for the test to see.
    #[derive(Clone, Copy)]
    enum Effect {
        /// Nothing that shows.
        Nothing,
        /// The file is gone.
        Gone(&'static str),
        /// The file has this length.
        Len(&'static str, u64),
    }

    /// A `Step`, in fewer lines.
    const fn step(
        counted: Counted,
        records: &'static [(u8, &'static str, u64)],
        effect: Effect,
    ) -> Step {
        Step {
            counted,
            records,
            effect,
        }
    }

    /// What `HELPER_C` does, step by step, in its order.
    const C_STEPS: &[Step] = &[
        step(Counted::Always, &[(b'S', "a", 10)], Effect::Nothing),
        step(Counted::FdatasyncOnly, &[(b'S', "a", 15)], Effect::Nothing),
        step(Counted::Always, &[(b'S', "b", 100)], Effect::Nothing),
        step(Counted::Always, &[(b'T', "b", 40)], Effect::Len("b", 40)),
        step(Counted::Always, &[(b'T', "g", 5)], Effect::Len("g", 5)),
        step(Counted::Never, &[(b'T', "c", 0)], Effect::Len("c", 0)),
        step(Counted::Never, &[(b'T', "h", 0)], Effect::Nothing),
        step(Counted::Always, &[(b'S', "e", 7)], Effect::Nothing),
        step(Counted::Always, &[(b'U', "e", 0)], Effect::Gone("d")),
        step(Counted::Always, &[(b'U', "f", 0)], Effect::Gone("f")),
        step(Counted::Always, &[], Effect::Gone("k")),
        step(Counted::Always, &[], Effect::Gone("m")),
        step(Counted::Always, &[], Effect::Nothing),
        step(Counted::Always, &[], Effect::Nothing),
        step(Counted::Always, &[(b'U', "i", 0)], Effect::Gone("i")),
        step(Counted::Always, &[(b'U', "q", 0)], Effect::Gone("p")),
        step(Counted::Always, &[], Effect::Nothing),
        step(Counted::Never, &[], Effect::Gone("sub")),
        step(Counted::Always, &[], Effect::Nothing),
        step(Counted::FdatasyncOnly, &[], Effect::Nothing),
    ];

    /// A C program that calls libc the way the node does. Before each step
    /// it creates a file `step-N`, so that the test sees how far it got, and
    /// it prints a line `id NAME DEV INO` for each file it makes. The steps
    /// are `C_STEPS`: the first four sync and truncate, then two opens with
    /// `O_TRUNC`, a rename over a file, an unlink, an unlink of a file with two
    /// names, a rename over nothing, two calls that fail and must keep their
    /// `errno`, `unlinkat`, `renameat`, a rename of a file onto itself (which
    /// replaces nothing), a directory removed, and a directory synced.
    const HELPER_C: &str = r#"
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static const char *dir;
static int steps;

#define MUST(x) do { if (!(x)) { fprintf(stderr, "line %d: %s (errno %d)\n", __LINE__, #x, errno); _exit(2); } } while (0)
#define PATH(var, name) char var[1024]; snprintf(var, sizeof var, "%s/%s", dir, name)

static void ident(const char *name, int fd) {
    struct stat st;
    MUST(fstat(fd, &st) == 0);
    printf("id %s %llu %llu\n", name, (unsigned long long)st.st_dev, (unsigned long long)st.st_ino);
    fflush(stdout);
}

static void step(void) {
    char name[32];
    snprintf(name, sizeof name, "step-%d", ++steps);
    PATH(p, name);
    int fd = open(p, O_WRONLY | O_CREAT, 0644);
    MUST(fd >= 0);
    close(fd);
}

static int make(const char *name, char c, int len) {
    PATH(p, name);
    int fd = open(p, O_WRONLY | O_CREAT | O_EXCL | O_APPEND, 0644);
    MUST(fd >= 0);
    char buf[128];
    memset(buf, c, sizeof buf);
    MUST(write(fd, buf, len) == len);
    ident(name, fd);
    return fd;
}

int main(int argc, char **argv) {
    if (argc != 2) return 64;
    dir = argv[1];
    int a = make("a", 'a', 10);
    step();
    errno = ERANGE;
    MUST(fsync(a) == 0 && errno == ERANGE);
    MUST(write(a, "bcdef", 5) == 5);
    step();
    MUST(fdatasync(a) == 0);
    MUST(write(a, "XYZ", 3) == 3);
    int b = make("b", 'b', 100);
    step();
    MUST(fsync(b) == 0);
    step();
    MUST(ftruncate(b, 40) == 0);
    int g = make("g", 'g', 20);
    step();
    MUST(ftruncate64(g, 5) == 0);
    make("c", 'c', 30);
    step();
    PATH(cp, "c");
    MUST(open64(cp, O_WRONLY | O_TRUNC) >= 0);
    step();
    PATH(hp, "h");
    int h = openat(AT_FDCWD, hp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    MUST(h >= 0);
    ident("h", h);
    int e = make("e", 'e', 7);
    make("d", 'd', 9);
    step();
    MUST(fsync(e) == 0);
    step();
    PATH(dp, "d");
    PATH(ep, "e");
    MUST(rename(dp, ep) == 0);
    make("f", 'f', 11);
    step();
    PATH(fp, "f");
    MUST(unlink(fp) == 0);
    make("k", 'k', 3);
    PATH(kp, "k");
    PATH(kq, "k2");
    MUST(link(kp, kq) == 0);
    step();
    MUST(unlink(kp) == 0);
    make("m", 'm', 4);
    PATH(mp, "m");
    PATH(np, "n");
    step();
    MUST(rename(mp, np) == 0);
    step();
    errno = 0;
    MUST(fsync(-1) == -1 && errno == EBADF);
    step();
    PATH(xp, "missing");
    MUST(unlink(xp) == -1 && errno == ENOENT);
    make("i", 'i', 6);
    step();
    PATH(ip, "i");
    MUST(unlinkat(AT_FDCWD, ip, 0) == 0);
    make("p", 'p', 8);
    make("q", 'q', 5);
    step();
    PATH(pp, "p");
    PATH(qp, "q");
    MUST(renameat(AT_FDCWD, pp, AT_FDCWD, qp) == 0);
    make("r", 'r', 3);
    PATH(rp, "r");
    step();
    MUST(rename(rp, rp) == 0);
    PATH(sp, "sub");
    MUST(mkdir(sp, 0755) == 0);
    step();
    MUST(unlinkat(AT_FDCWD, sp, AT_REMOVEDIR) == 0);
    int dfd = open(dir, O_RDONLY | O_DIRECTORY);
    MUST(dfd >= 0);
    step();
    MUST(fsync(dfd) == 0);
    step();
    MUST(fdatasync(dfd) == 0);
    for (int fd = 1000; fd < 1100; fd++) {
        int flags = fcntl(fd, F_GETFD);
        if (flags >= 0) printf("journal-fd %d %d\n", fd, flags & FD_CLOEXEC);
    }
    return 0;
}
"#;

    /// What the Rust program of `rust_child` does, in its order.
    const RUST_STEPS: &[Step] = &[
        step(Counted::Always, &[(b'S', "a", 10)], Effect::Nothing),
        step(Counted::FdatasyncOnly, &[(b'S', "a", 15)], Effect::Nothing),
        step(Counted::Always, &[(b'S', "b", 100)], Effect::Nothing),
        step(Counted::Always, &[(b'T', "b", 40)], Effect::Len("b", 40)),
        step(Counted::Never, &[(b'T', "c", 0)], Effect::Len("c", 0)),
        step(Counted::Always, &[(b'S', "e", 7)], Effect::Nothing),
        step(Counted::Always, &[(b'U', "e", 0)], Effect::Gone("d")),
        step(Counted::Always, &[(b'U', "f", 0)], Effect::Gone("f")),
        step(
            Counted::Always,
            &[(b'U', "sub/x", 0)],
            Effect::Gone("sub/x"),
        ),
        step(Counted::Always, &[], Effect::Nothing),
    ];

    /// One run of a test program in a directory of its own.
    struct Ran {
        /// The directory of the run: `work` for the program, `journal.bin`.
        dir: Scratch,
        /// How the program ended.
        status: ExitStatus,
        /// The files it said it made: name to device and inode.
        ids: HashMap<String, (u64, u64)>,
        /// What it printed.
        stdout: String,
        /// What it complained of.
        stderr: String,
        /// The journal it left.
        journal: Vec<u8>,
    }

    impl Ran {
        /// The directory the program worked in.
        fn work(&self) -> PathBuf {
            self.dir.path().join("work")
        }
    }

    /// Run the command that `command` makes for a working directory, under the
    /// shim and with `crash`.
    fn launch(shim: &Shim, crash: Option<(u64, Class)>, command: &dyn Fn(&Path) -> Command) -> Ran {
        let dir = Scratch::new("run");
        let work = dir.path().join("work");
        fs::create_dir(&work).unwrap();
        let journal = dir.path().join("journal.bin");
        let output = command(&work)
            .envs(shim.env(&journal, crash))
            .output()
            .expect("the program starts");
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let ids = stdout
            .lines()
            .filter_map(|line| {
                let mut words = line.strip_prefix("id ")?.split(' ');
                let name = words.next()?.to_owned();
                let dev = words.next()?.parse().ok()?;
                Some((name, (dev, words.next()?.parse().ok()?)))
            })
            .collect();
        Ran {
            dir,
            status: output.status,
            ids,
            stdout,
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            journal: fs::read(&journal).unwrap_or_default(),
        }
    }

    /// The records of a journal as (kind, device, inode, length), after
    /// checking that it is whole records and that their padding is zero.
    fn decode(bytes: &[u8]) -> Vec<(u8, u64, u64, u64)> {
        assert_eq!(bytes.len() % RECORD, 0, "a whole number of records");
        bytes
            .as_chunks::<RECORD>()
            .0
            .iter()
            .map(|r| {
                assert!(r[1..8].iter().all(|&b| b == 0), "zero padding");
                (r[0], field(r, 8), field(r, 16), field(r, 24))
            })
            .collect()
    }

    /// Whether the effect of a call shows in the directory.
    fn shows(effect: Effect, work: &Path) -> bool {
        match effect {
            Effect::Nothing => true,
            Effect::Gone(name) => !work.join(name).exists(),
            Effect::Len(name, len) => fs::metadata(work.join(name)).is_ok_and(|m| m.len() == len),
        }
    }

    /// Check a run against its steps: where it died (at the `crash`-th crash
    /// point of `class`, or nowhere), the journal up to there, how far it
    /// got, and whether the call it died in had been made.
    fn verify(steps: &[Step], class: Class, crash: Option<u64>, ran: &Ran) {
        let what = format!("class {class:?}, crash at {crash:?}");
        // The step the n-th point is in, and whether it is the point after.
        let mut dies = None;
        let mut seen = 0;
        for (i, step) in steps.iter().enumerate() {
            if let Some(n) = crash
                && step.counted.counts(class)
            {
                if n <= seen + 2 {
                    dies = Some((i, n == seen + 2));
                    break;
                }
                seen += 2;
            }
        }
        match dies {
            Some(_) => assert_eq!(ran.status.signal(), Some(9), "{what}: {:?}", ran.status),
            None => assert!(
                ran.status.success(),
                "{what}: {:?} {}",
                ran.status,
                ran.stderr
            ),
        }
        let done = dies.map_or(steps.len(), |(i, _)| i);
        let want: Vec<_> = steps[..done]
            .iter()
            .flat_map(|step| step.records)
            .map(|&(kind, name, len)| (kind, ran.ids[name].0, ran.ids[name].1, len))
            .collect();
        assert_eq!(decode(&ran.journal), want, "{what}: the journal");
        let work = ran.work();
        for step in &steps[..done] {
            assert!(
                shows(step.effect, &work),
                "{what}: an earlier call did not show"
            );
        }
        let started = dies.map_or(steps.len(), |(i, _)| i + 1);
        for n in 1..=started {
            assert!(
                work.join(format!("step-{n}")).exists(),
                "{what}: step {n} began"
            );
        }
        assert!(
            !work.join(format!("step-{}", started + 1)).exists(),
            "{what}: ran on"
        );
        if let Some((i, after)) = dies {
            let effect = steps[i].effect;
            assert_eq!(
                shows(effect, &work),
                after || matches!(effect, Effect::Nothing),
                "{what}: the call in flight"
            );
        }
    }

    /// Run a program with no crash, then with a crash at every point of both
    /// classes and the one after the last, and verify each.
    fn exercise(steps: &[Step], run: &dyn Fn(Option<(u64, Class)>) -> Ran) {
        verify(steps, Class::All, None, &run(None));
        for class in [Class::All, Class::Meta] {
            let points = steps.iter().filter(|s| s.counted.counts(class)).count() as u64 * 2;
            for n in 1..=points + 1 {
                verify(steps, class, Some(n), &run(Some((n, class))));
            }
        }
    }

    /// Compile `HELPER_C` into `dir` and return the program.
    fn compile_helper(dir: &Path) -> PathBuf {
        let (source, program) = (dir.join("helper.c"), dir.join("helper"));
        put(&source, HELPER_C.as_bytes());
        let output = Command::new(CC)
            .arg("-o")
            .arg(&program)
            .arg(&source)
            .output()
            .expect("cc runs");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        program
    }

    /// The shim journals exactly what the C program syncs, truncates and
    /// removes, and kills it at each crash point in turn, before and after
    /// the call, of both classes.
    #[test]
    fn the_shim_journals_and_kills_a_c_program_at_every_point() {
        if !have_cc() {
            return;
        }
        let dir = Scratch::new("c-program");
        let shim = Shim::build(&dir.path().join("shim")).expect("the shim builds");
        let helper = compile_helper(dir.path());
        let run = |crash| {
            launch(&shim, crash, &|work| {
                let mut command = Command::new(&helper);
                command.arg(work);
                command
            })
        };
        let whole = run(None);
        let high: Vec<&str> = whole
            .stdout
            .lines()
            .filter(|l| l.starts_with("journal-fd"))
            .collect();
        assert_eq!(
            high,
            ["journal-fd 1000 1"],
            "the journal is out of the way and close-on-exec"
        );
        exercise(C_STEPS, &run);
    }

    /// Without a journal, with one that cannot be opened, and with crash
    /// point 0, the program runs as if there were no shim, and a failed
    /// call keeps its `errno`.
    #[test]
    fn the_shim_leaves_a_program_alone_without_a_journal_or_a_crash() {
        if !have_cc() {
            return;
        }
        let dir = Scratch::new("no-journal");
        let shim = Shim::build(&dir.path().join("shim")).expect("the shim builds");
        let helper = compile_helper(dir.path());
        let cases: [&[(&str, &str)]; 3] = [
            &[],
            &[("HTSHIM_JOURNAL", "/nonexistent-directory/journal")],
            &[("HTSHIM_CRASH_AT", "0"), ("HTSHIM_CRASH_CLASS", "all")],
        ];
        for (i, vars) in cases.iter().enumerate() {
            let work = dir.path().join(format!("work{i}"));
            fs::create_dir(&work).unwrap();
            let output = Command::new(&helper)
                .arg(&work)
                .env("LD_PRELOAD", &shim.path)
                .env_remove("HTSHIM_JOURNAL")
                .env_remove("HTSHIM_CRASH_AT")
                .envs(vars.iter().copied())
                .output()
                .unwrap();
            assert!(output.status.success(), "case {i}: {:?}", output.status);
            assert!(
                !String::from_utf8_lossy(&output.stdout).contains("journal-fd"),
                "case {i}: no journal, no descriptor"
            );
            let last = format!("step-{}", C_STEPS.len());
            assert!(work.join(last).exists(), "case {i}: ran to the end");
        }
    }

    /// The program that a test of a real Rust binary runs: this test
    /// binary, with the name of this test as its filter. It does nothing
    /// unless `HTSHIM_TEST_DIR` names a directory, and then it does what
    /// `RUST_STEPS` says with `std`, as the node does: a `File` created and
    /// appended to, `sync_all`, `sync_data`, `set_len`, `File::create` over a
    /// file, `rename`, `remove_file`, `remove_dir_all` and a synced directory.
    #[test]
    fn rust_child_for_the_shim_test() {
        let Some(dir) = std::env::var_os("HTSHIM_TEST_DIR").map(PathBuf::from) else {
            return;
        };
        // The ids go before a newline, since the test harness has begun a line.
        let make = |name: &str, byte: u8, len: usize| {
            let mut file = OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(dir.join(name))
                .unwrap();
            file.write_all(&vec![byte; len]).unwrap();
            let meta = file.metadata().unwrap();
            println!("\nid {name} {} {}", meta.dev(), meta.ino());
            file
        };
        let step = |n: usize| {
            let marker = dir.join(format!("step-{n}"));
            OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(marker)
                .unwrap();
        };
        let mut a = make("a", b'a', 10);
        step(1);
        a.sync_all().unwrap();
        a.write_all(b"bcdef").unwrap();
        step(2);
        a.sync_data().unwrap();
        a.write_all(b"XYZ").unwrap();
        let b = make("b", b'b', 100);
        step(3);
        b.sync_all().unwrap();
        step(4);
        b.set_len(40).unwrap();
        drop(make("c", b'c', 30));
        step(5);
        drop(fs::File::create(dir.join("c")).unwrap());
        let e = make("e", b'e', 7);
        drop(make("d", b'd', 9));
        step(6);
        e.sync_all().unwrap();
        step(7);
        fs::rename(dir.join("d"), dir.join("e")).unwrap();
        drop(make("f", b'f', 11));
        step(8);
        fs::remove_file(dir.join("f")).unwrap();
        fs::create_dir(dir.join("sub")).unwrap();
        drop(make("sub/x", b'x', 6));
        step(9);
        fs::remove_dir_all(dir.join("sub")).unwrap();
        step(10);
        fs::File::open(&dir).unwrap().sync_all().unwrap();
    }

    /// A real Rust program, this test binary, runs under the shim and its
    /// `std` calls (`open64`, `fsync`, `fdatasync`, `ftruncate64`, `rename`,
    /// `unlink`, `unlinkat`) are journaled and are crash points like the C
    /// program's.
    /// Once the switch is turned the program does nothing more to its files,
    /// and waits: the calls before it stand, and none of them comes after.
    #[test]
    fn a_program_whose_power_is_off_does_nothing_more() {
        let build = Scratch::new("off");
        let shim = Shim::build(build.path()).expect("the shim");
        let helper = compile_helper(build.path());
        let (work, off) = (build.path().join("work"), build.path().join("off"));
        fs::create_dir(&work).unwrap();
        fs::write(&off, b"").unwrap();
        let journal = build.path().join("journal.bin");
        let mut child = Command::new(&helper)
            .arg(&work)
            .envs(shim.env(&journal, None))
            .env("HTSHIM_OFF", &off)
            .stdout(std::process::Stdio::null())
            .spawn()
            .expect("the program starts");
        // It says it is at its first step, a sync, and stays there.
        let first = work.join("step-1");
        for _ in 0..500 {
            if first.exists() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        let ended = child.try_wait().expect("its state");
        let second = work.join("step-2").exists();
        child.kill().expect("a kill");
        child.wait().expect("its end");
        assert!(first.exists() && !second && ended.is_none(), "{ended:?}");
        assert_eq!(fs::read(&journal).expect("a journal"), b"");
    }

    /// A sync of a file the disk lies about answers well and is not journaled,
    /// and the others are.
    #[test]
    fn a_disk_that_lies_answers_and_keeps_nothing() {
        let build = Scratch::new("lie");
        let shim = Shim::build(build.path()).expect("the shim");
        let helper = compile_helper(build.path());
        let ran = launch(&shim, None, &|work| {
            let mut command = Command::new(&helper);
            command.arg(work).env("HTSHIM_LIE", "/work/a");
            command
        });
        assert!(ran.status.success(), "{}", ran.stderr);
        let synced: Vec<(u64, u64)> = decode(&ran.journal)
            .into_iter()
            .filter(|r| r.0 == b'S')
            .map(|r| (r.1, r.2))
            .collect();
        assert_eq!(synced, [ran.ids["b"], ran.ids["e"]]);
    }

    #[test]
    fn a_rust_program_runs_under_the_shim() {
        if !have_cc() {
            return;
        }
        let dir = Scratch::new("rust-program");
        let shim = Shim::build(&dir.path().join("shim")).expect("the shim builds");
        let exe = std::env::current_exe().expect("this binary");
        exercise(RUST_STEPS, &|crash| {
            launch(&shim, crash, &|work| {
                let mut command = Command::new(&exe);
                command
                    .args([
                        "rust_child_for_the_shim_test",
                        "--nocapture",
                        "--test-threads=1",
                    ])
                    .env("HTSHIM_TEST_DIR", work);
                command
            })
        });
    }
}
