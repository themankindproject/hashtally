//! Read a store's segment files once, so that the first searches after a start
//! do not wait for the disk.
//!
//! A catalog is mapped, not read. The pass that counts the rows at a start
//! brings in every run's references, but a search also reads the times of the
//! references that may match, and those are read from the disk a page at a time
//! as searches first touch them: on a volume of modest speed, searches that
//! take milliseconds take seconds then. One sequential read of the files puts
//! them in the page cache, which the mappings share.
//!
//! The node reads them before it says it is ready: searches that run beside the
//! read wait on the same disk, and the slowest of them longer than with no
//! warm-up at all. A start takes as long as the read does, about ten seconds
//! for 2.7 GB on a gp3 volume. The pages are the kernel's to drop. Files that together are
//! larger than the memory available are left alone: reading them would only
//! push out what it had just read.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::log::{Log, Value};

/// Bytes read at once.
const CHUNK: usize = 1 << 20;

/// How deep below the store a segment file is looked for: a group's node keeps
/// its catalog one directory down.
const DEPTH: usize = 1;

/// Warm the segment files of the store in `dir`; returns once they are read.
pub(crate) async fn run(dir: PathBuf, log: Log) {
    let read = tokio::task::spawn_blocking(move || warm(&dir, available(), &log));
    // A warm-up that failed leaves the first searches slow, and nothing else.
    drop(read.await);
}

/// Read the segment files under `dir`, unless they are more than `room` bytes.
fn warm(dir: &Path, room: Option<u64>, log: &Log) {
    let started = Instant::now();
    let mut files = Vec::new();
    segments(dir, DEPTH, &mut files);
    let bytes: u64 = files.iter().map(|(_, len)| len).sum();
    if bytes == 0 {
        return;
    }
    if room.is_some_and(|room| bytes > room) {
        log.info("catalog_warm_skipped", &[("bytes", Value::from(bytes))]);
        return;
    }
    let mut buffer = vec![0; CHUNK];
    let mut read = 0;
    for (path, _) in files {
        // A file a merge replaced meanwhile is gone, and needs no warming.
        read += read_through(&path, &mut buffer).unwrap_or(0);
    }
    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    log.info(
        "catalog_warmed",
        &[("bytes", Value::from(read)), ("ms", ms.into())],
    );
}

/// The segment files under `dir` and their lengths.
fn segments(dir: &Path, depth: usize, out: &mut Vec<(PathBuf, u64)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            if depth > 0 {
                segments(&path, depth - 1, out);
            }
        } else if path.extension().is_some_and(|e| e == "afs") {
            out.push((path, meta.len()));
        }
    }
}

fn read_through(path: &Path, buffer: &mut [u8]) -> io::Result<u64> {
    let mut file = File::open(path)?;
    let mut total = 0;
    loop {
        match file.read(buffer) {
            Ok(0) => return Ok(total),
            Ok(n) => total += n as u64,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

/// The memory the kernel says could be had without swapping; `None` where it
/// does not say.
fn available() -> Option<u64> {
    let text = fs::read_to_string("/proc/meminfo").ok()?;
    let line = text.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use super::*;

    /// A log that keeps what is written to it.
    #[derive(Clone, Default)]
    struct Kept(Arc<Mutex<Vec<u8>>>);

    impl Write for Kept {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn warmed(dir: &Path, room: Option<u64>) -> String {
        let kept = Kept::default();
        warm(dir, room, &Log::to(kept.clone()));
        let bytes = kept.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn segment_files_are_read_a_level_down_and_left_when_they_do_not_fit() {
        let dir = std::env::temp_dir().join(format!("hashtally-warm-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("live-1/deeper")).unwrap();
        assert_eq!(warmed(&dir, None), "", "nothing to read, nothing said");

        fs::write(dir.join("seg-00000000.afs"), vec![1; CHUNK + 5]).unwrap();
        fs::write(dir.join("live-1/seg-00000001.afs"), [2; 7]).unwrap();
        fs::write(dir.join("live-1/deeper/seg-00000002.afs"), [3; 11]).unwrap();
        fs::write(dir.join("MANIFEST"), [4; 13]).unwrap();
        let said = warmed(&dir, None);
        assert!(said.contains("\"catalog_warmed\""), "{said}");
        assert!(
            said.contains(&format!("\"bytes\":{}", CHUNK + 12)),
            "{said}"
        );

        let said = warmed(&dir, Some(CHUNK as u64));
        assert!(said.contains("\"catalog_warm_skipped\""), "{said}");
        fs::remove_dir_all(&dir).unwrap();
    }
}
