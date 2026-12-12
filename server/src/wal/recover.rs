//! Opening a log: read its files, check every record, cut the torn tail.
//!
//! The rules, which the log's tests hold it to at every byte:
//!
//! - In the last segment, the first record that is cut short, out of
//!   sequence or fails its checksum ends the log, and the file is cut there
//!   and synced. Whatever follows was never acknowledged: a record is
//!   acknowledged only after a sync, and a sync covers everything before it.
//! - A last segment whose header is cut short or all zeros was being created
//!   when the machine stopped, and is removed. One with a header and no
//!   records is removed too; it holds nothing.
//! - Damage anywhere else stops the node: in a sealed segment (a segment is
//!   synced before the next one is created, so a crash cannot tear it), in a
//!   segment's header, in the purge record, a hole between segments or
//!   between the purge point and the first segment.
//! - A segment wholly at or below the purge point is what a crash between
//!   the purge record and the unlink left, and is removed.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::Error;
use super::purged;
use super::record::LogId;
use super::segment::{
    HEADER_LEN, Handle, Scan, Segment, decode_header, file_name, is_zeros, parse_file_name, scan,
};

/// What opening a log found and did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Recovery {
    /// Segment files in the log.
    pub segments: usize,
    /// Records checked.
    pub records: u64,
    /// Bytes read to check them.
    pub bytes: u64,
    /// Bytes cut from the tail: a torn record, or a segment that was only
    /// being created.
    pub cut_bytes: u64,
    /// How long opening took.
    pub elapsed: Duration,
}

/// A log's state as its files describe it.
#[derive(Debug)]
pub(crate) struct Recovered {
    pub(crate) segments: Vec<Segment>,
    pub(crate) purged: Option<LogId>,
    pub(crate) last: Option<LogId>,
    pub(crate) stats: Recovery,
}

/// The first indexes of the segment files in `dir`, in order.
pub(crate) fn list(dir: &Path) -> io::Result<Vec<u64>> {
    let mut firsts = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(first) = name.to_str().and_then(parse_file_name) {
            firsts.push(first);
        }
    }
    firsts.sort_unstable();
    Ok(firsts)
}

/// Open `path` for appending and reading.
pub(crate) fn open_append(path: PathBuf) -> io::Result<Handle> {
    let file = OpenOptions::new().read(true).append(true).open(&path)?;
    Ok(Handle { file, path })
}

pub(crate) fn recover(dir: &Path) -> Result<Recovered, Error> {
    let started = Instant::now();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(purged::is_temporary) {
            fs::remove_file(entry.path())?;
        }
    }
    let purged = purged::read(dir)?;
    let mut firsts = list(dir)?;
    if let Some(p) = purged {
        // A segment followed by one that starts at or before the purge point
        // ends before it.
        while firsts.len() >= 2 && firsts[1] <= p.index + 1 {
            fs::remove_file(dir.join(file_name(firsts.remove(0))))?;
        }
    }

    let mut stats = Recovery::default();
    let mut segments: Vec<Segment> = Vec::new();
    let mut last = None;
    let count = firsts.len();
    for (n, &first) in firsts.iter().enumerate() {
        if let Some((segment, id)) = recover_segment(dir, first, n + 1 == count, &mut stats)? {
            last = id;
            segments.push(segment);
        }
    }
    if let Some(p) = purged {
        while segments
            .first()
            .is_some_and(|s| s.next_index() <= p.index + 1)
        {
            fs::remove_file(dir.join(file_name(segments.remove(0).first)))?;
        }
    }
    check_continuity(dir, &segments, purged)?;
    if segments.is_empty() {
        last = None;
    }
    // The last segment is the one appended to. It is open already unless the
    // segment after it was removed as torn.
    if let Some(tail) = segments.last_mut()
        && tail.handle.is_none()
    {
        tail.handle = Some(Arc::new(open_append(dir.join(file_name(tail.first)))?));
    }
    stats.segments = segments.len();
    stats.elapsed = started.elapsed();
    Ok(Recovered {
        segments,
        purged,
        last,
        stats,
    })
}

/// No hole between segments, none between the purge point and the first.
fn check_continuity(dir: &Path, segments: &[Segment], purged: Option<LogId>) -> Result<(), Error> {
    let hole = |first: u64, reason| Error::Corrupt {
        path: dir.join(file_name(first)),
        offset: 0,
        reason,
    };
    if let (Some(p), Some(first)) = (purged, segments.first())
        && first.first > p.index + 1
    {
        return Err(hole(
            first.first,
            "records between the purge point and this segment are missing",
        ));
    }
    for pair in segments.windows(2) {
        if pair[1].first != pair[0].next_index() {
            return Err(hole(
                pair[1].first,
                "records between this segment and the one before it are missing",
            ));
        }
    }
    Ok(())
}

/// Check one segment file and build its index; `None` if it was removed.
fn recover_segment(
    dir: &Path,
    first: u64,
    tail: bool,
    stats: &mut Recovery,
) -> Result<Option<(Segment, Option<LogId>)>, Error> {
    let path = dir.join(file_name(first));
    let file = OpenOptions::new().read(true).append(tail).open(&path)?;
    let len = file.metadata()?.len();
    let corrupt = |offset, reason| Error::Corrupt {
        path: path.clone(),
        offset,
        reason,
    };
    let remove = |file: File, cut: u64, stats: &mut Recovery| -> Result<(), Error> {
        drop(file);
        fs::remove_file(&path)?;
        stats.cut_bytes += cut;
        Ok(())
    };

    if len < HEADER_LEN {
        if tail {
            remove(file, len, stats)?;
            return Ok(None);
        }
        return Err(corrupt(len, "segment header is cut short"));
    }
    let mut header = [0u8; HEADER_LEN as usize];
    file.read_exact_at(&mut header, 0)?;
    match decode_header(&header) {
        Ok(named) if named == first => {}
        Ok(_) => return Err(corrupt(0, "segment header names another first index")),
        Err(_) if tail && is_zeros(&file, len)? => {
            remove(file, len, stats)?;
            return Ok(None);
        }
        Err(reason) => return Err(corrupt(0, reason)),
    }

    let Scan {
        offsets,
        end,
        last,
        damage,
    } = scan(&file, len, first)?;
    stats.records += offsets.len() as u64;
    stats.bytes += end;
    if let Some(reason) = damage {
        if !tail {
            return Err(corrupt(end, reason));
        }
        file.set_len(end)?;
        file.sync_data()?;
        stats.cut_bytes += len - end;
    }
    if offsets.is_empty() {
        if tail {
            remove(file, 0, stats)?;
            return Ok(None);
        }
        return Err(corrupt(HEADER_LEN, "segment holds no records"));
    }
    let handle = tail.then(|| {
        Arc::new(Handle {
            file,
            path: path.clone(),
        })
    });
    Ok(Some((
        Segment {
            first,
            offsets,
            end,
            handle,
        },
        last,
    )))
}
