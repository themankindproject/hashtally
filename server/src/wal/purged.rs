//! The purge record: the id of the last record the log has dropped.
//!
//! The records it covers are gone, and with them their terms, so the record
//! is the only place the log id at the purge point survives. It is replaced
//! atomically (written beside, synced, renamed over, the directory synced), so
//! it is the old one or the new one after a crash, never half of either.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use super::Error;
use super::record::LogId;
use super::segment::sync_dir;

const NAME: &str = "purged";
const TEMP: &str = "purged.tmp";
const LEN: usize = 28;

/// Replace the purge record with `id`, durably.
pub(crate) fn write(dir: &Path, id: LogId) -> io::Result<()> {
    let mut bytes = [0u8; LEN];
    bytes[0..8].copy_from_slice(&id.term.to_le_bytes());
    bytes[8..16].copy_from_slice(&id.node.to_le_bytes());
    bytes[16..24].copy_from_slice(&id.index.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..24]);
    bytes[24..].copy_from_slice(&crc.to_le_bytes());
    let temp = dir.join(TEMP);
    let mut file = File::create(&temp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(&temp, dir.join(NAME))?;
    sync_dir(dir)
}

/// The purge record of `dir`, if it has one.
pub(crate) fn read(dir: &Path) -> Result<Option<LogId>, Error> {
    let path = dir.join(NAME);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let corrupt = |reason| Error::Corrupt {
        path: path.clone(),
        offset: 0,
        reason,
    };
    let bytes: [u8; LEN] = bytes
        .try_into()
        .map_err(|_| corrupt("purge record has the wrong length"))?;
    let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
    let crc = u32::from_le_bytes(bytes[24..].try_into().expect("4 bytes"));
    if crc != crc32c::crc32c(&bytes[..24]) {
        return Err(corrupt("purge record fails its checksum"));
    }
    Ok(Some(LogId {
        term: u64_at(0),
        node: u64_at(8),
        index: u64_at(16),
    }))
}

/// Whether `name` is a file the purge record leaves behind.
pub(crate) fn is_temporary(name: &str) -> bool {
    name == TEMP
}
