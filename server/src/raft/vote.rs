//! The vote file: the vote, replaced atomically.
//!
//! Replaced the way the WAL's purge record is: written beside, synced, renamed
//! over, the directory synced. After a crash the file holds the old vote or
//! the new one, so a node never forgets a vote it has answered and never
//! reads half of one.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use openraft::impls::leader_id_adv::LeaderId;

use super::types::Vote;
use crate::wal::Error;

const NAME: &str = "vote";
const TEMP: &str = "vote.tmp";

/// term u64 | node u64 | committed u8 | crc32c u32.
const LEN: usize = 21;

fn encode(vote: &Vote) -> [u8; LEN] {
    let mut bytes = [0u8; LEN];
    bytes[0..8].copy_from_slice(&vote.leader_id.term.to_le_bytes());
    bytes[8..16].copy_from_slice(&vote.leader_id.node_id.to_le_bytes());
    bytes[16] = u8::from(vote.committed);
    let crc = crc32c::crc32c(&bytes[..17]);
    bytes[17..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

/// Replace the vote file with `vote`, durably.
pub(crate) fn write(dir: &Path, vote: &Vote) -> io::Result<()> {
    // The mutant of the failover rounds: a vote that is answered and not kept.
    if cfg!(feature = "mutant-forget-vote") {
        return Ok(());
    }
    let temp = dir.join(TEMP);
    let mut file = File::create(&temp)?;
    file.write_all(&encode(vote))?;
    file.sync_all()?;
    fs::rename(&temp, dir.join(NAME))?;
    File::open(dir)?.sync_all()
}

/// The vote saved in `dir`, if there is one.
pub(crate) fn read(dir: &Path) -> Result<Option<Vote>, Error> {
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
        .map_err(|_| corrupt("vote file has the wrong length"))?;
    let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
    let crc = u32::from_le_bytes(bytes[17..].try_into().expect("4 bytes"));
    if crc != crc32c::crc32c(&bytes[..17]) {
        return Err(corrupt("vote file fails its checksum"));
    }
    let committed = match bytes[16] {
        0 => false,
        1 => true,
        _ => return Err(corrupt("vote file has an unknown flag")),
    };
    Ok(Some(Vote {
        leader_id: LeaderId {
            term: u64_at(0),
            node_id: u64_at(8),
        },
        committed,
    }))
}

/// Remove the temporary file a crash may have left. It is never read: only
/// the rename makes a vote the vote.
pub(crate) fn remove_temporary(dir: &Path) -> io::Result<()> {
    match fs::remove_file(dir.join(TEMP)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}
