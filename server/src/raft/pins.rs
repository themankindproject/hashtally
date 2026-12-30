//! Pinned checkpoints: what openraft calls the snapshots of the group.
//!
//! A checkpoint is the catalog directory a [`CatalogStore`](hashtally::CatalogStore)
//! saved (see [`checkpoint`](crate::checkpoint)): segment and key files that
//! never change once written, and a manifest that names them and holds the log
//! id and membership the checkpoint is as of. A **pin** is such a directory
//! made of hard links to the files of the store's own
//! ([`replica::link`](hashtally::replica::link)): nothing is copied, and the
//! files stay as the checkpoint had them whatever the store merges and saves
//! afterwards. The snapshot openraft holds is a handle to the pin.
//!
//! ```text
//! <dir>/pins/<index>-<n>/   a pin: the files of one checkpoint, the manifest last
//! <dir>/pins/recv-<key>/    a checkpoint a peer sent, whole once it holds a manifest
//! ```
//!
//! The newest pin is the snapshot of the node. An older one stays on disk
//! until the last handle on it goes: a peer may be copying it out of band. A
//! directory a peer's checkpoint is copied into is a pin as soon as it holds a
//! manifest (the copy writes the manifest last), so a start finds exactly the
//! pins that are whole, keeps the newest and removes the rest.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use hashtally::{Manifest, StorageError, replica};
use openraft::type_config::alias::{SnapshotMetaOf, StoredMembershipOf};

use super::log::from_wal;
use super::types::TypeConfig;
use crate::checkpoint;
use crate::release;
use crate::wal::LogId;

/// What openraft keeps of a snapshot besides its data: the last log id it
/// covers and the membership as of it.
pub type SnapshotMeta = SnapshotMetaOf<TypeConfig>;

/// The group's membership and the log id of the entry that set it.
pub type StoredMembership = StoredMembershipOf<TypeConfig>;

/// A pinned checkpoint: the directory of a catalog, as the data of a
/// snapshot (`Arc<Pinned>` is what [`StateMachine`](super::StateMachine)
/// hands openraft and what openraft hands back to install).
///
/// The directory stays as long as a handle does, so a peer can copy it file by
/// file while the node builds newer ones; once nothing needs it, and it is not
/// the node's current snapshot, the last handle to go removes it.
#[derive(Debug)]
pub struct Pinned {
    path: PathBuf,
    /// Whether the directory is removed when the last handle goes.
    remove: AtomicBool,
}

impl Pinned {
    /// The handle on a directory that a peer's checkpoint was copied into,
    /// to give to openraft to install (for example
    /// [`replica::sync`](hashtally::replica::sync) into the directory
    /// [`StateMachine::receive_dir`](super::StateMachine::receive_dir) gives).
    /// It is removed with the last handle unless the node installs it, which
    /// makes it the node's own snapshot.
    #[must_use]
    pub fn received(path: impl Into<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            path: path.into(),
            remove: AtomicBool::new(true),
        })
    }

    /// The directory: a catalog directory, ready to be read file by file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn owned(path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            path,
            remove: AtomicBool::new(false),
        })
    }

    fn set_removed_with_last_handle(&self, remove: bool) {
        self.remove.store(remove, Relaxed);
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        if self.remove.load(Relaxed) {
            // The files are hard links: the catalog they were made from has
            // its own names for them.
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

/// What the name of a directory a peer's checkpoint is copied into starts with.
pub(crate) const RECEIVING: &str = "recv-";

/// The pins of a node: where they are made, and which is the newest.
#[derive(Debug)]
pub(crate) struct Pins {
    dir: PathBuf,
    /// The number the next pin's name ends with.
    next: AtomicU64,
    current: Mutex<Option<(SnapshotMeta, Arc<Pinned>)>>,
}

impl Pins {
    /// Open the pins in `dir`, making it if there is none: keep the newest
    /// whole pin as the current one and remove every other directory (a pin
    /// whose manifest was never written is a copy a crash cut short, and an
    /// older pin is no one's any more after a restart).
    pub(crate) fn open(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut next = 0;
        let mut whole: Vec<(Option<u64>, SnapshotMeta, PathBuf)> = Vec::new();
        let mut others = Vec::new();
        let mut partial_copies = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let path = entry?.path();
            let name = path.file_name().and_then(|n| n.to_str());
            if let Some((_, n)) = name.and_then(|name| name.split_once('-'))
                && let Ok(n) = n.parse::<u64>()
            {
                next = next.max(n + 1);
            }
            match read_meta(&path) {
                Ok(meta) => whole.push((index_of(&meta), meta, path)),
                // A checkpoint a peer was copying here when the node stopped:
                // the newest is kept, for the sender to go on from (see
                // [`resume_dir`](super::StateMachine::resume_dir)), the others go.
                Err(_) if name.is_some_and(|n| n.starts_with(RECEIVING)) => {
                    partial_copies.push(path);
                }
                Err(_) => others.push(path),
            }
        }
        partial_copies.sort_by_key(|path| fs::metadata(path).and_then(|m| m.modified()).ok());
        partial_copies.pop();
        others.extend(partial_copies);
        whole.sort_by_key(|&(index, ..)| index);
        let best = whole.pop();
        others.extend(whole.into_iter().map(|(.., path)| path));
        for path in others {
            remove(&path);
        }
        let current = best.map(|(_, meta, path)| (meta, Pinned::owned(path)));
        Ok(Self {
            dir,
            next: AtomicU64::new(next),
            current: Mutex::new(current),
        })
    }

    /// The directory the pins are in.
    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    /// A path in the pins' directory that nothing has, for a directory that
    /// becomes a pin when its manifest is written.
    pub(crate) fn fresh(&self, index: u64) -> PathBuf {
        let n = self.next.fetch_add(1, Relaxed);
        self.dir.join(format!("{index:020}-{n}"))
    }

    /// Pin the catalog of `store_dir`, which stands at `position`: hard-link
    /// its files, the manifest last.
    pub(crate) fn make(
        &self,
        store_dir: &Path,
        position: Option<LogId>,
    ) -> Result<Arc<Pinned>, StorageError> {
        let path = self.fresh(position.map_or(0, |p| p.index));
        let pinned = Pinned::owned(path);
        // A failed link removes the links it made; the directory goes with
        // the handle.
        pinned.set_removed_with_last_handle(true);
        replica::link(store_dir, pinned.path())?;
        pinned.set_removed_with_last_handle(false);
        Ok(pinned)
    }

    /// The snapshot of the node: the newest pin.
    pub(crate) fn current(&self) -> Option<(SnapshotMeta, Arc<Pinned>)> {
        self.current
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Make `pinned` the node's snapshot if it is newer than the one it
    /// has, which then goes with its last handle. One that is not newer is
    /// not kept.
    pub(crate) fn publish(&self, meta: &SnapshotMeta, pinned: &Arc<Pinned>) {
        let mut current = self.current.lock().unwrap_or_else(PoisonError::into_inner);
        let newer = current
            .as_ref()
            .is_none_or(|(held, _)| index_of(meta) > index_of(held));
        if newer {
            pinned.set_removed_with_last_handle(false);
            if let Some((_, old)) = current.replace((meta.clone(), pinned.clone())) {
                old.set_removed_with_last_handle(true);
            }
        } else if current
            .as_ref()
            .is_some_and(|(_, held)| !Arc::ptr_eq(held, pinned))
        {
            pinned.set_removed_with_last_handle(true);
        }
    }
}

fn index_of(meta: &SnapshotMeta) -> Option<u64> {
    meta.last_log_id.map(|id| id.index)
}

/// Remove a directory that is no pin, which a crash may have left half
/// written.
fn remove(path: &Path) {
    let _ = if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    };
}

/// The snapshot a pin's manifest names: what the checkpoint is as of.
pub(crate) fn read_meta(dir: &Path) -> io::Result<SnapshotMeta> {
    let manifest = Manifest::read(dir).map_err(storage_error)?;
    meta_of(manifest.metadata())
}

/// The level a pin's checkpoint records, as the release's rules read it (see
/// [`crate::release::check`]); `None` for a store no checkpoint wrote.
pub(crate) fn read_level(dir: &Path) -> io::Result<Option<u16>> {
    let manifest = Manifest::read(dir).map_err(storage_error)?;
    level_of(manifest.metadata())
}

/// The level a manifest's metadata records, if a checkpoint wrote it, and
/// whether this build reads what it says.
pub(crate) fn level_of(metadata: &[u8]) -> io::Result<Option<u16>> {
    let invalid =
        |e: &dyn std::fmt::Display| io::Error::new(io::ErrorKind::InvalidData, e.to_string());
    let Some(recorded) = checkpoint::read(metadata).map_err(|e| invalid(&e))? else {
        return Ok(None);
    };
    release::check(recorded.level).map_err(|e| invalid(&e))?;
    Ok(Some(recorded.level))
}

/// The snapshot metadata a manifest's metadata records.
pub(crate) fn meta_of(metadata: &[u8]) -> io::Result<SnapshotMeta> {
    let invalid =
        |e: &dyn std::fmt::Display| io::Error::new(io::ErrorKind::InvalidData, e.to_string());
    let Some(recorded) = checkpoint::read(metadata).map_err(|e| invalid(&e))? else {
        // A store no checkpoint wrote: the start of the log.
        return Ok(SnapshotMeta::default());
    };
    let last_membership = match recorded.membership {
        Some(json) if !json.is_empty() => serde_json::from_slice(json).map_err(|e| invalid(&e))?,
        _ => StoredMembership::default(),
    };
    Ok(SnapshotMeta {
        last_log_id: Some(from_wal(recorded.position)),
        last_membership,
    })
}

/// A storage error as the `io::Error` openraft takes: the error is kept as
/// the source, and the kind where the library gave one.
pub(crate) fn storage_error(error: StorageError) -> io::Error {
    match error {
        StorageError::Io(e) => e,
        other => io::Error::other(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_checkpoint_says_the_level_it_was_made_at_and_a_node_reads_no_level_it_does_not_know() {
        let position = LogId {
            term: 3,
            node: 1,
            index: 77,
        };
        // Not finalized, and finalized: the level is what the metadata says.
        let before = checkpoint::encode_group(position, b"{}", release::OLDEST);
        assert_eq!(level_of(&before).unwrap(), Some(release::OLDEST));
        let after = checkpoint::encode_group(position, b"{}", release::RELEASE);
        assert_eq!(level_of(&after).unwrap(), Some(release::RELEASE));
        // A checkpoint of a group finalized at a release after this build's is
        // refused with the sentence for the operator, and so is one of a group
        // that skipped a release.
        let newer = checkpoint::encode_group(position, b"{}", release::RELEASE + 1);
        let refused = level_of(&newer).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
        assert!(refused.to_string().contains("restore"), "{refused}");
        // A store no checkpoint wrote has no level, and metadata that is not a
        // checkpoint's is refused.
        assert_eq!(level_of(b"").unwrap(), None);
        assert!(level_of(&[7u8; 64]).is_err());
    }
}
