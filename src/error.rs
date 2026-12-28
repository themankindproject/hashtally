use core::fmt;

/// Why a search produced no result.
///
/// Every variant is a bound the caller controls, through
/// [`SearchOptions`](crate::SearchOptions),
/// [`Query::from_pairs`](crate::Query::from_pairs) or the check it gives
/// [`Catalog::search_within`](crate::Catalog::search_within). The catalog is never
/// modified, and the scratch is left clean for the next search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SearchError {
    /// A live reference's vote total reached `u32::MAX`, the most a vote
    /// total can be. Detected at the end of the totals pass; no histogram
    /// work was done.
    ///
    /// Cap the query's times per hash, lower the fanout, or split the query.
    TotalsOverflow {
        /// The first reference (by id) whose total overflowed.
        reference: u32,
    },
    /// The survivors would scatter more votes than
    /// [`SearchOptions::max_votes`](crate::SearchOptions::max_votes) allows.
    /// Detected before any vote is written.
    ///
    /// Raise the limit, raise the vote floor, or lower the fanout.
    TooManyVotes {
        /// Votes the survivors would scatter (saturated at `u64::MAX`).
        votes: u64,
        /// The configured limit.
        max: usize,
    },
    /// The check given to
    /// [`Catalog::search_within`](crate::Catalog::search_within) refused the
    /// memory the search asked for. No vote was written.
    Refused {
        /// The bytes the search asked to hold.
        bytes: usize,
    },
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TotalsOverflow { reference } => {
                write!(
                    f,
                    "reference {reference}'s vote total exceeds a 32-bit counter"
                )
            }
            Self::TooManyVotes { votes, max } => {
                write!(
                    f,
                    "survivors would scatter {votes} votes, above the limit of {max}"
                )
            }
            Self::Refused { bytes } => {
                write!(f, "the search was refused the {bytes} bytes it asked for")
            }
        }
    }
}

impl core::error::Error for SearchError {}

/// Why a snapshot or a catalog directory could not be read, or a store
/// could not change or save its directory.
///
/// The variants up to [`Corrupt`](Self::Corrupt) are about what was read:
/// a snapshot, a segment file, a manifest or a key file. The last three are
/// about a [`CatalogStore`](crate::CatalogStore) and its directory, and
/// each asks for its own answer: wait for the other store, stop writing,
/// or open the directory again. [`CheckpointInFlight`](Self::CheckpointInFlight)
/// is about the store's own state, and asks for the checkpoint in flight
/// to be finished or dropped.
#[cfg(feature = "std")]
#[cfg_attr(docsrs, doc(cfg(feature = "std")))]
#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    /// Reading or writing failed; the cause is the error's source.
    Io(std::io::Error),
    /// The input ended before the snapshot did.
    Truncated,
    /// The stream does not start with the magic of the snapshot kind being
    /// read (a catalog snapshot read as a segment, or vice versa, lands
    /// here too).
    BadMagic,
    /// The snapshot was written by a format version this crate does not read.
    UnsupportedVersion(u32),
    /// A catalog manifest holds a section, of this tag, that a newer
    /// version wrote and that this one must understand to read it (or, for
    /// a store that opens the directory, to keep it in the manifests it
    /// saves). Upgrade the process that reads it.
    UnsupportedFeature(u32),
    /// The data does not hash to the checksum stored with it.
    Checksum,
    /// The header or the arrays are inconsistent; the message names the check.
    Corrupt(&'static str),
    /// Another store holds the directory's lock: a writer has it open, in
    /// this process or another. [`replica::sync`](crate::replica::sync) and
    /// [`replica::prune`](crate::replica::prune) say the same of a replica
    /// directory that a store has open.
    Locked,
    /// The directory changed under the store: another writer saved a
    /// manifest, or wrote a file of a name this store was about to give
    /// one, since this store last read or wrote it. The lock keeps a
    /// second store out, so this is a writer that ignores the lock, or a
    /// directory restored from a copy while the store had it open. Nothing
    /// this store does there can be trusted any more: stop it.
    Conflict,
    /// A sync failed, in this save or in an earlier one of this store; the
    /// cause is the error's source. A failed sync cannot be retried safely
    /// (on Linux, a sync after a failed one can succeed with the data
    /// lost), so the store refuses every later save: open the directory
    /// again, which goes on from the last save that returned.
    SyncFailed(std::io::Error),
    /// A [`Checkpoint`](crate::Checkpoint) of this store is in flight: a
    /// store has at most one, from [`CatalogStore::checkpoint`](crate::CatalogStore::checkpoint)
    /// until its [`Written`](crate::Written) is finished, or it or the
    /// `Written` is dropped. Nothing was changed; ask again then.
    CheckpointInFlight,
    /// Every reference id below `u32::MAX` has been given: the store, or the
    /// builder, can add nothing more and record no removal of a key.
    /// Nothing was changed, and the store can still be searched, saved and
    /// compacted. Ids are never used again, those of removed references
    /// included: a store that is short of them
    /// ([`Catalog::reference_count`](crate::Catalog::reference_count)) is
    /// built anew from its live references, which numbers them from 0.
    IdsExhausted,
}

#[cfg(feature = "std")]
impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(_) => f.write_str("I/O error"),
            Self::Truncated => f.write_str("the file ends early"),
            Self::BadMagic => f.write_str("not a hashtally file of this kind"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported format version {v}"),
            Self::UnsupportedFeature(tag) => {
                write!(
                    f,
                    "a manifest section of tag {tag} that this version does not know"
                )
            }
            Self::Checksum => f.write_str("checksum mismatch"),
            Self::Corrupt(what) => write!(f, "corrupt file: {what}"),
            Self::Locked => f.write_str("another store has this catalog directory open"),
            Self::Conflict => {
                f.write_str("another writer changed this catalog directory under the store")
            }
            Self::SyncFailed(_) => f.write_str(
                "a sync failed, and a failed sync cannot be retried safely: open the directory again",
            ),
            Self::CheckpointInFlight => {
                f.write_str("a checkpoint of this store is in flight: finish or drop it first")
            }
            Self::IdsExhausted => f.write_str("every reference id has been given"),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) | Self::SyncFailed(e) => Some(e),
            _ => None,
        }
    }
}

/// For a caller that returns `std::io::Result`: [`StorageError::Io`] gives
/// back its error, and every other variant goes as the source of an
/// `InvalidData` error (`Other` for those of a store and its directory).
#[cfg(feature = "std")]
impl From<StorageError> for std::io::Error {
    fn from(e: StorageError) -> Self {
        use std::io::ErrorKind;
        let kind = match e {
            StorageError::Io(e) => return e,
            StorageError::Truncated => ErrorKind::UnexpectedEof,
            StorageError::Locked
            | StorageError::Conflict
            | StorageError::SyncFailed(_)
            | StorageError::CheckpointInFlight
            | StorageError::IdsExhausted => ErrorKind::Other,
            _ => ErrorKind::InvalidData,
        };
        Self::new(kind, e)
    }
}

#[cfg(feature = "std")]
impl From<std::io::Error> for StorageError {
    fn from(e: std::io::Error) -> Self {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            Self::Truncated
        } else {
            Self::Io(e)
        }
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use std::io;

    /// `?` in a function of `io::Result` keeps an I/O error as it was and
    /// carries any other variant as the source of one.
    #[test]
    fn converts_to_an_io_error() {
        let e: io::Error = StorageError::Io(io::Error::new(io::ErrorKind::NotFound, "gone")).into();
        assert_eq!(
            (e.kind(), e.to_string()),
            (io::ErrorKind::NotFound, "gone".into())
        );
        for (error, kind) in [
            (StorageError::Truncated, io::ErrorKind::UnexpectedEof),
            (StorageError::Checksum, io::ErrorKind::InvalidData),
            (
                StorageError::UnsupportedFeature(7),
                io::ErrorKind::InvalidData,
            ),
            (StorageError::Locked, io::ErrorKind::Other),
            (StorageError::Conflict, io::ErrorKind::Other),
            (StorageError::CheckpointInFlight, io::ErrorKind::Other),
            (
                StorageError::SyncFailed(io::Error::other("lost")),
                io::ErrorKind::Other,
            ),
        ] {
            let message = error.to_string();
            let e = io::Error::from(error);
            assert_eq!(e.kind(), kind, "{message}");
            assert_eq!(e.to_string(), message);
            let inner = e.into_inner().expect("the storage error");
            assert!(inner.downcast_ref::<StorageError>().is_some(), "{message}");
        }
        // And back: an I/O error that ends early is a truncated file.
        let back = StorageError::from(io::Error::from(io::ErrorKind::UnexpectedEof));
        assert!(matches!(back, StorageError::Truncated));
    }

    /// The source of a failed sync is its I/O error.
    #[test]
    fn a_failed_sync_has_its_cause_as_its_source() {
        use std::error::Error as _;
        let e = StorageError::SyncFailed(io::Error::other("the disk"));
        assert_eq!(e.source().expect("a source").to_string(), "the disk");
        assert!(StorageError::Conflict.source().is_none());
    }

    /// The names of 0.1 still compile, deprecated.
    #[test]
    #[allow(deprecated)]
    fn the_old_names_still_work() {
        let e: crate::SnapshotError = StorageError::Checksum;
        assert!(matches!(e, crate::SnapshotError::Checksum));
        let segment = crate::Segment::from_postings(alloc::vec![crate::Posting::new(5, 0, 1)]);
        assert_eq!((segment.keys(), segment.key_count()), (&[5u32][..], 1));
    }
}
