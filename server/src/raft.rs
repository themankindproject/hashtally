//! Raft over the write-ahead log: openraft's type configuration, its log store
//! and its state machine.
//!
//! Replication is openraft, pinned exactly (`=0.10.2`), with the service's own
//! [`wal`](crate::wal) as its log. This module holds the storage half of that:
//! the [`TypeConfig`] every openraft type is instantiated with; [`LogStore`],
//! which implements openraft's `RaftLogStorage` (and, in [`LogReader`], its
//! `RaftLogReader`) on a [`Wal`](crate::wal::Wal); and [`StateMachine`], its
//! `RaftStateMachine` over the catalog store, whose snapshots are the store's
//! checkpoints (see the `machine` module's documentation, below). The [peer
//! transport](net) (openraft's network over mutual TLS, and the copy of a
//! checkpoint) and the [`Group`] that runs a node with them are here too.
//!
//! # What is kept where
//!
//! Everything lives in the WAL's directory.
//!
//! - **Entries** are WAL records: the term, the leader's node id and the
//!   index of the entry's log id, a one-byte `kind`, and a payload. An
//!   [`Operation`] is the same tag and payload as [`ops`](crate::ops) gives an
//!   operation, so the record of an entry holds exactly the bytes the
//!   single-node write path logs, and a read hands the payload back as a slice
//!   of the buffer it filled. Two more kinds are the replication layer's: a
//!   blank entry (the one a new leader appends) is kind [`BLANK`] (3) with no
//!   payload, a membership change is kind [`MEMBERSHIP`] (4) with the
//!   membership as JSON (it is rare, and a text format keeps a log written by
//!   one release readable by the next), and the **finalize** entry of an
//!   upgrade is kind [`FINALIZE`] (5) with the release it finalizes, a `u16`
//!   (see [`release`](crate::release): a release before 2 does not know it, and
//!   it is written only when no node runs one). A kind this module does not
//!   know (0, or 6 to 15) is an error when read, not a record to skip, and an
//!   operation whose tag is one of those is refused when appended.
//! - **The vote** is its own file, `vote`, replaced atomically on every
//!   change (written beside, synced, renamed over, the directory synced), so
//!   it is the old vote or the new one after a crash and never half of either.
//!   `save_vote` returns only after that. The file is 21 bytes, little-endian:
//!
//!   ```text
//!   vote  term u64 | node u64 | committed u8 | crc32c u32
//!   ```
//!
//!   A vote that fails its checksum is [`Error::Corrupt`](crate::wal::Error):
//!   a node that forgot its vote could vote twice in one term, so it stops
//!   and rejoins from a peer instead of guessing.
//! - **The purge point** is the WAL's own purge record. A purge up to a log id
//!   the log has not reached (installing a checkpoint ahead of the log) drops
//!   every record and moves the end of the log to that id.
//! - **The committed position** is kept in memory only
//!   ([`Wal::set_committed`](crate::wal::Wal::set_committed)); see the WAL
//!   module for why a copy on disk bricked restarts after power cuts. After a
//!   restart `read_committed` answers `None` and openraft re-applies from the
//!   state machine's last checkpoint as the group tells it what is committed.
//!
//! # Leader ids
//!
//! The type configuration uses openraft's advanced leader id, the one that
//! holds a term and a node id (several candidates may lead in one term; the
//! total order on the pair keeps it safe). That is what the WAL's record
//! carries beside the index: a log id is `(term, node, index)` here and in the
//! archive. A log written under one leader id type cannot be read under the
//! other, so this is a format decision, not a tuning one.
//!
//! # Byte caps
//!
//! openraft counts entries, not bytes, and the service's entries are up to
//! 16 MiB. The store caps by bytes in both directions, at the WAL's
//! `max_batch_bytes` (1 MiB):
//!
//! - an `append` is cut by the WAL into batches of at most that, each written
//!   with one vectored write and synced as it goes, so a long append does not
//!   wait for its own tail;
//! - `limited_get_log_entries`, which replication reads through, returns
//!   entries until that many bytes (heads included) have been taken, and at
//!   least one entry, so an entry over the cap is sent alone.
//!
//! `try_get_log_entries` is not capped: openraft's contract is to return every
//! entry in the range (it reads the apply range and the membership scan
//! through it).
//!
//! # Where the blocking happens
//!
//! openraft calls the store from its core task. An append is written on that
//! thread, into the page cache, and the WAL's sync thread calls openraft's
//! `IOFlushed` callback itself, right after the `fdatasync` that covers the
//! entries: no task is spawned and no runtime thread woken to pass the news
//! on, and appends that arrive during a sync share the next one. A segment
//! roll syncs the segment it leaves before the append returns: about one
//! `fdatasync` every 64 MiB. Reads, the vote, `truncate_after` and `purge` run
//! on the blocking pool (a read may be a disk read; the others sync and
//! unlink), so they never hold up a runtime thread.
//!
//! A truncation first waits for the appends still waiting for their sync, so
//! that no entry it cuts is reported durable afterwards.
//!
//! # Seeding
//!
//! [`LogStore::seed`] makes the directory of a node that starts from a
//! checkpoint: its first entry is the one after the checkpoint's log id and,
//! for a group restored from the archive, a vote in a term above every earlier
//! one (without it openraft panics in replication).
//!
//! # The state machine
//!
//! [`StateMachine`] applies the entries openraft commits to a
//! [`CatalogStore`](hashtally::CatalogStore) with the apply path a node that
//! leads its own log runs, and answers the request that wrote an entry from
//! the apply: the entry's response is an [`Applied`], what the operation did.
//! openraft's first entry (the membership a group is started with) is at log
//! index 0, where the log of a single node starts at 1, and blank entries and
//! membership changes only move the applied position on.
//!
//! Its snapshots are the store's checkpoints: built on request from a freeze of
//! the catalog, written by a thread of its own while entries go on being
//! applied, and then **pinned** by hard links, so that what a peer copies out
//! of band stays as it was whatever the store does next (see [`Pinned`]). A
//! snapshot a peer sent is installed by checking it, linking it into a new
//! generation of the store and swapping that in, which takes as long as the
//! checks and the row count: no byte of the checkpoint goes through openraft.
//!
//! Unix only, like the WAL.

mod admin;
pub(crate) mod archive;
#[cfg(test)]
mod archive_log_tests;
#[cfg(test)]
mod archive_tests;
mod behind;
#[cfg(test)]
mod cluster;
mod contact;
mod failure;
mod group;
mod log;
mod machine;
#[cfg(test)]
mod machine_tests;
pub(crate) mod net;
mod pins;
pub mod seed;
#[cfg(test)]
mod tests;
mod types;
mod upkeep;
mod vote;
mod write;

pub(crate) use admin::{Behind, MAX_LAG as MAX_PROMOTE_LAG, Refused as MembershipRefusal, Roster};
pub(crate) use group::{Group, GroupStatus};
pub use log::{LogReader, LogStore};
pub use machine::{Seeded, Snapshot, SnapshotBuilder, StateMachine};
pub use pins::{Pinned, SnapshotMeta, StoredMembership};
pub(crate) use write::{Answer, Done, Refusal, Writes, append};

/// openraft over the service's types: what a node of a group runs.
pub type Raft = openraft::Raft<TypeConfig, StateMachine>;
pub use types::{
    Applied, BLANK, Entry, FINALIZE, LogId, MEMBERSHIP, Membership, Operation, TypeConfig, Vote,
    finalize_level, is_normal_tag, is_operation_tag,
};
