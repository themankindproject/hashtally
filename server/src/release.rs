//! Releases, the formats a node reads and writes, and the level a group
//! writes them at: the upgrade rules of the specification, in one place.
//!
//! # A release
//!
//! A **release** is a build of the server whose peer protocol and file
//! formats are frozen: its number ([`RELEASE`]) goes up by one each time a
//! build changes either, and is what a node says in the hello of every peer
//! connection (see the peer protocol's documentation). A node of release *N*
//! talks to a node of release *N* or of release *N*−1 and refuses any other:
//! only two releases run together, and only while a rolling upgrade is under
//! way.
//!
//! Release 1 is the tree at commit `a5c7b2c` (phases 0 to 3, the audit fixes, the
//! id limits and the failover rounds), before there was anything to upgrade from:
//! nothing outside the tests ever ran it, so the first build that is deployed is
//! release 2 (this one), and the upgrade test builds release 1 from that commit
//! to run it beside this one. Release 2 added what the upgrade needs: the
//! **finalize** entry of the log, a group's **level** in its checkpoints, and
//! these rules. Nothing else of release 1 changed: the one frame that came late to it
//! (the forwarded-write reply of kind 6, for a full disk) is release 1's, and
//! `the_frames_roles_entries_and_answers_of_a_release_are_the_ones_it_was_frozen_with`
//! (`raft/net/tests.rs`) fails when a frame, a role, an entry kind or a reply of
//! a release is added or changed without the number going up.
//!
//! # Formats and the level
//!
//! Every file a node writes that a later build reads has a version of its own,
//! and a release reads the versions of its own release and of the one before
//! (`N` reads `N`−1's WAL, checkpoint and manifest). What a release **writes**
//! depends on the group's **level**, the release whose formats the group writes:
//!
//! - a group that has not been finalized is at level *N*−1 ([`OLDEST`]): a node
//!   of release *N* writes release *N*−1's formats, so that a node of release
//!   *N*−1 can still read everything it writes, and a rollback (reinstalling
//!   *N*−1) loses nothing;
//! - `POST /v1/admin/finalize`, sent to the leader when all three nodes run *N*,
//!   puts the entry **finalize** in the log. Every node that applies it raises
//!   its level to *N* and from then on writes release *N*'s formats. A node of
//!   release *N*−1 can no longer take part, and the rollback is the archive's
//!   restore.
//!
//! The level is **never lowered**, and is kept where a node that starts from
//! nothing can learn it: in the metadata of every checkpoint the group writes
//! once it is finalized (format 3 of the checkpoint's metadata, see
//! [`crate::checkpoint`]), and in the log as the entry, until a purge. A node
//! that opens a store finalized at a release it cannot read ([`check`]) does not
//! start.
//!
//! | File | Where | Reads | Writes at level 1 | At level 2 |
//! |---|---|---|---|---|
//! | WAL segment (and an archived chunk) | `wal/segment.rs` | 1, and 2 with `next-formats` | 1 | 1 (2 with `next-formats`) |
//! | Checkpoint metadata, a group's | `checkpoint.rs` | 2, 3 | 2 | 3 |
//! | Checkpoint metadata, a single node's | `checkpoint.rs` | 1 | 1 | 1 |
//! | Catalog manifest (the library's) | `hashtally` | 1, 2 | 2 | 2 |
//! | Archive: a log chunk | `archive/log.rs`, a WAL segment | as a segment | as a segment | as a segment |
//! | Archive: a checkpoint's description | `archive/checkpoints.rs`, JSON | 1 | 1 | 1 |
//! | Archive: the last drill's record | `drill/record.rs`, JSON | 1 | 1 | 1 |
//!
//! The archive has no formats of its own beyond these: a chunk of the log is a
//! WAL segment with the header of the level it was staged at, and the description of
//! a checkpoint (and the checkpoint's metadata inside it) is the checkpoint's. A group
//! that is not finalized archives only what release *N*−1 reads, so that a restore
//! by either release of what was archived works. The drill's record is new in
//! release 2, which writes it at either level: release 1 never looks at its key.
//!
//! The `next-formats` feature is for the upgrade test (`tests/faults/upgrade.rs`)
//! and for nothing else: it stands in for a release that changes the WAL's
//! format, so that the test can show a release reading the one before it and a
//! node that must not be handed the new format never being handed it.
//!
//! What has no version, and so cannot change in place: the vote file and the
//! purge record of the log (a change to either needs a new file name), the
//! peer protocol's hello (its first eleven bytes are what every release reads
//! before it knows the other's release: a release that needs more sends it in a
//! frame after the hello, to a peer that said it understands it), and the
//! catalog's own files (the library's: a format change there needs the library to
//! write the older one until told, as the manifest's would).

use std::fmt;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering::Acquire, Ordering::Release};

/// This build's release number, and the version its hello carries.
pub const RELEASE: u16 = 2;

/// The oldest release this build runs beside, and reads the formats of: the
/// level of a group that has not been finalized.
pub const OLDEST: u16 = RELEASE - 1;

/// The WAL segment formats this build reads.
pub const WAL_SEGMENT_READS: RangeInclusive<u16> = 1..=wal_segment_at(RELEASE);

/// The formats of a group's checkpoint metadata this build reads.
pub const CHECKPOINT_READS: RangeInclusive<u16> = 2..=checkpoint_at(RELEASE);

/// Whether this build writes the formats of its own release whatever the level:
/// the broken node of the upgrade test (`mutant-early-format`), which the
/// rollback must find out.
const EARLY: bool = cfg!(feature = "mutant-early-format");

/// The format of a WAL segment a node at `level` writes.
#[must_use]
pub const fn wal_segment_at(level: u16) -> u16 {
    if cfg!(feature = "next-formats") && (level >= RELEASE || EARLY) {
        2
    } else {
        1
    }
}

/// The format of the metadata of a group's checkpoint a node at `level`
/// writes: 2 is release 1's (the position, then the membership), 3 adds the
/// level.
#[must_use]
pub const fn checkpoint_at(level: u16) -> u16 {
    if level >= RELEASE || EARLY { 3 } else { 2 }
}

/// What a node writes at a level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Formats {
    /// The format of a WAL segment.
    pub wal_segment: u16,
    /// The format of a group's checkpoint metadata.
    pub checkpoint: u16,
}

/// The formats a node at `level` writes.
#[must_use]
pub const fn formats_at(level: u16) -> Formats {
    Formats {
        wal_segment: wal_segment_at(level),
        checkpoint: checkpoint_at(level),
    }
}

/// The level a node writes at, shared by everything on the node that writes
/// a format, and raised, never lowered, when the group is finalized: it is the
/// node's own copy of a fact the group agrees on.
#[derive(Clone)]
pub struct Level(Arc<AtomicU16>);

impl Level {
    /// A level of `level`.
    #[must_use]
    pub fn new(level: u16) -> Self {
        Self(Arc::new(AtomicU16::new(level)))
    }

    /// The level now.
    #[must_use]
    pub fn get(&self) -> u16 {
        self.0.load(Acquire)
    }

    /// Whether the group has been finalized at this build's release: the node
    /// writes the formats of this release.
    #[must_use]
    pub fn finalized(&self) -> bool {
        self.get() >= RELEASE
    }

    /// Take the level to `level` if it is higher. True when it rose.
    pub fn raise(&self, level: u16) -> bool {
        let mut now = self.0.load(Acquire);
        while now < level {
            match self.0.compare_exchange_weak(now, level, Release, Acquire) {
                Ok(_) => return true,
                Err(seen) => now = seen,
            }
        }
        false
    }

    /// The formats a node at this level writes.
    #[must_use]
    pub fn formats(&self) -> Formats {
        formats_at(self.get())
    }
}

impl Default for Level {
    /// A group that has not been finalized.
    fn default() -> Self {
        Self::new(OLDEST)
    }
}

impl fmt::Debug for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Level({})", self.get())
    }
}

/// A peer's release, as `/status` shows it: what its last hello, to or from this
/// node, said.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct PeerRelease {
    /// The peer's node id.
    pub node: u64,
    /// The release its hello said.
    pub release: u16,
    /// How long ago that hello was.
    pub seen_ms_ago: u64,
}

/// Why a peer of release `peer` is not taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// More than one release away from this build.
    Gap,
    /// A release older than the group's level: the group is finalized, and
    /// writes what that release cannot read.
    BelowLevel(u16),
}

impl Refusal {
    /// What a log line or an error frame says, for a node of release `own`.
    #[must_use]
    pub fn describe(self, own: u16, peer: u16) -> String {
        match self {
            Self::Gap => format!(
                "release {peer} is more than one from this node's release {own}: only a \
                 release and the one before it run together, and only while an upgrade is under \
                 way (upgrade one release at a time)"
            ),
            Self::BelowLevel(level) => format!(
                "the group is finalized at release {level}, which release {peer} cannot read: \
                 install release {level} or later on that node (or, to go back, restore from the \
                 archive)"
            ),
        }
    }
}

/// Whether a node of release `own` that writes at `level` takes a peer of
/// release `peer`: the version rule of the peer protocol, and, once a group is
/// finalized, that no peer is of a release below it.
///
/// # Errors
///
/// The [`Refusal`] that says why not.
pub fn admits(own: u16, level: u16, peer: u16) -> Result<(), Refusal> {
    if peer.abs_diff(own) > 1 {
        return Err(Refusal::Gap);
    }
    if peer < level {
        return Err(Refusal::BelowLevel(level));
    }
    Ok(())
}

/// Whether this build can open data that records a level of `stored`.
///
/// # Errors
///
/// A sentence for the node's log and its operator: a store finalized at a
/// release after this build's, or one that was last finalized at a release
/// before the one this build reads.
pub fn check(stored: u16) -> Result<(), String> {
    if stored > RELEASE {
        return Err(format!(
            "the data was written by a group finalized at release {stored}, and this build is \
             release {RELEASE}: it reads releases {OLDEST} and {RELEASE}. Install release \
             {stored} or later on this node (a group that is finalized cannot be rolled back: \
             restore from the archive)"
        ));
    }
    if stored < OLDEST {
        return Err(format!(
            "the data was last finalized at release {stored}, and this build is release \
             {RELEASE}: it reads releases {OLDEST} and {RELEASE}. Upgrade one release at a \
             time, and finalize each, so install release {} first",
            stored + 1
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_takes_its_own_release_and_the_one_either_side() {
        assert_eq!(admits(RELEASE, OLDEST, RELEASE), Ok(()));
        assert_eq!(admits(RELEASE, OLDEST, RELEASE - 1), Ok(()));
        assert_eq!(admits(RELEASE, OLDEST, RELEASE + 1), Ok(()));
        assert_eq!(admits(RELEASE, OLDEST, RELEASE + 2), Err(Refusal::Gap));
        assert_eq!(admits(RELEASE, OLDEST, RELEASE - 2), Err(Refusal::Gap));
        assert_eq!(admits(RELEASE, OLDEST, 0), Err(Refusal::Gap));
        // A gap is a gap whichever way it goes: a node of release 1 refuses a 3.
        assert_eq!(admits(1, 1, 3), Err(Refusal::Gap));
        assert_eq!(admits(3, 2, 1), Err(Refusal::Gap));
    }

    #[test]
    fn a_finalized_group_takes_no_release_below_its_level() {
        assert_eq!(admits(RELEASE, RELEASE, RELEASE), Ok(()));
        assert_eq!(admits(RELEASE, RELEASE, RELEASE + 1), Ok(()));
        assert_eq!(
            admits(RELEASE, RELEASE, RELEASE - 1),
            Err(Refusal::BelowLevel(RELEASE))
        );
        let said = Refusal::BelowLevel(RELEASE).describe(RELEASE, RELEASE - 1);
        assert!(
            said.contains("finalized") && said.contains("restore"),
            "{said}"
        );
        assert!(Refusal::Gap.describe(RELEASE, 9).contains("more than one"));
    }

    #[test]
    fn the_level_rises_and_never_falls() {
        let level = Level::default();
        assert_eq!((level.get(), level.finalized()), (OLDEST, false));
        let shared = level.clone();
        assert!(level.raise(RELEASE));
        assert!(!level.raise(RELEASE));
        assert!(!level.raise(OLDEST));
        assert_eq!((shared.get(), shared.finalized()), (RELEASE, true));
    }

    #[test]
    fn what_is_written_follows_the_level_and_the_reads_cover_the_release_before() {
        let before = formats_at(OLDEST);
        let after = formats_at(RELEASE);
        assert_eq!((before.wal_segment, before.checkpoint), (1, 2));
        assert_eq!(after.checkpoint, 3);
        assert_eq!(
            after.wal_segment,
            if cfg!(feature = "next-formats") { 2 } else { 1 }
        );
        // A release reads what the release before it writes, and what it
        // writes itself, at either level.
        for level in [OLDEST, RELEASE] {
            let written = formats_at(level);
            assert!(WAL_SEGMENT_READS.contains(&written.wal_segment));
            assert!(CHECKPOINT_READS.contains(&written.checkpoint));
        }
        assert!(WAL_SEGMENT_READS.contains(&1) && CHECKPOINT_READS.contains(&2));
    }

    #[test]
    fn data_of_a_release_this_build_does_not_read_is_refused() {
        assert!(check(OLDEST).is_ok() && check(RELEASE).is_ok());
        assert!(check(RELEASE + 1).unwrap_err().contains("restore"));
        // A build two releases on would refuse level 1; this one cannot say so
        // with its own numbers, so the rule is held by its message.
        if OLDEST > 1 {
            assert!(
                check(OLDEST - 1)
                    .unwrap_err()
                    .contains("Upgrade one release")
            );
        }
    }
}
