//! The types openraft is instantiated with.

use std::fmt;

use bytes::Bytes;
use openraft::impls::{BasicNode, leader_id_adv};
use openraft::type_config::alias::{EntryOf, LogIdOf, MembershipOf, VoteOf};
use serde::{Deserialize, Serialize};

use crate::apply::Status;

/// The `kind` of the log record of a blank entry, the one a new leader
/// appends: no payload. One of the tags [`crate::ops`] leaves to the
/// replication layer.
pub const BLANK: u8 = 3;

/// The `kind` of the log record of a membership change: the payload is the
/// membership as JSON. Rare, and a text format keeps a log written by one
/// release readable by the next.
pub const MEMBERSHIP: u8 = 4;

/// The `kind` of the log record of a **finalize** entry: the payload is the
/// release the group is finalized at, a `u16`, little-endian. It is the first
/// entry of the log a release before 2 cannot read, so it is written only by the
/// leader's `POST /v1/admin/finalize`, when every node runs release 2 or later
/// (see [`crate::release`]); applying it changes nothing in the catalog and
/// raises the node's level, so that it writes the formats of that release.
pub const FINALIZE: u8 = 5;

/// Whether a record of this `kind` can be an [`Operation`] of a write: not the
/// zero of a record that was never written, and not a tag [`crate::ops`]
/// reserves for the replication layer (3 to 15, of which [`BLANK`],
/// [`MEMBERSHIP`] and [`FINALIZE`] are in use).
#[must_use]
pub const fn is_operation_tag(tag: u8) -> bool {
    !matches!(tag, 0 | 3..=15)
}

/// Whether a record of this `kind` is the payload of a `Normal` entry: a write's
/// operation or a finalize.
#[must_use]
pub const fn is_normal_tag(tag: u8) -> bool {
    is_operation_tag(tag) || tag == FINALIZE
}

/// The release a finalize entry's payload names, or why it is not one.
///
/// # Errors
///
/// A payload that is not two bytes.
pub fn finalize_level(payload: &[u8]) -> Result<u16, String> {
    let bytes: [u8; 2] = payload
        .try_into()
        .map_err(|_| format!("a finalize entry of {} bytes, not 2", payload.len()))?;
    Ok(u16::from_le_bytes(bytes))
}

/// One operation the group replicates: the tag and the payload of an
/// operation as [`crate::ops`] defines them, which are also the `kind` and the
/// payload of its log record. A batch of operations is that many entries, each
/// with its own log position.
///
/// This module does not look into the payload (the apply path does: see
/// [`crate::ops::Operation::decode`]). The bytes are shared, not owned: an
/// entry read from the log holds a slice of the buffer its read filled, and
/// cloning one copies nothing.
///
/// In a serde format it is a tag and a byte string, so a binary format
/// carries the payload as it is.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Operation {
    tag: u8,
    payload: Bytes,
}

impl Operation {
    /// The finalize entry for a group that is finalized at release `level`.
    #[must_use]
    pub fn finalize(level: u16) -> Self {
        Self::new(FINALIZE, Bytes::copy_from_slice(&level.to_le_bytes()))
    }

    /// An operation of this tag and payload.
    ///
    /// The log refuses to append one whose tag is not an
    /// [operation tag](is_operation_tag) or [`FINALIZE`].
    pub fn new(tag: u8, payload: impl Into<Bytes>) -> Self {
        Self {
            tag,
            payload: payload.into(),
        }
    }

    /// The tag: the `kind` of its record.
    pub fn tag(&self) -> u8 {
        self.tag
    }

    /// The payload.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The payload, shared.
    pub fn into_payload(self) -> Bytes {
        self.payload
    }

    /// The payload as the shared bytes it is held in: a handle to write or
    /// slice without a copy.
    pub fn shared_payload(&self) -> &Bytes {
        &self.payload
    }
}

/// Only the tag and the length: an operation is often 33 KiB of rows, and
/// openraft prints its entries in its traces.
impl fmt::Debug for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Operation(tag {}, {} bytes)",
            self.tag,
            self.payload.len()
        )
    }
}

impl fmt::Display for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tag {}, {} bytes", self.tag, self.payload.len())
    }
}

/// What applying an entry answers: for an operation, what it did, the status
/// of the `{status, lsn}` a write is answered with (the `lsn` is the log
/// position of the entry, which the answer of openraft's `client_write`
/// carries as its `log_id`).
///
/// The answer is made when the entry is applied, on every node, from the store
/// and not from anything the leader decided earlier: the version rule
/// ([`crate::ops`]) is the store's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Applied {
    /// A blank entry or a membership change: nothing was written to the
    /// catalog.
    NoOperation,
    /// An upsert of a key that had no live reference.
    Added,
    /// An upsert that replaced the reference of an older version.
    Replaced,
    /// A removal: the key stands removed at the version.
    Removed,
    /// The key has the version or a later one: nothing changed.
    Ignored,
}

impl Applied {
    /// The word an answer carries: `added`, `replaced`, `removed` or
    /// `ignored`; `None` for an entry that is no operation.
    #[must_use]
    pub fn word(self) -> Option<&'static str> {
        match self {
            Self::NoOperation => None,
            Self::Added => Some("added"),
            Self::Replaced => Some("replaced"),
            Self::Removed => Some("removed"),
            Self::Ignored => Some("ignored"),
        }
    }

    /// The status of the write this answers, for an operation; `None` for an
    /// entry that is no operation.
    pub(crate) fn status(self) -> Option<Status> {
        match self {
            Self::NoOperation => None,
            Self::Added => Some(Status::Added),
            Self::Replaced => Some(Status::Replaced),
            Self::Removed => Some(Status::Removed),
            Self::Ignored => Some(Status::Ignored),
        }
    }

    pub(crate) fn of(status: Status) -> Self {
        match status {
            Status::Added => Self::Added,
            Status::Replaced => Self::Replaced,
            Status::Removed => Self::Removed,
            Status::Ignored => Self::Ignored,
        }
    }
}

openraft::declare_raft_types!(
    /// The type configuration of the service's group.
    ///
    /// A node is a `u64`. A member is a [`BasicNode`]: its peer address, so
    /// that a membership change carries where to reach the node it adds, and a
    /// log written now still reads when the transport needs addresses. The
    /// entry payload is an [`Operation`]. What applying an entry answers is
    /// an [`Applied`]; it is not on disk, so it may change with the state
    /// machine.
    ///
    /// The leader id is openraft's advanced one (a term and a node id: several
    /// candidates may lead in one term, and the total order on the pair keeps
    /// it safe); the WAL's records carry both. Every other type is openraft's
    /// default too, named here so that the on-disk format does not move with a
    /// default.
    pub TypeConfig:
        D = Operation,
        R = Applied,
        NodeId = u64,
        Node = BasicNode,
        Term = u64,
        LeaderId = leader_id_adv::LeaderId<Self::Term, Self::NodeId>,
);

/// A log id: the term and node of the leader that wrote the entry, and its
/// index.
pub type LogId = LogIdOf<TypeConfig>;

/// A vote: a leader id and whether a quorum granted it.
pub type Vote = VoteOf<TypeConfig>;

/// A log entry: a log id and a blank, operation or membership payload.
pub type Entry = EntryOf<TypeConfig>;

/// A cluster membership: voters and learners, with their addresses.
pub type Membership = MembershipOf<TypeConfig>;
