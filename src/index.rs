//! The index in memory: postings, the immutable segments that hold them
//! sorted by hash, and the catalog of segments with its liveness table.

pub(crate) mod buffer;
pub(crate) mod catalog;
pub(crate) mod posting;
pub(crate) mod segment;
