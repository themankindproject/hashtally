//! A catalog on disk: snapshot files, and with `mmap` a directory of
//! segment files under a manifest, the store that writes it, and the
//! replica that copies it.

#[cfg(feature = "mmap")]
pub(crate) mod digest;
#[cfg(feature = "mmap")]
pub(crate) mod keys;
#[cfg(feature = "mmap")]
pub(crate) mod manifest;
#[cfg(feature = "mmap")]
pub mod replica;
pub(crate) mod snapshot;
#[cfg(feature = "mmap")]
pub(crate) mod store;
#[cfg(feature = "mmap")]
pub mod verify;
