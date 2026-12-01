//! How postings are stored: values packed at a fixed bit width, references
//! packed or coded as gaps, and the vector kernels that decode them.

pub(crate) mod packed;
pub(crate) mod refs;
pub(crate) mod simd;
