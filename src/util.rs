//! Work shared by the other modules: spreading a pass over threads, and
//! the sorts of postings.

#[cfg(feature = "std")]
pub(crate) mod par;
pub(crate) mod sort;
#[cfg(test)]
pub(crate) mod test_util;
