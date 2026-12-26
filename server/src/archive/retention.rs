//! What the archive keeps, and for how long: the retention policy, and the set
//! of checkpoints and the log it names.
//!
//! The spec's promise is **14 days of point-in-time recovery**, **daily**
//! checkpoints for **35 days** and **monthly** ones for **12 months**. A
//! [`Policy`] says that in data (these are its defaults); [`plan`] turns it and a
//! listing of the archive's checkpoints into the [`Kept`] set. The collector
//! (see [`collect`](super::collect)) deletes what that set does not name, and a
//! restore can ask the same function what it may target, so that what is
//! promised and what is deleted are one definition.
//!
//! # What is kept
//!
//! - **The window.** Every checkpoint written in the last 14 days, and the
//!   newest checkpoint written before that (the *anchor*), and all the log
//!   after the anchor's position. A restore to any log position the group
//!   reached in the window starts from the newest checkpoint at or before it,
//!   which is the anchor or a checkpoint of the window, and reads the log after
//!   it, which is kept. To the window an hour is added ([`Policy::margin`]): a
//!   restore to a time reads the nodes' clocks, which are not the archive's,
//!   and a restore that is under way reads the log for minutes while the window
//!   slides.
//! - **Daily.** The last checkpoint of each UTC day, while it is less than 35
//!   days old.
//! - **Monthly.** The last checkpoint of each UTC calendar month, while it is
//!   less than 12 calendar months old.
//! - **The newest checkpoint**, always: an archive that is not written to
//!   (a group with no writes makes no checkpoints) must not lose the one it
//!   has, whatever its age.
//!
//! Of a day or a month the *last* checkpoint is kept, as restic and borg do:
//! it is the state at the end of the period, and it is the one that is the
//! newest of its period while the period is still going on.
//!
//! A checkpoint outside the window is a point, not a range: the log between it
//! and the next is not kept, so a restore can target exactly the position of a
//! daily or monthly checkpoint and nothing near it.
//!
//! # Whose clock
//!
//! The archive's. A checkpoint's age is the modified time of its description
//! (S3's last-modified, to the second; a file's modified time in a directory):
//! the description is written last and never replaced, so that is when the
//! checkpoint came to exist, and it does not depend on the clock of the node
//! that uploaded it, which may have been wrong. "Now" is the archive's too: the
//! collector writes a one-byte object and reads its modified time back (see
//! [`collect::clock`](super::collect::clock)), so no node's clock decides
//! what is deleted.
//!
//! # What is deleted late
//!
//! An object that no kept checkpoint names is not deleted at once: an upload
//! that began before the checkpoint expired may be about to name it again. The
//! collector therefore deletes a description only when it is out of the kept
//! set now *and* was out of it [`Policy::grace`] ago (hours), and an object only
//! when no description is left that names it and it is itself older than the
//! grace (see [`collect`](super::collect)).

use std::time::Duration;

#[cfg(unix)]
mod plan;

#[cfg(unix)]
pub use plan::{Keep, Kept, Why, plan};

/// The hour added to the window: see the module docs.
pub const DEFAULT_MARGIN: Duration = Duration::from_hours(1);

/// The window of point-in-time recovery: 14 days.
pub const DEFAULT_WINDOW: Duration = Duration::from_hours(14 * 24);

/// How long the last checkpoint of a day is kept: 35 days.
pub const DEFAULT_DAILY: Duration = Duration::from_hours(35 * 24);

/// How many calendar months the last checkpoint of a month is kept: 12.
pub const DEFAULT_MONTHLY: u32 = 12;

/// How long an object must have been unnamed before it is deleted: 6 hours,
/// far above the minutes the first upload of a design-size catalog takes
/// (2.3 at the upload rate's default).
pub const DEFAULT_GRACE: Duration = Duration::from_hours(6);

/// What the archive keeps. The defaults are the spec's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    /// The window of point-in-time recovery (14 days). At least a second.
    pub window: Duration,
    /// How long the last checkpoint of each UTC day is kept (35 days); zero
    /// keeps none.
    pub daily: Duration,
    /// How many calendar months the last checkpoint of each UTC month is kept
    /// (12); zero keeps none.
    pub monthly: u32,
    /// How long a checkpoint's description and its objects stay after
    /// retention has dropped them, and the age an object that was never named
    /// must reach before it goes (6 hours). It must exceed the longest upload
    /// of a checkpoint; see the module docs.
    pub grace: Duration,
    /// What is added to the window before the checkpoints it names are chosen
    /// (1 hour): the nodes' clocks, which a restore to a time reads, are not the
    /// archive's, and a restore that is under way reads the log for minutes while
    /// the window slides. Not an option of the server; a test makes it zero.
    pub margin: Duration,
}

impl Policy {
    /// The spec's retention.
    pub const DEFAULT: Self = Self {
        window: DEFAULT_WINDOW,
        daily: DEFAULT_DAILY,
        monthly: DEFAULT_MONTHLY,
        grace: DEFAULT_GRACE,
        margin: DEFAULT_MARGIN,
    };

    /// Whether the policy can be run.
    ///
    /// # Errors
    ///
    /// What is wrong with it.
    pub fn check(&self) -> Result<(), String> {
        if self.window < Duration::from_secs(1) {
            return Err("the point-in-time recovery window must be at least a second".into());
        }
        Ok(())
    }
}

impl Default for Policy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_the_specs() {
        let policy = Policy::default();
        assert_eq!(policy.window, Duration::from_hours(14 * 24));
        assert_eq!(policy.daily, Duration::from_hours(35 * 24));
        assert_eq!(policy.monthly, 12);
        assert!(
            policy.grace >= Duration::from_hours(1),
            "hours, not minutes"
        );
        assert!(policy.check().is_ok());
        let empty = Policy {
            window: Duration::ZERO,
            ..policy
        };
        assert!(empty.check().is_err());
    }
}
