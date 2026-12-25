//! Whether the leader a node's vote names is still heard from.
//!
//! openraft takes the node a follower's committed vote names for the leader. A
//! follower that loses its leader asks the others whether it could win before it
//! stands (pre-vote, see `group`), and its vote stays as it was while they do not
//! answer: with a majority gone it would name a dead leader for as long as that
//! lasts, and a learner, which never stands, does so anyway. So the name counts
//! here only while the leader is heard from. Everything that says who leads, or
//! sends a request there, asks [`Contact::leader`].

use std::time::{Duration, Instant};

/// How long a leader may be silent and still be taken to lead.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Contact {
    /// When the node started: it may have a vote for a leader it has not
    /// heard from yet.
    started: Instant,
    patience: Duration,
}

impl Contact {
    /// For a node that starts now, whose longest election timeout is
    /// `election_max`. The others take over from a leader that has gone in one
    /// for its lease and up to one more for the draw, so a leader that was
    /// silent for two has no successor yet and is not there.
    pub(crate) fn new(election_max: Duration) -> Self {
        Self {
            started: Instant::now(),
            patience: election_max * 2,
        }
    }

    /// How long a leader may be silent.
    pub(crate) fn patience(&self) -> Duration {
        self.patience
    }

    /// The leader of the group as the node `me` knows it: `named`, whom its
    /// vote names, if that is `me` or was heard from lately. `silence` is how
    /// long ago it was, `None` for a leader not heard from since the start.
    pub(crate) fn leader(
        &self,
        me: u64,
        named: Option<u64>,
        silence: Option<Duration>,
    ) -> Option<u64> {
        named.filter(|&leader| {
            leader == me || silence.unwrap_or_else(|| self.started.elapsed()) <= self.patience
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leader_is_one_that_is_heard_from() {
        let contact = Contact::new(Duration::from_secs(30));
        let secs = |s| Some(Duration::from_secs(s));
        assert_eq!(contact.leader(1, None, secs(0)), None, "none is named");
        assert_eq!(contact.leader(1, Some(2), secs(1)), Some(2));
        assert_eq!(contact.leader(1, Some(2), secs(60)), Some(2));
        assert_eq!(contact.leader(1, Some(2), secs(61)), None, "it went silent");
        // A node that leads hears no leader.
        assert_eq!(contact.leader(2, Some(2), None), Some(2));
        // One that started a moment ago has not heard from its leader yet, and
        // one that started long ago never will.
        assert_eq!(contact.leader(1, Some(2), None), Some(2));
        let contact = Contact::new(Duration::ZERO);
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(contact.leader(1, Some(2), None), None);
    }
}
