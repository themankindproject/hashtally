//! How long a peer has been behind the leader, in seconds.
//!
//! A peer's lag in entries (see [`Replica`](super::admin::Replica)) says nothing
//! of how long it has lasted: a hundred entries is a second at a busy hour and
//! an hour at a quiet one. The leader notes, about once a second, the last
//! position of its log, and a peer that has matched up to `m` has been behind
//! since the first note that was past `m`: the entry after `m` was appended at
//! or before it. So the time is known to the second the notes are apart, from
//! below, and a peer that stops answering shows a time that grows with the
//! clock while the leader goes on appending, and no time at all while it does
//! not.
//!
//! The notes are the last 128, about two minutes. A peer further behind than
//! that shows the length of the notes: at least that.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The notes kept.
const SAMPLES: usize = 128;

/// The least time between two notes.
const EVERY: Duration = Duration::from_secs(1);

/// What the leader noted of the end of its log.
#[derive(Debug, Default)]
pub(crate) struct Behind {
    notes: Mutex<VecDeque<(Instant, u64)>>,
}

impl Behind {
    /// The end of the log is `last` at `at`, if a second has passed since the
    /// last note. A log that ends earlier than it did (a leader that lost
    /// entries nobody had acknowledged) starts the notes over.
    pub(crate) fn note(&self, at: Instant, last: u64) {
        let mut notes = self.lock();
        match notes.back() {
            Some(&(_, before)) if last < before => notes.clear(),
            Some(&(then, _)) if at.saturating_duration_since(then) < EVERY => return,
            _ => {}
        }
        if notes.len() == SAMPLES {
            notes.pop_front();
        }
        notes.push_back((at, last));
    }

    /// Forget what was noted: this node does not lead.
    pub(crate) fn clear(&self) {
        self.lock().clear();
    }

    /// How long a peer that has matched the log up to `matched` (`None` for one
    /// that has not even its first entry) has been behind, at `now`: zero for
    /// one that has the whole of what was noted.
    pub(crate) fn seconds(&self, now: Instant, matched: Option<u64>) -> f64 {
        let first_missing = matched.map_or(0, |matched| matched.saturating_add(1));
        let notes = self.lock();
        let at = notes.partition_point(|&(_, last)| last < first_missing);
        notes.get(at).map_or(0.0, |&(then, _)| {
            now.saturating_duration_since(then).as_secs_f64()
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<(Instant, u64)>> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn second(t0: Instant, n: u64) -> Instant {
        t0 + Duration::from_secs(n)
    }

    #[test]
    fn a_peer_that_has_it_all_is_not_behind() {
        let (behind, t0) = (Behind::default(), Instant::now());
        // Nothing noted yet: nothing is known to be missing.
        assert_eq!(behind.seconds(t0, Some(10)), 0.0);
        behind.note(t0, 10);
        assert_eq!(behind.seconds(second(t0, 5), Some(10)), 0.0);
        assert_eq!(behind.seconds(second(t0, 5), Some(11)), 0.0);
    }

    #[test]
    fn a_peer_is_behind_since_the_first_note_past_what_it_has() {
        let (behind, t0) = (Behind::default(), Instant::now());
        for (n, last) in [(0, 100), (1, 100), (2, 110), (3, 110), (4, 150)] {
            behind.note(second(t0, n), last);
        }
        let at = |matched, now| behind.seconds(second(t0, now), matched);
        // At 100 when the entry after it was appended at 2 s or before.
        assert_eq!(at(Some(100), 10), 8.0);
        // At 110: first behind in the note of 4 s.
        assert_eq!(at(Some(110), 10), 6.0);
        // At 150, the end: not behind. At 149: since the note of 4 s.
        assert_eq!(at(Some(150), 10), 0.0);
        assert_eq!(at(Some(149), 10), 6.0);
        // A peer that has not even the first entry has been behind since the
        // first note.
        assert_eq!(at(None, 10), 10.0);
        // One that has most of it: since the first note that had more.
        assert_eq!(at(Some(5), 10), 10.0);
    }

    #[test]
    fn notes_are_a_second_apart_and_the_oldest_are_dropped() {
        let (behind, t0) = (Behind::default(), Instant::now());
        behind.note(t0, 1);
        behind.note(t0 + Duration::from_millis(400), 2);
        behind.note(t0 + Duration::from_millis(900), 3);
        assert_eq!(behind.lock().len(), 1, "a second between notes");
        for n in 1..=(SAMPLES as u64 + 20) {
            behind.note(second(t0, n), 1000 + n);
        }
        assert_eq!(behind.lock().len(), SAMPLES);
        // A peer from before the notes were taken: at least their length.
        let now = second(t0, SAMPLES as u64 + 20);
        assert!(behind.seconds(now, Some(5)) >= (SAMPLES - 1) as f64);
    }

    #[test]
    fn a_log_that_ends_earlier_starts_the_notes_over() {
        let (behind, t0) = (Behind::default(), Instant::now());
        behind.note(t0, 100);
        behind.note(second(t0, 2), 120);
        behind.note(second(t0, 4), 90);
        assert_eq!(behind.lock().len(), 1);
        behind.clear();
        assert_eq!(behind.seconds(second(t0, 9), Some(0)), 0.0);
    }
}
