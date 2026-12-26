//! A limit on the bytes a second an archive sends.
//!
//! An upload of a checkpoint reads the node's own segment files and sends them
//! over the node's own network card, while the node answers searches. A
//! [`Pace`] spaces the chunks of an upload so that the average stays at a rate
//! the node can spare: every chunk waits until the ones before it, of every
//! upload that shares the pace, have had the time their size takes at the rate.
//! The first chunk goes at once, and a pace that was idle does not save up
//! time: after a pause the next chunk goes at once and the ones behind it are
//! spaced again, so a burst is one chunk.

use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::{Duration, Instant};

/// A rate in bytes a second, shared by the uploads that hold it.
#[derive(Debug)]
pub(crate) struct Pace {
    /// Bytes a second; never zero.
    rate: u64,
    /// When the bytes taken so far have all gone, at the rate: the moment the
    /// next chunk may.
    free_at: Mutex<Instant>,
}

impl Pace {
    /// A pace of `rate` bytes a second; `None` for a rate of zero, which is
    /// no limit.
    pub(crate) fn new(rate: u64) -> Option<Self> {
        (rate > 0).then(|| Self {
            rate,
            free_at: Mutex::new(Instant::now()),
        })
    }

    /// Take `bytes` of the rate, and say how long to wait before sending
    /// them.
    pub(crate) fn take(&self, bytes: u64) -> Duration {
        self.take_at(bytes, Instant::now())
    }

    fn take_at(&self, bytes: u64, now: Instant) -> Duration {
        let mut free_at = self.free_at.lock().unwrap_or_else(PoisonError::into_inner);
        let start = (*free_at).max(now);
        let takes = Duration::from_nanos(
            u64::try_from(u128::from(bytes) * 1_000_000_000 / u128::from(self.rate))
                .unwrap_or(u64::MAX),
        );
        *free_at = start + takes;
        start - now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_of_zero_is_no_pace() {
        assert!(Pace::new(0).is_none());
        assert!(Pace::new(1).is_some());
    }

    #[test]
    fn chunks_are_spaced_by_what_they_take_at_the_rate() {
        let pace = Pace::new(1_000_000).expect("a pace");
        let t0 = Instant::now();
        // The first goes at once; each next waits for the ones before it.
        assert_eq!(pace.take_at(250_000, t0), Duration::ZERO);
        assert_eq!(pace.take_at(250_000, t0), Duration::from_millis(250));
        assert_eq!(pace.take_at(500_000, t0), Duration::from_millis(500));
        assert_eq!(pace.take_at(1, t0), Duration::from_secs(1));
    }

    #[test]
    fn an_idle_pace_does_not_save_up_time() {
        let pace = Pace::new(1_000_000).expect("a pace");
        let t0 = Instant::now();
        assert_eq!(pace.take_at(100_000, t0), Duration::ZERO);
        // A long pause, then two chunks: the first at once, the second spaced.
        let later = t0 + Duration::from_secs(60);
        assert_eq!(pace.take_at(100_000, later), Duration::ZERO);
        assert_eq!(pace.take_at(100_000, later), Duration::from_millis(100));
    }

    #[test]
    fn an_average_rate_holds_over_many_chunks() {
        let pace = Pace::new(8 << 20).expect("a pace");
        let t0 = Instant::now();
        let mut at = t0;
        let chunk = 256 << 10;
        for _ in 0..64 {
            // Each chunk is sent when its wait is over.
            at += pace.take_at(chunk, at);
        }
        // 16 MiB at 8 MiB a second: a chunk takes 31.25 ms, and the last of the
        // 64 starts 63 of them after the first.
        assert_eq!(at - t0, Duration::from_micros(63 * 31_250));
    }
}
