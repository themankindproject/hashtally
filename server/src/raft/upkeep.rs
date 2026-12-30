//! What a node of a group does on its own time: its checkpoints on a clock,
//! and the log it lets go of.
//!
//! **Checkpoints.** openraft builds a snapshot (a checkpoint of the store)
//! when this many entries have been applied since the last
//! (`--checkpoint-entries`: its snapshot policy). This task is the other
//! trigger, the clock's: when `--checkpoint-ms` has passed since the last
//! snapshot and entries were applied since, it asks openraft for one
//! (`trigger().snapshot()`). Every node does it for itself; none waits for the
//! leader, and no leadership moves.
//!
//! **The log.** openraft's own purge is off (`max_in_snapshot_log_to_keep`
//! is the most it takes): it would drop the log behind a snapshot at once, and
//! the specification keeps it for an hour past the checkpoint that covers it, so
//! that a node that was away for a while catches up from the log of a peer and
//! not from a copy of a checkpoint. The node purges
//! (`trigger().purge_log`) up to the newest snapshot that is
//! `--raft-log-keep-ms` old (an hour), less `--raft-log-keep` entries (1,000,
//! for a peer that is a few behind), and, on a node with an archive, no further
//! than the archive holds (see [`Archived::purgeable`]): any node may be the next
//! leader, and a new leader continues the archive of the log from where it ends.
//! A node that has not yet read where the archive ends purges nothing. A peer
//! further behind than the log kept is sent a checkpoint.
//!
//! The ages of the snapshots are known from when this task saw them (the one
//! found at the start from its directory's time), so a node that was restarted
//! keeps what it kept, no more. The task wakes twice a second and reads what
//! openraft publishes; it takes no lock a write waits for.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use openraft::ServerState;
use openraft::type_config::async_runtime::WatchReceiver;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::behind::Behind;
use super::{Raft, Writes};
use crate::archiver::Archived;
use crate::log::Log;

/// How often the task looks.
const TICK: Duration = Duration::from_millis(500);

/// What the node keeps and when it checkpoints: from its configuration.
#[derive(Clone, Copy, Debug)]
pub(super) struct Policy {
    /// A checkpoint when this long has passed since the last and entries were
    /// applied since; zero for never on the clock.
    pub(super) checkpoint_every: Duration,
    /// The log is kept this long past the checkpoint that covers it.
    pub(super) keep_for: Duration,
    /// And this many entries before that checkpoint.
    pub(super) keep_entries: u64,
}

/// What the task has done, for `/metrics`.
#[derive(Debug, Default)]
pub(super) struct Counters {
    /// Snapshots the clock asked for.
    pub(super) triggered: AtomicU64,
    /// Purges asked for.
    pub(super) purges: AtomicU64,
    /// Times the node found it has another leader than before (one is
    /// found when a node starts).
    pub(super) leaders: AtomicU64,
}

/// The snapshots this node has made, newest last, with when it saw each.
#[derive(Debug, Default)]
pub(super) struct History {
    snapshots: VecDeque<(Instant, u64)>,
}

impl History {
    /// Note the snapshot at `index`, first seen at `at`, if it is not the one
    /// last noted.
    pub(super) fn record(&mut self, at: Instant, index: u64) {
        if self.snapshots.back().is_none_or(|&(_, last)| index > last) {
            self.snapshots.push_back((at, index));
        }
    }

    /// When the newest snapshot was seen.
    pub(super) fn newest(&self) -> Option<Instant> {
        self.snapshots.back().map(|&(at, _)| at)
    }

    /// The log position up to which the log may go at `now`: the newest
    /// snapshot that is `keep_for` old, less `keep_entries`; `None` when no
    /// snapshot is that old or that leaves nothing to purge. Older snapshots are
    /// forgotten: they could never be the answer again.
    pub(super) fn purge_to(
        &mut self,
        now: Instant,
        keep_for: Duration,
        keep_entries: u64,
    ) -> Option<u64> {
        let old = self
            .snapshots
            .iter()
            .rposition(|&(at, _)| now.saturating_duration_since(at) >= keep_for)?;
        self.snapshots.drain(..old);
        let (_, index) = self.snapshots[0];
        Some(index.saturating_sub(keep_entries)).filter(|&upto| upto > 0)
    }
}

/// How far the log may be purged when the archive holds it up to
/// `archived`: not past the archive, whatever the checkpoints allow; and not at
/// all before the archive has been read. `None` for a node with no archive.
fn held(upto: u64, archived: Option<&Archived>) -> Option<u64> {
    match archived {
        None => Some(upto),
        Some(archived) => archived.purgeable().map(|archived| upto.min(archived)),
    }
}

/// Start the task. `age` is how old the snapshot the node starts with is, and
/// `archived` is what the log archiver of a node with an archive reports.
#[allow(clippy::too_many_arguments, reason = "what the task is given to watch")]
pub(super) fn start(
    raft: Raft,
    writes: Arc<Writes>,
    policy: Policy,
    age: Option<Duration>,
    counters: Arc<Counters>,
    behind: Arc<Behind>,
    log: Log,
    archived: Option<Arc<Archived>>,
) -> JoinHandle<()> {
    tokio::spawn(run(
        raft, writes, policy, age, counters, behind, log, archived,
    ))
}

#[allow(clippy::too_many_arguments, reason = "what the task is given to watch")]
async fn run(
    raft: Raft,
    writes: Arc<Writes>,
    policy: Policy,
    age: Option<Duration>,
    counters: Arc<Counters>,
    behind: Arc<Behind>,
    log: Log,
    archived: Option<Arc<Archived>>,
) {
    let data = raft.data_metrics();
    let metrics = raft.metrics();
    let started = Instant::now();
    let mut history = History::default();
    let mut age = age;
    let mut leader = None;
    // The last snapshot asked for by the clock, and the last purge asked for.
    let mut asked_snapshot: Option<Instant> = None;
    let mut asked_purge = 0;
    let mut ticker = tokio::time::interval(TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let now = Instant::now();

        let current = writes.leader();
        if current != leader {
            leader = current;
            if leader.is_some() {
                counters.leaders.fetch_add(1, Relaxed);
            }
        }
        // A connection to a node that leads no more ends what waits on it.
        writes.follow();

        // The end of the log, as a leader's peers are measured against it.
        {
            let metrics = metrics.borrow_watched();
            match metrics.last_log_index {
                Some(last) if metrics.state == ServerState::Leader => behind.note(now.into(), last),
                _ => behind.clear(),
            }
        }

        let (applied, snapshot) = {
            let data = data.borrow_watched();
            (
                data.last_applied.map(|id| id.index),
                data.snapshot.map(|id| id.index),
            )
        };
        if let Some(index) = snapshot {
            // The snapshot the node started with is as old as its directory;
            // any other is as old as it is first seen.
            let at = age
                .take()
                .and_then(|age| now.checked_sub(age))
                .unwrap_or(now);
            history.record(at, index);
        }

        if !policy.checkpoint_every.is_zero()
            && let Some(applied) = applied
            && snapshot.is_none_or(|snapshot| applied > snapshot)
        {
            let since = [history.newest(), asked_snapshot]
                .into_iter()
                .flatten()
                .max()
                .unwrap_or(started);
            if now.saturating_duration_since(since) >= policy.checkpoint_every {
                asked_snapshot = Some(now);
                counters.triggered.fetch_add(1, Relaxed);
                log.info(
                    "snapshot_triggered",
                    &[("applied", applied.into()), ("reason", "clock".into())],
                );
                if raft.trigger().snapshot().await.is_err() {
                    return;
                }
            }
        }

        if let Some(upto) = history.purge_to(now, policy.keep_for, policy.keep_entries)
            && let Some(upto) = held(upto, archived.as_deref())
            && upto > asked_purge
            && snapshot.is_some_and(|snapshot| upto <= snapshot)
        {
            asked_purge = upto;
            counters.purges.fetch_add(1, Relaxed);
            log.info("purge_requested", &[("upto", upto.into())]);
            if raft.trigger().purge_log(upto).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    #[test]
    fn the_log_is_kept_an_hour_past_the_checkpoint_that_covers_it() {
        let t0 = Instant::now();
        let at = |minutes: u64| t0 + Duration::from_secs(60 * minutes);
        let mut history = History::default();
        history.record(at(0), 100);
        history.record(at(5), 250);
        history.record(at(10), 400);
        // Repeats and older snapshots are not new ones.
        history.record(at(11), 400);
        history.record(at(11), 300);
        assert_eq!(history.newest(), Some(at(10)));

        // Nothing is an hour old yet.
        assert_eq!(history.purge_to(at(30), HOUR, 0), None);
        assert_eq!(history.purge_to(at(59), HOUR, 0), None);
        // The first is: its index, less what is kept behind it.
        assert_eq!(history.purge_to(at(60), HOUR, 0), Some(100));
        assert_eq!(history.purge_to(at(60), HOUR, 30), Some(70));
        // A kept log longer than the checkpoint leaves nothing to purge.
        assert_eq!(history.purge_to(at(60), HOUR, 100), None);
        // The newest snapshot that is an hour old, not an older one.
        assert_eq!(history.purge_to(at(66), HOUR, 50), Some(200));
        assert_eq!(history.purge_to(at(75), HOUR, 50), Some(350));
        // And none before the hour is up for it.
        let mut again = History::default();
        again.record(at(0), 100);
        assert_eq!(
            again.purge_to(at(60) - Duration::from_millis(1), HOUR, 0),
            None
        );
    }

    #[test]
    fn the_log_is_not_purged_past_what_the_archive_holds() {
        // No archive: the checkpoints decide.
        assert_eq!(held(500, None), Some(500));
        let archived = Archived::new();
        // An archive not yet read, or with no chunk: nothing goes.
        assert_eq!(held(500, Some(&archived)), None);
        // An archive that ends at position 0 keeps it: nothing before it.
        archived.set_last(Some(0));
        assert_eq!(held(500, Some(&archived)), None);
        // The position before the last one the archive holds is the most.
        archived.set_last(Some(2));
        assert_eq!(held(500, Some(&archived)), Some(1));
        // The archive ahead of the checkpoints: the checkpoints decide again.
        archived.set_last(Some(900));
        assert_eq!(held(500, Some(&archived)), Some(500));
        // The archive behind them: it does, and keeps its last position.
        archived.set_last(Some(300));
        assert_eq!(held(500, Some(&archived)), Some(299));
    }

    #[test]
    fn with_no_time_kept_the_newest_snapshot_is_the_one() {
        let t0 = Instant::now();
        let mut history = History::default();
        assert_eq!(history.purge_to(t0, Duration::ZERO, 10), None);
        history.record(t0, 100);
        history.record(t0, 200);
        assert_eq!(history.purge_to(t0, Duration::ZERO, 10), Some(190));
        // Forgot the older one.
        assert_eq!(history.snapshots.len(), 1);
    }
}
