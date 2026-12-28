//! Whether a node has room for another write: on its disks, and among the
//! reference ids of its catalog.
//!
//! A write is refused where it would enter the log, by the node that leads its
//! group or is the node of no group, with a 503 and a `Retry-After`; a follower
//! passes on what its leader says. After the log it is too late: an operation
//! that is logged and cannot be applied stops the state machine of every node
//! for good.
//!
//! **The disks** are [`disk`](crate::disk)'s.
//!
//! **The ids.** Every upsert that is not ignored, and every removal, gives a
//! reference id, a `u32`, and none is given twice: a node that takes 100 writes a
//! second for 497 days has given them all, however few references are live.
//! Long before that they are a matter of memory (each takes about 73 bytes for
//! ever, live or not), which is what the gauges are for:
//! `hashtally_catalog_references` over `hashtally_catalog_live_references` says how
//! many ids each live reference has cost, and a store that has given many more
//! than it uses is built anew from the source of truth, which numbers its
//! references from 0. This is the last line, so that a node that nobody watched
//! says why it takes nothing more instead of stopping.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwap;

use crate::disk::Disk;
use crate::log::Log;
use crate::source::Loaded;
use crate::wal::Extent;

/// The ids given at which writes are refused: 16 million short of the last. What
/// was let in before and is not yet in the log must still find an id: the
/// operations of the write queues of every node of the group (64 MiB by default,
/// at 28 bytes or more an operation, is 2.4 million a node).
pub(crate) const IDS_LINE: u64 = u32::MAX as u64 - (1 << 24);

/// What a node that takes writes must have room on.
#[derive(Clone, Debug, Default)]
pub(crate) struct Room {
    pub(crate) disk: Arc<Disk>,
    pub(crate) ids: Arc<Ids>,
}

impl Room {
    /// Why a write is refused now, for the answer to it, and the refusal
    /// counted; `None` when there is room.
    pub(crate) fn refusal(&self) -> Option<String> {
        if self.disk.refusing() {
            return Some(self.disk.refuse());
        }
        self.ids.refusal()
    }

    /// The gauges and the counters of `/metrics`.
    pub(crate) fn render(&self, out: &mut String) {
        self.disk.render(out);
        self.ids.render(out);
    }
}

/// The reference ids of the catalog a node writes, and the line past which it
/// takes no more writes. Default is a node that writes none: nothing is refused.
#[derive(Debug, Default)]
pub(crate) struct Ids {
    watched: OnceLock<Watched>,
    /// Writes refused since the node started.
    refused: AtomicU64,
}

#[derive(Debug)]
struct Watched {
    current: Arc<ArcSwap<Loaded>>,
    extent: Arc<Extent>,
    line: u64,
    log: Log,
}

impl Watched {
    /// The ids given once everything in the log is applied, at most: what the
    /// catalog served has given, and one for each record after it. The catalog is
    /// read first, so that what is applied in between counts twice and not never.
    fn given(&self) -> u64 {
        let loaded = self.current.load();
        let applied = loaded.lsn.unwrap_or(0);
        loaded.catalog.reference_count() as u64 + self.extent.last().saturating_sub(applied)
    }
}

impl Ids {
    /// Refuse writes once `line` ids are given by the catalog in `current` and the
    /// log that `extent` is of. Once: a second call changes nothing.
    pub(crate) fn watch(
        &self,
        current: Arc<ArcSwap<Loaded>>,
        extent: Arc<Extent>,
        line: u64,
        log: Log,
    ) {
        let _ = self.watched.set(Watched {
            current,
            extent,
            line,
            log,
        });
    }

    /// As [`Room::refusal`], for the ids.
    fn refusal(&self) -> Option<String> {
        let watched = self.watched.get()?;
        let given = watched.given();
        if given < watched.line {
            return None;
        }
        if self.refused.fetch_add(1, Relaxed) == 0 {
            watched.log.error(
                "ids_exhausted",
                &[("given", given.into()), ("line", watched.line.into())],
            );
        }
        Some(format!(
            "the catalog has given {given} reference ids, past the line of {}, and none is given \
             twice: writes are refused until the store is built anew from its source",
            watched.line
        ))
    }

    /// Writes refused since the node started.
    #[cfg(test)]
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Relaxed)
    }

    fn render(&self, out: &mut String) {
        use std::fmt::Write as _;
        let Some(watched) = self.watched.get() else {
            return;
        };
        let _ = writeln!(
            out,
            "# HELP hashtally_catalog_reference_limit Reference ids given (hashtally_catalog_references) at which writes are refused.\n# TYPE hashtally_catalog_reference_limit gauge\nhashtally_catalog_reference_limit {}",
            watched.line
        );
        let _ = writeln!(
            out,
            "# HELP hashtally_ids_writes_refused_total Writes refused because the reference ids are running out.\n# TYPE hashtally_ids_writes_refused_total counter\nhashtally_ids_writes_refused_total {}",
            self.refused.load(Relaxed)
        );
    }
}

#[cfg(test)]
mod tests {
    use hashtally::Catalog;

    use super::*;
    use crate::refs::Refs;

    /// A catalog of `ids` references, one of them removed, as of position `lsn`.
    fn served(ids: u32, lsn: u64) -> Arc<ArcSwap<Loaded>> {
        let mut catalog = Catalog::new();
        for id in 0..ids {
            catalog.add([(id, 1)]);
        }
        catalog.remove(0);
        let refs = Arc::new(Refs::new());
        Arc::new(ArcSwap::from_pointee(Loaded::published(
            catalog, refs, None, 1, lsn,
        )))
    }

    #[test]
    fn ids_given_and_records_to_apply_count_against_the_line() {
        let ids = Ids::default();
        assert_eq!(ids.refusal(), None, "a node that writes nothing");
        let extent = Arc::new(Extent::at(50));
        ids.watch(served(7, 50), extent.clone(), 10, Log::off());
        assert_eq!(ids.refusal(), None, "7 given, and nothing to apply");
        extent.set_last(52);
        assert_eq!(ids.refusal(), None, "2 more to apply: 9 at most");
        extent.set_last(53);
        let why = ids.refusal().expect("10 at most, which is the line");
        assert!(why.contains("given 10 reference ids"), "{why}");
        assert_eq!(ids.refused(), 1, "only the refusal is counted");

        let mut text = String::new();
        ids.render(&mut text);
        assert!(
            text.contains("\nhashtally_catalog_reference_limit 10\n"),
            "{text}"
        );
        assert!(
            text.contains("\nhashtally_ids_writes_refused_total 1\n"),
            "{text}"
        );
    }

    /// What the check adds to a write. Run it alone, in a release build:
    /// `cargo test --release --lib what_asking_for_room_costs -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement"]
    fn what_asking_for_room_costs() {
        const CALLS: u32 = 5_000_000;
        let room = Room {
            disk: Disk::fixed(95, &["store"]),
            ids: Arc::default(),
        };
        let time = |what: &str| {
            for _ in 0..5 {
                let from = std::time::Instant::now();
                for _ in 0..CALLS {
                    assert!(std::hint::black_box(&room).refusal().is_none());
                }
                println!(
                    "{what}: {:.1} ns",
                    from.elapsed().as_secs_f64() * 1e9 / f64::from(CALLS)
                );
            }
        };
        time("the disks");
        room.ids.watch(
            served(1_000, 50),
            Arc::new(Extent::at(50)),
            IDS_LINE,
            Log::off(),
        );
        time("the disks and the ids");
    }

    #[test]
    fn a_full_disk_is_said_before_the_ids() {
        let room = Room {
            disk: Disk::fixed(95, &["store"]),
            ids: Arc::default(),
        };
        room.ids
            .watch(served(3, 1), Arc::new(Extent::at(1)), 3, Log::off());
        assert!(room.refusal().is_some_and(|why| why.contains("ids")));
        room.disk.observe(
            0,
            crate::disk::Usage {
                total: 100,
                used: 97,
                avail: 3,
            },
        );
        assert!(room.refusal().is_some_and(|why| why.contains("97 percent")));
        assert_eq!((room.disk.refused(), room.ids.refused()), (1, 1));
    }
}
