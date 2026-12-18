//! openraft's own conformance suite for log storage, run against the log
//! store over the WAL.
//!
//! The suite checks a log store and a state machine together, so it needs a
//! state machine. The one here keeps what the suite looks at (the last applied
//! log id, the membership, a snapshot) in memory and applies nothing else: the
//! log store is what is under test. The service's own state machine runs the
//! same suite, with the log store, in the crate's unit tests (`raft::machine_tests`).
//!
//! It runs three times: with the WAL's own settings, and with segments and
//! batches of a few records, so that every roll, every purge that removes
//! files and every truncation across files happens.

#![cfg(unix)]

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use hashtally_server::raft::{Applied, LogId, LogStore, TypeConfig};
use hashtally_server::wal::Options;
use openraft::StorageError;
use openraft::entry::RaftEntry;
use openraft::impls::EntryPayload;
use openraft::storage::{
    EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::StoredMembershipOf;

type StoredMembership = StoredMembershipOf<TypeConfig>;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-raft-suite-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct State {
    applied: Option<LogId>,
    membership: StoredMembership,
    snapshot: Option<(SnapshotMeta<LogIdLeader, Membership>, Vec<u8>)>,
}

type LogIdLeader = <LogId as openraft::log_id::RaftLogId>::CommittedLeaderId;
type Membership = hashtally_server::raft::Membership;

/// A state machine that keeps the last applied log id and membership in
/// memory, and a snapshot that is only them.
#[derive(Clone, Default)]
struct MemoryStateMachine {
    state: Arc<Mutex<State>>,
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftSnapshotBuilder<TypeConfig> for MemoryStateMachine {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot<LogIdLeader, Membership, Vec<u8>>> {
        let mut state = self.state.lock().expect("lock poisoned");
        let meta = SnapshotMeta {
            last_log_id: state.applied,
            last_membership: state.membership.clone(),
        };
        state.snapshot = Some((meta.clone(), Vec::new()));
        Ok(Snapshot {
            meta,
            snapshot: Vec::new(),
        })
    }
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftStateMachine<TypeConfig> for MemoryStateMachine {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembership)> {
        let state = self.state.lock().expect("lock poisoned");
        Ok((state.applied, state.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let log_id = entry.log_id();
            {
                let mut state = self.state.lock().expect("lock poisoned");
                state.applied = Some(log_id);
                if let EntryPayload::Membership(membership) = &entry.payload {
                    state.membership = StoredMembership::new(Some(log_id), membership.clone());
                }
            }
            if let Some(responder) = responder {
                responder.send(Applied::NoOperation);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<LogIdLeader, Membership>,
        snapshot: Vec<u8>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().expect("lock poisoned");
        state.applied = meta.last_log_id;
        state.membership = meta.last_membership.clone();
        state.snapshot = Some((meta.clone(), snapshot));
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<Snapshot<LogIdLeader, Membership, Vec<u8>>>> {
        let state = self.state.lock().expect("lock poisoned");
        Ok(state.snapshot.as_ref().map(|(meta, data)| Snapshot {
            meta: meta.clone(),
            snapshot: data.clone(),
        }))
    }
}

/// The cases in openraft's suite (`=0.10.2`). Each is given a store built for
/// it, and one of them builds a leader's and a follower's besides.
const CASES: usize = 46;
const EXTRA_STORES: usize = 2;

struct Builder {
    options: Options,
    built: Arc<AtomicUsize>,
}

#[allow(clippy::unused_async_trait_impl)]
impl StoreBuilder<TypeConfig, LogStore, MemoryStateMachine, TempDir> for Builder {
    async fn build(
        &self,
    ) -> Result<(TempDir, LogStore, MemoryStateMachine), StorageError<TypeConfig>> {
        self.built.fetch_add(1, SeqCst);
        let dir = TempDir::new();
        let store = LogStore::open(dir.path().join("log"), self.options.clone())
            .map_err(|e| StorageError::write(TypeConfig::err_from_error(&e)))?;
        Ok((dir, store, MemoryStateMachine::default()))
    }
}

fn run(options: Options) {
    let built = Arc::new(AtomicUsize::new(0));
    TypeConfig::run({
        let built = built.clone();
        async move {
            Suite::test_all(Builder { options, built })
                .await
                .expect("the suite passes");
        }
    });
    assert_eq!(
        built.load(SeqCst),
        CASES + EXTRA_STORES,
        "the suite ran every case"
    );
}

#[test]
fn the_suite_passes_with_the_wals_own_settings() {
    run(Options::default());
}

#[test]
fn the_suite_passes_with_segments_and_batches_of_a_few_records() {
    // A record of a blank entry is 33 bytes: five to a segment, two to a batch.
    run(Options {
        segment_bytes: 200,
        max_batch_bytes: 80,
        ..Options::default()
    });
}

#[test]
fn the_suite_passes_with_a_segment_that_holds_one_record() {
    // The smallest segment: every append rolls, every purge removes a file.
    run(Options {
        segment_bytes: 53,
        max_batch_bytes: 1,
        ..Options::default()
    });
}
