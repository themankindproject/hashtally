//! The seed command: the directories of a node that starts from a checkpoint.
//!
//! `hashtally-server seed` makes what a node needs to start without the group
//! having to send it anything: its store, linked from a checkpoint that was
//! copied to the node's volume by any means ([`StateMachine::seed`]), and its
//! log, empty and purged up to the log position the checkpoint covers
//! ([`LogStore::seed`]), so that the first entry it asks for is the one after the
//! checkpoint. The checkpoint is a directory of a node of a group (the newest
//! of another node's `<store>/pins/`, copied whole): it is verified, and it must
//! record the membership of the group that wrote it. Nothing is copied: the
//! store's files are hard links, so the checkpoint and `--store` must be on one
//! file system, and the copy can be removed once the command has run.
//!
//! Two uses, told apart by `--vote-term`:
//!
//! - **A node that joins a running group**, as a replacement or an addition
//!   (no `--vote-term`). It starts as a learner when the leader adds it, takes up
//!   the log from the checkpoint's position (the leader holds it: a log is kept
//!   an hour past a checkpoint) and is promoted once it has caught up, with no
//!   snapshot sent by openraft. The id it runs as must not be a voter of the
//!   membership the checkpoint records: such a node would stand for election
//!   with a log that stops at the checkpoint, and it would be a voter that has lost
//!   its vote. A new id is the way; the id of a node that was removed is one too,
//!   from a checkpoint taken after the removal.
//! - **A group restored from the archive** (`--vote-term T`). Every node of the
//!   new group is seeded from the same checkpoint, and each starts with a vote in
//!   term `T`, which must be above every term of the log it holds (the checkpoint's
//!   own, and the archive's log up to the restore point: the caller says). Without
//!   a vote term the nodes would elect a leader whose term is below the terms of
//!   the entries behind it, and openraft panics when it replicates. The nodes
//!   may be voters of the checkpoint's membership: they all start together.
//!
//! Where a seed fails part-way, the directories it made are removed; ones that
//! were there already are left as they are, and what it wrote in them is to be
//! removed before it is run again.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use openraft::impls::leader_id_adv::LeaderId;

use super::{LogId, LogStore, StateMachine, Vote};
use crate::config::parse;
use crate::log::Log;

/// What `seed` is told.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The checkpoint: a directory a node of a group wrote.
    pub checkpoint: PathBuf,
    /// The node's `--store`: made, and linked to the checkpoint's files.
    pub store: PathBuf,
    /// The node's `--wal`: made, with a log that starts after the checkpoint.
    pub wal: PathBuf,
    /// The id the node will run as.
    pub node_id: u64,
    /// For a group restored from the archive: the term of the vote every node
    /// starts with, above every term of its log.
    pub vote_term: Option<u64>,
}

impl Config {
    /// Read the command line, without the program name and `seed`.
    /// `Ok(None)` asks for the usage text.
    ///
    /// # Errors
    ///
    /// A message for a flag or value not understood or a flag that is missing.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let args: Vec<String> = args.into_iter().collect();
        if args.iter().any(|a| a == "-h" || a == "--help") {
            return Ok(None);
        }
        let (mut checkpoint, mut store, mut wal, mut node_id, mut vote_term) =
            (None, None, None, None, None);
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--checkpoint" => checkpoint = Some(PathBuf::from(value()?)),
                "--store" => store = Some(PathBuf::from(value()?)),
                "--wal" => wal = Some(PathBuf::from(value()?)),
                "--node-id" => node_id = Some(parse::<u64>(&flag, &value()?)?),
                "--vote-term" => vote_term = Some(parse::<u64>(&flag, &value()?)?),
                other => return Err(format!("unknown option {other:?}")),
            }
        }
        let (Some(checkpoint), Some(store), Some(wal), Some(node_id)) =
            (checkpoint, store, wal, node_id)
        else {
            return Err("seed needs --checkpoint, --store, --wal and --node-id".into());
        };
        Ok(Some(Self {
            checkpoint,
            store,
            wal,
            node_id,
            vote_term,
        }))
    }
}

/// What the command prints for `--help`.
pub const USAGE: &str = "\
hashtally-server seed: make the directories of a node that starts from a checkpoint

usage: hashtally-server seed --checkpoint DIR --store DIR --wal DIR --node-id N [--vote-term T]

  --checkpoint DIR   a checkpoint of a node of a group, copied to this node's volume (the newest
                     directory of another node's <store>/pins/, whole); it is verified and left
                     as it is, and may be removed afterwards
  --store DIR        the node's --store: made, its files hard-linked from the checkpoint (the two
                     must be on one file system)
  --wal DIR          the node's --wal: made, with a log empty and purged up to the checkpoint's
                     position
  --node-id N        the id the node will run as. It must not be a voter of the membership the
                     checkpoint records (a node that joins a group runs under a new id, or under
                     the id of a node removed before the checkpoint was taken), unless --vote-term
                     is given
  --vote-term T      a group restored from the archive: every node is seeded from the same checkpoint
                     with a vote in term T, which must be above every term of its log. Without it
                     openraft panics replicating after an election

Then start the node with its usual options (no --bootstrap, and no --peer: the membership is the
checkpoint's, and a node that joins is added by the leader: PUT /v1/admin/members/N).
";

/// Log what a seed made, as a line of JSON on `log`.
pub fn log_seeded(log: &Log, config: &Config, summary: &Summary) {
    let micros = u64::try_from(summary.elapsed.as_micros()).unwrap_or(u64::MAX);
    log.info(
        "seeded",
        &[
            ("node", config.node_id.into()),
            ("term", summary.position.leader_id.term.into()),
            ("index", summary.position.index.into()),
            ("vote_term", config.vote_term.into()),
            ("files", summary.files.into()),
            ("bytes", summary.bytes.into()),
            ("us", micros.into()),
        ],
    );
}

/// What a seed made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary {
    /// The log position the checkpoint covers: the log's purged one.
    pub position: LogId,
    /// Files linked into the store, and their bytes.
    pub files: usize,
    pub bytes: u64,
    pub elapsed: Duration,
}

/// Seed the node's directories: see the [module](self).
///
/// # Errors
///
/// A checkpoint that cannot be read, is damaged or is no group's; an id the
/// checkpoint's membership makes a voter without a vote term; a vote term not
/// above the checkpoint's; directories that cannot be made or already hold a
/// node.
pub fn run(config: &Config) -> Result<Summary, String> {
    run_with(config, false)
}

/// [`run`] for a checkpoint that was verified just now by the caller (the
/// restore, which verifies the one it saves): its files are not read again.
///
/// # Errors
///
/// As [`run`], except a checkpoint that is damaged, which is not looked for.
pub fn run_verified(config: &Config) -> Result<Summary, String> {
    run_with(config, true)
}

fn run_with(config: &Config, verified: bool) -> Result<Summary, String> {
    let started = Instant::now();
    let checkpoint = &config.checkpoint;
    let seeded = StateMachine::seeded_by(checkpoint)
        .map_err(|e| format!("{}: {e}", checkpoint.display()))?;
    let position = seeded.position.ok_or_else(|| {
        format!(
            "{}: the checkpoint covers no log position (nothing was applied before it), \
             so there is no log to start after: start the node with no data instead",
            checkpoint.display()
        )
    })?;
    let voters: Vec<u64> = seeded.membership.voter_ids().collect();
    match config.vote_term {
        None if voters.contains(&config.node_id) => {
            return Err(format!(
                "node {} is a voter of the membership the checkpoint records ({voters:?}): started \
                 from it, the node would stand for election with a log that stops at the checkpoint. \
                 A node that joins a running group runs under an id that is not a voter, a new one \
                 or one removed from the group before the checkpoint was taken; for a group restored \
                 from the archive, give --vote-term",
                config.node_id
            ));
        }
        Some(term) if term <= position.leader_id.term => {
            return Err(format!(
                "--vote-term {term} is not above the checkpoint's own term {}: the group would \
                 elect a leader whose term is below that of the entries behind it",
                position.leader_id.term
            ));
        }
        _ => {}
    }

    let (store_there, wal_there) = (config.store.exists(), config.wal.exists());
    let seeding = if verified {
        StateMachine::seed_verified(&config.store, checkpoint, seeded.clone())
    } else {
        StateMachine::seed(&config.store, checkpoint)
    };
    let made = seeding
        .map_err(|e| format!("{}: {e}", config.store.display()))
        .and_then(|_| {
            let vote = config.vote_term.map(|term| Vote {
                leader_id: LeaderId {
                    term,
                    node_id: config.node_id,
                },
                committed: false,
            });
            LogStore::seed(&config.wal, position, vote)
                .map_err(|e| format!("{}: {e}", config.wal.display()))
        });
    if let Err(e) = made {
        if !store_there {
            let _ = std::fs::remove_dir_all(&config.store);
        }
        if !wal_there {
            let _ = std::fs::remove_dir_all(&config.wal);
        }
        return Err(e);
    }

    let (mut files, mut bytes) = (0, 0);
    for entry in std::fs::read_dir(checkpoint)
        .map_err(|e| format!("{}: {e}", checkpoint.display()))?
        .flatten()
    {
        if let Ok(meta) = entry.metadata()
            && meta.is_file()
        {
            files += 1;
            bytes += meta.len();
        }
    }
    Ok(Summary {
        position,
        files,
        bytes,
        elapsed: started.elapsed(),
    })
}
