//! Restoring a group's archive: a real group of three processes writes, loses
//! a leader and gets another, and archives; the archive is restored to fifty
//! random positions and fifty random times, each compared with a model of the
//! writes through the reference digests; and the latest point restores a group
//! whose three nodes were lost, on other addresses, by both of the ways the
//! README gives.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime};

use hashtally::{CatalogStore, Manifest, ReferenceDigest, ReferenceDigests, verify};
use hashtally_server::ArchiveBackend;
use hashtally_server::archive::checkpoints::{self, Point};
use hashtally_server::archive::log::{self, Chunk};
use hashtally_server::archive::{Archive, DirArchive};
use hashtally_server::restore::{self, Config, GRAIN, Target};
use serde_json::Value;

use super::{BINARY, Group, PATIENCE, Rng, TempDir, key, put_status, uuid};

/// Flags for a group that ships its log every 300 ms, takes a checkpoint every
/// 20 entries, and archives one each second.
const FLAGS: [&str; 16] = [
    "--heartbeat-ms",
    "50",
    "--election-min-ms",
    "600",
    "--election-max-ms",
    "1200",
    "--archive-log-ms",
    "300",
    "--archive-checkpoint-ms",
    "1000",
    "--checkpoint-entries",
    "20",
    "--wal-segment-bytes",
    "262144",
    "--archive-checkpoint-rate",
    "0",
];

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

pub(super) fn archive(dir: &Path) -> DirArchive {
    DirArchive::open(dir).expect("the archive opens")
}

/// The archived checkpoints, oldest first.
pub(super) fn points(dir: &Path) -> Vec<Point> {
    runtime().block_on(async {
        checkpoints::list(&archive(dir), None)
            .await
            .expect("a listing")
    })
}

/// The chunks of the log, with the archive's time for each.
fn chunks(dir: &Path) -> Vec<(Chunk, SystemTime)> {
    runtime().block_on(async {
        archive(dir)
            .list(log::PREFIX, None)
            .await
            .expect("a listing")
            .into_iter()
            .filter_map(|o| Some((Chunk::parse(&o.key)?, o.modified)))
            .collect()
    })
}

pub(super) fn end(dir: &Path) -> Option<u64> {
    chunks(dir).iter().map(|(c, _)| c.last).max()
}

/// One write: a reference at a version, or its removal.
#[derive(Clone, Debug)]
enum Op {
    Put {
        n: u32,
        version: u64,
        rows: Vec<(u32, u32)>,
    },
    Remove {
        n: u32,
        version: u64,
    },
}

#[derive(Clone, Debug)]
pub(super) struct Written {
    op: Op,
    pub(super) lsn: u64,
    sent: SystemTime,
    acked: SystemTime,
}

/// What the writer knows of each key.
pub(super) struct Writer {
    rng: Rng,
    versions: Vec<u64>,
    live: Vec<bool>,
}

const KEYS: u32 = 40;

impl Writer {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            rng: Rng(seed),
            versions: vec![0; KEYS as usize],
            live: vec![false; KEYS as usize],
        }
    }

    fn next(&mut self) -> Op {
        let n = if self.rng.next() % 100 < 60 {
            (self.rng.next() % 6) as u32
        } else {
            (self.rng.next() % u64::from(KEYS)) as u32
        };
        let at = n as usize;
        self.versions[at] += 1;
        let version = self.versions[at];
        if self.live[at] && self.rng.next() % 100 < 20 {
            self.live[at] = false;
            return Op::Remove { n, version };
        }
        self.live[at] = true;
        let rows = if n % 10 == 9 {
            self.rng.rows(4_150)
        } else {
            self.rng.rows(24 + n as usize % 40)
        };
        Op::Put { n, version, rows }
    }
}

/// Send `op` to node `id`: its log position. A 503 is sent again.
fn send(group: &Group, id: u64, op: &Op) -> u64 {
    match op {
        Op::Put { n, version, rows } => put_status(group, id, *n, *version, rows).1,
        Op::Remove { n, version } => {
            let started = std::time::Instant::now();
            loop {
                let answer = group
                    .client(id)
                    .send(
                        "DELETE",
                        &format!("/v1/refs/{}?version={version}", uuid(&key(*n))),
                        &[],
                        &[],
                    )
                    .unwrap_or_else(|e| panic!("a removal through node {id}: {e}"));
                if answer.status == 503 && started.elapsed() < PATIENCE {
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                assert_eq!(
                    answer.status,
                    200,
                    "{}",
                    String::from_utf8_lossy(&answer.body)
                );
                let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
                return body["lsn"].as_u64().expect("a position");
            }
        }
    }
}

/// `count` writes through node `id`, a few milliseconds apart.
pub(super) fn round(group: &Group, id: u64, writer: &mut Writer, count: usize) -> Vec<Written> {
    (0..count)
        .map(|_| {
            let op = writer.next();
            let sent = SystemTime::now();
            let lsn = send(group, id, &op);
            let acked = SystemTime::now();
            std::thread::sleep(Duration::from_millis(5 + writer.rng.next() % 20));
            Written {
                op,
                lsn,
                sent,
                acked,
            }
        })
        .collect()
}

pub(super) type Digest = ([u8; 16], u64, u64, u64);

/// What the group holds after position `position`, by the writes alone.
pub(super) fn model_at(written: &[Written], position: u64) -> Vec<Digest> {
    let mut held: BTreeMap<u32, (u64, Vec<(u32, u32)>)> = BTreeMap::new();
    let mut ordered: Vec<&Written> = written.iter().filter(|w| w.lsn <= position).collect();
    ordered.sort_by_key(|w| w.lsn);
    for w in ordered {
        match &w.op {
            Op::Put { n, version, rows } => {
                held.insert(*n, (*version, rows.clone()));
            }
            Op::Remove { n, .. } => {
                held.remove(n);
            }
        }
    }
    let mut digests: Vec<Digest> = held
        .into_iter()
        .map(|(n, (version, mut rows))| {
            rows.sort_unstable();
            rows.dedup();
            let checksum = rows.iter().fold(0u64, |sum, &(h, t)| {
                sum.wrapping_add(ReferenceDigest::row_checksum(h, t))
            });
            (key(n), version, rows.len() as u64, checksum)
        })
        .collect();
    digests.sort_unstable();
    digests
}

/// What the catalog in `dir` holds, as `model_at` gives it.
fn held(dir: &Path) -> Vec<Digest> {
    let store = CatalogStore::open(dir).expect("the catalog opens");
    let mut digests: Vec<Digest> = ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .map(|d| (d.key, d.version, d.rows, d.checksum))
        .collect();
    digests.sort_unstable();
    digests
}

/// What a running node's digests say it holds.
fn held_by(group: &Group, id: u64) -> Vec<Digest> {
    let mut digests: Vec<Digest> = group
        .digests(id)
        .iter()
        .map(|line| {
            let line: Value = serde_json::from_str(line).expect("a line of JSON");
            let key = line["key"].as_str().expect("a key").replace('-', "");
            let mut bytes = [0u8; 16];
            for (at, byte) in bytes.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&key[at * 2..at * 2 + 2], 16).expect("hex");
            }
            (
                bytes,
                line["version"].as_u64().expect("a version"),
                line["rows"].as_u64().expect("rows"),
                line["checksum"]
                    .as_str()
                    .expect("a checksum")
                    .parse()
                    .expect("a number"),
            )
        })
        .collect();
    digests.sort_unstable();
    digests
}

/// Restore `target` from the archive at `from` as a group's checkpoint in `dir`.
fn restore_checkpoint(
    from: &Path,
    target: Target,
    dir: &Path,
) -> Result<restore::Summary, restore::Error> {
    let mut config = Config::new(ArchiveBackend::Dir(from.to_owned()), target);
    config.checkpoint = Some(dir.to_owned());
    runtime().block_on(restore::run(&config))
}

/// Finalize the group, whose nodes all run this build: the log position of
/// the entry (the nodes were all asked, and may take a moment to answer).
fn finalize(group: &Group) -> u64 {
    group.wait("the group to be finalized", |g| {
        let leader = g.leader()?;
        let (status, body, _) = g.admin(leader, "POST", "/v1/admin/finalize", &[]);
        (status == 200).then(|| body["index"].as_u64().expect("the position of the entry"))
    })
}

/// The format and the level a restored checkpoint records: format 2 is the
/// release before's, which has no level, and format 3 records one.
fn level_of(dir: &Path) -> (u16, Option<u16>) {
    let manifest = Manifest::read(dir).expect("a manifest");
    let meta = manifest.metadata();
    assert_eq!(&meta[..4], b"HTCP", "{meta:?}");
    let format = u16::from_le_bytes([meta[4], meta[5]]);
    (
        format,
        (format >= 3).then(|| u16::from_le_bytes([meta[32], meta[33]])),
    )
}

/// Run `hashtally-server restore` with `args`: its exit code, the lines of
/// JSON it printed and what it said on stderr.
fn command(args: &[String]) -> (Option<i32>, Vec<Value>, String) {
    let output = Command::new(BINARY)
        .arg("restore")
        .args(args)
        .output()
        .expect("the command runs");
    let lines = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|l| l.starts_with('{'))
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{l}: {e}")))
        .collect();
    (
        output.status.code(),
        lines,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn event<'a>(lines: &'a [Value], name: &str) -> &'a Value {
    lines
        .iter()
        .find(|l| l["event"] == name)
        .unwrap_or_else(|| panic!("no {name} in {lines:?}"))
}

#[allow(
    clippy::too_many_lines,
    reason = "one group walked through, start to end"
)]
#[test]
fn a_group_archive_restores_to_fifty_positions_and_times_and_to_a_group_on_other_addresses_after_all_three_nodes_are_lost()
 {
    let keep = TempDir::new("restore-archive");
    let archive_dir = keep.0.join("archive");
    let path = archive_dir.display().to_string();
    let mut flags = vec!["--archive-dir", path.as_str()];
    flags.extend(FLAGS);
    let mut group = Group::new("restore-group", &[1, 2, 3], &flags);
    let first = super::start_group(&mut group);
    let mut writer = Writer::new(31);
    let mut written: Vec<Written> = Vec::new();
    let began = std::time::Instant::now();
    let stage = |what: &str| eprintln!("[{:>6.1?}] {what}", began.elapsed());
    stage("the group is up");

    // Round one through the first leader, which is then killed; a second
    // leader takes the next, and the killed node comes back as a follower; the
    // second is stopped in its tracks and a third leads the last. The archive
    // takes a checkpoint after each round, so that they lie along the writes.
    written.extend(round(&group, first, &mut writer, 30));
    stage("round one written");
    group.applied(written.last().unwrap().lsn);
    group.wait("the first archived checkpoint", |_| {
        (!points(&archive_dir).is_empty()).then_some(())
    });
    stage("a checkpoint is archived; the first leader is killed");
    group.stop(first);
    let second = group.elected();
    assert_ne!(second, first);
    written.extend(round(&group, second, &mut writer, 30));
    group.wait("the second archived checkpoint", |_| {
        (points(&archive_dir).len() >= 2).then_some(())
    });
    stage("round two done; the killed node starts again");
    group.start(first, false);
    written.extend(round(&group, second, &mut writer, 30));
    group.applied(written.last().unwrap().lsn);
    group.wait("the third archived checkpoint", |_| {
        (points(&archive_dir).len() >= 3).then_some(())
    });
    // The group is finalized here: its log holds the entry, the checkpoints
    // archived after it are of the format that records the level, and a restore
    // to a position before it must come out at the level before.
    let finalized_at = finalize(&group);
    stage(&format!(
        "round three done; the group is finalized at {finalized_at}; the second leader is paused"
    ));
    group.pause(second);
    let others: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != second).collect();
    let third = group.wait("another leader", |g| {
        others
            .iter()
            .copied()
            .find(|&id| g.status(id)["group"]["state"] == "leader")
    });
    stage("a third leader");
    written.extend(round(&group, third, &mut writer, 30));
    group.resume(second);
    let last = written.iter().map(|w| w.lsn).max().unwrap();
    group.applied(last);
    group.wait("the fourth archived checkpoint", |_| {
        (points(&archive_dir).len() >= 4).then_some(())
    });
    group.wait("the archive to hold the log", |_| {
        end(&archive_dir).filter(|&e| e >= last)
    });
    let leader = group.elected();
    assert!(
        group.status(leader)["group"]["term"].as_u64() >= Some(3),
        "leaders came and went"
    );
    // The group's own digests are the model's: the writes were applied as the
    // model says.
    assert_eq!(held_by(&group, leader), model_at(&written, last));

    stage("the archive holds the log; the group is shut down");
    for id in [1, 2, 3] {
        group.shut_down(id);
    }
    stage("the group is down");
    let log_end = end(&archive_dir).expect("an archive");
    let archived = points(&archive_dir);
    let (oldest, newest) = (archived[0].index, archived.last().unwrap().index);
    assert!(oldest < log_end, "{archived:?}");

    stage("fifty positions");
    // Fifty positions.
    let out = keep.0.join("out");
    let mut rng = Rng(5);
    let mut positions = vec![
        oldest,
        log_end,
        oldest + 1,
        newest,
        (newest + 1).min(log_end),
    ];
    positions.extend(archived.iter().map(|p| p.index));
    while positions.len() < 50 {
        positions.push(oldest + rng.next() % (log_end - oldest + 1));
    }
    for &position in &positions {
        let summary = restore_checkpoint(&archive_dir, Target::Position(position), &out)
            .unwrap_or_else(|e| panic!("position {position}: {e}"));
        let restored = summary.restored.expect("restored");
        assert_eq!(restored.position.index, position);
        assert!(restored.group && restored.membership.is_some());
        assert_eq!(
            held(&out),
            model_at(&written, position),
            "restored to position {position} from the checkpoint at {}",
            summary.plan.point.index
        );
        let report = verify::dir(&out);
        assert!(report.is_clean(), "{:?}", report.faults);
        // The level of the position: replayed from the finalize entry or read from
        // a checkpoint archived after it, and recorded as the release's formats.
        assert_eq!(
            level_of(&out),
            if position >= finalized_at {
                (3, Some(hashtally_server::release::RELEASE))
            } else {
                (2, None)
            },
            "the level of the restore to position {position} (the group was finalized at {finalized_at})"
        );
        std::fs::remove_dir_all(&out).unwrap();
    }

    stage("fifty times");
    // Fifty times, on the archive's clock.
    let objects = chunks(&archive_dir);
    let archived_at = |lsn: u64| {
        objects
            .iter()
            .filter(|(c, _)| c.last >= lsn)
            .map(|&(_, modified)| modified)
            .chain(
                archived
                    .iter()
                    .filter(|p| p.index >= lsn)
                    .map(|p| p.modified),
            )
            .min()
            .expect("the archive holds every write")
    };
    let delay = written
        .iter()
        .map(|w| {
            archived_at(w.lsn)
                .duration_since(w.acked)
                .unwrap_or_default()
        })
        .max()
        .unwrap();
    eprintln!("the archive held every write within {delay:?} of its answer");
    assert!(delay < Duration::from_secs(60), "{delay:?}");
    let tolerance = Duration::from_millis(100);
    let slack = delay + GRAIN + tolerance;
    let from = archived[0].modified + GRAIN + Duration::from_millis(1);
    let newest_at = objects
        .iter()
        .map(|&(_, m)| m)
        .chain(archived.iter().map(|p| p.modified))
        .max()
        .unwrap();
    let span = newest_at
        .duration_since(from)
        .expect("time passes")
        .as_millis() as u64;
    let mut times: Vec<SystemTime> = (0..49)
        .map(|_| from + Duration::from_millis(rng.next() % span.max(1)))
        .collect();
    times.push(newest_at + GRAIN);
    times.sort();
    let mut previous = 0;
    for &at in &times {
        let summary = restore_checkpoint(&archive_dir, Target::Time(at), &out)
            .unwrap_or_else(|e| panic!("time {}: {e}", restore::time::format(at)));
        let position = summary.restored.expect("restored").position.index;
        assert!(position >= previous, "{position} after {previous}");
        previous = position;
        let newest_sent = written
            .iter()
            .filter(|w| w.lsn <= position)
            .map(|w| w.sent)
            .max();
        assert!(
            newest_sent.is_none_or(|sent| sent <= at + tolerance),
            "a write sent after {} is in the restore to it (position {position})",
            restore::time::format(at)
        );
        let wanted = written
            .iter()
            .filter(|w| w.acked + slack <= at)
            .map(|w| w.lsn)
            .max()
            .unwrap_or(0);
        assert!(
            position >= wanted,
            "a write answered over {slack:?} before {} is missing (restored {position}, wanted {wanted})",
            restore::time::format(at)
        );
        assert_eq!(
            held(&out),
            model_at(&written, position),
            "restored to {} (position {position})",
            restore::time::format(at)
        );
        std::fs::remove_dir_all(&out).unwrap();
    }

    stage("a refusal");
    // Refusals that belong to a group: a member that is not one.
    let mut config = Config::new(ArchiveBackend::Dir(archive_dir.clone()), Target::Latest);
    config.checkpoint = Some(out.clone());
    config.members.insert(9, "10.0.0.9:7000".into());
    let error = runtime()
        .block_on(restore::run(&config))
        .expect_err("a stranger");
    assert!(matches!(error, restore::Error::Usage(_)), "{error}");
    assert!(error.to_string().contains("not a member"), "{error}");
    assert!(!out.exists(), "nothing was left");

    // The group is lost: its directories go, and the archive is what is left.
    drop(group);
    let target_position = log_end.to_string();
    // The restored group has an archive of its own, which begins after the
    // restored position.
    let new_archive = keep.0.join("new-archive");
    let new_path = new_archive.display().to_string();
    let mut new_flags = vec!["--archive-dir", new_path.as_str()];
    new_flags.extend(FLAGS);
    let mut again = Group::new("restored-group", &[1, 2, 3], &new_flags);
    let moved: Vec<String> = [1, 2, 3]
        .iter()
        .flat_map(|id| ["--member".to_owned(), format!("{id}={}", again.peers[id])])
        .collect();
    let archive_flags = ["--archive-dir".to_owned(), path.clone()];

    stage("the latest point");
    // The latest point, as one checkpoint: the output says the vote term to seed.
    let checkpoint = keep.0.join("checkpoint");
    let mut args: Vec<String> = archive_flags.to_vec();
    args.extend([
        "--latest".into(),
        "--checkpoint".into(),
        checkpoint.display().to_string(),
    ]);
    args.extend(moved.clone());
    let (code, lines, stderr) = command(&args);
    assert_eq!(code, Some(0), "{stderr}");
    let restored = event(&lines, "restored");
    assert_eq!(restored["index"].as_u64(), Some(log_end));
    assert_eq!(restored["group"], true);
    let vote_term = restored["vote_term"].as_u64().expect("a vote term");
    assert!(
        vote_term >= 4,
        "above every term the leaders had: {vote_term}"
    );
    assert_eq!(held(&checkpoint), model_at(&written, log_end));

    // Node 1 is seeded from the checkpoint by the seed command; nodes 2 and 3
    // restore straight from the archive.
    let seeded = super::seed_into(
        &checkpoint,
        &again.path(1, "store"),
        &again.path(1, "wal"),
        1,
        &["--vote-term", &vote_term.to_string()],
    );
    assert!(
        seeded.status.success(),
        "{}",
        String::from_utf8_lossy(&seeded.stderr)
    );
    for id in [2u64, 3] {
        let mut args: Vec<String> = archive_flags.to_vec();
        args.extend([
            "--at-position".into(),
            target_position.clone(),
            "--store".into(),
            again.path(id, "store").display().to_string(),
            "--wal".into(),
            again.path(id, "wal").display().to_string(),
            "--node-id".into(),
            id.to_string(),
        ]);
        args.extend(moved.clone());
        let (code, lines, stderr) = command(&args);
        assert_eq!(code, Some(0), "{stderr}");
        assert_eq!(
            event(&lines, "restored")["vote_term"].as_u64(),
            Some(vote_term)
        );
        assert_eq!(event(&lines, "restore_seeded")["node"].as_u64(), Some(id));
        assert!(
            !PathBuf::from(format!("{}.restore", again.path(id, "store").display())).exists(),
            "the staging checkpoint is gone"
        );
    }

    stage("the nodes are seeded");
    // The nodes start from what was seeded, on their new addresses, and elect.
    for id in [1, 2, 3] {
        again.start(id, false);
    }
    let leader = again.elected();
    for id in [1, 2, 3] {
        assert!(
            again.status(id)["group"]["term"].as_u64() >= Some(vote_term),
            "node {id}"
        );
        assert_eq!(
            held_by(&again, id),
            model_at(&written, log_end),
            "node {id} holds what the group held"
        );
    }
    // And takes writes, which every node applies.
    let mut more = Writer::new(77);
    more.versions = writer.versions.clone();
    more.live = writer.live.clone();
    let later = round(&again, leader, &mut more, 12);
    let end_now = later.iter().map(|w| w.lsn).max().unwrap();
    assert!(end_now > log_end, "positions go on after the restored one");
    again.applied(end_now);
    let all: Vec<Written> = written.iter().chain(&later).cloned().collect();
    for id in [1, 2, 3] {
        assert_eq!(held_by(&again, id), model_at(&all, end_now), "node {id}");
    }
    // Its archive begins after the restored position, and nothing blocks it.
    again.wait("the new archive to hold the new writes", |_| {
        end(&new_archive).filter(|&e| e >= end_now)
    });
    for id in [1, 2, 3] {
        assert_eq!(
            again.counter(id, "hashtally_archive_log_blocked"),
            0,
            "node {id}"
        );
    }
    let first_chunk = chunks(&new_archive)
        .iter()
        .map(|(c, _)| c.first)
        .min()
        .unwrap();
    assert_eq!(
        first_chunk,
        log_end + 1,
        "the archive of the restored group begins after the restored position"
    );
}
