//! The restore drill on a group of three processes, end to end: the group
//! writes with archiving to a directory, the archive ages and the collector
//! trims it, and `hashtally-server drill` restores the latest point and a random
//! point and holds them to a follower and to each other, with the oldest position
//! of the window and the daily checkpoint besides. This is what the weekly job
//! (`.github/workflows/restore-drill.yml`) runs, at a larger scale (`DRILL_ROUNDS`,
//! `DRILL_WRITES` and `DRILL_SEED`), and the verdict it prints is the job's output.
//!
//! What is scaled, and how: the window of 14 days is passed in minutes by setting
//! the modified time of every object of the archive back (the archive's clock is
//! its objects' times, which the collector and the restore both read), in two
//! steps, 20 days and then 15; the collector runs every 300 ms with a grace of 100
//! ms, where a node's default is an hour and six hours; checkpoints are taken
//! every 20 entries and archived every second, where a node's are every 30,000
//! entries and fifteen minutes; the log is shipped every 300 ms, where it is every
//! 10 s. The writes are upserts at rising versions and removals of forty references
//! (most of 24 to 63 rows, four of 4,150), where the design is 2 billion rows, so the
//! restore's 30 minutes is held to a limit of two minutes here and what the restore
//! costs at size is README's "Restore".

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime};

use hashtally_server::Role;
use hashtally_server::archive::log::Chunk;
use serde_json::Value;

use super::restore::{Digest, Writer, Written, end, model_at, points, round};
use super::{BINARY, Group, TempDir, credentials, start_group, uuid};

/// Flags for a group that ships its log every 300 ms, takes a checkpoint every 20
/// entries, archives one each second, and collects every 300 ms.
const FLAGS: [&str; 22] = [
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
    "--archive-collect-ms",
    "300",
    "--archive-collect-grace-ms",
    "100",
    "--archive-drill-ms",
    "200",
];

fn knob(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The SHA-256 the drill reports for the digests of a model.
fn sha256(digests: &[Digest]) -> String {
    use std::fmt::Write as _;
    let mut sorted = digests.to_vec();
    sorted.sort_unstable();
    let mut text = String::new();
    for (key, version, rows, checksum) in sorted {
        writeln!(
            text,
            r#"{{"key":"{}","version":{version},"rows":{rows},"checksum":"{checksum}"}}"#,
            uuid(&key)
        )
        .unwrap();
    }
    ring::digest::digest(&ring::digest::SHA256, text.as_bytes())
        .as_ref()
        .iter()
        .fold(String::new(), |mut out, b| {
            write!(out, "{b:02x}").unwrap();
            out
        })
}

/// Rounds of writes through `leader`, each followed by an archived checkpoint,
/// so that the checkpoints lie along the writes.
fn phase(
    group: &Group,
    archive: &Path,
    leader: u64,
    keys: &mut Writer,
    written: &mut Vec<Written>,
    rounds: usize,
    per_round: usize,
) {
    for _ in 0..rounds {
        // The collector deletes checkpoints while the stretches go on, so what
        // counts is how far the newest reaches.
        let newest = |_: &Group| points(archive).last().map_or(0, |p| p.index);
        let before = newest(group);
        written.extend(round(group, leader, keys, per_round));
        group.applied(written.last().unwrap().lsn);
        group.wait("an archived checkpoint", |g| {
            (newest(g) > before).then_some(())
        });
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one group walked through, start to end"
)]
#[test]
fn the_drill_passes_on_a_group_whose_archive_has_aged_and_been_collected_and_its_restores_equal_the_model()
 {
    let rounds = knob("DRILL_ROUNDS", 2);
    let per_round = knob("DRILL_WRITES", 30);
    let seed = std::env::var("DRILL_SEED")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(41);
    let keep = TempDir::new("drill-archive");
    let archive = keep.0.join("archive");
    let path = archive.display().to_string();
    let mut flags = vec!["--archive-dir", path.as_str()];
    flags.extend(FLAGS);
    let mut group = Group::new("drill-group", &[1, 2, 3], &flags);
    let leader = start_group(&mut group);
    let mut keys = Writer::new(seed);
    let mut written: Vec<Written> = Vec::new();
    let began = std::time::Instant::now();
    let stage = |what: &str| eprintln!("[{:>6.1?}] {what}", began.elapsed());

    // Three stretches of writes, between which the archive grows old: the first is
    // 20 days behind (kept only by the daily rule), the second 15 (the checkpoint
    // that the window starts from, and what the collector does not need), the third
    // is now.
    stage("the first stretch");
    phase(
        &group,
        &archive,
        leader,
        &mut keys,
        &mut written,
        rounds,
        per_round,
    );
    let first_end = written.last().unwrap().lsn;
    group.wait("the archive to hold the first stretch", |_| {
        end(&archive).filter(|&e| e >= first_end)
    });
    age_between(&archive, 0, first_end, 20);
    stage("the second stretch");
    phase(
        &group,
        &archive,
        leader,
        &mut keys,
        &mut written,
        rounds,
        per_round,
    );
    let second_end = written.last().unwrap().lsn;
    group.wait("the archive to hold the second stretch", |_| {
        end(&archive).filter(|&e| e >= second_end)
    });
    age_between(&archive, first_end, second_end, 15);
    stage("the third stretch");
    phase(
        &group,
        &archive,
        leader,
        &mut keys,
        &mut written,
        rounds,
        per_round,
    );
    let last = written.last().unwrap().lsn;
    group.applied(last);
    group.wait("the archive to hold the log", |_| {
        end(&archive).filter(|&e| e >= last)
    });

    // The collector has trimmed what the window no longer needs.
    group.wait("the collector to delete log", |g| {
        (g.counter(leader, "hashtally_archive_collector_deleted_chunks_total") > 0).then_some(())
    });
    let floor = group.counter(leader, "hashtally_archive_collector_log_floor_lsn");
    assert!(floor > 0, "the window has a floor");
    stage("the collector has run; the writers are quiet");

    // Quiet: every node has applied the end of the archive, and the leader's
    // checkpoints are in. The follower the drill is held to is a node that does not
    // lead.
    let follower = [1u64, 2, 3].into_iter().find(|&id| id != leader).unwrap();
    group.applied(last);
    let scratch = keep.0.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let creds = credentials::credentials();
    let ca = keep.0.join("ca.pem");
    std::fs::write(&ca, creds.ca_pem()).unwrap();
    let (admin, search) = (keep.0.join("admin-token"), keep.0.join("search-token"));
    std::fs::write(&admin, creds.token(Role::Admin, 0)).unwrap();
    std::fs::write(&search, creds.token(Role::Search, 0)).unwrap();
    let url = format!("https://{}", group.procs[&follower].addr);
    let drill = |archive: &str| {
        Command::new(BINARY)
            .arg("drill")
            .args([
                "--archive-dir",
                archive,
                "--edges",
                "--seed",
                &seed.to_string(),
            ])
            .args(["--threads", "2", "--follower", &url])
            .args(["--ca", ca.to_str().unwrap()])
            .args(["--admin-token-file", admin.to_str().unwrap()])
            .args(["--search-token-file", search.to_str().unwrap()])
            .args(["--scratch", scratch.to_str().unwrap()])
            .args(["--max-restore-seconds", "120", "--patience-seconds", "30"])
            .output()
            .expect("the drill runs")
    };
    let output = drill(&path);
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    stage("the drill is done");
    // The verdict is in the archive, and the nodes that have the archive report
    // it: the drill that passed, and no other.
    let record: Value =
        serde_json::from_slice(&std::fs::read(Path::new(&path).join("drills/last.json")).unwrap())
            .expect("the record");
    assert_eq!(record["pass"], true, "{record}");
    let at = record["at"].as_u64().unwrap();
    assert_eq!(record["last_success"], at);
    group.wait("the nodes report the drill", |group| {
        let ours = |id| {
            group.counter(id, "hashtally_drill_last_success_timestamp_seconds") == at
                && group.counter(id, "hashtally_drill_last_failed") == 0
        };
        [1u64, 2, 3].into_iter().all(ours).then_some(())
    });
    // Only the leader says how long ago a majority answered it, and it was just now.
    let ages: Vec<f64> = [1u64, 2, 3]
        .into_iter()
        .filter_map(|id| {
            let text = String::from_utf8(group.get(id, "/metrics").body).expect("text");
            text.lines().find_map(|line| {
                line.strip_prefix("hashtally_raft_quorum_ack_age_seconds ")?
                    .parse()
                    .ok()
            })
        })
        .collect();
    assert_eq!(ages.len(), 1, "one node leads and says so: {ages:?}");
    assert!(
        ages[0] < 5.0,
        "a majority answered the leader lately: {ages:?}"
    );
    if let Ok(file) = std::env::var("DRILL_VERDICT") {
        std::fs::write(file, &stdout).expect("the verdict is kept");
    }
    assert_eq!(output.status.code(), Some(0), "{stdout}\n{stderr}");
    assert_eq!(stdout.lines().count(), 1, "one line of JSON: {stdout}");
    let verdict: Value = serde_json::from_str(stdout.trim()).expect("a verdict");
    eprintln!("{}", serde_json::to_string_pretty(&verdict).unwrap());
    assert_eq!(verdict["pass"], true);
    assert_eq!(verdict["failures"], serde_json::json!([]));
    assert_eq!(verdict["follower"]["state"], "follower");
    assert_eq!(verdict["archive"]["group"], true);
    assert_eq!(verdict["archive"]["end"], last);
    assert_eq!(verdict["archive"]["log_floor"], floor);

    // Every restore equal to the model, whether or not anything live could be
    // compared with it: the verdict's SHA-256 of its digests is the model's.
    let restores: BTreeMap<&str, &Value> = verdict["restores"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| (r["name"].as_str().unwrap(), r))
        .collect();
    for name in [
        "latest",
        "random",
        "random_older_base",
        "oldest_of_window",
        "newest_daily",
    ] {
        let restore = restores
            .get(name)
            .unwrap_or_else(|| panic!("no {name}: {verdict}"));
        let position = restore["position"].as_u64().unwrap();
        // The second route of the random point is held to the first by the
        // comparison, which is held to the model.
        if name != "random_older_base" {
            let digests = restore["digests"]["sha256"].as_str().unwrap();
            assert_eq!(
                digests,
                sha256(&model_at(&written, position)),
                "{name} at {position}"
            );
        }
        for condition in ["restore", "verifier", "position", "time"] {
            assert_eq!(
                restore["checks"][condition]["status"], "pass",
                "{name}.{condition}"
            );
        }
    }
    assert_eq!(restores["latest"]["position"], last);
    assert_eq!(restores["latest"]["checks"]["digests"]["status"], "pass");
    assert_eq!(restores["latest"]["checks"]["searches"]["status"], "pass");
    assert_eq!(restores["latest"]["searches"]["equal"], 50);
    assert_eq!(restores["random"]["checks"]["digests"]["status"], "pass");
    let random = restores["random"]["position"].as_u64().unwrap();
    assert!(
        random >= floor,
        "the random point is in the window: {random} against {floor}"
    );
    assert_eq!(restores["oldest_of_window"]["position"], floor);
    let daily = restores["newest_daily"]["position"].as_u64().unwrap();
    assert!(
        daily <= first_end,
        "the daily checkpoint is of the first stretch: {daily}"
    );
    assert!(
        restores["latest"]["searches"]["with_candidates"]
            .as_u64()
            .unwrap()
            > 0
    );

    // The same drill on a copy of the archive that lacks a file of its newest
    // checkpoint must fail, and say which restore did: a drill that cannot fail
    // proves nothing.
    let damaged = keep.0.join("archive-damaged");
    assert!(
        Command::new("cp")
            .args(["-a", &path, damaged.to_str().unwrap()])
            .status()
            .expect("cp")
            .success()
    );
    let newest = points(&damaged).pop().expect("a checkpoint");
    let description: Value =
        serde_json::from_slice(&std::fs::read(damaged.join(&newest.key)).unwrap()).unwrap();
    let object = description["files"][0]["key"].as_str().expect("a file");
    std::fs::remove_file(damaged.join(object)).unwrap();
    let output = drill(damaged.to_str().unwrap());
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stdout}\n{stderr}");
    let failed: Value = serde_json::from_str(stdout.trim()).expect("a verdict");
    assert_eq!(failed["pass"], false);
    let failures = failed["failures"].to_string();
    assert!(
        failures.contains("latest.restore") && failures.contains("no object"),
        "{failures}"
    );
    stage("the drill of a damaged archive failed, as it should");

    // What the drills made is gone.
    assert!(std::fs::read_dir(&scratch).unwrap().next().is_none());
}

/// Set the modified time of the objects of the log and the descriptions of the
/// checkpoints that lie after position `after` and at or before `upto` back
/// `days` days: what an archive looks like once the stretch of writes between
/// them is that old. The log's chunks and the checkpoints are named by their
/// positions; a checkpoint's files are left, since the collector reads a
/// checkpoint's age from its description.
fn age_between(archive: &Path, after: u64, upto: u64, days: u64) {
    let then = SystemTime::now() - Duration::from_secs(days * 86_400);
    let stamp = |path: &Path| {
        std::fs::File::options()
            .write(true)
            .open(path)
            .and_then(|f| f.set_modified(then))
            .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    };
    let between = |position: u64| position > after && position <= upto;
    for entry in std::fs::read_dir(archive.join("log"))
        .expect("the log")
        .flatten()
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(chunk) = Chunk::parse(&format!("log/{name}"))
            && between(chunk.last)
        {
            stamp(&entry.path());
        }
    }
    for point in points(archive) {
        if between(point.index) {
            stamp(&archive.join(&point.key));
        }
    }
}
