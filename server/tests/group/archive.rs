//! The log archive of a group of three processes: whichever node leads ships
//! the committed log to a directory all three can reach, a leader that is killed
//! or cut off leaves the archive whole for the one after it, and the log is kept
//! on the nodes while the archive cannot take it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use hashtally_server::archive::DirArchive;
use hashtally_server::archive::log::{self, Chunk};
use hashtally_server::wal::{Entry, Options, Wal};

use super::{Group, Rng, TempDir, fill, start_group};

/// Flags for a group that ships its log every 300 ms or 100 KB.
const FLAGS: [&str; 12] = [
    "--heartbeat-ms",
    "50",
    "--election-min-ms",
    "600",
    "--election-max-ms",
    "1200",
    "--archive-log-ms",
    "300",
    "--archive-log-bytes",
    "100000",
    "--wal-segment-bytes",
    "65536",
];

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

/// The chunks the archive holds.
fn chunks(dir: &Path) -> Vec<Chunk> {
    runtime().block_on(async {
        let archive = DirArchive::open(dir).expect("the archive opens");
        log::list(&archive, None).await.expect("a listing")
    })
}

/// The last position the archive holds.
fn archive_end(dir: &Path) -> Option<u64> {
    log::end(&chunks(dir)).map(|c| c.last)
}

/// Every record of the archive from position 0 to `to`, each once, in order.
fn read_archive(dir: &Path, to: u64) -> Vec<Entry> {
    runtime().block_on(async {
        let archive = DirArchive::open(dir).expect("the archive opens");
        let chunks = log::list(&archive, None).await.expect("a listing");
        let wanted = log::cover(&chunks, 0, to).expect("the archive has no gap");
        let scratch = dir.join("../restore");
        std::fs::create_dir_all(&scratch).expect("a directory");
        let mut reader = log::Reader::new(&archive, wanted, 0, to, &scratch);
        let mut entries = Vec::new();
        while let Some(batch) = reader.next_batch().await.expect("a chunk reads") {
            entries.extend(batch);
        }
        entries
    })
}

/// The directory the archive is in, made here so that the flags can name it.
fn archive_dir(name: &str) -> (TempDir, PathBuf) {
    let dir = TempDir::new(name);
    let path = dir.0.join("archive");
    (dir, path)
}

fn flags<'a>(archive: &'a str, more: &[&'a str]) -> Vec<&'a str> {
    let mut flags = vec!["--archive-dir", archive];
    flags.extend(FLAGS);
    flags.extend(more);
    flags
}

#[test]
fn the_log_is_archived_across_a_killed_leader_a_stopped_one_and_a_restart_and_reads_back_as_every_nodes_log()
 {
    let (_keep, archive) = archive_dir("archive-log");
    let path = archive.display().to_string();
    let mut group = Group::new("archive-log-group", &[1, 2, 3], &flags(&path, &[]));
    let first = start_group(&mut group);
    let mut rng = Rng(11);

    // The leader ships, and is killed with writes in flight.
    let (_, mut last) = fill(&group, first, &mut rng, 0, 24);
    group.applied(last);
    group.wait("the first leader to have shipped", |_| {
        archive_end(&archive).filter(|&end| end >= 5)
    });
    let (_, more) = fill(&group, first, &mut rng, 24, 30);
    last = more;
    group.stop(first);
    let second = group.elected();
    assert_ne!(second, first);
    let (_, more) = fill(&group, second, &mut rng, 30, 50);
    last = last.max(more);

    // The killed node is back, as a follower.
    group.start(first, false);
    let (_, more) = fill(&group, second, &mut rng, 50, 60);
    last = last.max(more);
    group.applied(last);

    // The leader is stopped in its tracks, with what it applied and did not ship
    // perhaps still to ship when it goes on: the others elect and take writes.
    let (_, more) = fill(&group, second, &mut rng, 60, 70);
    last = last.max(more);
    group.pause(second);
    let others: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != second).collect();
    let third = group.wait("another leader", |g| {
        others
            .iter()
            .copied()
            .find(|&id| g.status(id)["group"]["state"] == "leader")
    });
    let (_, more) = fill(&group, third, &mut rng, 70, 90);
    last = last.max(more);
    group.resume(second);
    let (_, more) = fill(&group, third, &mut rng, 90, 100);
    last = last.max(more);
    group.applied(last);

    // The archive reaches the end of the log, and every node knows where it ends.
    group.wait("the archive to hold the whole log", |_| {
        archive_end(&archive).filter(|&end| end >= last)
    });
    for id in [1, 2, 3] {
        group.wait(&format!("node {id} to see the archive's end"), |g| {
            (g.counter(id, "hashtally_archive_log_lsn") >= last).then_some(())
        });
        assert_eq!(
            group.counter(id, "hashtally_archive_log_blocked"),
            0,
            "node {id}"
        );
    }
    let leader = group.elected();
    for id in [1, 2, 3] {
        assert_eq!(
            group.counter(id, "hashtally_archive_log_active"),
            u64::from(id == leader),
            "only the leader ships: node {id}"
        );
    }
    let end = archive_end(&archive).expect("an archive");
    let held = chunks(&archive);

    // No gap, and what overlaps is read once: the archive is the log every node holds.
    for id in [1, 2, 3] {
        group.stop(id);
    }
    let read = read_archive(&archive, end);
    assert_eq!(read.len() as u64, end + 1, "each position once");
    for id in [1, 2, 3] {
        let wal = Wal::open(group.path(id, "wal"), Options::default()).expect("the log opens");
        let log = wal.read(0..end + 1, usize::MAX).expect("the log reads");
        assert_eq!(log, read, "the archive is what node {id}'s log holds");
    }
    eprintln!("{} chunks up to {end}: {held:?}", held.len());
}

#[test]
fn the_log_stays_on_the_nodes_while_the_archive_cannot_take_it_and_is_purged_when_it_can() {
    let (_keep, archive) = archive_dir("archive-keep");
    let path = archive.display().to_string();
    // A checkpoint every 10 entries and nothing kept behind it: but for the archive,
    // the log would be purged behind each checkpoint.
    let mut group = Group::new(
        "archive-keep-group",
        &[1, 2, 3],
        &flags(
            &path,
            &[
                "--checkpoint-entries",
                "10",
                "--raft-log-keep",
                "0",
                "--raft-log-keep-ms",
                "0",
            ],
        ),
    );
    let leader = start_group(&mut group);
    let mut rng = Rng(5);
    let (_, last) = fill(&group, leader, &mut rng, 0, 12);
    group.applied(last);
    group.wait("the archive to hold it", |_| {
        archive_end(&archive).filter(|&end| end >= last)
    });
    for id in [1, 2, 3] {
        group.wait(&format!("node {id} to see the archive's end"), |g| {
            (g.counter(id, "hashtally_archive_log_lsn") >= last).then_some(())
        });
    }
    let held_at_cut = last;

    // The archive stops answering: its directory is a file.
    let away = archive.with_extension("away");
    std::fs::rename(&archive, &away).expect("the archive moves");
    std::fs::write(&archive, b"not a directory").expect("a file");
    let (_, last) = fill(&group, leader, &mut rng, 12, 80);
    group.applied(last);
    group.wait("a checkpoint of what was written", |g| {
        g.status(leader)["group"]["snapshot"]
            .as_u64()
            .filter(|&s| s >= last - 10)
    });
    group.wait("the leader to say the archive fails", |g| {
        (g.counter(leader, "hashtally_archive_log_errors_total") >= 1).then_some(())
    });
    std::thread::sleep(Duration::from_secs(2));
    for id in [1, 2, 3] {
        let purged = group.status(id)["group"]["purged"].as_u64().unwrap_or(0);
        assert!(
            purged <= held_at_cut,
            "node {id} purged to {purged}, past what the archive holds ({held_at_cut})"
        );
    }
    assert!(group.counter(leader, "hashtally_archive_log_lag_entries") >= 60);
    assert_eq!(
        group.counter(leader, "hashtally_archive_log_lsn"),
        held_at_cut
    );

    // It answers again: the log is shipped, and then purged.
    std::fs::remove_file(&archive).expect("the file goes");
    std::fs::rename(&away, &archive).expect("the archive is back");
    group.wait("the archive to hold the log", |_| {
        archive_end(&archive).filter(|&end| end >= last)
    });
    for id in [1, 2, 3] {
        group.wait(&format!("node {id} to purge the log"), |g| {
            g.status(id)["group"]["purged"]
                .as_u64()
                .filter(|&p| p > held_at_cut)
        });
    }
    let end = archive_end(&archive).expect("an archive");
    for id in [1, 2, 3] {
        let purged = group.status(id)["group"]["purged"].as_u64().unwrap_or(0);
        assert!(
            purged <= end,
            "node {id} purged to {purged}, archive ends at {end}"
        );
    }
    assert_eq!(
        group.counter(leader, "hashtally_archive_log_lag_entries"),
        0
    );
    // What the archive holds is what the nodes did.
    let read = read_archive(&archive, end);
    assert_eq!(read.len() as u64, end + 1);
}

#[test]
fn only_the_leader_collects_and_the_leader_after_it_takes_over() {
    let (_keep, archive) = archive_dir("archive-collect");
    let path = archive.display().to_string();
    // The collector runs every 300 ms, the first pass 30 ms after a node comes
    // to lead; the retention is the default, so nothing expires in a test: what is
    // looked at is who runs a pass.
    let mut group = Group::new(
        "archive-collect-group",
        &[1, 2, 3],
        &flags(&path, &["--archive-collect-ms", "300"]),
    );
    let first = start_group(&mut group);
    let mut rng = Rng(3);
    let (_, last) = fill(&group, first, &mut rng, 0, 12);
    group.applied(last);

    let leader = group.elected();
    group.wait("the leader to have collected twice", |g| {
        (g.counter(leader, "hashtally_archive_collector_passes_total") >= 2).then_some(())
    });
    for id in [1, 2, 3] {
        assert_eq!(
            group.counter(id, "hashtally_archive_collector_active"),
            u64::from(id == leader),
            "only the leader collects: node {id}"
        );
        assert_eq!(
            group.counter(id, "hashtally_archive_collector_errors_total"),
            0,
            "node {id}"
        );
    }
    assert!(
        archive.join("collector/clock").is_file(),
        "a pass read the archive's clock"
    );

    // The leader is killed: the one that is elected collects, the old one does not.
    group.stop(leader);
    let next = group.elected();
    assert_ne!(next, leader);
    let before = group.counter(next, "hashtally_archive_collector_passes_total");
    group.wait("the new leader to collect", |g| {
        (g.counter(next, "hashtally_archive_collector_passes_total") > before).then_some(())
    });
    assert_eq!(group.counter(next, "hashtally_archive_collector_active"), 1);
    let other = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader && id != next)
        .expect("a third node");
    assert_eq!(
        group.counter(other, "hashtally_archive_collector_active"),
        0,
        "the follower does not collect"
    );
    for id in [next, other] {
        assert_eq!(
            group.counter(id, "hashtally_archive_collector_errors_total"),
            0,
            "node {id}"
        );
        assert_eq!(
            group.counter(id, "hashtally_archive_collector_dangling_checkpoints"),
            0,
            "node {id}"
        );
    }
}
