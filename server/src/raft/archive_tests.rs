//! Archiving checkpoints from a group of three nodes in this process: which
//! node uploads, one checkpoint at a time, and what happens when the node that
//! uploaded goes away or the leader is cut off.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use hashtally::{CatalogStore, verify};

use super::archive::GroupHost;
use super::cluster::*;
use super::contact::Contact;
use super::machine_tests::{applied_everywhere, write};
use crate::archive::checkpoints::{self, Description, Point};
use crate::archive::mem::MemArchive;
use crate::checkpoint_archive::{self, Archiver};
use crate::log::Log;
use crate::metrics::Metrics;
use crate::test_dir::TempDir;

/// The interval between archived checkpoints.
const EVERY: Duration = Duration::from_millis(1500);

/// What a rank of follower waits more than the one before it: long against how
/// far apart the nodes make the same checkpoint, even on a busy machine.
const STAGGER: Duration = Duration::from_millis(800);

fn rows(n: u64) -> Vec<(u32, u32)> {
    (0..30u32)
        .map(|i| ((n as u32 * 131 + i * 7) % 9000, i * 10))
        .collect()
}

/// Write the references `refs` through whichever of `nodes` leads; the log
/// position of each.
async fn write_refs(nodes: &[Node], refs: Range<u64>) -> Vec<u64> {
    let mut lsns = Vec::new();
    for n in refs {
        let (lsn, _) = write(nodes, &operation(&key_of(n), 1, Some(&rows(n)))).await;
        lsns.push(lsn);
    }
    lsns
}

/// The references written up to the log position `index`.
fn live(lsns: &[u64], index: u64) -> usize {
    lsns.iter().filter(|&&lsn| lsn <= index).count()
}

fn archiver(archive: &MemArchive, node: &Node) -> (Archiver, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let host = GroupHost::new(
        node.raft.clone(),
        node.machine.clone(),
        node.id,
        Contact::new(patience(Duration::from_secs(10))),
    )
    .expect("a host");
    let archiver = checkpoint_archive::start_staggered(
        archive.clone(),
        host,
        EVERY,
        STAGGER,
        &[],
        Log::off(),
        metrics.clone(),
    )
    .expect("an archiver");
    (archiver, metrics)
}

async fn stop(archiver: Archiver) {
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .expect("the archiver stops");
}

/// The checkpoints of the archive, once there are `count` of them.
async fn points_at_least(archive: &MemArchive, count: usize) -> Vec<Point> {
    let began = std::time::Instant::now();
    loop {
        let points = checkpoints::list(archive, None).await.expect("a listing");
        if points.len() >= count {
            return points;
        }
        assert!(
            began.elapsed() < Duration::from_secs(90),
            "the archive never held {count} checkpoints"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The description of a checkpoint, and the checkpoint fetched into a
/// directory of its own, verified.
async fn restored(
    archive: &MemArchive,
    point: &Point,
    dir: &TempDir,
    name: &str,
) -> (Description, CatalogStore) {
    let description = checkpoints::describe(archive, &point.key, dir.path())
        .await
        .expect("a description");
    let dest = dir.path().join(name);
    std::fs::create_dir_all(&dest).expect("a directory");
    checkpoints::fetch(archive, &description, &dest, 3)
        .await
        .expect("the checkpoint is fetched");
    let report = verify::dir(&dest);
    assert!(report.is_clean(), "{:?}", report.faults);
    let store = CatalogStore::open(&dest).expect("it opens");
    (description, store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_archives_one_checkpoint_at_a_time_from_the_first_follower_in_line() {
    let dir = TempDir::absent("archive-group");
    std::fs::create_dir_all(dir.path()).expect("a directory");
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &raft_config(10, 5)).await;
    let archive = MemArchive::default();
    let mut archivers: Vec<Option<(Archiver, Arc<Metrics>)>> = nodes
        .iter()
        .map(|node| Some(archiver(&archive, node)))
        .collect();
    let mut lsns: Vec<u64> = Vec::new();

    // One checkpoint's worth of writes: node 1 leads, so node 2 is the first
    // follower and uploads, and neither the leader nor the other follower do.
    lsns.extend(write_refs(&nodes, 0..12).await);
    applied_everywhere(&nodes, *lsns.last().unwrap()).await;
    let points = points_at_least(&archive, 1).await;
    let (first, store) = restored(&archive, &points[0], &dir, "restored1").await;
    assert_eq!(first.node, Some(2), "the first follower in line uploads");
    assert!(first.group && first.membership.is_some());
    assert_eq!(
        first.live_references as usize,
        live(&lsns, first.position.index)
    );
    drop(store);

    // Nothing is newer: however long it waits, nobody uploads again.
    tokio::time::sleep(EVERY + EVERY / 2).await;
    assert_eq!(checkpoints::list(&archive, None).await.unwrap().len(), 1);

    // Node 2's archiver goes away (its process is stopped, say): the next
    // node in line, 3, takes over once its longer wait is over, and the leader
    // after it would.
    let (gone, _) = archivers[1].take().unwrap();
    stop(gone).await;
    lsns.extend(write_refs(&nodes, 12..26).await);
    applied_everywhere(&nodes, *lsns.last().unwrap()).await;
    let points = points_at_least(&archive, 2).await;
    let (second, _) = restored(&archive, &points[1], &dir, "restored2").await;
    assert_eq!(second.node, Some(3));
    assert!(second.position.index > first.position.index);
    assert_eq!(
        second.live_references as usize,
        live(&lsns, second.position.index)
    );

    // The leader is cut off and the others elect one of themselves; node 1's
    // archiver is stopped too, so that it is node 3, whichever of the two it
    // is now, that goes on.
    let (gone, _) = archivers[0].take().unwrap();
    stop(gone).await;
    net.cut(1);
    let rest = [nodes[1].clone(), nodes[2].clone()];
    lsns.extend(write_refs(&rest, 26..40).await);
    applied_everywhere(&rest, *lsns.last().unwrap()).await;
    let points = points_at_least(&archive, 3).await;
    let (third, _) = restored(&archive, &points[2], &dir, "restored3").await;
    assert_eq!(
        third.node,
        Some(3),
        "node 3 goes on, as a follower or as the leader"
    );
    assert!(third.position.index > second.position.index);
    assert_eq!(
        third.live_references as usize,
        live(&lsns, third.position.index)
    );

    // The leader comes back and every node archives again: whoever it is, a
    // checkpoint comes once the interval has passed, and only one.
    net.heal(1);
    archivers[0] = Some(archiver(&archive, &nodes[0]));
    archivers[1] = Some(archiver(&archive, &nodes[1]));
    lsns.extend(write_refs(&nodes, 40..54).await);
    applied_everywhere(&nodes, *lsns.last().unwrap()).await;
    let points = points_at_least(&archive, 4).await;
    let (fourth, _) = restored(&archive, &points[3], &dir, "restored4").await;
    assert!(fourth.position.index > third.position.index);
    assert_eq!(
        fourth.live_references as usize,
        live(&lsns, fourth.position.index)
    );

    // Never two uploads within the interval, by whichever nodes: the archive's
    // clock is the group's.
    for pair in points.windows(2) {
        let gap = pair[1]
            .modified
            .duration_since(pair[0].modified)
            .expect("in order");
        assert!(
            gap + Duration::from_millis(50) >= EVERY,
            "{} followed {} after {gap:?}",
            pair[1].key,
            pair[0].key
        );
    }
    let mut seen = std::collections::BTreeSet::new();
    assert!(
        points.iter().all(|p| seen.insert(p.index)),
        "a position twice"
    );

    for slot in &mut archivers {
        if let Some((archiver, _)) = slot.take() {
            stop(archiver).await;
        }
    }
    for node in nodes {
        node.stop(&net).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_of_one_archives_its_own_checkpoint_every_interval() {
    let dir = TempDir::absent("archive-group-one");
    std::fs::create_dir_all(dir.path()).expect("a directory");
    let (net, nodes) = group(dir.path(), &[1], &raft_config(10, 5)).await;
    let archive = MemArchive::default();
    let (archiver, metrics) = archiver(&archive, &nodes[0]);
    let mut lsns = write_refs(&nodes, 0..12).await;
    applied_everywhere(&nodes, *lsns.last().unwrap()).await;

    // There is no follower to wait for: the node goes first, at once.
    let points = points_at_least(&archive, 1).await;
    let (first, _) = restored(&archive, &points[0], &dir, "restored1").await;
    assert_eq!((first.node, first.group), (Some(1), true));
    assert_eq!(
        first.live_references as usize,
        live(&lsns, first.position.index)
    );

    // And again once the interval has passed, with something newer.
    lsns.extend(write_refs(&nodes, 12..26).await);
    applied_everywhere(&nodes, *lsns.last().unwrap()).await;
    let points = points_at_least(&archive, 2).await;
    let (second, _) = restored(&archive, &points[1], &dir, "restored2").await;
    assert!(second.position.index > first.position.index);
    assert!(
        points[1]
            .modified
            .duration_since(points[0].modified)
            .unwrap()
            + Duration::from_millis(50)
            >= EVERY
    );
    assert_eq!(
        second.live_references as usize,
        live(&lsns, second.position.index)
    );
    let mut text = String::new();
    metrics.checkpoint_archive.render(&mut text);
    assert!(
        text.contains("hashtally_archive_checkpoints_total 2"),
        "{text}"
    );

    stop(archiver).await;
    for node in nodes {
        node.stop(&net).await;
    }
}
