use std::fs;

use std::sync::{Arc, Mutex, PoisonError};
use std::time::UNIX_EPOCH;

use super::*;
use crate::archive::{Archive, Error as ArchiveError, ObjectInfo, Stored};
use crate::test_dir::TempDir;

/// An archive in memory with the time of each object chosen by the test:
/// the archive's clock is what the plan reads.
type Objects = BTreeMap<String, (Vec<u8>, SystemTime)>;

#[derive(Clone, Default)]
struct Timed {
    objects: Arc<Mutex<Objects>>,
}

impl Timed {
    fn put_at(&self, key: &str, bytes: &[u8], secs: u64) {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.to_owned(), (bytes.to_vec(), at(secs)));
    }
}

#[allow(clippy::unused_async_trait_impl, reason = "an archive in memory")]
impl Archive for Timed {
    async fn put(&self, key: &str, path: &Path) -> Result<(), ArchiveError> {
        self.put_at(key, &fs::read(path).unwrap(), 0);
        Ok(())
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, ArchiveError> {
        self.put(key, path).await.map(|()| Stored::New)
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, ArchiveError> {
        let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
        let (bytes, _) = objects.get(key).ok_or_else(|| ArchiveError::NotFound {
            key: key.to_owned(),
        })?;
        fs::write(path, bytes).unwrap();
        Ok(bytes.len() as u64)
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, ArchiveError> {
        let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(objects.get(key).map(|(bytes, modified)| ObjectInfo {
            key: key.to_owned(),
            size: bytes.len() as u64,
            modified: *modified,
        }))
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, ArchiveError> {
        let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(objects
            .iter()
            .filter(|(key, _)| {
                key.starts_with(prefix) && start_after.is_none_or(|after| key.as_str() > after)
            })
            .map(|(key, (bytes, modified))| ObjectInfo {
                key: key.clone(),
                size: bytes.len() as u64,
                modified: *modified,
            })
            .collect())
    }

    async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
        self.objects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(key);
        Ok(())
    }
}

fn at(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_000_000 + secs)
}

/// A description of a checkpoint at `index` that the plan can read.
fn description(index: u64, term: u64) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "format": 1,
        "position": {"term": term, "node": 1, "index": index},
        "group": false,
        "taken_ms": 0,
        "archived_ms": 0,
        "generation": 1,
        "references": 0,
        "live_references": 0,
        "segments": 0,
        "postings": 0,
        "manifest": {"key": "checkpoints/manifests/x", "bytes": 0, "sha256": "x"},
        "files": [],
    }))
    .unwrap()
}

fn checkpoint(archive: &Timed, index: u64, secs: u64) {
    let key = checkpoints::point_key(checkpoints::Position {
        term: 1,
        node: 1,
        index,
    });
    archive.put_at(&key, &description(index, 1), secs);
}

fn chunk(archive: &Timed, first: u64, last: u64, tail: u32, secs: u64) {
    archive.put_at(&Chunk { first, last, tail }.key(), &[0; 100], secs);
}

/// Checkpoints at 100 (t=10), 200 (t=100) and 300 (t=190), and a log in
/// chunks of 50 from 51, one every 25 s from t=10.
fn window() -> Timed {
    let archive = Timed::default();
    for (index, secs) in [(100, 10), (200, 100), (300, 190)] {
        checkpoint(&archive, index, secs);
    }
    for n in 0..=6u64 {
        let (first, last) = (51 + n * 50, 100 + n * 50);
        chunk(&archive, first, last, last as u32, 10 + n * 30);
    }
    archive
}

async fn planned(archive: &Timed, target: Target) -> Result<Plan, Error> {
    planned_at(archive, target, at(250)).await
}

async fn planned_at(archive: &Timed, target: Target, now: SystemTime) -> Result<Plan, Error> {
    let dir = TempDir::new("plan");
    plan(archive, target, &dir.0, &Policy::DEFAULT, now).await
}

fn wanted(plan: &Plan) -> Vec<(u64, u64)> {
    plan.chunks.iter().map(|c| (c.first, c.last)).collect()
}

#[tokio::test]
async fn the_latest_point_is_the_end_of_the_log_read_from_the_newest_checkpoint() {
    let archive = window();
    let plan = planned(&archive, Target::Latest).await.unwrap();
    assert_eq!((plan.position, plan.point.index), (400, 300));
    assert_eq!(plan.archive_end, 400);
    assert_eq!(wanted(&plan), [(251, 300), (301, 350), (351, 400)]);
    // The chunk that ends at the checkpoint holds its record, to check it by.
    assert_eq!(plan.from, 300);
    assert_eq!(plan.log_bytes, 300);
}

#[tokio::test]
async fn the_newest_checkpoint_is_the_latest_point_when_the_log_stopped_before_it() {
    let archive = Timed::default();
    checkpoint(&archive, 100, 10);
    checkpoint(&archive, 500, 20);
    chunk(&archive, 1, 300, 7, 15);
    let plan = planned(&archive, Target::Latest).await.unwrap();
    assert_eq!((plan.position, plan.point.index), (500, 500));
    assert!(plan.chunks.is_empty(), "nothing to replay");
}

#[tokio::test]
async fn a_position_starts_from_the_newest_checkpoint_at_or_before_it() {
    let archive = window();
    for (target, base, from, chunks) in [
        (100, 100, 100, vec![]),
        (101, 100, 100, vec![(51, 100), (101, 150)]),
        (199, 100, 100, vec![(51, 100), (101, 150), (151, 200)]),
        (200, 200, 200, vec![]),
        (233, 200, 200, vec![(151, 200), (201, 250)]),
        (400, 300, 300, vec![(251, 300), (301, 350), (351, 400)]),
    ] {
        let plan = planned(&archive, Target::Position(target)).await.unwrap();
        assert_eq!(plan.position, target);
        assert_eq!((plan.point.index, plan.from), (base, from), "{target}");
        assert_eq!(wanted(&plan), chunks, "{target}");
    }
}

#[tokio::test]
async fn a_position_before_the_oldest_checkpoint_or_past_the_end_is_refused_by_name() {
    let archive = window();
    let e = planned(&archive, Target::Position(99)).await.unwrap_err();
    assert!(matches!(e, Error::BeforeOldest { .. }), "{e}");
    let text = e.to_string();
    assert!(
        text.contains("position 99") && text.contains("position 100"),
        "{text}"
    );
    let e = planned(&archive, Target::Position(401)).await.unwrap_err();
    assert!(matches!(e, Error::PastEnd { .. }), "{e}");
    let text = e.to_string();
    assert!(
        text.contains("position 401") && text.contains("400") && text.contains("--latest"),
        "{text}"
    );
    let e = planned(&Timed::default(), Target::Latest)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::NoCheckpoint), "{e}");
}

#[tokio::test]
async fn a_time_is_the_furthest_position_the_archive_held_at_least_a_grain_before_it() {
    let archive = window();
    // Chunk n (positions to 100 + 50n) was written at t = 10 + 30n, and the
    // checkpoints at 100 (t=10), 200 (t=100) and 300 (t=190).
    let cases: [(u64, u64); 9] = [
        // An object counts from a grain after it was written.
        (11, 100),
        (39, 100),
        (41, 150),
        (100, 200),
        (101, 250),
        (160, 300),
        (161, 350),
        (191, 400),
        (191, 400),
    ];
    for (secs, position) in cases {
        let plan = planned(&archive, Target::Time(at(secs))).await.unwrap();
        assert_eq!(plan.position, position, "t={secs}");
        assert!(plan.held_at.is_some_and(|held| held + GRAIN <= at(secs)));
    }
    // Before the first object a grain old.
    for secs in [0, 10] {
        let e = planned(&archive, Target::Time(at(secs))).await.unwrap_err();
        assert!(matches!(e, Error::BeforeOldest { .. }), "t={secs}: {e}");
    }
    // After the last, past what the archive can say.
    let last = 10 + 6 * 30;
    planned(&archive, Target::Time(at(last + 1))).await.unwrap();
    let e = planned(&archive, Target::Time(at(last + 2)))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::PastEnd { .. }), "{e}");
    assert!(e.to_string().contains("--latest"), "{e}");
}

#[tokio::test]
async fn a_late_upload_of_old_positions_cannot_move_the_map_back() {
    // A deposed leader's chunk, written at t=300, ends below what the new
    // leader had shipped by t=200.
    let archive = window();
    chunk(&archive, 101, 250, 250, 300);
    let plan = planned(&archive, Target::Time(at(301))).await.unwrap();
    assert_eq!(plan.position, 400);
    // And between, the running maximum is what it was.
    let plan = planned(&archive, Target::Time(at(250))).await.unwrap();
    assert_eq!(plan.position, 400);
}

#[tokio::test]
async fn a_hole_in_the_log_is_a_gap_that_says_how_far_the_archive_reaches() {
    let archive = window();
    archive.objects.lock().unwrap().remove(
        &Chunk {
            first: 301,
            last: 350,
            tail: 350,
        }
        .key(),
    );
    let e = planned(&archive, Target::Latest).await.unwrap_err();
    let Error::Gap {
        at,
        checkpoint,
        target,
    } = e
    else {
        panic!("{e}");
    };
    assert_eq!((at, checkpoint, target), (301, 300, 400));
    let text = Error::Gap {
        at,
        checkpoint,
        target,
    }
    .to_string();
    assert!(
        text.contains("position 301") && text.contains("--at-position 300"),
        "{text}"
    );
    // A restore that stays before the hole is fine.
    planned(&archive, Target::Position(300)).await.unwrap();
    planned(&archive, Target::Position(299)).await.unwrap();
    let e = planned(&archive, Target::Position(350)).await.unwrap_err();
    assert!(matches!(e, Error::Gap { at: 301, .. }), "{e}");
}

#[tokio::test]
async fn a_log_that_begins_after_the_checkpoint_is_a_gap_and_one_that_begins_at_it_is_not() {
    let archive = Timed::default();
    checkpoint(&archive, 100, 10);
    chunk(&archive, 101, 150, 1, 20);
    // The chunk holds nothing of position 100: it starts right after it.
    let plan = planned(&archive, Target::Latest).await.unwrap();
    assert_eq!((plan.from, plan.position), (101, 150));
    let archive = Timed::default();
    checkpoint(&archive, 100, 10);
    chunk(&archive, 103, 150, 1, 20);
    let e = planned(&archive, Target::Latest).await.unwrap_err();
    assert!(matches!(e, Error::Gap { at: 101, .. }), "{e}");
}

#[tokio::test]
async fn two_histories_in_one_archive_are_diverged() {
    let archive = window();
    chunk(&archive, 301, 350, 0xbeef, 200);
    let e = planned(&archive, Target::Latest).await.unwrap_err();
    assert!(matches!(e, Error::Diverged(_)), "{e}");
    assert!(e.to_string().contains("position 350"), "{e}");
    // A restore that does not touch them is not refused.
    planned(&archive, Target::Position(300)).await.unwrap();

    let archive = window();
    archive.put_at(
        &checkpoints::point_key(checkpoints::Position {
            term: 2,
            node: 1,
            index: 200,
        }),
        &description(200, 2),
        120,
    );
    let e = planned(&archive, Target::Position(250)).await.unwrap_err();
    assert!(matches!(e, Error::Diverged(_)), "{e}");
    assert!(e.to_string().contains("terms 1 and 2"), "{e}");
    planned(&archive, Target::Position(150)).await.unwrap();
}

const DAY: u64 = 86_400;

/// Checkpoints at 100 (day 0), 180 and 200 (day 1: the last of the day is
/// kept, so 180 is a ghost), and 300 (day 20); the log whole in chunks of 50
/// from 51, one every five days.
fn long() -> Timed {
    let archive = Timed::default();
    for (index, secs) in [(100, 0), (180, DAY + 3600), (200, DAY), (300, 20 * DAY)] {
        checkpoint(&archive, index, secs);
    }
    for n in 0..=5u64 {
        let (first, last) = (51 + n * 50, 100 + n * 50);
        chunk(&archive, first, last, last as u32, n * 5 * DAY);
    }
    archive
}

#[tokio::test]
async fn retention_limits_what_a_restore_may_target_to_what_the_archive_keeps() {
    let archive = long();
    // Day 25: the window opens at day 11, so 300 is in it, 200 is its anchor
    // (the log is kept from 200), 100 is the last of its day and so is 200,
    // and 180 is neither: a description that is listed and nothing more.
    let now = at(25 * DAY);
    let ask = |target| planned_at(&archive, target, now);

    // From the anchor on, every position, from the newest kept checkpoint
    // at or before it, and the latest point.
    let plan = ask(Target::Position(250)).await.unwrap();
    assert_eq!((plan.point.index, plan.position), (200, 250));
    // The chunk with the checkpoint's own record, and the one after it.
    assert_eq!(plan.chunks.len(), 2);
    let plan = ask(Target::Position(200)).await.unwrap();
    assert_eq!((plan.point.index, plan.chunks.len()), (200, 0));
    let plan = ask(Target::Latest).await.unwrap();
    assert_eq!((plan.point.index, plan.position), (300, 350));

    // Below it, the kept checkpoints' own positions and nothing near them.
    let plan = ask(Target::Position(100)).await.unwrap();
    assert_eq!((plan.point.index, plan.chunks.len()), (100, 0));
    for position in [101, 150, 190, 199] {
        let error = ask(Target::Position(position)).await.expect_err("outside");
        assert!(matches!(error, Error::Outside(_)), "{error}");
        let message = error.to_string();
        assert!(
            message.contains(&position.to_string()) && message.contains("from position 200"),
            "{message}"
        );
    }
    // 180 is listed and is not kept: it is not a place to start from.
    let error = ask(Target::Position(180)).await.expect_err("a ghost");
    assert!(matches!(error, Error::Outside(_)), "{error}");
    assert!(error.to_string().contains("100 and 200"), "{error}");
    let error = ask(Target::Position(99)).await.expect_err("before");
    assert!(
        matches!(error, Error::BeforeOldest { oldest: 100, .. }),
        "{error}"
    );

    // A time is promised in the window only; before it, a position names
    // what is kept.
    let error = ask(Target::Time(at(2 * DAY)))
        .await
        .expect_err("before the window");
    assert!(matches!(error, Error::Outside(_)), "{error}");
    assert!(error.to_string().contains("window opens"), "{error}");
    let plan = ask(Target::Time(at(16 * DAY))).await.unwrap();
    assert_eq!((plan.point.index, plan.position), (200, 250));
    // A policy that keeps a longer window keeps what a shorter one let go.
    let dir = TempDir::new("plan");
    let policy = Policy {
        window: Duration::from_secs(30 * DAY),
        ..Policy::DEFAULT
    };
    let longer = super::plan(&archive, Target::Position(150), &dir.0, &policy, now)
        .await
        .unwrap();
    assert_eq!(longer.point.index, 100);
}

async fn planned_from(
    archive: &Timed,
    target: Target,
    base: Option<u64>,
    policy: &Policy,
    now: SystemTime,
) -> Result<Plan, Error> {
    let dir = TempDir::new("plan");
    plan_from(archive, target, base, &dir.0, policy, now).await
}

#[tokio::test]
async fn a_restore_may_start_from_an_older_kept_checkpoint_and_reads_the_log_from_it() {
    let archive = window();
    let now = at(250);
    for (target, base, chunks) in [
        // The checkpoint at 100 for position 233: the chunks 51 to 250.
        (
            Target::Position(233),
            100,
            vec![(51, 100), (101, 150), (151, 200), (201, 250)],
        ),
        (Target::Position(233), 200, vec![(151, 200), (201, 250)]),
        (
            Target::Position(300),
            100,
            (51..=300).step_by(50).map(|f| (f, f + 49)).collect(),
        ),
        (
            Target::Latest,
            200,
            vec![(151, 200), (201, 250), (251, 300), (301, 350), (351, 400)],
        ),
    ] {
        let plan = planned_from(&archive, target, Some(base), &Policy::DEFAULT, now)
            .await
            .unwrap();
        assert_eq!(plan.point.index, base, "{target:?}");
        assert_eq!(wanted(&plan), chunks, "{target:?} from {base}");
        let default = planned(&archive, target).await.unwrap();
        assert_eq!(plan.position, default.position, "the same position");
        assert!(plan.chunks.len() >= default.chunks.len());
    }
    // A base that is the checkpoint the default would choose changes nothing.
    let same = planned_from(
        &archive,
        Target::Position(233),
        Some(200),
        &Policy::DEFAULT,
        now,
    )
    .await
    .unwrap();
    assert_eq!(
        same.point.index,
        planned(&archive, Target::Position(233))
            .await
            .unwrap()
            .point
            .index
    );
    // A time is resolved to a position first, and then read from the base.
    let time = planned_from(
        &archive,
        Target::Time(at(120)),
        Some(100),
        &Policy::DEFAULT,
        now,
    )
    .await
    .unwrap();
    assert_eq!(time.point.index, 100);
}

#[tokio::test]
async fn a_base_that_is_no_kept_checkpoint_or_is_after_the_target_is_refused_by_name() {
    let archive = window();
    let now = at(250);
    let e = planned_from(
        &archive,
        Target::Position(233),
        Some(150),
        &Policy::DEFAULT,
        now,
    )
    .await
    .unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    let text = e.to_string();
    assert!(
        text.contains("--from-checkpoint 150")
            && text.contains("keeps no checkpoint")
            && text.contains("100, 200, 300"),
        "{text}"
    );
    let e = planned_from(
        &archive,
        Target::Position(233),
        Some(300),
        &Policy::DEFAULT,
        now,
    )
    .await
    .unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    assert!(e.to_string().contains("after the target"), "{e}");
}

#[tokio::test]
async fn a_base_below_the_log_floor_serves_only_its_own_position() {
    // Checkpoints on three days; the window is an hour, so the log is kept
    // from the checkpoint at 200 and the one at 100 is kept as its day's last.
    let archive = Timed::default();
    for (index, secs) in [(100, 10), (200, 100_000), (300, 200_000)] {
        checkpoint(&archive, index, secs);
    }
    chunk(&archive, 151, 250, 250, 100_010);
    chunk(&archive, 251, 350, 350, 200_010);
    let policy = Policy {
        window: Duration::from_hours(1),
        margin: Duration::ZERO,
        ..Policy::DEFAULT
    };
    let now = at(200_100);
    let kept = planned_from(&archive, Target::Position(250), None, &policy, now)
        .await
        .unwrap();
    assert_eq!(kept.point.index, 200);
    let e = planned_from(&archive, Target::Position(250), Some(100), &policy, now)
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Usage(_)), "{e}");
    assert!(
        e.to_string().contains("--from-checkpoint 100")
            && e.to_string().contains("below position 200"),
        "{e}"
    );
    // Its own position needs no log, so it can be had from it.
    let own = planned_from(&archive, Target::Position(100), Some(100), &policy, now)
        .await
        .unwrap();
    assert_eq!((own.point.index, own.position), (100, 100));
    assert_eq!(own.chunks.len(), 0);
}
