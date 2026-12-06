//! A writer saving a catalog directory while other threads read it: every
//! catalog a reader maps, directly or through a replica, is one the writer
//! saved, and no read fails because a save happened during it.

#![cfg(feature = "mmap")]

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use hashtally::{Catalog, CatalogStore, Query, Scratch, SearchOptions, replica};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hashtally-concurrent-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const HASHES: u64 = 300;

fn rows(rng: &mut Rng) -> Vec<(u32, u32)> {
    let n = 20 + rng.below(40) as usize;
    (0..n)
        .map(|_| (rng.below(HASHES) as u32, rng.below(2_000) as u32))
        .collect()
}

/// What tells two catalogs apart here: their counts and what a fixed
/// query finds in them.
type State = (usize, usize, usize, Vec<(u32, u32, i64, u32)>);

fn state(catalog: &Catalog) -> State {
    let query = Query::from_pairs((0..HASHES as u32).map(|h| (h, h % 50)), Some(8));
    let mut options = SearchOptions::default();
    options.min_total_votes = 1;
    let found = catalog
        .search(&query, &options, &mut Scratch::new())
        .expect("a search");
    (
        catalog.reference_count(),
        catalog.live_count(),
        catalog.posting_count(),
        found
            .iter()
            .map(|c| (c.reference, c.total_votes, c.delta, c.votes))
            .collect(),
    )
}

/// What the readers saw, and the errors they met.
#[derive(Default)]
struct Seen {
    states: Vec<State>,
    errors: Vec<String>,
    reads: usize,
}

fn reader(dir: &Path, done: &AtomicBool, seen: &Mutex<Seen>) {
    while !done.load(Relaxed) {
        let read = Catalog::map_dir(dir).map(|catalog| state(&catalog));
        let mut seen = seen.lock().unwrap();
        seen.reads += 1;
        match read {
            Ok(state) => seen.states.push(state),
            Err(e) => seen.errors.push(format!("map_dir: {e}")),
        }
    }
}

fn follower(src: &Path, dst: &Path, done: &AtomicBool, seen: &Mutex<Seen>) {
    while !done.load(Relaxed) {
        let read = replica::sync(src, dst)
            .map_err(|e| format!("sync: {e}"))
            .and_then(|_| {
                let catalog =
                    Catalog::map_dir_trusted(dst).map_err(|e| format!("replica map: {e}"))?;
                let state = state(&catalog);
                drop(catalog);
                replica::prune(dst).map_err(|e| format!("prune: {e}"))?;
                Ok(state)
            });
        let mut seen = seen.lock().unwrap();
        seen.reads += 1;
        match read {
            Ok(state) => seen.states.push(state),
            Err(e) => seen.errors.push(e),
        }
    }
}

#[test]
fn readers_see_only_saved_catalogs_while_a_writer_saves() {
    let scratch = TempDir::new("readers");
    let dir = scratch.0.join("primary");
    let copy = scratch.0.join("replica");
    let mut rng = Rng(0x5EED_CAFE_F00D_0001);

    let mut store = CatalogStore::create(&dir).expect("a new store");
    // Every merge goes to a file, so saves add and remove files.
    store.set_spill_postings(0);
    for _ in 0..10 {
        store.add(rows(&mut rng)).expect("an addition");
    }
    store.save().expect("the first save");
    let saved = Arc::new(Mutex::new(vec![state(store.catalog())]));

    let done = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(Seen::default()));
    let readers: Vec<_> = (0..2)
        .map(|_| {
            let (dir, done, seen) = (dir.clone(), done.clone(), seen.clone());
            std::thread::spawn(move || reader(&dir, &done, &seen))
        })
        .chain([{
            let (dir, copy, done, seen) = (dir.clone(), copy.clone(), done.clone(), seen.clone());
            std::thread::spawn(move || follower(&dir, &copy, &done, &seen))
        }])
        .collect();

    let rounds = std::env::var("HASHTALLY_SAVES").map_or(200, |s| s.parse().expect("a count"));
    for i in 0..rounds {
        for _ in 0..=rng.below(2) {
            store.add(rows(&mut rng)).expect("an addition");
        }
        if rng.below(3) == 0 {
            let id = rng.below(store.catalog().reference_count() as u64) as u32;
            store.remove(id);
        }
        match i % 25 {
            12 => store.compact_deltas().expect("a merge of the deltas"),
            24 => store.compact().expect("a full merge"),
            _ => {}
        }
        store.save().expect("a save");
        saved.lock().unwrap().push(state(store.catalog()));
    }
    // Let the readers see the last generation, then stop them.
    std::thread::sleep(std::time::Duration::from_millis(50));
    done.store(true, Relaxed);
    for reader in readers {
        reader.join().expect("a reader");
    }

    let saved: HashSet<State> = saved.lock().unwrap().iter().cloned().collect();
    let seen = seen.lock().unwrap();
    assert!(
        seen.errors.is_empty(),
        "{} of {} reads failed, first: {:?}",
        seen.errors.len(),
        seen.reads,
        seen.errors.first()
    );
    let distinct: HashSet<&State> = seen.states.iter().collect();
    for state in &distinct {
        assert!(
            saved.contains(*state),
            "a read saw a catalog never saved: {:?}",
            &state.0..
        );
    }
    eprintln!(
        "{rounds} saves, {} reads, {} distinct catalogs seen",
        seen.reads,
        distinct.len()
    );
}
