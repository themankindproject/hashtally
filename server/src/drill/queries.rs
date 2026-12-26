//! The fixed searches of a drill: derived from the restored catalog, so that
//! they find something, and the same on every side that is held to them.
//!
//! A search is a clip of a reference's own rows with their times moved to
//! another origin, which is what a real clip looks like to the catalog: its
//! best bin is the offset, and its source reference should be the first
//! candidate. One search in five is noise (random hashes), which must find
//! nothing or the same nothing everywhere. The references are taken evenly
//! along the sorted keys from a place the seed chooses, and the rows of all of
//! them are gathered in one pass over the postings, on every core.

use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use hashtally::{Catalog, MappedDir, Segment};

use super::Rng;

/// Rows of a clip.
const CLIP_ROWS: usize = 500;
/// Rows of a noise search.
const NOISE_ROWS: usize = 300;
/// Hashes of a segment a thread takes at a time: a few hundred thousand
/// postings.
const TASK_HASHES: usize = 1 << 15;
/// The slot of a reference that no clip is cut from.
const NONE: u32 = u32::MAX;

/// One search: its body, and the reference it is a clip of.
#[derive(Clone, Debug)]
pub(super) struct Query {
    /// The `(hash, time)` rows as the API takes them: little-endian `u32` pairs.
    pub(super) body: Vec<u8>,
    /// The key of the reference it was cut from; none for noise.
    pub(super) source: Option<[u8; 16]>,
}

/// `count` searches derived from the catalog in `dir` and `seed`; at most
/// `threads` threads read the postings.
///
/// # Errors
///
/// The directory cannot be mapped.
pub(super) fn derive(
    dir: &Path,
    count: usize,
    seed: u64,
    threads: usize,
) -> Result<Vec<Query>, String> {
    let mapped = MappedDir::map_trusted(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let (catalog, keys) = (&mapped.catalog, &mapped.keys);
    let mut live: Vec<([u8; 16], u32)> = (0..catalog.reference_count())
        .filter_map(|id| {
            let id = u32::try_from(id).ok()?;
            let key = keys.key(id)?;
            catalog.is_live(id).then_some((*key, id))
        })
        .collect();
    live.sort_unstable();
    let noise = if live.is_empty() { count } else { count / 5 };
    let clips = count - noise;

    // The references the clips are cut from, evenly along the keys from a place
    // the seed picks.
    let start = if live.is_empty() {
        0
    } else {
        usize::try_from(seed % live.len() as u64).unwrap_or(0)
    };
    let chosen: Vec<u32> = (0..clips)
        .map(|j| live[(start + j * live.len() / clips.max(1)) % live.len()].1)
        .collect();
    let mut slot_of = vec![NONE; catalog.reference_count()];
    let mut slots = 0usize;
    for &id in &chosen {
        if slot_of[id as usize] == NONE {
            slot_of[id as usize] = u32::try_from(slots).map_err(|_| "too many references")?;
            slots += 1;
        }
    }
    let rows_of = gather(catalog, &slot_of, slots, threads);

    let mut queries = Vec::with_capacity(count);
    for (j, &id) in chosen.iter().enumerate() {
        let rows = &rows_of[slot_of[id as usize] as usize];
        let key = *keys.key(id).ok_or("a live reference without a key")?;
        // A window of the reference's own rows, from a third of the way in,
        // moved to another origin.
        let len = rows.len().min(CLIP_ROWS);
        let window = &rows[(rows.len() - len) / 3..][..len];
        let origin = window.first().map_or(0, |&(_, time)| time);
        let shift = 1_000 + u32::try_from(j).unwrap_or(0);
        queries.push(Query {
            body: window
                .iter()
                .flat_map(|&(hash, time)| row_bytes(hash, time - origin + shift))
                .collect(),
            source: Some(key),
        });
    }
    let mut rng = Rng::new(seed ^ 0x51ED_270B);
    for j in 0..noise {
        queries.push(Query {
            body: (0..NOISE_ROWS)
                .flat_map(|n| {
                    row_bytes(
                        (rng.next() >> 32) as u32,
                        u32::try_from(n * 7 + j).unwrap_or(0),
                    )
                })
                .collect(),
            source: None,
        });
    }
    Ok(queries)
}

/// The rows of the references that have a slot (`slot_of` gives each id its slot
/// or [`NONE`]), each reference's sorted and without repeats: one pass over every
/// posting, on up to `threads` threads that each take a stretch of a segment's
/// hashes at a time (the largest segment holds nearly everything, so a thread
/// to a segment would be one thread).
fn gather(
    catalog: &Catalog,
    slot_of: &[u32],
    slots: usize,
    threads: usize,
) -> Vec<Vec<(u32, u32)>> {
    let segments: Vec<&Segment> = catalog.segments().collect();
    let tasks: Vec<(usize, usize, usize)> = segments
        .iter()
        .enumerate()
        .flat_map(|(i, segment)| {
            let hashes = segment.hashes().len();
            (0..hashes)
                .step_by(TASK_HASHES)
                .map(move |from| (i, from, (from + TASK_HASHES).min(hashes)))
        })
        .collect();
    let next = AtomicUsize::new(0);
    let workers = threads.clamp(1, tasks.len().max(1));
    let gathered: Vec<Vec<Vec<(u32, u32)>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let (tasks, segments, next) = (&tasks, &segments, &next);
                scope.spawn(move || {
                    let mut rows = vec![Vec::new(); slots];
                    while let Some(&(i, from, to)) = tasks.get(next.fetch_add(1, Relaxed)) {
                        let segment = segments[i];
                        for &hash in &segment.hashes()[from..to] {
                            let Some(run) = segment.run(hash) else {
                                continue;
                            };
                            for (reference, time) in run.iter() {
                                let slot = slot_of[reference as usize];
                                if slot != NONE {
                                    rows[slot as usize].push((hash, time));
                                }
                            }
                        }
                    }
                    rows
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_default())
            .collect()
    });
    let mut rows_of: Vec<Vec<(u32, u32)>> = vec![Vec::new(); slots];
    for part in gathered {
        for (slot, rows) in part.into_iter().enumerate() {
            rows_of[slot].extend(rows);
        }
    }
    for rows in &mut rows_of {
        rows.sort_unstable_by_key(|&(hash, time)| (time, hash));
        rows.dedup();
    }
    rows_of
}

fn row_bytes(hash: u32, time: u32) -> [u8; 8] {
    let mut row = [0; 8];
    row[..4].copy_from_slice(&hash.to_le_bytes());
    row[4..].copy_from_slice(&time.to_le_bytes());
    row
}
