//! Time and memory of the archive backends: one file of the given size is
//! put and fetched back, and the time, the rate and the process's peak
//! memory (Linux's `VmHWM`) are printed. The point is the last: it does not
//! grow with the size of the file.
//!
//! ```text
//! cargo run --release --example archive_throughput -- dir 512
//! HASHTALLY_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \
//!     cargo run --release --example archive_throughput -- s3 512 [PART_MIB [PARALLEL]]
//! ```
//!
//! The S3 form reads the same environment as `tests/archive.rs`. A file of
//! the size is written to the temporary directory and removed at the end,
//! with the object it made.

use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use hashtally_server::archive::{Archive, Credentials, DirArchive, S3Archive, S3Config};

const MIB: usize = 1024 * 1024;

/// The process's peak resident memory in MiB, from `/proc`.
fn peak_mib() -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let kib: f64 = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse()
        .ok()?;
    Some(kib / 1024.0)
}

fn show_peak() -> String {
    peak_mib().map_or_else(|| "n/a".to_owned(), |m| format!("{m:.1} MiB"))
}

/// Write `mib` MiB of pseudo-random bytes, a megabyte at a time.
fn write_file(path: &Path, mib: usize) -> std::io::Result<()> {
    let mut out = File::create(path)?;
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut chunk = vec![0u8; MIB];
    for _ in 0..mib {
        for word in chunk.as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *word = state.to_le_bytes();
        }
        out.write_all(&chunk)?;
    }
    out.sync_all()
}

/// FNV-1a of a file, read a megabyte at a time.
fn fingerprint(path: &Path) -> std::io::Result<u64> {
    let mut file = File::open(path)?;
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    let mut chunk = vec![0u8; MIB];
    loop {
        let n = file.read(&mut chunk)?;
        if n == 0 {
            return Ok(hash);
        }
        for b in &chunk[..n] {
            hash = (hash ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
}

async fn run<A: Archive>(archive: &A, dir: &Path, mib: usize) -> Result<(), String> {
    let (src, dest) = (dir.join("source"), dir.join("fetched"));
    write_file(&src, mib).map_err(|e| e.to_string())?;
    let before = show_peak();
    let key = "bench/object";

    let t = Instant::now();
    archive.put(key, &src).await.map_err(|e| e.to_string())?;
    let put = t.elapsed();
    let after_put = show_peak();

    let t = Instant::now();
    let size = archive.get(key, &dest).await.map_err(|e| e.to_string())?;
    let get = t.elapsed();
    let after_get = show_peak();

    let same = fingerprint(&src).map_err(|e| e.to_string())?
        == fingerprint(&dest).map_err(|e| e.to_string())?;
    archive.delete(key).await.map_err(|e| e.to_string())?;
    let rate = |d: std::time::Duration| mib as f64 / d.as_secs_f64();
    println!(
        "{mib} MiB   put {put:.2?} ({:.0} MiB/s)   get {get:.2?} ({:.0} MiB/s)",
        rate(put),
        rate(get)
    );
    println!("peak memory   before {before}   after put {after_put}   after get {after_get}");
    println!("fetched {size} bytes, identical: {same}");
    if same {
        Ok(())
    } else {
        Err("the fetched file differs".to_owned())
    }
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let backend = args
        .next()
        .ok_or("usage: archive_throughput dir|s3 MIB [PART_MIB [PARALLEL]]")?;
    let mib: usize = args
        .next()
        .ok_or("no size")?
        .parse()
        .map_err(|e| format!("size: {e}"))?;
    let scratch: PathBuf =
        std::env::temp_dir().join(format!("hashtally-archive-bench-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).map_err(|e| e.to_string())?;
    let done = match backend.as_str() {
        "dir" => {
            let archive = DirArchive::open(scratch.join("archive")).map_err(|e| e.to_string())?;
            run(&archive, &scratch, mib).await
        }
        "s3" => {
            let var = |name: &str, default: &str| {
                std::env::var(name).unwrap_or_else(|_| default.to_owned())
            };
            let mut config = S3Config::new(var("HASHTALLY_TEST_S3_BUCKET", "hashtally-test"));
            config.endpoint = Some(
                std::env::var("HASHTALLY_TEST_S3_ENDPOINT")
                    .map_err(|_| "set HASHTALLY_TEST_S3_ENDPOINT")?,
            );
            config.credentials = Some(Credentials::new(
                var("HASHTALLY_TEST_S3_ACCESS_KEY", "minioadmin"),
                var("HASHTALLY_TEST_S3_SECRET_KEY", "minioadmin"),
            ));
            config.prefix = format!("bench-{}", std::process::id());
            if let Some(part) = args.next() {
                config.part_size =
                    part.parse::<u64>().map_err(|e| format!("part: {e}"))? * MIB as u64;
            }
            if let Some(parallel) = args.next() {
                config.parallel_parts = parallel.parse().map_err(|e| format!("parallel: {e}"))?;
            }
            println!(
                "part {} MiB, {} in flight",
                config.part_size / MIB as u64,
                config.parallel_parts
            );
            let archive = S3Archive::new(config).map_err(|e| e.to_string())?;
            run(&archive, &scratch, mib).await
        }
        other => Err(format!("unknown backend {other:?}")),
    };
    let _ = std::fs::remove_dir_all(&scratch);
    done
}
