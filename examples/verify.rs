//! Check a catalog directory without opening it, and say how fast.
//!
//! ```bash
//! cargo run --release --features mmap --example verify -- <dir> [threads]
//! ```
//!
//! Prints every fault [`hashtally::verify::dir`] finds, one a line, then the
//! files and bytes that passed and the rate. Exits with status 1 when there
//! is a fault. The checks run on every core unless `threads` caps them
//! ([`hashtally::set_max_threads`]). The rate is of the files read through the
//! page cache: a directory the cache holds is checked at the speed of the
//! cores, and one it does not at the speed of the disk (empty the cache
//! first to time that).

use std::process::ExitCode;
use std::time::Instant;

use hashtally::verify;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(dir) = args.next() else {
        eprintln!("usage: verify <catalog directory> [threads]");
        return ExitCode::from(2);
    };
    if let Some(threads) = args.next() {
        hashtally::set_max_threads(threads.parse().expect("a number of threads"));
    }
    let start = Instant::now();
    let report = verify::dir(&dir);
    let seconds = start.elapsed().as_secs_f64();
    for fault in &report.faults {
        println!("fault: {fault}");
    }
    if let Some(manifest) = &report.manifest {
        println!(
            "manifest: generation {}, {} references ({} live), {} segments",
            manifest.generation(),
            manifest.reference_count(),
            manifest.live_count(),
            manifest.entries().len()
        );
    }
    println!(
        "{} files, {:.2} GiB verified in {seconds:.2} s: {:.0} MB/s",
        report.files_verified,
        report.bytes_verified as f64 / (1u64 << 30) as f64,
        report.bytes_verified as f64 / seconds / 1e6
    );
    if report.is_clean() {
        println!("clean");
        ExitCode::SUCCESS
    } else {
        println!("{} faults", report.faults.len());
        ExitCode::FAILURE
    }
}
