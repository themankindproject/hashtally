//! A synthetic export for `hashtally-server import`: ClickHouse's
//! RowBinaryWithNamesAndTypes of `audio_id UUID, hash UInt32, t_anchor
//! UInt32, index_version UInt64`, grouped by `audio_id` with the versions of
//! each ascending, as the export query gives it.
//!
//! ```text
//! cargo run --release --example synthetic_export -- ROWS FILE [HASHES]
//! ```
//!
//! writes about `ROWS` rows to `FILE` (`-` is the standard output, 32 bytes
//! a row): references of 500 to 7,500 rows each (4,000 on average, as
//! bvrm's catalog has), one in 5,000 of 1,000,000 rows, the most a
//! reference has; hashes drawn from `HASHES` distinct values spread over
//! 32 bits (a twentieth of `ROWS` unless given, which makes a catalog of
//! about 4.5 bytes a posting, as the real one is; 0 draws every hash
//! afresh, a catalog with as many distinct hashes as it can have and four
//! times the size); and every sixth reference exported at an older version
//! first, with other rows, as a `ReplacingMergeTree` that has not merged
//! yet still holds them. The data is the same for the same arguments.

use std::fs::File;
use std::io::{self, BufWriter, Write};

/// A small deterministic generator (splitmix64).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// The rows of one reference: `count` rows, times growing from 0, hashes
/// among `hashes` values (0: any).
fn write_rows(
    out: &mut impl Write,
    rng: &mut Rng,
    wire: &[u8; 16],
    version: u64,
    (count, hashes): (u64, u64),
) -> io::Result<()> {
    let mut time = 0u32;
    for _ in 0..count {
        time += 1 + (rng.next() % 8) as u32;
        let hash = if hashes == 0 {
            rng.next() as u32
        } else {
            Rng(rng.next() % hashes).next() as u32
        };
        let mut row = [0u8; 32];
        row[..16].copy_from_slice(wire);
        row[16..20].copy_from_slice(&hash.to_le_bytes());
        row[20..24].copy_from_slice(&time.to_le_bytes());
        row[24..].copy_from_slice(&version.to_le_bytes());
        out.write_all(&row)?;
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let (Some(rows), Some(file)) = (args.next(), args.next()) else {
        eprintln!("usage: synthetic_export ROWS FILE");
        std::process::exit(2);
    };
    let rows: u64 = rows.parse().expect("ROWS is a number");
    let hashes: u64 = args
        .next()
        .map_or(rows / 20, |n| n.parse().expect("HASHES is a number"));
    let sink: Box<dyn Write> = if file == "-" {
        Box::new(io::stdout().lock())
    } else {
        Box::new(File::create(&file)?)
    };
    let mut out = BufWriter::with_capacity(4 << 20, sink);

    out.write_all(&[4])?;
    for text in [
        "audio_id",
        "hash",
        "t_anchor",
        "index_version",
        "UUID",
        "UInt32",
        "UInt32",
        "UInt64",
    ] {
        out.write_all(&[text.len() as u8])?;
        out.write_all(text.as_bytes())?;
    }

    let mut rng = Rng(0x5EED_1234);
    let (mut written, mut references) = (0u64, 0u64);
    while written < rows {
        references += 1;
        let mut wire = [0u8; 16];
        wire[..8].copy_from_slice(&rng.next().to_le_bytes());
        wire[8..].copy_from_slice(&rng.next().to_le_bytes());
        let count = if references % 5_000 == 0 {
            1_000_000
        } else {
            500 + rng.next() % 7_000
        };
        // A millisecond clock, as bvrm's versions are.
        let version = 1_785_000_000_000 + references * 1_000;
        if references % 6 == 0 {
            let old = 500 + rng.next() % 7_000;
            write_rows(&mut out, &mut rng, &wire, version - 500, (old, hashes))?;
            written += old;
        }
        write_rows(&mut out, &mut rng, &wire, version, (count, hashes))?;
        written += count;
    }
    out.flush()?;
    eprintln!("{references} references, {written} rows");
    Ok(())
}
