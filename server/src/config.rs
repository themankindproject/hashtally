//! Command-line configuration.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use hashtally::SearchOptions;

/// Where the catalog comes from.
#[derive(Clone, Debug)]
pub enum Source {
    /// A catalog directory, mapped with `Catalog::map_dir` and reloaded
    /// when its manifest changes. With `sync_from`, the directory is this
    /// node's own copy of the directory at that path, brought up to it with
    /// `replica::sync` before every check and pruned after every reload.
    Dir {
        /// The directory served.
        path: PathBuf,
        /// The writer's directory this one copies, if any.
        sync_from: Option<PathBuf>,
    },
    /// A catalog snapshot file, mapped with `Catalog::map_from` and
    /// reloaded when a new file takes its name.
    Snapshot(PathBuf),
}

/// Everything the server is told at start.
#[derive(Clone, Debug)]
pub struct Config {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// The catalog served.
    pub source: Source,
    /// Run every check of a load, which reads every posting, instead of
    /// the trusted load. A directory filled by `replica::sync` was checked
    /// file by file as it was copied.
    pub verify: bool,
    /// How often the source is looked at for a new catalog.
    pub poll: Duration,
    /// Threads that run searches, each with its own scratch.
    pub search_threads: usize,
    /// Searches that may wait for a thread; past that a search is refused
    /// with 503 at once.
    pub queue: usize,
    /// Threads of the async runtime, which only parses and answers.
    pub io_threads: usize,
    /// The longest a search may take from arrival to answer. A request can
    /// ask for less with an `x-deadline-ms` header, never for more.
    pub deadline: Duration,
    /// The lowest vote floor a search runs with, whatever it asks for: a
    /// floor of 0 or 1 makes every reference a survivor.
    pub min_floor: u32,
    /// The floor's base for `vote_floor` when a request names none.
    pub floor_base: u32,
    /// The floor's density for `vote_floor` when a request names none.
    pub floor_density: f64,
    /// Times kept per query hash unless a request says otherwise; `None`
    /// keeps all.
    pub max_times: Option<usize>,
    /// `SearchOptions::max_votes` of every search.
    pub max_votes: usize,
    /// The largest request body accepted, in bytes.
    pub max_body: usize,
    /// A search thread gives back the buffers of its scratch when they hold
    /// more than this many bytes beyond its counters after a search.
    pub scratch_limit: usize,
    /// How long the server keeps answering after a shutdown signal, while
    /// it reports itself not ready, so that load balancers stop sending.
    pub drain: Duration,
}

impl Config {
    /// The defaults, for `source`.
    pub fn new(source: Source) -> Self {
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            source,
            verify: false,
            poll: Duration::from_secs(2),
            search_threads: threads,
            queue: threads * 8,
            io_threads: 2,
            deadline: Duration::from_secs(1),
            min_floor: 2,
            floor_base: 16,
            floor_density: 0.02,
            max_times: Some(64),
            max_votes: SearchOptions::default().max_votes,
            max_body: 8 << 20,
            scratch_limit: 256 << 20,
            drain: Duration::ZERO,
        }
    }

    /// Read the command line, without the program name. `Ok(None)` asks
    /// for the usage text.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let mut args = args.into_iter();
        let (mut dir, mut snapshot, mut sync_from) = (None, None, None);
        let mut config = Self::new(Source::Snapshot(PathBuf::new()));
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--dir" => dir = Some(PathBuf::from(value()?)),
                "--snapshot" => snapshot = Some(PathBuf::from(value()?)),
                "--sync-from" => sync_from = Some(PathBuf::from(value()?)),
                "--listen" => config.listen = parse(&flag, &value()?)?,
                "--verify" => config.verify = true,
                "--poll-ms" => config.poll = millis(&flag, &value()?)?,
                "--search-threads" => config.search_threads = parse(&flag, &value()?)?,
                "--queue" => config.queue = parse(&flag, &value()?)?,
                "--io-threads" => config.io_threads = parse(&flag, &value()?)?,
                "--deadline-ms" => config.deadline = millis(&flag, &value()?)?,
                "--min-floor" => config.min_floor = parse(&flag, &value()?)?,
                "--floor-base" => config.floor_base = parse(&flag, &value()?)?,
                "--floor-density" => config.floor_density = parse(&flag, &value()?)?,
                "--max-times" => {
                    let n: usize = parse(&flag, &value()?)?;
                    config.max_times = (n > 0).then_some(n);
                }
                "--max-votes" => config.max_votes = parse(&flag, &value()?)?,
                "--max-body" => config.max_body = parse(&flag, &value()?)?,
                "--scratch-limit" => config.scratch_limit = parse(&flag, &value()?)?,
                "--drain-ms" => config.drain = millis(&flag, &value()?)?,
                "-h" | "--help" => return Ok(None),
                other => return Err(format!("unknown argument {other}")),
            }
        }
        config.source = match (dir, snapshot, sync_from) {
            (Some(path), None, sync_from) => Source::Dir { path, sync_from },
            (None, Some(path), None) => Source::Snapshot(path),
            (None, Some(_), Some(_)) => return Err("--sync-from goes with --dir".into()),
            (None, None, _) => return Err("one of --dir or --snapshot is needed".into()),
            (Some(_), Some(_), _) => return Err("--dir and --snapshot exclude each other".into()),
        };
        if config.search_threads == 0 || config.io_threads == 0 {
            return Err("thread counts must be at least 1".into());
        }
        Ok(Some(config))
    }
}

/// The usage text.
pub const USAGE: &str = "\
usage: hashtally-server (--dir DIR [--sync-from SRC] | --snapshot FILE) [options]

source
  --dir DIR             serve the catalog directory DIR, reloaded when its manifest changes
  --sync-from SRC       copy the catalog directory SRC into DIR before every check
                        (replica::sync), and prune DIR after every reload
  --snapshot FILE       serve a catalog snapshot, reloaded when a new file takes its name
  --verify              run every check of a load instead of the trusted load
  --poll-ms N           look for a new catalog every N ms (2000)

serving
  --listen ADDR         address to listen on (127.0.0.1:8080)
  --search-threads N    threads that run searches (one per core)
  --queue N             searches that may wait for a thread before 503 (8 per thread)
  --io-threads N        threads that parse and answer requests (2)
  --deadline-ms N       the longest a search may take, arrival to answer (1000)
  --max-body N          largest request body in bytes (8388608)
  --drain-ms N          keep answering for N ms after SIGTERM while not ready (0)

search
  --min-floor N         lowest vote floor a search runs with (2)
  --floor-base N        vote_floor base when a request names no floor (16)
  --floor-density X     vote_floor density when a request names no floor (0.02)
  --max-times N         times kept per query hash, 0 for all (64)
  --max-votes N         SearchOptions::max_votes (67108864)
  --scratch-limit N     bytes of scratch a search thread keeps beyond its counters (268435456)
";

fn parse<T: FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("{flag}: cannot read {value:?}"))
}

fn millis(flag: &str, value: &str) -> Result<Duration, String> {
    parse(flag, value).map(Duration::from_millis)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Result<Option<Config>, String> {
        Config::from_args(line.split_whitespace().map(String::from))
    }

    #[test]
    fn a_command_line_reads_into_a_config() {
        let config = args("--dir /c --sync-from /w --listen 0.0.0.0:9000 --max-times 0 --deadline-ms 250 --verify")
            .unwrap()
            .unwrap();
        assert!(matches!(
            &config.source,
            Source::Dir { path, sync_from: Some(from) } if path == &PathBuf::from("/c") && from == &PathBuf::from("/w")
        ));
        assert_eq!(config.listen, SocketAddr::from(([0, 0, 0, 0], 9000)));
        assert_eq!(config.max_times, None);
        assert_eq!(config.deadline, Duration::from_millis(250));
        assert!(config.verify);
        let config = args("--snapshot /s.afc").unwrap().unwrap();
        assert!(matches!(config.source, Source::Snapshot(_)));
        assert_eq!(config.max_times, Some(64));
        assert!(args("--help").unwrap().is_none());
    }

    #[test]
    fn a_bad_command_line_is_refused() {
        for line in [
            "",
            "--dir /c --snapshot /s",
            "--snapshot /s --sync-from /w",
            "--dir",
            "--dir /c --queue many",
            "--dir /c --search-threads 0",
            "--dir /c --bogus",
        ] {
            assert!(args(line).is_err(), "{line:?}");
        }
    }
}
