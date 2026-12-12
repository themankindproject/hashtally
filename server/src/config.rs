//! Command-line and file configuration.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use hashtally::SearchOptions;
use serde::Deserialize;

use crate::log::Log;
use crate::preset::{Presets, Settings};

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
    /// reloaded when a new file takes its name. A snapshot holds no keys.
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
    /// Serve a catalog some of whose live references have no key, with
    /// `"key": null` for them. Callers cannot use such a catalog, so the
    /// server refuses it, at start and at a reload, unless this is set: it
    /// is for benchmarks and for snapshots, which hold no keys.
    pub allow_keyless: bool,
    /// The named sets of search options, and the one a search that names
    /// none runs with.
    pub presets: Presets,
    /// A search that takes this long or longer, arrival to answer, gets a
    /// line in the log; zero logs none.
    pub slow_search: Duration,
    /// Where log lines go: the standard output, unless told otherwise.
    pub log: Log,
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
            max_votes: SearchOptions::default().max_votes,
            max_body: 8 << 20,
            scratch_limit: 256 << 20,
            drain: Duration::ZERO,
            allow_keyless: false,
            presets: Presets::default(),
            slow_search: Duration::from_millis(250),
            log: Log::stdout(),
        }
    }

    /// Read the command line, without the program name, and the
    /// configuration file it names with `--config`: the file first, so that
    /// a flag overrides the file. `Ok(None)` asks for the usage text.
    ///
    /// A source on the command line (`--dir` or `--snapshot`) replaces the
    /// file's whole source; `--sync-from` alone replaces only its
    /// `sync_from`. A flag that switches something on cannot switch off what
    /// the file switched on.
    ///
    /// # Errors
    ///
    /// A message for a flag or a value not understood, a file that cannot
    /// be read, parsed or validated (every problem found in its presets is
    /// listed), and options that contradict each other.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let args: Vec<String> = args.into_iter().collect();
        if args.iter().any(|a| a == "-h" || a == "--help") {
            return Ok(None);
        }
        let mut config = Self::new(Source::Snapshot(PathBuf::new()));
        let mut from_file = Sources::default();
        if let Some(path) = config_flag(&args)? {
            let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            from_file = config
                .apply_file(&text)
                .map_err(|e| format!("{}: {e}", path.display()))?;
        }
        let mut flags = Sources::default();
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--config" => {
                    value()?;
                }
                "--dir" => flags.dir = Some(PathBuf::from(value()?)),
                "--snapshot" => flags.snapshot = Some(PathBuf::from(value()?)),
                "--sync-from" => flags.sync_from = Some(PathBuf::from(value()?)),
                "--listen" => config.listen = parse(&flag, &value()?)?,
                "--verify" => config.verify = true,
                "--poll-ms" => config.poll = millis(&flag, &value()?)?,
                "--search-threads" => config.search_threads = parse(&flag, &value()?)?,
                "--queue" => config.queue = parse(&flag, &value()?)?,
                "--io-threads" => config.io_threads = parse(&flag, &value()?)?,
                "--deadline-ms" => config.deadline = millis(&flag, &value()?)?,
                "--min-floor" => config.min_floor = parse(&flag, &value()?)?,
                "--max-votes" => config.max_votes = parse(&flag, &value()?)?,
                "--max-body" => config.max_body = parse(&flag, &value()?)?,
                "--scratch-limit" => config.scratch_limit = parse(&flag, &value()?)?,
                "--drain-ms" => config.drain = millis(&flag, &value()?)?,
                "--allow-keyless" => config.allow_keyless = true,
                "--slow-search-ms" => config.slow_search = millis(&flag, &value()?)?,
                "--default-preset" => config.presets.set_default(&value()?)?,
                other => return Err(format!("unknown argument {other}")),
            }
        }
        let Sources {
            dir,
            snapshot,
            sync_from,
        } = if flags.dir.is_some() || flags.snapshot.is_some() {
            flags
        } else {
            Sources {
                sync_from: flags.sync_from.or(from_file.sync_from),
                ..from_file
            }
        };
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

    /// Set what the configuration file `text` names, and return the source
    /// it names. Every problem in the presets is reported at once; a
    /// problem in the syntax, an unknown key or a value of the wrong type
    /// stops at the first.
    fn apply_file(&mut self, text: &str) -> Result<Sources, String> {
        let file: File = toml::from_str(text).map_err(|e| e.to_string())?;
        set(&mut self.listen, file.listen);
        set(&mut self.verify, file.verify);
        set(&mut self.poll, file.poll_ms.map(Duration::from_millis));
        set(&mut self.search_threads, file.search_threads);
        set(&mut self.queue, file.queue);
        set(&mut self.io_threads, file.io_threads);
        set(
            &mut self.deadline,
            file.deadline_ms.map(Duration::from_millis),
        );
        set(&mut self.min_floor, file.min_floor);
        set(&mut self.max_votes, file.max_votes);
        set(&mut self.max_body, file.max_body);
        set(&mut self.scratch_limit, file.scratch_limit);
        set(&mut self.drain, file.drain_ms.map(Duration::from_millis));
        set(&mut self.allow_keyless, file.allow_keyless);
        set(
            &mut self.slow_search,
            file.slow_search_ms.map(Duration::from_millis),
        );
        let mut errors = Vec::new();
        match Presets::from_settings(&file.presets) {
            Ok(presets) => {
                self.presets = presets;
                if let Some(name) = &file.default_preset
                    && let Err(e) = self.presets.set_default(name)
                {
                    errors.push(e);
                }
            }
            Err(found) => errors.extend(found),
        }
        if errors.is_empty() {
            Ok(Sources {
                dir: file.dir,
                snapshot: file.snapshot,
                sync_from: file.sync_from,
            })
        } else {
            Err(errors.join("\n"))
        }
    }
}

/// The source a file or a command line names, before they are checked
/// against each other.
#[derive(Debug, Default)]
struct Sources {
    dir: Option<PathBuf>,
    snapshot: Option<PathBuf>,
    sync_from: Option<PathBuf>,
}

/// The configuration file: the options of the command line under their
/// names with underscores, and the presets. Every key is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    listen: Option<SocketAddr>,
    dir: Option<PathBuf>,
    snapshot: Option<PathBuf>,
    sync_from: Option<PathBuf>,
    verify: Option<bool>,
    poll_ms: Option<u64>,
    search_threads: Option<usize>,
    queue: Option<usize>,
    io_threads: Option<usize>,
    deadline_ms: Option<u64>,
    min_floor: Option<u32>,
    max_votes: Option<usize>,
    max_body: Option<usize>,
    scratch_limit: Option<usize>,
    drain_ms: Option<u64>,
    allow_keyless: Option<bool>,
    slow_search_ms: Option<u64>,
    default_preset: Option<String>,
    #[serde(default)]
    presets: BTreeMap<String, Settings>,
}

fn set<T>(slot: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *slot = value;
    }
}

/// The value of `--config`, if the command line has it once.
fn config_flag(args: &[String]) -> Result<Option<PathBuf>, String> {
    let mut found = None;
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        if flag == "--config" {
            let path = args.next().ok_or("--config needs a value")?;
            if found.replace(PathBuf::from(path)).is_some() {
                return Err("--config is given twice".into());
            }
        }
    }
    Ok(found)
}

/// The usage text.
pub const USAGE: &str = "\
usage: hashtally-server (--dir DIR [--sync-from SRC] | --snapshot FILE) [options]
       hashtally-server import --from FILE --dir DIR [options]   (see import --help)

Every option can also be set in the TOML file named by --config, under its name
with underscores (poll_ms, search_threads, ...); a flag overrides the file. The
file also defines the presets: see the README.

source
  --config FILE         read options and presets from the TOML file FILE
  --dir DIR             serve the catalog directory DIR, reloaded when its manifest changes
  --sync-from SRC       copy the catalog directory SRC into DIR before every check
                        (replica::sync), and prune DIR after every reload
  --snapshot FILE       serve a catalog snapshot, reloaded when a new file takes its name
  --verify              run every check of a load instead of the trusted load
  --poll-ms N           look for a new catalog every N ms (2000)
  --allow-keyless       serve references that have no key, with \"key\": null (refused by default)

serving
  --listen ADDR         address to listen on (127.0.0.1:8080)
  --search-threads N    threads that run searches (one per core)
  --queue N             searches that may wait for a thread before 503 (8 per thread)
  --io-threads N        threads that parse and answer requests (2)
  --deadline-ms N       the longest a search may take, arrival to answer (1000)
  --max-body N          largest request body in bytes (8388608)
  --drain-ms N          keep answering for N ms after SIGTERM while not ready (0)
  --slow-search-ms N    log a search that takes N ms or more, arrival to answer, 0 for none (250)

search
  --default-preset NAME the preset of searches that name none (default)
  --min-floor N         lowest vote floor a search runs with (2)
  --max-votes N         SearchOptions::max_votes (67108864)
  --scratch-limit N     bytes of scratch a search thread keeps beyond its counters (268435456)
";

pub(crate) fn parse<T: FromStr>(flag: &str, value: &str) -> Result<T, String> {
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

    /// A file removed at the end of the test.
    struct TempFile(PathBuf);

    impl TempFile {
        fn new(text: &str) -> Self {
            use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "hashtally-server-config-{}-{}.toml",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            fs::write(&path, text).expect("a file");
            Self(path)
        }

        fn arg(&self) -> String {
            format!("--config {}", self.0.display())
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    #[test]
    fn a_command_line_reads_into_a_config() {
        let config = args("--dir /c --sync-from /w --listen 0.0.0.0:9000 --deadline-ms 250 --verify --allow-keyless")
            .unwrap()
            .unwrap();
        assert!(matches!(
            &config.source,
            Source::Dir { path, sync_from: Some(from) } if path == &PathBuf::from("/c") && from == &PathBuf::from("/w")
        ));
        assert_eq!(config.listen, SocketAddr::from(([0, 0, 0, 0], 9000)));
        assert_eq!(config.deadline, Duration::from_millis(250));
        assert!(config.verify && config.allow_keyless);
        let config = args("--snapshot /s.afc").unwrap().unwrap();
        assert!(matches!(config.source, Source::Snapshot(_)));
        assert!(!config.allow_keyless);
        assert_eq!(config.presets.default_preset().0, "default");
        assert!(args("--help").unwrap().is_none());
        assert!(args("--dir /c --config /nowhere --help").unwrap().is_none());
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
            "--dir /c --floor-base 4",
            "--dir /c --default-preset nope",
            "--dir /c --config",
            "--dir /c --config /nowhere/hashtally.toml",
        ] {
            assert!(args(line).is_err(), "{line:?}");
        }
    }

    #[test]
    fn a_file_sets_options_and_presets_and_flags_override_it() {
        let file = TempFile::new(
            r#"
            dir = "/from-file"
            listen = "0.0.0.0:9100"
            deadline_ms = 400
            search_threads = 3
            allow_keyless = true
            default_preset = "strict"

            [presets.strict]
            min_total_votes = 24
            min_best_votes = 16

            [presets.loose]
            floor_base = 8
            fanout = 0
            "#,
        );
        let config = args(&file.arg()).unwrap().unwrap();
        assert!(
            matches!(&config.source, Source::Dir { path, sync_from: None } if path == &PathBuf::from("/from-file"))
        );
        assert_eq!(config.listen, SocketAddr::from(([0, 0, 0, 0], 9100)));
        assert_eq!(config.deadline, Duration::from_millis(400));
        assert_eq!(config.search_threads, 3);
        assert!(config.allow_keyless);
        assert_eq!(config.presets.default_preset().0, "strict");
        assert_eq!(config.presets.default_preset().1.min_best_votes, 16);
        assert_eq!(config.presets.get("loose").unwrap().1.fanout, None);
        // Flags win; the order of flag and file does not matter.
        let config = args(&format!(
            "--listen 127.0.0.1:1 --default-preset loose --search-threads 5 {}",
            file.arg()
        ))
        .unwrap()
        .unwrap();
        assert_eq!(config.listen, SocketAddr::from(([127, 0, 0, 1], 1)));
        assert_eq!(config.search_threads, 5);
        assert_eq!(config.deadline, Duration::from_millis(400));
        assert_eq!(config.presets.default_preset().0, "loose");
        // A source on the command line replaces the file's; a lone
        // --sync-from only adds to it.
        let config = args(&format!("--snapshot /s.afc {}", file.arg()))
            .unwrap()
            .unwrap();
        assert!(matches!(config.source, Source::Snapshot(_)));
        let config = args(&format!("--sync-from /w {}", file.arg()))
            .unwrap()
            .unwrap();
        assert!(matches!(
            &config.source,
            Source::Dir {
                sync_from: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn a_file_with_any_error_is_refused() {
        for (text, wants) in [
            ("dir = \"/c\"\nbogus = 1\n", "bogus"),
            ("dir = \"/c\"\nqueue = \"many\"\n", "queue"),
            ("dir = \"/c\"\nlisten = \"here\"\n", "listen"),
            ("dir = \"/c\"\n[presets.a]\nfanuot = 1\n", "fanuot"),
            (
                "dir = \"/c\"\n[presets.a]\nmin_total_votes = 1\nfloor_base = 2\n",
                "presets.a",
            ),
            ("dir = \"/c\"\ndefault_preset = \"nope\"\n", "nope"),
            ("dir = \"/c\"\nsearch_threads = 0\n", "thread"),
            ("dir = ", "dir"),
            ("", "--dir"),
        ] {
            let file = TempFile::new(text);
            let err = args(&file.arg()).expect_err(text);
            assert!(err.contains(wants), "{err} for {text:?}");
        }
        // Every problem with the presets at once.
        let file = TempFile::new(
            "dir = \"/c\"\n[presets.a]\nfloor_density = -1.0\n[presets.b]\nmin_total_votes = 1\nfloor_base = 2\n",
        );
        let err = args(&file.arg()).unwrap_err();
        assert!(
            err.contains("presets.a") && err.contains("presets.b"),
            "{err}"
        );
    }
}
