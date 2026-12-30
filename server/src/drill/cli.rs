//! The command line of `hashtally-server drill`.

use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use super::{Config, FollowerConfig, Secret};
use crate::archive_config::ArchiveParts;
use crate::config::parse;
use crate::log::Log;

/// What `drill --help` prints.
pub const USAGE: &str = "\
hashtally-server drill: restore the archive, and hold the result to a live node

usage: hashtally-server drill ARCHIVE FOLLOWER --scratch DIR [options]

ARCHIVE (where the group archived to):
  --archive-dir DIR            a directory
  --archive-s3-bucket BUCKET   an S3 bucket; --archive-s3-region (us-east-1), --archive-s3-endpoint
                               and --archive-s3-prefix go with it; credentials as for the node
  --archive-keep-log-days N, --archive-keep-daily-days N, --archive-keep-monthly-months N
                               what the group keeps (14, 35 and 12 unless it was given others): the window
                               the random point is drawn from

FOLLOWER (the live node the latest point is compared with; a follower, which has a catalog of its own):
  --follower URL               https://host:port: the node speaks TLS only
  --ca FILE                    the authority that issued its certificate, PEM (default: the public roots)
  --admin-token-file FILE      a file holding a token of the admin role (the reference digests)
  --search-token-file FILE     a file holding a token of the search role

--scratch DIR                  where the restored catalogs are made (room for two); the drill makes a directory
                               of its own inside and removes it

options:
  --edges                      also restore the oldest position of the window and the newest daily and
                               monthly checkpoints (what the collector must keep), held to the verifier, the
                               position and the time
  --seed N                     the seed of the random point and of the searches (default: from the clock; the
                               verdict says it)
  --position N                 the random point, instead of drawing one
  --searches N                 fixed searches to compare (50)
  --max-restore-seconds N      what a restore may take (1800)
  --patience-seconds N         how long to wait for the live node to reach the restored position (60)
  --attempts N                 restores of the latest point, when the live node has gone beyond it (3)
  --config FILE                the live node's configuration file: its presets and floors, so that a search
                               means the same on both sides; --preset NAME names the preset every search uses
  --threads N                  threads of the digest passes and the searches (one per core)
  --follower-threads N         threads the live node's digest pass may take (1): they are its searches'
  --keep                       leave the restored directories
  --no-record                  do not put the verdict in the archive. By default it does, under
                               drills/last.json, and the nodes of the group report it in /metrics
                               (hashtally_drill_*): the drill needs the right to write that one key

It restores the latest point and one random point of the window with the restore command's own code, and
holds each to the five conditions of the specification: the directory verifier is clean; the position equals
the target; the reference digests equal the live node's; fifty fixed searches give the same answers; the restore
takes under 30 minutes. The random point cannot be compared with a node that has moved on, so it is restored
twice, from two checkpoints, and the two are compared. It prints one line of JSON, the verdict, on standard
output, and lines of progress on standard error.

Exit code 0: every condition held, and the verdict is in the archive. 1: one did not (the verdict names it),
or the verdict could not be recorded. 2: a command line it cannot read.
The live node must be still while the latest point is compared: at the restored position, for the minute or
so the comparison takes.
";

/// A token from a file: its first word.
fn token(flag: &str, path: &PathBuf) -> Result<Secret, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("{flag} {}: {e}", path.display()))?;
    match text.split_whitespace().next() {
        Some(word) => Ok(Secret(word.to_owned())),
        None => Err(format!(
            "{flag} {}: the file holds no token",
            path.display()
        )),
    }
}

impl Config {
    /// Read the command line, without the program name and `drill`. `Ok(None)`
    /// asks for the usage text.
    ///
    /// # Errors
    ///
    /// A message for a flag or value not understood, a flag that is missing, or a
    /// token file that cannot be read.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let args: Vec<String> = args.into_iter().collect();
        if args.iter().any(|a| a == "-h" || a == "--help") {
            return Ok(None);
        }
        let mut archive = ArchiveParts::default();
        let (mut url, mut ca, mut admin, mut search) = (None, None, None, None);
        let (mut scratch, mut seed, mut position) = (None, None, None);
        let (mut searches, mut attempts, mut threads) = (None, None, None);
        let mut follower_threads = None;
        let (mut max_restore, mut patience) = (None, None);
        let (mut node_config, mut preset) = (None, None);
        let (mut edges, mut keep, mut no_record) = (false, false, false);
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--archive-dir"
                | "--archive-s3-bucket"
                | "--archive-s3-region"
                | "--archive-s3-endpoint"
                | "--archive-s3-prefix"
                | "--archive-keep-log-days"
                | "--archive-keep-daily-days"
                | "--archive-keep-monthly-months" => {
                    archive.flag(&flag, &mut value)?;
                }
                "--follower" => url = Some(value()?),
                "--ca" => ca = Some(PathBuf::from(value()?)),
                "--admin-token-file" => admin = Some(token(&flag, &PathBuf::from(value()?))?),
                "--search-token-file" => search = Some(token(&flag, &PathBuf::from(value()?))?),
                "--scratch" => scratch = Some(PathBuf::from(value()?)),
                "--edges" => edges = true,
                "--keep" => keep = true,
                "--no-record" => no_record = true,
                "--seed" => seed = Some(parse::<u64>(&flag, &value()?)?),
                "--position" => position = Some(parse::<u64>(&flag, &value()?)?),
                "--searches" => searches = Some(at_least_one::<usize>(&flag, &value()?)?),
                "--attempts" => attempts = Some(at_least_one::<u32>(&flag, &value()?)?),
                "--threads" => threads = Some(at_least_one::<usize>(&flag, &value()?)?),
                "--follower-threads" => {
                    follower_threads = Some(at_least_one::<usize>(&flag, &value()?)?);
                }
                "--max-restore-seconds" => {
                    max_restore = Some(Duration::from_secs(parse(&flag, &value()?)?));
                }
                "--patience-seconds" => {
                    patience = Some(Duration::from_secs(parse(&flag, &value()?)?));
                }
                "--config" => node_config = Some(PathBuf::from(value()?)),
                "--preset" => {
                    let name = value()?;
                    if name.is_empty()
                        || !name
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
                    {
                        return Err(format!(
                            "--preset {name:?}: a preset's name is letters, digits and - _ . only"
                        ));
                    }
                    preset = Some(name);
                }
                other => return Err(format!("unknown option {other:?}")),
            }
        }
        let archive = archive
            .finish()?
            .ok_or("drill needs --archive-dir or --archive-s3-bucket")?;
        let follower = FollowerConfig {
            url: url.ok_or("drill needs --follower URL")?,
            ca,
            admin_token: admin.ok_or("drill needs --admin-token-file")?,
            search_token: search.ok_or("drill needs --search-token-file")?,
        };
        let scratch = scratch.ok_or("drill needs --scratch DIR")?;
        let mut config = Self::new(archive.backend, follower, scratch);
        config.retention = archive.retention;
        config.log = Log::to(std::io::stderr());
        config.edges = edges;
        config.keep = keep;
        config.record = !no_record;
        config.position = position;
        config.node_config = node_config;
        config.preset = preset;
        config.seed = seed.unwrap_or(config.seed);
        config.searches = searches.unwrap_or(config.searches);
        config.attempts = attempts.unwrap_or(config.attempts);
        config.threads = threads.unwrap_or(config.threads);
        config.follower_threads = follower_threads.unwrap_or(config.follower_threads);
        config.max_restore = max_restore.unwrap_or(config.max_restore);
        config.patience = patience.unwrap_or(config.patience);
        Ok(Some(config))
    }
}

/// A count that is at least one.
fn at_least_one<T: std::str::FromStr + PartialEq + Default>(
    flag: &str,
    value: &str,
) -> Result<T, String> {
    let n: T = parse(flag, value)?;
    if n == T::default() {
        return Err(format!("{flag} must be at least 1"));
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ArchiveBackend;

    /// Two token files in a directory of a test's own, removed with it.
    struct Files {
        dir: PathBuf,
        admin: PathBuf,
        search: PathBuf,
    }

    impl Files {
        fn new(test: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("hashtally-drill-cli-{test}-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            let (admin, search) = (dir.join("admin"), dir.join("search"));
            fs::write(&admin, "admin-token-of-more-than-thirty-two-characters\n").unwrap();
            fs::write(&search, "  search-token-of-more-than-thirty-two-chars  \n").unwrap();
            Self { dir, admin, search }
        }
    }

    impl Drop for Files {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    fn args(files: &Files, line: &str) -> Result<Option<Config>, String> {
        let line = line
            .replace("ADMIN", &files.admin.display().to_string())
            .replace("SEARCH", &files.search.display().to_string());
        Config::from_args(line.split_whitespace().map(String::from))
    }

    const BASE: &str = "--archive-dir /a --follower https://10.0.0.1:8080 --admin-token-file ADMIN \
                        --search-token-file SEARCH --scratch /s";

    #[test]
    fn a_drill_names_an_archive_a_live_node_and_a_scratch_directory() {
        let files = Files::new("names");
        let config = args(
            &files,
            &format!(
                "{BASE} --ca /ca.pem --edges --seed 7 --position 99 --searches 20 \
             --max-restore-seconds 60 --patience-seconds 5 --attempts 2 --config /n.toml \
             --preset loose --threads 3 --keep --archive-keep-log-days 7"
            ),
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.archive, ArchiveBackend::Dir("/a".into()));
        assert_eq!(config.follower.url, "https://10.0.0.1:8080");
        assert_eq!(config.follower.ca, Some("/ca.pem".into()));
        assert_eq!(
            config.follower.search_token.0,
            "search-token-of-more-than-thirty-two-chars"
        );
        assert_eq!(config.scratch, PathBuf::from("/s"));
        assert!(config.edges && config.keep);
        assert_eq!((config.seed, config.position), (7, Some(99)));
        assert_eq!(
            (config.searches, config.attempts, config.threads),
            (20, 2, 3)
        );
        assert_eq!(config.max_restore, Duration::from_secs(60));
        assert_eq!(config.patience, Duration::from_secs(5));
        assert_eq!(config.node_config, Some("/n.toml".into()));
        assert_eq!(config.preset.as_deref(), Some("loose"));
        assert_eq!(config.retention.window, Duration::from_hours(7 * 24));

        let config = args(&files, BASE).unwrap().unwrap();
        assert_eq!((config.searches, config.attempts), (50, 3));
        assert_eq!(config.max_restore, Duration::from_mins(30));
        assert!(!config.edges && !config.keep && config.position.is_none());
        assert!(
            config.record,
            "the verdict is recorded unless it is told not"
        );
        let config = args(&files, &format!("{BASE} --no-record"))
            .unwrap()
            .unwrap();
        assert!(!config.record);
        assert!(args(&files, "--help").unwrap().is_none());
    }

    #[test]
    fn what_is_missing_or_cannot_go_together_is_named_and_the_tokens_are_not() {
        let files = Files::new("missing");
        for (line, wanted) in [
            (
                "--follower https://h:1 --admin-token-file ADMIN --search-token-file SEARCH --scratch /s",
                "--archive-dir",
            ),
            (
                "--archive-dir /a --admin-token-file ADMIN --search-token-file SEARCH --scratch /s",
                "--follower",
            ),
            (
                "--archive-dir /a --follower https://h:1 --search-token-file SEARCH --scratch /s",
                "--admin-token-file",
            ),
            (
                "--archive-dir /a --follower https://h:1 --admin-token-file ADMIN --scratch /s",
                "--search-token-file",
            ),
            (
                "--archive-dir /a --follower https://h:1 --admin-token-file ADMIN --search-token-file SEARCH",
                "--scratch",
            ),
            (&format!("{BASE} --searches 0"), "at least 1"),
            (&format!("{BASE} --attempts 0"), "at least 1"),
            (&format!("{BASE} --threads 0"), "at least 1"),
            (&format!("{BASE} --preset a/b"), "letters"),
            (&format!("{BASE} --seed x"), "cannot read"),
            (&format!("{BASE} --nope"), "unknown option"),
            (&format!("{BASE} --seed"), "needs a value"),
            (
                "--archive-dir /a --archive-s3-bucket b --follower https://h:1 --admin-token-file ADMIN --search-token-file SEARCH --scratch /s",
                "exclude each other",
            ),
        ] {
            let e = args(&files, line).expect_err(line);
            assert!(e.contains(wanted), "{line}: {e}");
            assert!(
                !e.contains("token-of-more-than"),
                "a token in an error: {e}"
            );
        }
        let e = Config::from_args(
            "--archive-dir /a --admin-token-file /no/such/file"
                .split_whitespace()
                .map(String::from),
        )
        .unwrap_err();
        assert!(e.contains("/no/such/file"), "{e}");
    }
}
