//! Where the archive is, and how a node archives its checkpoints into it:
//! the options `--archive-*`.
//!
//! The log archiver and the archived checkpoints share one archive: the
//! options that say where it is are the same, and each part adds its own
//! (`--archive-checkpoint-*`, `--archive-log-*`).

use std::path::PathBuf;
use std::time::Duration;

use crate::archive::retention::Policy;
use crate::archive::{AnyArchive, DirArchive, S3Archive, S3Config};
use crate::config::parse;

/// How long after the newest archived checkpoint the next is taken.
pub const DEFAULT_CHECKPOINT_EVERY: Duration = Duration::from_mins(15);

/// The bytes a second archived checkpoints are uploaded at: 64 MiB. The
/// first upload of a design-size catalog (8.65 GB) then takes about two and
/// a half minutes.
pub const DEFAULT_CHECKPOINT_RATE: u64 = 64 << 20;

/// A position that is committed and not archived waits this long at most for
/// the log to be shipped: 10 s.
pub const DEFAULT_LOG_EVERY: Duration = Duration::from_secs(10);

/// The log is shipped at once when this many bytes of it wait, and in chunks
/// of at most this many: 16 MiB.
pub const DEFAULT_LOG_BYTES: u64 = 16 << 20;

/// The time between two passes of the collector: an hour.
pub const DEFAULT_COLLECT_EVERY: Duration = Duration::from_hours(1);

/// The time between two reads of the record of the last restore drill: five
/// minutes.
pub const DEFAULT_DRILL_EVERY: Duration = Duration::from_mins(5);

/// The most days a retention option may name: a hundred years.
const MAX_DAYS: u64 = 36_500;

/// Where the archive is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveBackend {
    /// A directory: for tests, and for adopters without S3.
    Dir(PathBuf),
    /// An S3 bucket, or a server that speaks its protocol.
    S3 {
        /// The bucket.
        bucket: String,
        /// The region requests are signed for.
        region: String,
        /// The base URL of an S3-compatible server; none for AWS.
        endpoint: Option<String>,
        /// A prefix for every key, to share a bucket; empty for none.
        prefix: String,
    },
}

impl ArchiveBackend {
    /// Open the archive, with its uploads held to `upload_rate` bytes a
    /// second (0 for no limit). The credentials of S3 are looked for when the
    /// first request is made.
    ///
    /// # Errors
    ///
    /// A directory that cannot be made, or a bucket, region, endpoint or
    /// prefix S3 cannot use.
    pub fn open(&self, upload_rate: u64) -> Result<AnyArchive, String> {
        match self {
            Self::Dir(path) => DirArchive::open(path)
                .map(|archive| archive.with_upload_rate(upload_rate).into())
                .map_err(|e| e.to_string()),
            Self::S3 {
                bucket,
                region,
                endpoint,
                prefix,
            } => {
                let mut config = S3Config::new(bucket.clone());
                config.region.clone_from(region);
                config.endpoint.clone_from(endpoint);
                config.prefix.clone_from(prefix);
                config.upload_rate = upload_rate;
                S3Archive::new(config)
                    .map(Into::into)
                    .map_err(|e| e.to_string())
            }
        }
    }

    /// Whether the options make an archive that can be opened, without
    /// touching it: the checks an S3 configuration has.
    fn check(&self) -> Result<(), String> {
        match self {
            Self::Dir(path) if path.as_os_str().is_empty() => Err("--archive-dir is empty".into()),
            Self::Dir(_) => Ok(()),
            Self::S3 { .. } => self.open(0).map(drop),
        }
    }
}

/// The archive a node is given, and what it archives of its own into it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveConfig {
    /// Where the archive is.
    pub backend: ArchiveBackend,
    /// A node uploads its checkpoint once this long has passed since the
    /// newest checkpoint in the archive was written, by any node (see
    /// `archive::checkpoints` and the README's "Archived checkpoints"). Zero
    /// turns archiving checkpoints off. Default 15 minutes.
    pub checkpoint_every: Duration,
    /// The bytes a second the files of a checkpoint are uploaded at, so that
    /// searches and writes on the node that uploads do not wait for its disk
    /// or network; 0 for no limit. Default 64 MiB.
    pub checkpoint_rate: u64,
    /// The log archiver ships the committed log when a record that is not
    /// archived has waited this long (see `archiver` and the README's "Log
    /// archive"). Default 10 s.
    pub log_every: Duration,
    /// The log is shipped at once when this many bytes of it wait, and in
    /// chunks of at most this many (one record at least). Default 16 MiB.
    pub log_bytes: u64,
    /// What the archive keeps: 14 days of point-in-time recovery, daily
    /// checkpoints for 35 days, monthly for 12 months (see
    /// `archive::retention` and the README's "Retention and the collector").
    pub retention: Policy,
    /// The leader of the group, or a node with no group, collects what falls
    /// out of the retention this often. Zero turns collecting off on this
    /// node. Default an hour.
    pub collect_every: Duration,
    /// The node reads the record of the last restore drill in the archive
    /// (see `drill::record`) this often, to report it. Default five minutes.
    pub drill_every: Duration,
}

impl ArchiveConfig {
    /// The archive at `backend`, with the defaults.
    #[must_use]
    pub fn new(backend: ArchiveBackend) -> Self {
        Self {
            backend,
            checkpoint_every: DEFAULT_CHECKPOINT_EVERY,
            checkpoint_rate: DEFAULT_CHECKPOINT_RATE,
            log_every: DEFAULT_LOG_EVERY,
            log_bytes: DEFAULT_LOG_BYTES,
            retention: Policy::DEFAULT,
            collect_every: DEFAULT_COLLECT_EVERY,
            drill_every: DEFAULT_DRILL_EVERY,
        }
    }
}

/// The archive options a file or a command line gives, before they are put
/// together and checked.
#[derive(Debug, Default)]
pub(crate) struct ArchiveParts {
    pub(crate) dir: Option<PathBuf>,
    pub(crate) bucket: Option<String>,
    pub(crate) region: Option<String>,
    pub(crate) endpoint: Option<String>,
    pub(crate) prefix: Option<String>,
    pub(crate) checkpoint_every: Option<Duration>,
    pub(crate) checkpoint_rate: Option<u64>,
    pub(crate) log_every: Option<Duration>,
    pub(crate) log_bytes: Option<u64>,
    pub(crate) keep_log_days: Option<u64>,
    pub(crate) keep_daily_days: Option<u64>,
    pub(crate) keep_monthly_months: Option<u32>,
    pub(crate) collect_every: Option<Duration>,
    pub(crate) collect_grace: Option<Duration>,
    pub(crate) drill_every: Option<Duration>,
}

impl ArchiveParts {
    /// Take the archive flag `flag`, with its value from `value`; false for a
    /// flag that is not one of the archive's.
    pub(crate) fn flag(
        &mut self,
        flag: &str,
        value: &mut impl FnMut() -> Result<String, String>,
    ) -> Result<bool, String> {
        match flag {
            "--archive-dir" => self.dir = Some(PathBuf::from(value()?)),
            "--archive-s3-bucket" => self.bucket = Some(value()?),
            "--archive-s3-region" => self.region = Some(value()?),
            "--archive-s3-endpoint" => self.endpoint = Some(value()?),
            "--archive-s3-prefix" => self.prefix = Some(value()?),
            "--archive-checkpoint-ms" => {
                self.checkpoint_every = Some(Duration::from_millis(parse(flag, &value()?)?));
            }
            "--archive-checkpoint-rate" => self.checkpoint_rate = Some(parse(flag, &value()?)?),
            "--archive-log-ms" => {
                self.log_every = Some(Duration::from_millis(parse(flag, &value()?)?));
            }
            "--archive-log-bytes" => self.log_bytes = Some(parse(flag, &value()?)?),
            "--archive-keep-log-days" => self.keep_log_days = Some(parse(flag, &value()?)?),
            "--archive-keep-daily-days" => self.keep_daily_days = Some(parse(flag, &value()?)?),
            "--archive-keep-monthly-months" => {
                self.keep_monthly_months = Some(parse(flag, &value()?)?);
            }
            "--archive-collect-ms" => {
                self.collect_every = Some(Duration::from_millis(parse(flag, &value()?)?));
            }
            "--archive-collect-grace-ms" => {
                self.collect_grace = Some(Duration::from_millis(parse(flag, &value()?)?));
            }
            "--archive-drill-ms" => {
                self.drill_every = Some(Duration::from_millis(parse(flag, &value()?)?));
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// What `self`, the file's, says as `flags` change it: each option the
    /// flags give replaces the file's.
    pub(crate) fn over(self, flags: Self) -> Self {
        Self {
            dir: flags.dir.or(self.dir),
            bucket: flags.bucket.or(self.bucket),
            region: flags.region.or(self.region),
            endpoint: flags.endpoint.or(self.endpoint),
            prefix: flags.prefix.or(self.prefix),
            checkpoint_every: flags.checkpoint_every.or(self.checkpoint_every),
            checkpoint_rate: flags.checkpoint_rate.or(self.checkpoint_rate),
            log_every: flags.log_every.or(self.log_every),
            log_bytes: flags.log_bytes.or(self.log_bytes),
            keep_log_days: flags.keep_log_days.or(self.keep_log_days),
            keep_daily_days: flags.keep_daily_days.or(self.keep_daily_days),
            keep_monthly_months: flags.keep_monthly_months.or(self.keep_monthly_months),
            collect_every: flags.collect_every.or(self.collect_every),
            collect_grace: flags.collect_grace.or(self.collect_grace),
            drill_every: flags.drill_every.or(self.drill_every),
        }
    }

    /// The archive, `None` when nothing names one; an error when something
    /// does and it is not whole or contradicts itself.
    pub(crate) fn finish(self) -> Result<Option<ArchiveConfig>, String> {
        let Self {
            dir,
            bucket,
            region,
            endpoint,
            prefix,
            checkpoint_every,
            checkpoint_rate,
            log_every,
            log_bytes,
            keep_log_days,
            keep_daily_days,
            keep_monthly_months,
            collect_every,
            collect_grace,
            drill_every,
        } = self;
        let retention_set = keep_log_days.is_some()
            || keep_daily_days.is_some()
            || keep_monthly_months.is_some()
            || collect_every.is_some()
            || collect_grace.is_some();
        let s3_tuned = region.is_some() || endpoint.is_some() || prefix.is_some();
        let backend = match (dir, bucket) {
            (Some(_), Some(_)) => {
                return Err("--archive-dir and --archive-s3-bucket exclude each other".into());
            }
            (Some(path), None) => {
                if s3_tuned {
                    return Err(
                        "--archive-s3-region, -endpoint and -prefix go with --archive-s3-bucket"
                            .into(),
                    );
                }
                ArchiveBackend::Dir(path)
            }
            (None, Some(bucket)) => ArchiveBackend::S3 {
                bucket,
                region: region.unwrap_or_else(|| "us-east-1".to_owned()),
                endpoint,
                prefix: prefix.unwrap_or_default(),
            },
            (None, None) => {
                return if s3_tuned
                    || checkpoint_every.is_some()
                    || checkpoint_rate.is_some()
                    || log_every.is_some()
                    || log_bytes.is_some()
                    || drill_every.is_some()
                    || retention_set
                {
                    Err("an archive option is set without an archive: give --archive-dir or --archive-s3-bucket".into())
                } else {
                    Ok(None)
                };
            }
        };
        backend.check()?;
        let mut config = ArchiveConfig::new(backend);
        if let Some(every) = checkpoint_every {
            config.checkpoint_every = every;
        }
        if let Some(rate) = checkpoint_rate {
            config.checkpoint_rate = rate;
        }
        if let Some(every) = log_every {
            config.log_every = every;
        }
        if let Some(bytes) = log_bytes {
            if bytes == 0 {
                return Err("--archive-log-bytes must be at least 1".into());
            }
            config.log_bytes = bytes;
        }
        config.retention = retention(
            keep_log_days,
            keep_daily_days,
            keep_monthly_months,
            collect_grace,
        )?;
        if let Some(every) = collect_every {
            config.collect_every = every;
        }
        if let Some(every) = drill_every {
            if every.is_zero() {
                return Err("--archive-drill-ms must be at least 1".into());
            }
            config.drill_every = every;
        }
        Ok(Some(config))
    }
}

/// The retention the options give, over the spec's defaults.
fn retention(
    log_days: Option<u64>,
    daily_days: Option<u64>,
    monthly_months: Option<u32>,
    grace: Option<Duration>,
) -> Result<Policy, String> {
    let days = |flag: &str, days: u64| {
        if days > MAX_DAYS {
            return Err(format!("{flag} is at most {MAX_DAYS}"));
        }
        Ok(Duration::from_hours(days * 24))
    };
    let mut policy = Policy::DEFAULT;
    if let Some(n) = log_days {
        if n == 0 {
            return Err("--archive-keep-log-days must be at least 1".into());
        }
        policy.window = days("--archive-keep-log-days", n)?;
    }
    if let Some(n) = daily_days {
        policy.daily = days("--archive-keep-daily-days", n)?;
    }
    if let Some(n) = monthly_months {
        policy.monthly = n;
    }
    if let Some(grace) = grace {
        policy.grace = grace;
    }
    policy.check()?;
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;

    fn args(line: &str) -> Result<Option<Config>, String> {
        Config::from_args(line.split_whitespace().map(String::from))
    }

    const STORE: &str = "--store /s --wal /w";

    #[test]
    fn no_archive_option_is_no_archive() {
        assert_eq!(args(STORE).unwrap().unwrap().archive, None);
    }

    #[test]
    fn a_directory_archive_has_the_defaults() {
        let config = args(&format!("{STORE} --archive-dir /a")).unwrap().unwrap();
        assert_eq!(
            config.archive,
            Some(ArchiveConfig {
                backend: ArchiveBackend::Dir("/a".into()),
                checkpoint_every: Duration::from_mins(15),
                checkpoint_rate: 64 << 20,
                log_every: Duration::from_secs(10),
                log_bytes: 16 << 20,
                retention: Policy::DEFAULT,
                collect_every: Duration::from_hours(1),
                drill_every: Duration::from_mins(5),
            })
        );
    }

    #[test]
    fn the_retention_defaults_are_the_specs_and_the_options_change_them() {
        let archive = args(&format!("{STORE} --archive-dir /a"))
            .unwrap()
            .unwrap()
            .archive
            .unwrap();
        assert_eq!(archive.retention.window, Duration::from_hours(14 * 24));
        assert_eq!(archive.retention.daily, Duration::from_hours(35 * 24));
        assert_eq!(archive.retention.monthly, 12);
        assert!(archive.retention.grace >= Duration::from_hours(1));
        assert_eq!(archive.collect_every, Duration::from_hours(1));
        let line = format!(
            "{STORE} --archive-dir /a --archive-keep-log-days 7 --archive-keep-daily-days 0 \
             --archive-keep-monthly-months 3 --archive-collect-ms 60000 \
             --archive-collect-grace-ms 1800000"
        );
        let archive = args(&line).unwrap().unwrap().archive.unwrap();
        assert_eq!(archive.retention.window, Duration::from_hours(7 * 24));
        assert_eq!(archive.retention.daily, Duration::ZERO);
        assert_eq!(archive.retention.monthly, 3);
        assert_eq!(archive.retention.grace, Duration::from_mins(30));
        assert_eq!(archive.collect_every, Duration::from_mins(1));
        // 0 turns collecting off on the node.
        let off = args(&format!("{STORE} --archive-dir /a --archive-collect-ms 0"))
            .unwrap()
            .unwrap()
            .archive
            .unwrap();
        assert!(off.collect_every.is_zero());
        for (line, wanted) in [
            ("--archive-keep-log-days 0", "at least 1"),
            ("--archive-keep-log-days 99999", "at most"),
            ("--archive-keep-daily-days x", "cannot read"),
        ] {
            let e = args(&format!("{STORE} --archive-dir /a {line}")).unwrap_err();
            assert!(e.contains(wanted), "{line}: {e}");
        }
        let e = args(&format!("{STORE} --archive-collect-ms 1000")).unwrap_err();
        assert!(e.contains("without an archive"), "{e}");
    }

    #[test]
    fn an_s3_archive_and_its_checkpoint_options() {
        let line = format!(
            "{STORE} --archive-s3-bucket my-bucket --archive-s3-endpoint http://127.0.0.1:9000 \
             --archive-s3-prefix prod --archive-checkpoint-ms 60000 --archive-checkpoint-rate 0"
        );
        let archive = args(&line).unwrap().unwrap().archive.unwrap();
        assert_eq!(
            archive.backend,
            ArchiveBackend::S3 {
                bucket: "my-bucket".into(),
                region: "us-east-1".into(),
                endpoint: Some("http://127.0.0.1:9000".into()),
                prefix: "prod".into(),
            }
        );
        assert_eq!(archive.checkpoint_every, Duration::from_mins(1));
        assert_eq!(archive.checkpoint_rate, 0, "0 is no limit");
    }

    #[test]
    fn the_logs_options_are_read_and_stand_on_an_archive() {
        let line =
            format!("{STORE} --archive-dir /a --archive-log-ms 250 --archive-log-bytes 4096");
        let archive = args(&line).unwrap().unwrap().archive.unwrap();
        assert_eq!(archive.log_every, Duration::from_millis(250));
        assert_eq!(archive.log_bytes, 4096);
        assert_eq!(
            archive.checkpoint_every,
            Duration::from_mins(15),
            "the rest is as it was"
        );
        for line in ["--archive-log-ms 1000", "--archive-log-bytes 1"] {
            let e = args(&format!("{STORE} {line}")).unwrap_err();
            assert!(e.contains("without an archive"), "{line}: {e}");
        }
        let e = args(&format!("{STORE} --archive-dir /a --archive-log-bytes 0")).unwrap_err();
        assert!(e.contains("at least 1"), "{e}");
    }

    #[test]
    fn the_file_gives_the_logs_options_and_a_flag_replaces_them() {
        let dir =
            std::env::temp_dir().join(format!("hashtally-archive-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("server.toml");
        std::fs::write(
            &file,
            "archive_dir = \"/a\"\narchive_log_ms = 2000\narchive_log_bytes = 1048576\n",
        )
        .unwrap();
        let from_file = args(&format!("{STORE} --config {}", file.display()))
            .unwrap()
            .unwrap()
            .archive
            .unwrap();
        assert_eq!(from_file.log_every, Duration::from_secs(2));
        assert_eq!(from_file.log_bytes, 1 << 20);
        let flagged = args(&format!(
            "{STORE} --config {} --archive-log-ms 5",
            file.display()
        ))
        .unwrap()
        .unwrap()
        .archive
        .unwrap();
        assert_eq!(flagged.log_every, Duration::from_millis(5));
        assert_eq!(flagged.log_bytes, 1 << 20);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn options_that_do_not_make_an_archive_are_refused() {
        for (line, wanted) in [
            (
                "--archive-dir /a --archive-s3-bucket b",
                "exclude each other",
            ),
            (
                "--archive-dir /a --archive-s3-region eu-west-1",
                "go with --archive-s3-bucket",
            ),
            ("--archive-checkpoint-ms 1000", "without an archive"),
            ("--archive-s3-prefix p", "without an archive"),
            ("--archive-s3-bucket B", "bucket"),
            (
                "--archive-checkpoint-rate x --archive-dir /a",
                "cannot read",
            ),
        ] {
            let e = args(&format!("{STORE} {line}")).unwrap_err();
            assert!(e.contains(wanted), "{line}: {e}");
        }
        let e = args("--dir /d --archive-dir /a").unwrap_err();
        assert!(e.contains("--store"), "{e}");
    }
}
