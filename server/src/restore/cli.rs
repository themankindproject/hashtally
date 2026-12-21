//! The command line of `hashtally-server restore`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::plan::Target;
use super::{Config, DEFAULT_PARALLEL, NodeDirs, time};
use crate::archive_config::ArchiveParts;
use crate::config::parse;
use crate::log::Log;

/// What `restore --help` prints.
pub const USAGE: &str = "\
hashtally-server restore: make a catalog, and the directories of a node or a group, from the archive

usage: hashtally-server restore ARCHIVE TARGET OUTPUT [options]

ARCHIVE (where the group or node archived to):
  --archive-dir DIR            a directory
  --archive-s3-bucket BUCKET   an S3 bucket; --archive-s3-region (us-east-1), --archive-s3-endpoint
                               and --archive-s3-prefix go with it; credentials as for the node

TARGET (exactly one):
  --latest                     the newest point the archive holds
  --at-position N              the state after log position N (the lsn of a write)
  --at-time TIME               the state the archive held at TIME, UTC (2026-12-10T12:15:00Z). The
                               archive's own clock is read, never a node's: no write after TIME is in
                               it, and every write more than a shipping interval (10 s by default) and
                               the upload before it is. An archive copied without its modified times
                               cannot be restored to a time

OUTPUT (at least one; --plan needs none):
  --store DIR --wal DIR        a node's directories, made from the archive: a single node's archive is
                               restored into --store and gets a log that starts after the position; a
                               group's is seeded as 'seed' does, which needs --node-id
  --node-id N                  the id the node of a group runs as (a member of the group's membership)
  --vote-term T                the term of the vote a node of a group starts with: above every term of
                               the checkpoint and the log up to the position. Default: one above the
                               highest, which every node computes alike from the same position
  --checkpoint DIR             a group's restored checkpoint, made in DIR (new or empty), for
                               'hashtally-server seed' on each node. Its output says the --vote-term

options:
  --archive-keep-log-days N, --archive-keep-daily-days N, --archive-keep-monthly-months N
                               what the group that wrote the archive keeps (14, 35 and 12 unless it
                               was given others): a restore starts only from a checkpoint that policy
                               keeps, and refuses a target outside it
  --member ID=ADDR             a group whose nodes have other addresses than before: member ID's peer
                               address in the membership the nodes start with is ADDR (once for each
                               node that moved; the others keep theirs)
  --plan                       say what would be restored (the checkpoint, the chunks, the bytes) and
                               stop: nothing is downloaded or made
  --from-checkpoint N          start from the kept checkpoint at log position N, not the newest one at or
                               before the target: the same position restored from two checkpoints must
                               give one catalog (the restore drill checks it). Refused when the archive
                               keeps no checkpoint at N, N is after the target, or the log after N is gone
  --scratch DIR                where chunks of the log are downloaded, one at a time (default: beside
                               the output)
  --parallel N                 files of the checkpoint downloaded at once (8)

It prints lines of JSON: restore_planned, restore_downloaded, restore_replayed, restore_saved,
restore_seeded and restored, with how long each step took. Exit code 2 for a command line it cannot
read, 1 for a restore that did not happen: a target the archive cannot give, a log with a gap or of two
histories, a damaged object. Nothing is left behind after a failure.

Give every node of one group the same --at-position (find it with --plan --latest), so that all are
seeded at one position. Give the restored group an archive of its own: its leader would otherwise try to
continue the old one, and refuse. Then start each node with its usual options, no --bootstrap and no
--peer: the membership is the checkpoint's.
";

impl Config {
    /// Read the command line, without the program name and `restore`.
    /// `Ok(None)` asks for the usage text.
    ///
    /// # Errors
    ///
    /// A message for a flag or value not understood, a flag that is missing or
    /// that cannot go with another.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let args: Vec<String> = args.into_iter().collect();
        if args.iter().any(|a| a == "-h" || a == "--help") {
            return Ok(None);
        }
        let mut archive = ArchiveParts::default();
        let mut target: Option<Target> = None;
        let mut set_target = |new: Target| match target.replace(new) {
            None => Ok(()),
            Some(_) => Err("give one of --latest, --at-position and --at-time".to_owned()),
        };
        let (mut checkpoint, mut store, mut wal) = (None, None, None);
        let (mut node_id, mut vote_term) = (None, None);
        let mut members: BTreeMap<u64, String> = BTreeMap::new();
        let (mut scratch, mut parallel, mut plan_only) = (None, DEFAULT_PARALLEL, false);
        let mut from_checkpoint = None;
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                // The options of the archive that say where it is; the ones that say
                // how a node writes to it have no meaning here.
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
                "--latest" => set_target(Target::Latest)?,
                "--at-position" => set_target(Target::Position(parse(&flag, &value()?)?))?,
                "--at-time" => set_target(Target::Time(time::parse(&value()?)?))?,
                "--checkpoint" => checkpoint = Some(PathBuf::from(value()?)),
                "--store" => store = Some(PathBuf::from(value()?)),
                "--wal" => wal = Some(PathBuf::from(value()?)),
                "--node-id" => node_id = Some(parse::<u64>(&flag, &value()?)?),
                "--vote-term" => vote_term = Some(parse::<u64>(&flag, &value()?)?),
                "--member" => {
                    let text = value()?;
                    let (id, addr) = text
                        .split_once('=')
                        .ok_or_else(|| format!("--member: cannot read {text:?} (write ID=ADDR)"))?;
                    let id: u64 = parse("--member", id)?;
                    if addr.is_empty() || addr.contains(char::is_whitespace) {
                        return Err(format!("--member: {text:?} has no address to use"));
                    }
                    if members.insert(id, addr.to_owned()).is_some() {
                        return Err(format!("--member names node {id} twice"));
                    }
                }
                "--plan" => plan_only = true,
                "--from-checkpoint" => from_checkpoint = Some(parse(&flag, &value()?)?),
                "--scratch" => scratch = Some(PathBuf::from(value()?)),
                "--parallel" => parallel = parse(&flag, &value()?)?,
                other => return Err(format!("unknown option {other:?}")),
            }
        }
        let archive = archive
            .finish()?
            .ok_or("restore needs --archive-dir or --archive-s3-bucket")?;
        let (backend, retention) = (archive.backend, archive.retention);
        let target = target.ok_or("restore needs --latest, --at-position or --at-time")?;
        let node = match (store, wal) {
            (Some(store), Some(wal)) => Some(NodeDirs {
                store,
                wal,
                node_id,
                vote_term,
            }),
            (None, None) if node_id.is_none() && vote_term.is_none() => None,
            (None, None) => {
                return Err("--node-id and --vote-term go with --store and --wal".into());
            }
            _ => return Err("--store and --wal go together".into()),
        };
        if !plan_only && checkpoint.is_none() && node.is_none() {
            return Err("restore needs an output: --checkpoint DIR, or --store DIR and --wal DIR (or --plan)".into());
        }
        if parallel == 0 {
            return Err("--parallel must be at least 1".into());
        }
        let mut config = Self::new(backend, target);
        config.checkpoint = checkpoint;
        config.node = node;
        config.members = members;
        config.scratch = scratch;
        config.parallel = parallel;
        config.plan_only = plan_only;
        config.from_checkpoint = from_checkpoint;
        config.retention = retention;
        config.log = Log::stdout();
        Ok(Some(config))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::ArchiveBackend;

    fn args(line: &str) -> Result<Option<Config>, String> {
        Config::from_args(line.split_whitespace().map(String::from))
    }

    #[test]
    fn a_restore_names_an_archive_a_target_and_an_output() {
        let config = args(
            "--archive-dir /a --at-position 42 --store /s --wal /w --node-id 2 --vote-term 9 \
             --member 1=10.0.0.1:7000 --member 3=c:7000 --parallel 4 --scratch /t",
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.archive, ArchiveBackend::Dir("/a".into()));
        assert_eq!(config.target, Target::Position(42));
        assert_eq!(
            config.node,
            Some(NodeDirs {
                store: "/s".into(),
                wal: "/w".into(),
                node_id: Some(2),
                vote_term: Some(9),
            })
        );
        assert_eq!(config.members.len(), 2);
        assert_eq!(config.members[&1], "10.0.0.1:7000");
        assert_eq!((config.parallel, config.plan_only), (4, false));
        assert_eq!(config.from_checkpoint, None);
        assert_eq!(config.scratch, Some("/t".into()));

        let config =
            args("--archive-s3-bucket my-bucket --archive-s3-prefix p --latest --checkpoint /c")
                .unwrap()
                .unwrap();
        assert!(matches!(
            config.archive,
            ArchiveBackend::S3 { ref bucket, ref prefix, .. } if bucket == "my-bucket" && prefix == "p"
        ));
        assert_eq!(config.target, Target::Latest);
        assert_eq!(config.checkpoint, Some("/c".into()));

        let config = args("--archive-dir /a --at-position 9 --from-checkpoint 4 --plan")
            .unwrap()
            .unwrap();
        assert_eq!(config.from_checkpoint, Some(4));

        let config = args("--archive-dir /a --at-time 2023-11-14T22:13:20.5Z --plan")
            .unwrap()
            .unwrap();
        assert_eq!(
            config.target,
            Target::Time(UNIX_EPOCH + Duration::from_millis(1_700_000_000_500))
        );
        assert!(config.plan_only);
        assert!(args("--help").unwrap().is_none());
    }

    #[test]
    fn what_cannot_go_together_or_is_missing_is_named() {
        for (line, wanted) in [
            ("--latest --store /s --wal /w", "--archive-dir"),
            ("--archive-dir /a --store /s --wal /w", "--latest"),
            ("--archive-dir /a --latest --at-position 3 --plan", "one of"),
            ("--archive-dir /a --latest", "an output"),
            ("--archive-dir /a --latest --store /s", "go together"),
            (
                "--archive-dir /a --latest --node-id 1 --checkpoint /c",
                "go with --store",
            ),
            (
                "--archive-dir /a --archive-s3-bucket my-bucket --latest --plan",
                "exclude each other",
            ),
            (
                "--archive-dir /a --latest --plan --archive-log-ms 5",
                "unknown option",
            ),
            ("--archive-dir /a --latest --plan --member 1", "ID=ADDR"),
            (
                "--archive-dir /a --latest --plan --member x=a:1",
                "cannot read",
            ),
            ("--archive-dir /a --latest --plan --member 1=", "no address"),
            (
                "--archive-dir /a --latest --plan --member 1=a:1 --member 1=b:1",
                "twice",
            ),
            (
                "--archive-dir /a --at-time yesterday --plan",
                "2026-12-10T12:15:00Z",
            ),
            ("--archive-dir /a --at-position x --plan", "cannot read"),
            (
                "--archive-dir /a --latest --plan --parallel 0",
                "at least 1",
            ),
            (
                "--archive-dir /a --latest --plan --from-checkpoint x",
                "cannot read",
            ),
            ("--archive-dir /a --latest --plan --nope", "unknown option"),
            ("--archive-dir /a --latest --plan --store", "needs a value"),
        ] {
            let e = args(line).expect_err(line);
            assert!(e.contains(wanted), "{line}: {e}");
        }
    }
}
