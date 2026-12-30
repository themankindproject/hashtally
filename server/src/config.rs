//! Command-line and file configuration.

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use hashtally::SearchOptions;
use serde::Deserialize;

use crate::archive_config::{ArchiveConfig, ArchiveParts};
use crate::auth::Tokens;
use crate::limits;
use crate::log::Log;
use crate::ops;
use crate::preset::{Presets, Settings};
use crate::priority;
use crate::release::Level;
use crate::sentry::SentryConfig;

/// Where the catalog comes from, and whether this node writes it.
///
/// The first two only read: another process writes the catalog, and the
/// node serves what it saves. [`Source::Store`] makes the node the writer:
/// it owns the directory, takes writes over HTTP, and keeps a write-ahead log
/// of them.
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
    /// A catalog directory this node writes: opened as a `CatalogStore`
    /// (made if the directory holds no catalog), brought up to date from the
    /// log, and changed by `PUT`, `DELETE` and batch requests, each made
    /// durable in the log before it is answered. Nothing reloads it.
    Store {
        /// The directory of the store: a catalog directory, such as the
        /// import's.
        path: PathBuf,
        /// The directory of the write-ahead log, made if it does not exist.
        /// It belongs on the disk the log is to be made durable on.
        wal: PathBuf,
    },
}

/// Where the tokens of the four roles come from.
#[derive(Clone, Debug)]
pub enum TokenSource {
    /// A file (`--tokens`; its lines are in `Tokens::parse`), which the node
    /// reads at start and looks at again for changes: a rotation needs no
    /// restart.
    File(PathBuf),
    /// Tokens given to a node that a program starts in its own process, a
    /// test or a benchmark. The server's command line has no way to give any:
    /// a token on it would be in the process list.
    Fixed(Tokens),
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
    /// The bytes that the searches of the node may hold together for the
    /// votes they count: a search that would pass it is refused with 503, and
    /// one that could never fit with 422. A quarter of the memory the process
    /// may use, unless it is set.
    pub search_memory: usize,
    /// The largest search body accepted, in bytes.
    pub max_body: usize,
    /// The largest body of a write accepted, in bytes: 16 MiB.
    pub max_write_body: usize,
    /// The most rows one reference of a write may have: 1,000,000.
    pub max_rows: usize,
    /// The bytes of writes that may wait to be logged and applied; past
    /// that a write is refused with 503 at once. A write is taken when
    /// nothing waits, whatever its size.
    pub write_queue: usize,
    /// The most postings a merge of the catalog's segments may join on the
    /// apply thread; a larger one runs on a thread of its own while writes
    /// go on (`CatalogStore::set_merge_limit`). 0 runs every merge on the
    /// apply thread.
    pub merge_limit: usize,
    /// The most postings the write buffer holds before it becomes a
    /// segment (`CatalogStore::set_buffer_limit`): writes and the replay
    /// of the log then skip every merge smaller than that. 0 builds a
    /// segment for every reference.
    pub buffer_postings: usize,
    /// The most segments the catalog may have while a merge runs before
    /// writes wait for it: every search reads each segment, so past this
    /// the writes slow down rather than the searches. 0 for no bound.
    pub max_segments: usize,
    /// A store is checkpointed once this long has passed since the last
    /// checkpoint began, if anything was applied since; zero for no such
    /// trigger.
    pub checkpoint_every: Duration,
    /// A store is checkpointed once this many operations were applied since
    /// the last checkpoint began; zero for no such trigger. With both zero
    /// a store is checkpointed only when the node stops.
    pub checkpoint_entries: u64,
    /// A segment of the write-ahead log is closed once the next batch would
    /// pass this many bytes: 64 MiB. The log drops whole segments only, so
    /// a small one is for tests that must see it roll and purge.
    pub wal_segment_bytes: u64,
    /// A node refuses writes while a disk it writes to (the store's and the
    /// log's) is this percent full or more, as `df` counts it (used over used
    /// and available to a user), and takes them again once it is two points
    /// under; 0 never refuses. The refusal is a 503 with `Retry-After`, made
    /// by the leader of a group and by a node of none: searches, replication and
    /// the node's own checkpoints go on, and a disk that fills past it fails
    /// the log, which stops the node (see `raft::failure`). 95.
    pub disk_full_pct: u8,
    /// The CPUs the threads that log, apply and merge keep to, and every
    /// other thread of the node keeps off (`split_cpus`); none to share
    /// every CPU, the writes at a lower priority. Give whole cores: both
    /// hyperthreads of each.
    pub write_cpus: Vec<usize>,
    /// The threads a merge, or another pass that would use every core, may
    /// take (`hashtally::set_max_threads`); 0 for every core. Searches
    /// take what they ask for whatever this is.
    pub merge_threads: usize,
    /// A search thread gives back the buffers of its scratch when they hold
    /// more than this many bytes beyond its counters after a search, or more
    /// than its part of half of `search_memory`.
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
    /// The group this node is a member of, over `--store`: replication by
    /// raft, with the peer port. `None` for a node that leads its own log.
    pub group: Option<GroupConfig>,
    /// The level this node writes its formats at (see [`crate::release`]): a
    /// group's is raised, never lowered, by its `finalize` entry, and everything
    /// on the node that writes a format reads it. Not an option: a group is
    /// finalized by its leader's route, not by a flag on a node.
    pub level: Level,
    /// The archive the node's checkpoints are uploaded to, and how; `None`
    /// for a node that archives nothing.
    pub archive: Option<ArchiveConfig>,
    /// The PEM file of the certificate chain of the client port, which speaks
    /// TLS and nothing else. The node does not listen without it (see
    /// `run`), and no option makes it.
    pub tls_cert: Option<PathBuf>,
    /// The PEM file of the key of `tls_cert`.
    pub tls_key: Option<PathBuf>,
    /// The bearer tokens of the four roles. A node does not start without
    /// them: every route but `/healthz`, `/readyz` and `/status` takes one.
    pub tokens: Option<TokenSource>,
    /// How often the node looks at the tokens file and the certificate files
    /// for a change, to take it into use without a restart: 5 s. A `SIGHUP`
    /// looks at once. Zero for never (only the signal does).
    pub credentials_poll: Duration,
    /// How long the head of a request may take to arrive, and how long a
    /// connection is kept with no request on it: 30 s. A caller that is slower
    /// is cut off (see `crate::serve`).
    pub header_timeout: Duration,
    /// How long a request's body may take, from the arrival of its head to its
    /// last byte: 30 s. A request that is slower is answered 408.
    pub body_timeout: Duration,
    /// How long an answer may wait to be taken by the caller with no byte of it
    /// going: 60 s. A caller that reads slower is cut off.
    pub write_timeout: Duration,
    /// The most connections of the client port at once, handshakes under way
    /// included: 1024. One more is closed unanswered.
    pub max_connections: usize,
    /// The bytes of request bodies that may be in flight at once, counted by
    /// the length each says it has: 256 MiB. A request that would pass it is
    /// answered 503 before its body is read.
    pub max_inflight_bytes: usize,
    /// Where the node reports its errors to Sentry, if anywhere: the file that
    /// holds its DSN, and what the events say of their environment. Nothing is
    /// reported without it.
    pub sentry: Option<SentryConfig>,
}

/// What a node of a replicated group is told besides what a single node is:
/// who it is, who the others are, where it listens for them, and the
/// certificates that make them trust each other. Written on the command line
/// as `--node-id`, `--peer-listen`, `--peer`, `--peer-ca`, `--peer-cert` and
/// `--peer-key` (required together; `--peer` only to bootstrap), or in the file.
#[derive(Clone, Debug)]
pub struct GroupConfig {
    /// This node's id: a number, the same for ever, one in the group.
    pub node_id: u64,
    /// The address of the peer port, where the other nodes connect over
    /// mutual TLS.
    pub peer_listen: SocketAddr,
    /// The members the group is initialized with: node id and the address the
    /// others reach it at. The same list on every node, this one included.
    /// Empty for a node that joins a group that is running: it learns the
    /// membership from the log.
    pub members: BTreeMap<u64, String>,
    /// The PEM file of the certificate authority every node's certificate is
    /// signed by: what a node checks the other's certificate against, whether it
    /// dials or accepts.
    pub ca: PathBuf,
    /// The PEM file of this node's certificate chain.
    pub cert: PathBuf,
    /// The PEM file of this node's private key.
    pub key: PathBuf,
    /// The DNS name every node's certificate carries, which a dialing node
    /// checks the certificate it is shown for: one name for the group, so that
    /// a node's address may change without a new certificate.
    pub tls_name: String,
    /// Initialize the group with `members` if this node has no log and no vote
    /// yet. Harmless on every node: only one initialization takes, and a node
    /// that is initialized already does nothing.
    pub bootstrap: bool,
    /// How often a leader tells the others it leads: 250 ms.
    pub heartbeat: Duration,
    /// The shortest and the longest wait, drawn at random between them, that
    /// a node adds to the lease of the leader it follows before it stands for
    /// election: 750 ms and 1.5 s. A follower grants no vote while the lease,
    /// which is `election_max` long from the last heartbeat it had, runs, so a
    /// leader that stops is replaced after `election_max` and the wait drawn
    /// (2.25 to 3 s by default, and a vote or two more when two nodes stand at
    /// once), and a longer `election_max` is a slower takeover. Keep
    /// `election_min` at three heartbeats or more: a shorter one stands for
    /// election against a leader a few late heartbeats away.
    pub election_min: Duration,
    /// See `election_min`.
    pub election_max: Duration,
    /// How long dialing a peer, handshake included, may take: 1 s.
    pub connect_timeout: Duration,
    /// How long a peer may stay silent while a request waits for its answer
    /// before the connection is given up: 3 s.
    pub timeout: Duration,
    /// The most append requests in flight to one peer: 16.
    pub window: usize,
    /// The most bytes of append requests in flight to one peer, beyond the
    /// request that takes it over the limit: 16 MiB.
    pub window_bytes: usize,
    /// The most bytes a second the files of a checkpoint are sent at to a peer,
    /// 0 for no limit: 256 MiB.
    pub copy_rate: u64,
    /// How many log entries before the checkpoint that decides what the log
    /// keeps are kept too, for peers that are a little behind: 1000.
    pub log_keep: u64,
    /// How long the log is kept past the checkpoint that covers it: an hour. A
    /// peer that was away less long catches up from the log, a peer that was
    /// away longer from a copy of a checkpoint.
    pub log_keep_for: Duration,
}

impl GroupConfig {
    /// The defaults for a node `node_id` of `members`, which listens at
    /// `peer_listen` and holds the certificates at `ca`, `cert` and `key`.
    pub fn new(
        node_id: u64,
        peer_listen: SocketAddr,
        members: BTreeMap<u64, String>,
        ca: PathBuf,
        cert: PathBuf,
        key: PathBuf,
    ) -> Self {
        Self {
            node_id,
            peer_listen,
            members,
            ca,
            cert,
            key,
            tls_name: "hashtally-peer".into(),
            bootstrap: false,
            heartbeat: Duration::from_millis(250),
            election_min: Duration::from_millis(750),
            election_max: Duration::from_millis(1500),
            connect_timeout: Duration::from_secs(1),
            timeout: Duration::from_secs(3),
            window: 16,
            window_bytes: 16 << 20,
            copy_rate: 256 << 20,
            log_keep: 1000,
            log_keep_for: Duration::from_hours(1),
        }
    }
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
            search_memory: limits::memory().map_or(1 << 30, |bytes| bytes / 4),
            max_body: 8 << 20,
            max_write_body: ops::MAX_BODY,
            max_rows: ops::MAX_ROWS,
            write_queue: 64 << 20,
            merge_limit: 1 << 20,
            buffer_postings: 1 << 20,
            max_segments: 16,
            checkpoint_every: Duration::from_secs(300),
            checkpoint_entries: 30_000,
            wal_segment_bytes: 64 << 20,
            disk_full_pct: 95,
            write_cpus: Vec::new(),
            merge_threads: 2,
            scratch_limit: 256 << 20,
            drain: Duration::ZERO,
            allow_keyless: false,
            presets: Presets::default(),
            slow_search: Duration::from_millis(250),
            log: Log::stdout(),
            group: None,
            level: Level::default(),
            archive: None,
            tls_cert: None,
            tls_key: None,
            tokens: None,
            credentials_poll: Duration::from_secs(5),
            header_timeout: Duration::from_secs(30),
            body_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(60),
            max_connections: 1024,
            max_inflight_bytes: 256 << 20,
            sentry: None,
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
        let mut group_file = GroupParts::default();
        let mut archive_file = ArchiveParts::default();
        let mut sentry_file = SentryParts::default();
        if let Some(path) = config_flag(&args)? {
            let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            (from_file, group_file, archive_file, sentry_file) = config
                .apply_file(&text)
                .map_err(|e| format!("{}: {e}", path.display()))?;
        }
        let mut flags = Sources::default();
        let mut group_flags = GroupParts::default();
        let mut archive_flags = ArchiveParts::default();
        let mut sentry = SentryParts::default();
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--config" => {
                    value()?;
                }
                "--dir" => flags.dir = Some(PathBuf::from(value()?)),
                "--snapshot" => flags.snapshot = Some(PathBuf::from(value()?)),
                "--store" => flags.store = Some(PathBuf::from(value()?)),
                "--wal" => flags.wal = Some(PathBuf::from(value()?)),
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
                "--search-memory" => config.search_memory = parse(&flag, &value()?)?,
                "--max-body" => config.max_body = parse(&flag, &value()?)?,
                "--max-write-body" => config.max_write_body = parse(&flag, &value()?)?,
                "--max-rows" => config.max_rows = parse(&flag, &value()?)?,
                "--write-queue" => config.write_queue = parse(&flag, &value()?)?,
                "--merge-limit" => config.merge_limit = parse(&flag, &value()?)?,
                "--buffer-postings" => config.buffer_postings = parse(&flag, &value()?)?,
                "--max-segments" => config.max_segments = parse(&flag, &value()?)?,
                "--checkpoint-ms" => config.checkpoint_every = millis(&flag, &value()?)?,
                "--checkpoint-entries" => config.checkpoint_entries = parse(&flag, &value()?)?,
                "--wal-segment-bytes" => config.wal_segment_bytes = parse(&flag, &value()?)?,
                "--disk-full-pct" => config.disk_full_pct = parse(&flag, &value()?)?,
                "--write-cpus" => {
                    config.write_cpus =
                        priority::parse_cpus(&value()?).map_err(|e| format!("{flag}: {e}"))?;
                }
                "--merge-threads" => config.merge_threads = parse(&flag, &value()?)?,
                "--scratch-limit" => config.scratch_limit = parse(&flag, &value()?)?,
                "--drain-ms" => config.drain = millis(&flag, &value()?)?,
                "--allow-keyless" => config.allow_keyless = true,
                "--slow-search-ms" => config.slow_search = millis(&flag, &value()?)?,
                "--default-preset" => config.presets.set_default(&value()?)?,
                "--tls-cert" => config.tls_cert = Some(PathBuf::from(value()?)),
                "--tls-key" => config.tls_key = Some(PathBuf::from(value()?)),
                "--tokens" => config.tokens = Some(TokenSource::File(PathBuf::from(value()?))),
                "--credentials-poll-ms" => config.credentials_poll = millis(&flag, &value()?)?,
                "--header-timeout-ms" => config.header_timeout = millis(&flag, &value()?)?,
                "--body-timeout-ms" => config.body_timeout = millis(&flag, &value()?)?,
                "--write-timeout-ms" => config.write_timeout = millis(&flag, &value()?)?,
                "--max-connections" => config.max_connections = parse(&flag, &value()?)?,
                "--max-inflight-bytes" => config.max_inflight_bytes = parse(&flag, &value()?)?,
                "--sentry-dsn-file" => sentry.dsn_file = Some(PathBuf::from(value()?)),
                "--sentry-environment" => sentry.environment = Some(value()?),
                other => {
                    if !group_flags.flag(other, &mut value)?
                        && !archive_flags.flag(other, &mut value)?
                    {
                        return Err(format!("unknown argument {other}"));
                    }
                }
            }
        }
        let sources = if flags.dir.is_some() || flags.snapshot.is_some() || flags.store.is_some() {
            flags
        } else {
            Sources {
                sync_from: flags.sync_from.or(from_file.sync_from),
                wal: flags.wal.or(from_file.wal),
                ..from_file
            }
        };
        config.source = sources.into_source()?;
        config.group = group_file.over(group_flags).finish()?;
        config.archive = archive_file.over(archive_flags).finish()?;
        config.sentry = sentry.over(sentry_file).finish()?;
        config.check()?;
        Ok(Some(config))
    }

    /// A configuration for a node of this process that only reads the catalog
    /// directory `dir`, with what the configuration file `file` of another node
    /// says of searches (its presets, floors and limits): whatever the file says of
    /// that node's source, its group, its archive and its credentials is left out.
    /// The restore drill serves a restored catalog this way, so that a search means
    /// the same on both sides.
    ///
    /// # Errors
    ///
    /// The file cannot be read, parsed or validated.
    pub(crate) fn serving(
        dir: &std::path::Path,
        file: Option<&std::path::Path>,
    ) -> Result<Self, String> {
        let mut config = Self::new(Source::Dir {
            path: dir.to_owned(),
            sync_from: None,
        });
        if let Some(path) = file {
            let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
            // The parts of the file that are about another node are read for their
            // errors and dropped.
            config
                .apply_file(&text)
                .map_err(|e| format!("{}: {e}", path.display()))?;
        }
        config.group = None;
        config.archive = None;
        config.tls_cert = None;
        config.tls_key = None;
        config.tokens = None;
        Ok(config)
    }

    /// The options that contradict each other or cannot work, once the file
    /// and the flags are both in.
    fn check(&self) -> Result<(), String> {
        let store = matches!(self.source, Source::Store { .. });
        if self.group.is_some() && !store {
            return Err("a group (--node-id, --peer, ...) needs --store and --wal".into());
        }
        if self.archive.is_some() && !store {
            return Err(
                "an archive (--archive-dir, --archive-s3-bucket) needs --store and --wal".into(),
            );
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err("--tls-cert and --tls-key go together".into());
        }
        if self.search_threads == 0 || self.io_threads == 0 {
            return Err("thread counts must be at least 1".into());
        }
        if self.search_memory == 0 {
            return Err("--search-memory must be at least 1".into());
        }
        if self.max_rows == 0 || self.max_write_body == 0 {
            return Err("--max-rows and --max-write-body must be at least 1".into());
        }
        // A clock is added to the time of a request: one that is years long is
        // a panic of an overflow there, and no use to anyone.
        let day = Duration::from_hours(24);
        for clock in [self.header_timeout, self.body_timeout, self.write_timeout] {
            if clock.is_zero() || clock > day {
                return Err(
                    "--header-timeout-ms, --body-timeout-ms and --write-timeout-ms must be from 1 to 86400000 (a day)"
                        .into(),
                );
            }
        }
        if self.max_connections == 0 || self.max_inflight_bytes == 0 {
            return Err("--max-connections and --max-inflight-bytes must be at least 1".into());
        }
        if self.disk_full_pct > 100 {
            return Err("--disk-full-pct is a percent: 0 for never, up to 100".into());
        }
        Ok(())
    }

    /// Take the client port's certificate, key and tokens files, and how
    /// often they are looked at, where the configuration file names them.
    fn apply_credentials(
        &mut self,
        tls_cert: Option<PathBuf>,
        tls_key: Option<PathBuf>,
        tokens: Option<PathBuf>,
        poll_ms: Option<u64>,
    ) {
        if tls_cert.is_some() {
            self.tls_cert = tls_cert;
        }
        if tls_key.is_some() {
            self.tls_key = tls_key;
        }
        if let Some(path) = tokens {
            self.tokens = Some(TokenSource::File(path));
        }
        set(
            &mut self.credentials_poll,
            poll_ms.map(Duration::from_millis),
        );
    }

    /// Take the clocks and limits on the client port's callers, where the
    /// configuration file names them.
    fn apply_caller_limits(&mut self, file: &File) {
        let millis = |ms: Option<u64>| ms.map(Duration::from_millis);
        set(&mut self.header_timeout, millis(file.header_timeout_ms));
        set(&mut self.body_timeout, millis(file.body_timeout_ms));
        set(&mut self.write_timeout, millis(file.write_timeout_ms));
        set(&mut self.max_connections, file.max_connections);
        set(&mut self.max_inflight_bytes, file.max_inflight_bytes);
    }

    /// Set what the configuration file `text` names, and return the source
    /// it names. Every problem in the presets is reported at once; a
    /// problem in the syntax, an unknown key or a value of the wrong type
    /// stops at the first.
    #[allow(
        clippy::too_many_lines,
        reason = "one field of the file for each option"
    )]
    fn apply_file(
        &mut self,
        text: &str,
    ) -> Result<(Sources, GroupParts, ArchiveParts, SentryParts), String> {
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
        set(&mut self.search_memory, file.search_memory);
        set(&mut self.max_body, file.max_body);
        set(&mut self.max_write_body, file.max_write_body);
        set(&mut self.max_rows, file.max_rows);
        set(&mut self.write_queue, file.write_queue);
        set(&mut self.merge_limit, file.merge_limit);
        set(&mut self.buffer_postings, file.buffer_postings);
        set(&mut self.max_segments, file.max_segments);
        set(
            &mut self.checkpoint_every,
            file.checkpoint_ms.map(Duration::from_millis),
        );
        set(&mut self.checkpoint_entries, file.checkpoint_entries);
        set(&mut self.wal_segment_bytes, file.wal_segment_bytes);
        set(&mut self.disk_full_pct, file.disk_full_pct);
        if let Some(cpus) = &file.write_cpus {
            self.write_cpus = priority::parse_cpus(cpus).map_err(|e| format!("write_cpus: {e}"))?;
        }
        set(&mut self.merge_threads, file.merge_threads);
        set(&mut self.scratch_limit, file.scratch_limit);
        set(&mut self.drain, file.drain_ms.map(Duration::from_millis));
        set(&mut self.allow_keyless, file.allow_keyless);
        set(
            &mut self.slow_search,
            file.slow_search_ms.map(Duration::from_millis),
        );
        self.apply_caller_limits(&file);
        self.apply_credentials(
            file.tls_cert,
            file.tls_key,
            file.tokens,
            file.credentials_poll_ms,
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
            Ok((
                Sources {
                    dir: file.dir,
                    snapshot: file.snapshot,
                    store: file.store,
                    wal: file.wal,
                    sync_from: file.sync_from,
                },
                GroupParts {
                    node_id: file.node_id,
                    peer_listen: file.peer_listen,
                    peers: file.peers,
                    ca: file.peer_ca,
                    cert: file.peer_cert,
                    key: file.peer_key,
                    tls_name: file.peer_name,
                    bootstrap: file.bootstrap,
                    heartbeat: file.heartbeat_ms.map(Duration::from_millis),
                    election_min: file.election_min_ms.map(Duration::from_millis),
                    election_max: file.election_max_ms.map(Duration::from_millis),
                    connect_timeout: file.peer_connect_ms.map(Duration::from_millis),
                    timeout: file.peer_timeout_ms.map(Duration::from_millis),
                    window: file.peer_window,
                    window_bytes: file.peer_window_bytes,
                    copy_rate: file.copy_rate,
                    log_keep: file.raft_log_keep,
                    log_keep_for: file.raft_log_keep_ms.map(Duration::from_millis),
                },
                ArchiveParts {
                    dir: file.archive_dir,
                    bucket: file.archive_s3_bucket,
                    region: file.archive_s3_region,
                    endpoint: file.archive_s3_endpoint,
                    prefix: file.archive_s3_prefix,
                    checkpoint_every: file.archive_checkpoint_ms.map(Duration::from_millis),
                    checkpoint_rate: file.archive_checkpoint_rate,
                    log_every: file.archive_log_ms.map(Duration::from_millis),
                    log_bytes: file.archive_log_bytes,
                    keep_log_days: file.archive_keep_log_days,
                    keep_daily_days: file.archive_keep_daily_days,
                    keep_monthly_months: file.archive_keep_monthly_months,
                    collect_every: file.archive_collect_ms.map(Duration::from_millis),
                    collect_grace: file.archive_collect_grace_ms.map(Duration::from_millis),
                    drill_every: file.archive_drill_ms.map(Duration::from_millis),
                },
                SentryParts {
                    dsn_file: file.sentry_dsn_file,
                    environment: file.sentry_environment,
                },
            ))
        } else {
            Err(errors.join("\n"))
        }
    }
}

/// The Sentry options a file or a command line gives, before they are put
/// together and checked.
#[derive(Debug, Default)]
struct SentryParts {
    dsn_file: Option<PathBuf>,
    environment: Option<String>,
}

impl SentryParts {
    /// What the flags say over what the file says.
    fn over(self, file: Self) -> Self {
        Self {
            dsn_file: self.dsn_file.or(file.dsn_file),
            environment: self.environment.or(file.environment),
        }
    }

    /// The configuration, none when nothing asks for Sentry.
    fn finish(self) -> Result<Option<SentryConfig>, String> {
        match (self.dsn_file, self.environment) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err("--sentry-environment goes with --sentry-dsn-file".into()),
            (Some(dsn_file), environment) => {
                let environment = environment.unwrap_or_else(|| "production".to_owned());
                let word = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
                if environment.is_empty()
                    || environment.len() > 64
                    || !environment.chars().all(word)
                {
                    return Err("--sentry-environment is 1 to 64 letters, digits, - _ and .".into());
                }
                Ok(Some(SentryConfig {
                    dsn_file,
                    environment,
                }))
            }
        }
    }
}

/// The source a file or a command line names, before they are checked
/// against each other.
#[derive(Debug, Default)]
struct Sources {
    dir: Option<PathBuf>,
    snapshot: Option<PathBuf>,
    store: Option<PathBuf>,
    wal: Option<PathBuf>,
    sync_from: Option<PathBuf>,
}

impl Sources {
    /// The one source named, with the options that go with it.
    fn into_source(self) -> Result<Source, String> {
        let Self {
            dir,
            snapshot,
            store,
            wal,
            sync_from,
        } = self;
        match (dir, snapshot, store) {
            (Some(path), None, None) => {
                if wal.is_some() {
                    return Err("--wal goes with --store".into());
                }
                Ok(Source::Dir { path, sync_from })
            }
            (None, Some(path), None) => {
                if sync_from.is_some() {
                    return Err("--sync-from goes with --dir".into());
                }
                if wal.is_some() {
                    return Err("--wal goes with --store".into());
                }
                Ok(Source::Snapshot(path))
            }
            (None, None, Some(path)) => {
                if sync_from.is_some() {
                    return Err("--sync-from goes with --dir".into());
                }
                let wal = wal.ok_or("--store needs --wal, the directory of its log")?;
                Ok(Source::Store { path, wal })
            }
            (None, None, None) => Err("one of --dir, --snapshot or --store is needed".into()),
            _ => Err("--dir, --snapshot and --store exclude each other".into()),
        }
    }
}

/// The configuration file: the options of the command line under their
/// names with underscores, and the presets. Every key is optional.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    listen: Option<SocketAddr>,
    dir: Option<PathBuf>,
    snapshot: Option<PathBuf>,
    store: Option<PathBuf>,
    wal: Option<PathBuf>,
    sync_from: Option<PathBuf>,
    verify: Option<bool>,
    poll_ms: Option<u64>,
    search_threads: Option<usize>,
    queue: Option<usize>,
    io_threads: Option<usize>,
    deadline_ms: Option<u64>,
    min_floor: Option<u32>,
    max_votes: Option<usize>,
    search_memory: Option<usize>,
    max_body: Option<usize>,
    max_write_body: Option<usize>,
    max_rows: Option<usize>,
    write_queue: Option<usize>,
    merge_limit: Option<usize>,
    buffer_postings: Option<usize>,
    max_segments: Option<usize>,
    checkpoint_ms: Option<u64>,
    checkpoint_entries: Option<u64>,
    wal_segment_bytes: Option<u64>,
    disk_full_pct: Option<u8>,
    write_cpus: Option<String>,
    merge_threads: Option<usize>,
    scratch_limit: Option<usize>,
    drain_ms: Option<u64>,
    allow_keyless: Option<bool>,
    slow_search_ms: Option<u64>,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tokens: Option<PathBuf>,
    credentials_poll_ms: Option<u64>,
    header_timeout_ms: Option<u64>,
    body_timeout_ms: Option<u64>,
    write_timeout_ms: Option<u64>,
    max_connections: Option<usize>,
    max_inflight_bytes: Option<usize>,
    default_preset: Option<String>,
    node_id: Option<u64>,
    peer_listen: Option<SocketAddr>,
    /// `"ID=ADDR"`, one for each member, this node included.
    peers: Option<Vec<String>>,
    peer_ca: Option<PathBuf>,
    peer_cert: Option<PathBuf>,
    peer_key: Option<PathBuf>,
    peer_name: Option<String>,
    bootstrap: Option<bool>,
    heartbeat_ms: Option<u64>,
    election_min_ms: Option<u64>,
    election_max_ms: Option<u64>,
    peer_connect_ms: Option<u64>,
    peer_timeout_ms: Option<u64>,
    peer_window: Option<usize>,
    peer_window_bytes: Option<usize>,
    copy_rate: Option<u64>,
    raft_log_keep: Option<u64>,
    raft_log_keep_ms: Option<u64>,
    archive_dir: Option<PathBuf>,
    archive_s3_bucket: Option<String>,
    archive_s3_region: Option<String>,
    archive_s3_endpoint: Option<String>,
    archive_s3_prefix: Option<String>,
    archive_checkpoint_ms: Option<u64>,
    archive_checkpoint_rate: Option<u64>,
    archive_log_ms: Option<u64>,
    archive_log_bytes: Option<u64>,
    archive_keep_log_days: Option<u64>,
    archive_keep_daily_days: Option<u64>,
    archive_keep_monthly_months: Option<u32>,
    archive_collect_ms: Option<u64>,
    archive_collect_grace_ms: Option<u64>,
    archive_drill_ms: Option<u64>,
    #[allow(clippy::struct_field_names, reason = "the key is named after the flag")]
    sentry_dsn_file: Option<PathBuf>,
    sentry_environment: Option<String>,
    #[serde(default)]
    presets: BTreeMap<String, Settings>,
}

/// The group options a file or a command line gives, before they are put
/// together and checked.
#[derive(Debug, Default)]
struct GroupParts {
    node_id: Option<u64>,
    peer_listen: Option<SocketAddr>,
    peers: Option<Vec<String>>,
    ca: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    tls_name: Option<String>,
    bootstrap: Option<bool>,
    heartbeat: Option<Duration>,
    election_min: Option<Duration>,
    election_max: Option<Duration>,
    connect_timeout: Option<Duration>,
    timeout: Option<Duration>,
    window: Option<usize>,
    window_bytes: Option<usize>,
    copy_rate: Option<u64>,
    log_keep: Option<u64>,
    log_keep_for: Option<Duration>,
}

impl GroupParts {
    /// Take the group flag `flag`, with its value from `value`; false for a
    /// flag that is not one of the group's.
    fn flag(
        &mut self,
        flag: &str,
        value: &mut impl FnMut() -> Result<String, String>,
    ) -> Result<bool, String> {
        match flag {
            "--node-id" => self.node_id = Some(parse(flag, &value()?)?),
            "--peer-listen" => self.peer_listen = Some(parse(flag, &value()?)?),
            "--peer" => self.peers.get_or_insert_with(Vec::new).push(value()?),
            "--peer-ca" => self.ca = Some(PathBuf::from(value()?)),
            "--peer-cert" => self.cert = Some(PathBuf::from(value()?)),
            "--peer-key" => self.key = Some(PathBuf::from(value()?)),
            "--peer-name" => self.tls_name = Some(value()?),
            "--bootstrap" => self.bootstrap = Some(true),
            "--heartbeat-ms" => self.heartbeat = Some(millis(flag, &value()?)?),
            "--election-min-ms" => self.election_min = Some(millis(flag, &value()?)?),
            "--election-max-ms" => self.election_max = Some(millis(flag, &value()?)?),
            "--peer-connect-ms" => self.connect_timeout = Some(millis(flag, &value()?)?),
            "--peer-timeout-ms" => self.timeout = Some(millis(flag, &value()?)?),
            "--peer-window" => self.window = Some(parse(flag, &value()?)?),
            "--peer-window-bytes" => self.window_bytes = Some(parse(flag, &value()?)?),
            "--copy-rate" => self.copy_rate = Some(parse(flag, &value()?)?),
            "--raft-log-keep" => self.log_keep = Some(parse(flag, &value()?)?),
            "--raft-log-keep-ms" => self.log_keep_for = Some(millis(flag, &value()?)?),
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// What `self`, the file's, says as `flags` change it: each option the
    /// flags give replaces the file's, the list of peers whole.
    fn over(self, flags: Self) -> Self {
        Self {
            node_id: flags.node_id.or(self.node_id),
            peer_listen: flags.peer_listen.or(self.peer_listen),
            peers: flags.peers.or(self.peers),
            ca: flags.ca.or(self.ca),
            cert: flags.cert.or(self.cert),
            key: flags.key.or(self.key),
            tls_name: flags.tls_name.or(self.tls_name),
            // A flag that switches something on does not switch off what
            // the file switched on.
            bootstrap: match (flags.bootstrap, self.bootstrap) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (a, b) => a.or(b),
            },
            heartbeat: flags.heartbeat.or(self.heartbeat),
            election_min: flags.election_min.or(self.election_min),
            election_max: flags.election_max.or(self.election_max),
            connect_timeout: flags.connect_timeout.or(self.connect_timeout),
            timeout: flags.timeout.or(self.timeout),
            window: flags.window.or(self.window),
            window_bytes: flags.window_bytes.or(self.window_bytes),
            copy_rate: flags.copy_rate.or(self.copy_rate),
            log_keep: flags.log_keep.or(self.log_keep),
            log_keep_for: flags.log_keep_for.or(self.log_keep_for),
        }
    }

    /// The group, `None` when nothing names one; an error when something
    /// does and it is not whole or contradicts itself.
    fn finish(self) -> Result<Option<GroupConfig>, String> {
        let Self {
            node_id,
            peer_listen,
            peers,
            ca,
            cert,
            key,
            tls_name,
            bootstrap,
            heartbeat,
            election_min,
            election_max,
            connect_timeout,
            timeout,
            window,
            window_bytes,
            copy_rate,
            log_keep,
            log_keep_for,
        } = self;
        let named = node_id.is_some()
            || peer_listen.is_some()
            || peers.is_some()
            || ca.is_some()
            || cert.is_some()
            || key.is_some();
        if !named {
            // The tuning of a group nobody asked for is a mistake worth
            // saying so.
            let tuned = tls_name.is_some()
                || bootstrap.is_some()
                || heartbeat.is_some()
                || election_min.is_some()
                || election_max.is_some()
                || connect_timeout.is_some()
                || timeout.is_some()
                || window.is_some()
                || window_bytes.is_some()
                || copy_rate.is_some()
                || log_keep.is_some()
                || log_keep_for.is_some();
            return if tuned {
                Err(
                    "a group option is set without a group: --node-id, --peer-listen, \
                     --peer, --peer-ca, --peer-cert and --peer-key are all needed"
                        .into(),
                )
            } else {
                Ok(None)
            };
        }
        let need = "a group needs --node-id, --peer-listen, --peer-ca, --peer-cert and --peer-key, \
                    and --peer (one for each member, this node included) to bootstrap";
        let (Some(node_id), Some(peer_listen), Some(ca), Some(cert), Some(key)) =
            (node_id, peer_listen, ca, cert, key)
        else {
            return Err(need.into());
        };
        // The members are what a group is initialized with: a node that joins
        // a group that is running (it was seeded from a checkpoint and is added
        // by the leader) has no use for them.
        let members = members(&peers.unwrap_or_default(), node_id)?;
        if bootstrap == Some(true) && members.is_empty() {
            return Err(
                "--bootstrap initializes the group with the --peer members: there are none".into(),
            );
        }
        let mut group = GroupConfig::new(node_id, peer_listen, members, ca, cert, key);
        if let Some(name) = tls_name {
            if name.is_empty() {
                return Err("--peer-name is empty".into());
            }
            group.tls_name = name;
        }
        group.bootstrap = bootstrap.unwrap_or(false);
        set(&mut group.heartbeat, heartbeat);
        set(&mut group.election_min, election_min);
        set(&mut group.election_max, election_max);
        set(&mut group.connect_timeout, connect_timeout);
        set(&mut group.timeout, timeout);
        set(&mut group.window, window);
        set(&mut group.window_bytes, window_bytes);
        set(&mut group.copy_rate, copy_rate);
        set(&mut group.log_keep, log_keep);
        set(&mut group.log_keep_for, log_keep_for);
        check(&group)?;
        Ok(Some(group))
    }
}

/// The members the `--peer` flags name: `ID=ADDR` each, this node's among them
/// unless there are none.
fn members(peers: &[String], node_id: u64) -> Result<BTreeMap<u64, String>, String> {
    let mut members = BTreeMap::new();
    for peer in peers {
        let (id, addr) = peer
            .split_once('=')
            .ok_or_else(|| format!("--peer {peer:?} is not ID=ADDR"))?;
        let id: u64 = id
            .trim()
            .parse()
            .map_err(|_| format!("--peer {peer:?}: {id:?} is not a node id"))?;
        let addr = addr.trim();
        if addr.is_empty() {
            return Err(format!("--peer {peer:?} has no address"));
        }
        if members.insert(id, addr.to_owned()).is_some() {
            return Err(format!("--peer names node {id} twice"));
        }
    }
    if !peers.is_empty() && !members.contains_key(&node_id) {
        return Err(format!(
            "--node-id {node_id} is not among the --peer members: list this node too"
        ));
    }
    Ok(members)
}

/// An error for a group whose timers or windows cannot work.
fn check(group: &GroupConfig) -> Result<(), String> {
    if group.heartbeat.is_zero() || group.heartbeat >= group.election_min {
        return Err("--heartbeat-ms must be positive and below --election-min-ms".into());
    }
    if group.election_min >= group.election_max {
        return Err("--election-min-ms must be below --election-max-ms".into());
    }
    if group.window == 0 || group.window_bytes == 0 {
        return Err("--peer-window and --peer-window-bytes must be at least 1".into());
    }
    if group.connect_timeout.is_zero() || group.timeout.is_zero() {
        return Err("--peer-connect-ms and --peer-timeout-ms must be positive".into());
    }
    Ok(())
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
usage: hashtally-server (--dir DIR [--sync-from SRC] | --snapshot FILE | --store DIR --wal DIR) [options]
       hashtally-server import --from FILE --dir DIR [options]   (see import --help)
       hashtally-server restore --archive-dir DIR --latest --store DIR --wal DIR   (see restore --help)

Every option can also be set in the TOML file named by --config, under its name
with underscores (poll_ms, search_threads, ...); a flag overrides the file. The
file also defines the presets: see the README.

source
  --config FILE         read options and presets from the TOML file FILE
  --dir DIR             serve the catalog directory DIR, reloaded when its manifest changes
  --sync-from SRC       copy the catalog directory SRC into DIR before every check
                        (replica::sync), and prune DIR after every reload
  --snapshot FILE       serve a catalog snapshot, reloaded when a new file takes its name
  --store DIR           write the catalog directory DIR: take PUT, DELETE and batch writes, each
                        made durable in the log before it is answered (a directory with no
                        catalog is made; the other sources only read)
  --wal DIR             the directory of the write-ahead log of --store (made if absent); put it
                        on the disk the log is to be durable on
  --verify              run every check of a load instead of the trusted load
  --poll-ms N           look for a new catalog every N ms (2000)
  --allow-keyless       serve references that have no key, with \"key\": null (refused by default)

serving
  --listen ADDR         address to listen on (127.0.0.1:8080)
  --search-threads N    threads that run searches (one per core)
  --queue N             searches that may wait for a thread before 503 (8 per thread)
  --io-threads N        threads that parse and answer requests (2)
  --deadline-ms N       the longest a search may take, arrival to answer (1000)
  --max-body N          largest search body in bytes (8388608)
  --max-write-body N    largest body of a write in bytes (16777216)
  --max-rows N          most rows of one reference of a write (1000000)
  --write-queue N       bytes of writes that may wait before 503 (67108864)
  --merge-limit N       most postings a merge joins on the apply thread; larger ones run on a
                        thread of their own while writes go on, 0 for none (1048576)
  --buffer-postings N   postings written references wait in memory for before they become one
                        segment, 0 for a segment each (1048576)
  --max-segments N      segments past which writes wait for the merge that runs, so that
                        searches do not slow down; 0 for no bound (16)
  --checkpoint-ms N     checkpoint the store N ms after the last checkpoint began, if anything
                        was written since; 0 for no such trigger (300000)
  --checkpoint-entries N
                        checkpoint the store after N operations; 0 for no such trigger (30000).
                        A checkpoint lets a restart replay only the log after it and drops the
                        log it covers; the store is also checkpointed when the node stops
  --wal-segment-bytes N close a log segment once the next batch would pass N bytes; the log
                        drops whole segments, so small ones are for tests (67108864)
  --write-cpus LIST     CPUs the threads that log, apply and merge keep to, as taskset -c
                        takes them (3,7 or 6-7), and the rest of the node keeps off: give
                        whole cores. Linux only. (none: writes share every CPU, at a lower
                        priority)
  --disk-full-pct N     refuse writes (503) while the store's or the log's disk is N percent full or
                        more, and take them again two points under; 0 never refuses (95)
  --merge-threads N     threads a merge may take, 0 for every core (2)
  --drain-ms N          keep answering for N ms after SIGTERM while not ready (0)
  --slow-search-ms N    log a search that takes N ms or more, arrival to answer, 0 for none (250)

security (there is no plaintext port and no route open to anyone with the address; see the README)
  --tls-cert FILE       PEM: the certificate chain of the client port, TLS 1.3 only (needed to listen)
  --tls-key FILE        PEM: its private key
  --tokens FILE         the bearer tokens: lines of 'ROLE TOKEN', the roles search, write, admin and
                        metrics, one token or two (a rotation) for each (needed to start)
  --credentials-poll-ms N
                        look at the tokens and the certificate files for a change every N ms and
                        take a new one into use; SIGHUP looks at once; 0 for the signal only (5000)
  --header-timeout-ms N the head of a request must arrive within N ms of the connection waiting
                        for it, which is also how long a connection with no request is kept (30000)
  --body-timeout-ms N   a request's body must arrive within N ms of its head, or the answer is 408
                        (30000)
  --write-timeout-ms N  a caller that takes no byte of its answer for N ms is cut off (60000)
  --max-connections N   connections of the client port at once, handshakes included; one more is
                        closed unanswered (1024)
  --max-inflight-bytes N
                        bytes of request bodies being read at once, by the length each declares; a
                        request past it is a 503 before its body is read (268435456)

group (replication over --store and --wal; the peer port is mutual TLS)
  --node-id N           this node's id, a number that never changes, one in the group
  --peer-listen ADDR    the address of the peer port
  --peer ID=ADDR        a member of the group and the address the others reach it at; one for
                        each member, this node included, the same list on every node. Only
                        --bootstrap needs them: a node that joins a running group (see `seed`)
                        has none
  --peer-ca FILE        PEM: the authority the certificates of all the nodes are signed by
  --peer-cert FILE      PEM: this node's certificate chain
  --peer-key FILE       PEM: this node's private key
  --peer-name NAME      the DNS name every node's certificate carries (hashtally-peer)
  --bootstrap           initialize the group with the --peer members if this node has no log
                        and no vote; harmless on a node that is initialized already
  --heartbeat-ms N      how often a leader says it leads (250)
  --election-min-ms N   the shortest wait, drawn with the longest, that a node adds to a leader's
                        lease before standing for election (750)
  --election-max-ms N   the longest, and the lease of a leader a follower has heard from: a
                        leader that stops is replaced after about this and a wait drawn
                        between the two (1500)
  --peer-connect-ms N   how long dialing a peer, handshake included, may take (1000)
  --peer-timeout-ms N   how long a peer may be silent while a request waits for it (3000)
  --peer-window N       append requests in flight to one peer (16)
  --peer-window-bytes N bytes of append requests in flight to one peer, one request over (16777216)
  --copy-rate N         bytes a second a checkpoint is sent to a peer at, 0 for no limit (268435456)
  --raft-log-keep N     log entries kept before the checkpoint that decides what the log keeps, for
                        peers a little behind (1000)
  --raft-log-keep-ms N  how long the log is kept past the checkpoint that covers it, so that a
                        peer that was away less long catches up from the log, not from a copy of
                        a checkpoint; 0 purges up to the newest checkpoint (3600000)

archive (where --store's checkpoints and log are kept; see \"Archived checkpoints\" and \"Log archive\"
in the README)
  --archive-dir DIR     keep the archive in the directory DIR
  --archive-s3-bucket B keep the archive in the S3 bucket B instead (the credentials are looked for
                        as the AWS SDKs do: the environment, the shared file, the instance role)
  --archive-s3-region R the region requests are signed for (us-east-1)
  --archive-s3-endpoint URL
                        an S3-compatible server's base URL, with the bucket in the path (AWS)
  --archive-s3-prefix P keep every key under P, to share a bucket (none)
  --archive-checkpoint-ms N
                        upload this node's checkpoint once N ms have passed since the newest
                        archived checkpoint, whoever wrote it: a follower of a group does; the
                        leader only when no follower has; a node with no group does. 0 for never
                        (900000)
  --archive-checkpoint-rate N
                        bytes a second the files of a checkpoint are uploaded at, 0 for no limit
                        (67108864)
  --archive-log-ms N    ship the committed log (by the leader, or a node with no group, which keeps
                        its log until it is shipped) when a record that is not archived has waited
                        N ms (10000)
  --archive-log-bytes N ship it when N bytes of it wait, in chunks of at most N (16777216)
  --archive-keep-log-days N
                        point-in-time recovery: every checkpoint and all the log of the last N
                        days (14) are kept; see \"Retention and the collector\" in the README
  --archive-keep-daily-days N
                        the last checkpoint of each UTC day is kept N days, 0 for none (35)
  --archive-keep-monthly-months N
                        the last checkpoint of each UTC month is kept N months, 0 for none (12)
  --archive-collect-ms N
                        the leader of the group, or a node with no group, deletes what falls out of
                        the retention every N ms, 0 for never on this node (3600000)
  --archive-collect-grace-ms N
                        an object that no checkpoint names must be this old, and a checkpoint that
                        retention dropped is kept this long, before anything is deleted: longer than
                        any upload (21600000)
  --archive-drill-ms N  read the record of the last restore drill in the archive every N ms, to report
                        it in /metrics (300000)

errors
  --sentry-dsn-file FILE
                        report the node's error events to Sentry: FILE holds the project's DSN (a
                        secret: a file the deployment writes, like the tokens, never a flag or the
                        environment). A file that is not good stops the start. Without it nothing
                        is sent. A slow or dead Sentry costs the node nothing: see the README
  --sentry-environment NAME
                        the environment the events say they come from (production)

search
  --default-preset NAME the preset of searches that name none (default)
  --min-floor N         lowest vote floor a search runs with (2)
  --max-votes N         SearchOptions::max_votes (67108864)
  --search-memory N     bytes all searches together may hold for their votes; past that, 503
                        (a quarter of the memory the process may use)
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
            "--store /s",
            "--wal /w",
            "--dir /c --wal /w",
            "--snapshot /s --wal /w",
            "--store /s --wal /w --dir /c",
            "--store /s --wal /w --snapshot /f",
            "--store /s --wal /w --sync-from /x",
            "--store /s --wal /w --max-rows 0",
            "--dir /c --search-memory 0",
            "--store /s --wal /w --max-write-body 0",
            "--store /s --wal /w --write-queue lots",
        ] {
            assert!(args(line).is_err(), "{line:?}");
        }
    }

    /// The clocks and limits that keep a slow or greedy caller from holding the
    /// node: what they are unless said, the flag, the file, and what is refused.
    #[test]
    fn the_clocks_and_limits_on_callers_are_set_by_flags_and_by_the_file() {
        let config = args("--dir /c").unwrap().unwrap();
        assert_eq!(config.header_timeout, Duration::from_secs(30));
        assert_eq!(config.body_timeout, Duration::from_secs(30));
        assert_eq!(config.write_timeout, Duration::from_secs(60));
        assert_eq!(config.max_connections, 1024);
        assert_eq!(config.max_inflight_bytes, 256 << 20);
        assert!(config.search_memory > 0);
        let config = args("--dir /c --search-memory 77").unwrap().unwrap();
        assert_eq!(config.search_memory, 77);
        let file = TempFile::new("dir = \"/c\"\nsearch_memory = 78\n");
        let config = args(&file.arg()).unwrap().unwrap();
        assert_eq!(config.search_memory, 78);
        let config = args(
            "--dir /c --header-timeout-ms 5 --body-timeout-ms 6 --write-timeout-ms 7 --max-connections 8 --max-inflight-bytes 9",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (
                config.header_timeout,
                config.body_timeout,
                config.write_timeout,
                config.max_connections,
                config.max_inflight_bytes
            ),
            (
                Duration::from_millis(5),
                Duration::from_millis(6),
                Duration::from_millis(7),
                8,
                9
            )
        );
        let file = TempFile::new(
            "dir = \"/c\"\nheader_timeout_ms = 11\nbody_timeout_ms = 12\nwrite_timeout_ms = 13\nmax_connections = 14\nmax_inflight_bytes = 15\n",
        );
        let config = args(&format!("--body-timeout-ms 99 {}", file.arg()))
            .unwrap()
            .unwrap();
        assert_eq!(config.header_timeout, Duration::from_millis(11));
        assert_eq!(
            config.body_timeout,
            Duration::from_millis(99),
            "a flag wins"
        );
        assert_eq!(config.write_timeout, Duration::from_millis(13));
        assert_eq!(
            (config.max_connections, config.max_inflight_bytes),
            (14, 15)
        );
        // Zero would be a clock that is over before it starts, or no room at all.
        for flag in [
            "--header-timeout-ms 0",
            "--body-timeout-ms 0",
            "--write-timeout-ms 0",
            "--body-timeout-ms 86400001",
            "--header-timeout-ms 18446744073709551615",
            "--max-connections 0",
            "--max-inflight-bytes 0",
            "--max-connections many",
            "--body-timeout-ms soon",
        ] {
            assert!(args(&format!("--dir /c {flag}")).is_err(), "{flag}");
        }
        let file = TempFile::new("dir = \"/c\"\nmax_connections = 0\n");
        assert!(args(&file.arg()).is_err());
    }

    #[test]
    fn a_store_is_a_source_with_a_log_and_limits_for_writes() {
        let config = args("--store /s --wal /w").unwrap().unwrap();
        assert!(matches!(
            &config.source,
            Source::Store { path, wal } if path == &PathBuf::from("/s") && wal == &PathBuf::from("/w")
        ));
        assert_eq!(config.max_write_body, 16 << 20);
        assert_eq!(config.max_rows, 1_000_000);
        assert_eq!(config.write_queue, 64 << 20);
        let config = args("--wal /w --store /s --max-write-body 1000 --max-rows 7 --write-queue 5")
            .unwrap()
            .unwrap();
        assert_eq!(
            (config.max_write_body, config.max_rows, config.write_queue),
            (1000, 7, 5)
        );

        // From a file; a store on the command line replaces the file's
        // source, and a lone --wal only the file's log.
        let file = TempFile::new(
            "store = \"/from-file\"\nwal = \"/log-from-file\"\nmax_rows = 9\nwrite_queue = 100\n",
        );
        let config = args(&file.arg()).unwrap().unwrap();
        assert!(matches!(
            &config.source,
            Source::Store { path, wal } if path == &PathBuf::from("/from-file") && wal == &PathBuf::from("/log-from-file")
        ));
        assert_eq!((config.max_rows, config.write_queue), (9, 100));
        let config = args(&format!("--wal /elsewhere {}", file.arg()))
            .unwrap()
            .unwrap();
        assert!(matches!(
            &config.source,
            Source::Store { path, wal } if path == &PathBuf::from("/from-file") && wal == &PathBuf::from("/elsewhere")
        ));
        let config = args(&format!("--dir /c {}", file.arg())).unwrap().unwrap();
        assert!(matches!(config.source, Source::Dir { .. }));
        assert!(
            args(&format!("--store /s {}", file.arg())).is_err(),
            "the file's log is not the new store's: --wal is needed"
        );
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

    #[test]
    fn the_credentials_of_the_client_port_come_from_flags_or_the_file() {
        // Given none, a config has none: it is the start that refuses it.
        let config = args("--dir /c").unwrap().unwrap();
        assert!(config.tls_cert.is_none() && config.tls_key.is_none() && config.tokens.is_none());
        assert_eq!(config.credentials_poll, Duration::from_secs(5));

        let config = args(
            "--dir /c --tls-cert /n.pem --tls-key /k.pem --tokens /t --credentials-poll-ms 250",
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.tls_cert, Some(PathBuf::from("/n.pem")));
        assert_eq!(config.tls_key, Some(PathBuf::from("/k.pem")));
        assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/t")));
        assert_eq!(config.credentials_poll, Duration::from_millis(250));

        // A certificate without its key, or a key without its certificate, is a
        // mistake of the command line, and so is a poll that is not a number.
        for line in [
            "--dir /c --tls-cert /n.pem",
            "--dir /c --tls-key /k.pem",
            "--dir /c --tls-cert",
            "--dir /c --tokens",
            "--dir /c --credentials-poll-ms often",
        ] {
            assert!(args(line).is_err(), "{line:?}");
        }
        let error = args("--dir /c --tls-cert /n.pem").unwrap_err();
        assert!(error.contains("go together"), "{error}");

        // The file's keys, and the flags replace what the file says one by one.
        let file = TempFile::new(
            "dir = \"/c\"\ntls_cert = \"/f.pem\"\ntls_key = \"/fk.pem\"\ntokens = \"/ft\"\ncredentials_poll_ms = 0\n",
        );
        let config = args(&file.arg()).unwrap().unwrap();
        assert_eq!(config.tls_cert, Some(PathBuf::from("/f.pem")));
        assert_eq!(config.tls_key, Some(PathBuf::from("/fk.pem")));
        assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/ft")));
        assert_eq!(
            config.credentials_poll,
            Duration::ZERO,
            "0: on a signal only"
        );
        let config = args(&format!(
            "--tls-cert /n.pem --tokens /t {} --credentials-poll-ms 100",
            file.arg()
        ))
        .unwrap()
        .unwrap();
        assert_eq!(config.tls_cert, Some(PathBuf::from("/n.pem")));
        assert_eq!(config.tls_key, Some(PathBuf::from("/fk.pem")));
        assert!(matches!(&config.tokens, Some(TokenSource::File(p)) if p == &PathBuf::from("/t")));
        assert_eq!(config.credentials_poll, Duration::from_millis(100));
        // A key of the file that is no option: no way to say the port is plain.
        for key in [
            "tls = false",
            "insecure = true",
            "plaintext = true",
            "tokens = 7",
        ] {
            let file = TempFile::new(&format!("dir = \"/c\"\n{key}\n"));
            assert!(args(&file.arg()).is_err(), "{key}");
        }
    }

    const GROUP: &str = "--store /s --wal /w --node-id 2 --peer-listen 0.0.0.0:7000 \
        --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000 \
        --peer-ca /ca.pem --peer-cert /c.pem --peer-key /k.pem";

    #[test]
    fn a_node_that_names_no_group_is_a_single_node() {
        assert!(
            args("--store /s --wal /w")
                .unwrap()
                .unwrap()
                .group
                .is_none()
        );
        assert!(args("--dir /c").unwrap().unwrap().group.is_none());
    }

    #[test]
    fn a_group_is_the_node_its_members_and_the_certificates_with_defaults_for_the_rest() {
        let group = args(GROUP).unwrap().unwrap().group.expect("a group");
        assert_eq!(group.node_id, 2);
        assert_eq!(group.peer_listen, SocketAddr::from(([0, 0, 0, 0], 7000)));
        assert_eq!(
            group
                .members
                .iter()
                .map(|(id, a)| (*id, a.as_str()))
                .collect::<Vec<_>>(),
            [(1, "a:7000"), (2, "b:7000"), (3, "c:7000")]
        );
        assert_eq!(group.ca, PathBuf::from("/ca.pem"));
        assert_eq!(group.cert, PathBuf::from("/c.pem"));
        assert_eq!(group.key, PathBuf::from("/k.pem"));
        assert_eq!(group.tls_name, "hashtally-peer");
        assert!(!group.bootstrap);
        assert_eq!(group.heartbeat, Duration::from_millis(250));
        assert_eq!(group.election_min, Duration::from_millis(750));
        assert_eq!(group.election_max, Duration::from_millis(1500));
        assert_eq!((group.window, group.window_bytes), (16, 16 << 20));
        assert_eq!((group.copy_rate, group.log_keep), (256 << 20, 1000));
        assert_eq!(group.log_keep_for, Duration::from_hours(1));

        let tuned = args(&format!(
            "{GROUP} --bootstrap --peer-name raft.internal --heartbeat-ms 40 --election-min-ms 200 \
             --election-max-ms 400 --peer-connect-ms 500 --peer-timeout-ms 1500 --peer-window 4 \
             --peer-window-bytes 65536 --copy-rate 0 --raft-log-keep 50 --raft-log-keep-ms 90000"
        ))
        .unwrap()
        .unwrap()
        .group
        .expect("a group");
        assert!(tuned.bootstrap);
        assert_eq!(tuned.tls_name, "raft.internal");
        assert_eq!(tuned.heartbeat, Duration::from_millis(40));
        assert_eq!(tuned.election_min, Duration::from_millis(200));
        assert_eq!(tuned.election_max, Duration::from_millis(400));
        assert_eq!(tuned.connect_timeout, Duration::from_millis(500));
        assert_eq!(tuned.timeout, Duration::from_millis(1500));
        assert_eq!((tuned.window, tuned.window_bytes), (4, 65536));
        assert_eq!((tuned.copy_rate, tuned.log_keep), (0, 50));
        assert_eq!(tuned.log_keep_for, Duration::from_secs(90));
    }

    #[test]
    fn a_node_that_joins_a_group_that_is_running_needs_no_list_of_members() {
        let none = GROUP.replace(" --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000", "");
        let group = args(&none).unwrap().unwrap().group.expect("a group");
        assert_eq!(group.node_id, 2);
        assert!(group.members.is_empty());
        assert!(!group.bootstrap);
        // A list it does give must have it in it, as ever.
        assert!(args(&format!("{none} --peer 1=a:7000")).is_err());
        assert!(args(&format!("{none} --peer 2=b:7000")).unwrap().is_some());
    }

    #[test]
    fn a_group_that_is_not_whole_or_says_two_things_is_refused() {
        for line in [
            // Part of a group.
            "--store /s --wal /w --node-id 1",
            "--store /s --wal /w --peer-listen 0.0.0.0:7000",
            "--store /s --wal /w --peer 1=a:1",
            "--store /s --wal /w --bootstrap",
            "--store /s --wal /w --peer-window 4",
            // This node is not a member, a member twice, or none has an address.
            "--store /s --wal /w --node-id 9 --peer-listen 0.0.0.0:7000 --peer 1=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
            "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer 1=a:1 --peer 1=b:1 --peer-ca /a --peer-cert /c --peer-key /k",
            "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer 1= --peer-ca /a --peer-cert /c --peer-key /k",
            "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer a:1 --peer-ca /a --peer-cert /c --peer-key /k",
            "--store /s --wal /w --node-id 1 --peer-listen 0.0.0.0:7000 --peer x=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
            "--store /s --wal /w --node-id 1 --peer-listen nowhere --peer 1=a:1 --peer-ca /a --peer-cert /c --peer-key /k",
        ] {
            assert!(args(line).is_err(), "{line:?}");
        }
        // Timers that cannot work: a heartbeat as slow as an election, an
        // election with no range, empty windows, no timeouts.
        for tuning in [
            "--heartbeat-ms 0",
            "--heartbeat-ms 750",
            "--heartbeat-ms 2000",
            "--election-min-ms 3000",
            "--election-max-ms 700",
            "--peer-window 0",
            "--peer-window-bytes 0",
            "--peer-connect-ms 0",
            "--peer-timeout-ms 0",
            "--peer-name",
        ] {
            assert!(args(&format!("{GROUP} {tuning}")).is_err(), "{tuning:?}");
        }
        // A group that bootstraps has members to start with.
        let none = GROUP.replace(" --peer 1=a:7000 --peer 2=b:7000 --peer 3=c:7000", "");
        assert!(
            args(&format!("{none} --bootstrap")).is_err(),
            "bootstrap without members"
        );
        // A group is of stores: there is no log to replicate without one.
        let dir = GROUP.replace("--store /s --wal /w", "--dir /c");
        assert!(args(&dir).is_err(), "a group with a directory to read");
        let snapshot = GROUP.replace("--store /s --wal /w", "--snapshot /f");
        assert!(args(&snapshot).is_err(), "a group with a snapshot to read");
    }

    #[test]
    fn a_file_gives_a_group_and_the_flags_replace_what_they_say() {
        let file = TempFile::new(
            r#"
            store = "/s"
            wal = "/w"
            node_id = 1
            peer_listen = "0.0.0.0:7001"
            peers = ["1=a:7001", "2=b:7001", "3=c:7001"]
            peer_ca = "/ca.pem"
            peer_cert = "/c.pem"
            peer_key = "/k.pem"
            peer_name = "raft.internal"
            bootstrap = true
            heartbeat_ms = 50
            election_min_ms = 300
            election_max_ms = 600
            peer_window = 8
            copy_rate = 1000
            raft_log_keep = 20
            raft_log_keep_ms = 0
            "#,
        );
        let group = args(&file.arg()).unwrap().unwrap().group.expect("a group");
        assert_eq!(group.node_id, 1);
        assert_eq!(group.peer_listen, SocketAddr::from(([0, 0, 0, 0], 7001)));
        assert_eq!(group.members.len(), 3);
        assert!(group.bootstrap);
        assert_eq!(group.tls_name, "raft.internal");
        assert_eq!(group.heartbeat, Duration::from_millis(50));
        assert_eq!(
            (group.window, group.copy_rate, group.log_keep),
            (8, 1000, 20)
        );
        assert_eq!(group.log_keep_for, Duration::ZERO);

        // A flag replaces what the file says, the list of peers whole.
        let group = args(&format!(
            "{} --node-id 2 --peer 1=x:1 --peer 2=y:2 --peer-window 2",
            file.arg()
        ))
        .unwrap()
        .unwrap()
        .group
        .expect("a group");
        assert_eq!(group.node_id, 2);
        assert_eq!(group.members.len(), 2);
        assert_eq!(group.members[&2], "y:2");
        assert_eq!(group.window, 2);
        assert!(group.bootstrap, "what the file switched on stays on");
        assert_eq!(group.copy_rate, 1000);
        assert!(
            args(&format!(
                "{} --node-id 3 --peer 1=x:1 --peer 2=y:2",
                file.arg()
            ))
            .is_err(),
            "node 3 is no member"
        );

        // A file with a bad peer is refused.
        let bad =
            TempFile::new("store = \"/s\"\nwal = \"/w\"\npeers = [\"nonsense\"]\nnode_id = 1\n");
        assert!(args(&bad.arg()).is_err());
    }

    #[test]
    fn errors_go_to_sentry_only_where_a_dsn_file_says() {
        assert_eq!(args("--dir /c").unwrap().unwrap().sentry, None);
        let config = args("--dir /c --sentry-dsn-file /run/dsn")
            .unwrap()
            .unwrap();
        assert_eq!(
            config.sentry,
            Some(SentryConfig {
                dsn_file: "/run/dsn".into(),
                environment: "production".into(),
            })
        );
        let config = args("--dir /c --sentry-dsn-file /run/dsn --sentry-environment staging")
            .unwrap()
            .unwrap();
        assert_eq!(config.sentry.unwrap().environment, "staging");
        // The file names them under the flags' names, and a flag is over the file.
        let file = TempFile::new(
            "dir = \"/c\"\nsentry_dsn_file = \"/from/file\"\nsentry_environment = \"qa\"\n",
        );
        let config = args(&file.arg()).unwrap().unwrap().sentry.unwrap();
        assert_eq!(
            (config.dsn_file, config.environment),
            ("/from/file".into(), "qa".to_owned())
        );
        let config = args(&format!("{} --sentry-environment staging", file.arg()))
            .unwrap()
            .unwrap()
            .sentry
            .unwrap();
        assert_eq!(config.environment, "staging");
        for (line, wanted) in [
            ("--sentry-environment staging", "goes with"),
            (
                "--sentry-dsn-file /d --sentry-environment ",
                "needs a value",
            ),
            ("--sentry-dsn-file /d --sentry-environment a/b", "letters"),
            ("--sentry-dsn-file", "needs a value"),
        ] {
            let error = args(&format!("--dir /c {line}")).unwrap_err();
            assert!(error.contains(wanted), "{line}: {error}");
        }
        // The DSN is in the file, never on the line: there is no flag that takes it.
        assert!(args("--dir /c --sentry-dsn https://k@h/1").is_err());
    }

    #[test]
    fn a_preset_names_its_target_in_the_file() {
        let file = TempFile::new(
            "dir = \"/c\"\n[presets.strict]\ntarget_ms = 50\n[presets.loose]\ntarget_ms = 250\n",
        );
        let config = args(&file.arg()).unwrap().unwrap();
        let target = |name: &str| config.presets.get(name).unwrap().1.target;
        assert_eq!(target("strict"), Some(Duration::from_millis(50)));
        assert_eq!(target("loose"), Some(Duration::from_millis(250)));
        assert_eq!(target("default"), None);
        let bad = TempFile::new("dir = \"/c\"\n[presets.x]\ntarget_ms = 0\n");
        assert!(args(&bad.arg()).unwrap_err().contains("target_ms"));
    }

    #[test]
    fn the_line_a_disk_is_refused_writes_at_is_95_percent_unless_told_otherwise() {
        assert_eq!(args("--dir /c").unwrap().unwrap().disk_full_pct, 95);
        let tuned = args("--store /s --wal /w --disk-full-pct 90")
            .unwrap()
            .unwrap();
        assert_eq!(tuned.disk_full_pct, 90);
        // 0 is no line, 100 a disk that is full to the last block.
        assert_eq!(
            args("--dir /c --disk-full-pct 0")
                .unwrap()
                .unwrap()
                .disk_full_pct,
            0
        );
        assert!(args("--dir /c --disk-full-pct 101").is_err());
        assert!(args("--dir /c --disk-full-pct -1").is_err());
        assert!(args("--dir /c --disk-full-pct many").is_err());
        let file = TempFile::new("store = \"/s\"\nwal = \"/w\"\ndisk_full_pct = 85\n");
        assert_eq!(args(&file.arg()).unwrap().unwrap().disk_full_pct, 85);
        // A flag replaces the file's.
        let over = args(&format!("{} --disk-full-pct 70", file.arg()))
            .unwrap()
            .unwrap();
        assert_eq!(over.disk_full_pct, 70);
        let too_much = TempFile::new("dir = \"/c\"\ndisk_full_pct = 120\n");
        assert!(args(&too_much.arg()).is_err());
    }
}
