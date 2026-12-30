//! Three nodes in containers, and what is done to their network.
//!
//! The driver runs on the host and talks to the nodes' client ports over a
//! user-defined bridge; the nodes talk to each other on their peer ports
//! (mutual TLS, certificates made here). Faults are made inside each node's
//! network namespace with `docker exec`, on the peer port's traffic only, so
//! that the driver reaches every node whatever is done to the group:
//!
//! - **netem** (`tc`): a `prio` qdisc on `eth0` whose third band is a netem
//!   qdisc, with filters that send to it the packets whose source or destination
//!   port is the peer port. Delay, jitter, loss, duplication and reordering of
//!   the traffic between nodes, in each direction as its sender emits it.
//! - **partitions** (`iptables`): a chain `HT` on the OUTPUT of each node, in
//!   which `-d IP -j DROP` cuts what the node sends to a peer. A cut of one
//!   direction is one rule; a node isolated, or a pair cut, is several. Dropped,
//!   not rejected: the sender finds out by timeout, as it does in a real partition.
//! - **kill -9, pause** (`docker kill -s KILL`, `docker pause`) and `docker start`,
//!   which gives the node its volume back and a new network namespace: the
//!   faults of the old one are made again.
//!
//! Everything this makes carries the run's name and is removed at the end (and
//! when the driver panics): containers, volumes, the network, the image.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::certs;
use crate::client::Client;
use crate::credentials;
use crate::power::{Cut, Durable, Reverted, Shim};
use crate::rng::Rng;

/// The peer port and the client port inside the containers.
pub const PEER_PORT: u16 = 7000;
pub const CLIENT_PORT: u16 = 8080;

/// The shim's journal and the power switch of a node, beside its files.
const JOURNAL: &str = "journal.bin";
const SWITCH: &str = "off";

/// Run `docker` with a limit on how long it may take (a daemon that is busy
/// with someone else's build can be slow, not infinitely).
pub fn docker(args: &[&str]) -> Result<String, String> {
    docker_for(args, Duration::from_secs(180))
}

pub fn docker_for(args: &[&str], limit: Duration) -> Result<String, String> {
    let output = Command::new("timeout")
        .arg("--kill-after=5")
        .arg(limit.as_secs().to_string())
        .arg("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("running docker: {e}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if output.status.success() {
        Ok(stdout)
    } else {
        Err(format!(
            "docker {}: {} {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

/// What netem does to a node's peer traffic.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Netem {
    pub delay_ms: u32,
    pub jitter_ms: u32,
    pub loss_pct: f32,
    pub duplicate_pct: f32,
    pub reorder_pct: f32,
}

impl Netem {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn is_none(&self) -> bool {
        *self == Self::default()
    }

    /// The arguments of `tc qdisc ... netem`.
    pub fn args(&self) -> String {
        use std::fmt::Write as _;
        let mut s = String::from("limit 10000");
        // Reordering needs a delay to reorder within.
        let delay = if self.reorder_pct > 0.0 {
            self.delay_ms.max(2)
        } else {
            self.delay_ms
        };
        if delay > 0 {
            let _ = write!(s, " delay {delay}ms {}ms", self.jitter_ms);
        }
        if self.loss_pct > 0.0 {
            let _ = write!(s, " loss {}% 25%", self.loss_pct);
        }
        if self.duplicate_pct > 0.0 {
            let _ = write!(s, " duplicate {}%", self.duplicate_pct);
        }
        if self.reorder_pct > 0.0 {
            let _ = write!(s, " reorder {}% 50%", self.reorder_pct);
        }
        s
    }

    pub fn describe(&self) -> String {
        if self.is_none() {
            return "none".into();
        }
        format!(
            "delay {}+-{} ms, loss {}%, duplicate {}%, reorder {}%",
            self.delay_ms, self.jitter_ms, self.loss_pct, self.duplicate_pct, self.reorder_pct
        )
    }
}

/// Which build of the server a node runs, in a run that has two (a rolling
/// upgrade): the release before this one, and this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    Previous,
    Next,
}

impl Release {
    pub fn name(self) -> &'static str {
        match self {
            Self::Previous => "the release before",
            Self::Next => "this release",
        }
    }
}

/// What the cluster is made of.
#[derive(Debug)]
pub struct Plan {
    /// The server binary. With `previous` it is the release the run upgrades
    /// to.
    pub binary: PathBuf,
    /// The server binary of the release before, when the run has two: the
    /// nodes first run it, and the driver changes a node from one to the
    /// other (`Cluster::install`).
    pub previous: Option<PathBuf>,
    /// The run's directory.
    pub dir: PathBuf,
    /// A name for what this run makes, unique on the machine.
    pub run: String,
    /// More flags for every node.
    pub flags: Vec<String>,
    /// Memory limit of a container, as docker spells it.
    pub memory: String,
    /// Nodes that can lose their power; `None` for nodes over volumes, which
    /// can only be killed.
    pub power: Option<Power>,
    /// More mounts of every node, as docker's `-v` takes them.
    pub mounts: Vec<String>,
    /// The size of every node's volume, as tmpfs takes it (`40m`): a disk that
    /// can be filled. `None` for the host's. A tmpfs volume is unmounted, and
    /// what it holds is gone, when the last container that mounts it stops, so
    /// each is held by a container of its own (see [`Cluster::hold`]) for the
    /// run: a node that is killed and started again finds its data.
    pub volume_size: Option<String>,
}

/// Nodes over directories of the host, each under the shim of the crash tests
/// (`tests/crash/shim.c`), which says what they made durable: what they did not
/// can be taken from them.
#[derive(Clone, Debug, Default)]
pub struct Power {
    /// A disk that lies about the syncs of the files with this in their path.
    pub lie: Option<String>,
}

#[derive(Debug)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "what a node is (up, paused) and how it was first run (bootstrap, joining) are four plain facts"
)]
struct NodeState {
    name: String,
    volume: String,
    started: bool,
    paused: bool,
    /// The server's process on the host, of a node that can lose its power.
    pid: Option<u32>,
    /// The image the node's container is made from, and the arguments it was
    /// first made with (a build put in its place is run as it was).
    release: Release,
    bootstrap: bool,
    joining: bool,
}

/// The cluster's containers and what is done to them.
#[derive(Debug)]
pub struct Cluster {
    pub plan: Plan,
    image: String,
    /// The image of the release before, when the plan has one.
    previous_image: Option<String>,
    network: String,
    base: [u8; 3],
    members: Vec<u64>,
    nodes: Mutex<BTreeMap<u64, NodeState>>,
    cuts: Mutex<BTreeSet<(u64, u64)>>,
    netem: Mutex<BTreeMap<u64, Netem>>,
    /// What was durable of each node's files when it last lost its power.
    durable: Mutex<BTreeMap<u64, Durable>>,
    cleaned: Mutex<bool>,
    /// Containers replaced so far, for the names of the logs kept.
    removed: std::sync::atomic::AtomicU32,
}

/// Build an image tagged `tag` from the server `binary` and the Dockerfile, in
/// the context directory `dir/name`, labelled with the run.
fn build_image(plan: &Plan, name: &str, binary: &Path, tag: &str) -> Result<(), String> {
    let context = plan.dir.join(name);
    std::fs::create_dir_all(&context).map_err(|e| e.to_string())?;
    std::fs::copy(binary, context.join("hashtally-server"))
        .map_err(|e| format!("copying {}: {e}", binary.display()))?;
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/faults/Dockerfile"),
        context.join("Dockerfile"),
    )
    .map_err(|e| e.to_string())?;
    docker_for(
        &[
            "build",
            "-q",
            "--label",
            &format!("hashtally.faults={}", plan.run),
            "-t",
            tag,
            &context.display().to_string(),
        ],
        Duration::from_secs(600),
    )
    .map(|_| ())
}

/// The certificates the nodes get: ids 1 to 8, in `dir/certs`.
const MAX_ID: u64 = 8;

impl Cluster {
    /// Build the image, make the network and the certificates. No node runs yet.
    pub fn create(plan: Plan, members: &[u64]) -> Result<Self, String> {
        let dir = &plan.dir;
        // The certificates, one authority for all.
        let authority = certs::Authority::new("hashtally faults authority");
        for id in 1..=MAX_ID {
            authority.write(
                &dir.join("certs"),
                &format!("node{id}"),
                &["hashtally-peer"],
            );
        }
        // The client port of every node: one certificate and the tokens of the
        // roles, beside the nodes' own, which the containers mount.
        credentials::credentials().write(&dir.join("certs"));
        // Every search of the tests: a preset that finds one vote.
        std::fs::create_dir_all(dir.join("conf")).map_err(|e| e.to_string())?;
        std::fs::write(
            dir.join("conf/faults.toml"),
            "min_floor = 1\ndefault_preset = \"probe\"\n\n[presets.probe]\nmin_total_votes = 1\nfanout = 0\n",
        )
        .map_err(|e| e.to_string())?;
        // The image: the binary and what a fault needs; and, for a run that
        // upgrades, the same with the binary of the release before.
        let image = format!("hashtally-faults:{}", plan.run);
        build_image(&plan, "image", &plan.binary, &image)?;
        let previous_image = match &plan.previous {
            None => None,
            Some(previous) => {
                let tag = format!("hashtally-faults:{}-previous", plan.run);
                build_image(&plan, "image-previous", previous, &tag)?;
                Some(tag)
            }
        };
        if plan.power.is_some() {
            Shim::build(&dir.join("shim"))?;
        }
        // The network: a subnet nobody else has.
        let mut network = None;
        for attempt in 0..40u32 {
            let seed = std::process::id() % 200 + attempt * 7;
            let (b, c) = (16 + (seed % 16) as u8, 1 + (seed * 13 % 250) as u8);
            let name = format!("hf-{}", plan.run);
            let subnet = format!("172.{b}.{c}.0/24");
            if docker(&[
                "network",
                "create",
                "--subnet",
                &subnet,
                "--label",
                &format!("hashtally.faults={}", plan.run),
                &name,
            ])
            .is_ok()
            {
                network = Some((name, [172, b, c]));
                break;
            }
        }
        let (network, base) = network.ok_or("no subnet for the network was free")?;
        Ok(Self {
            plan,
            image,
            previous_image,
            network,
            base,
            members: members.to_vec(),
            nodes: Mutex::new(BTreeMap::new()),
            cuts: Mutex::new(BTreeSet::new()),
            netem: Mutex::new(BTreeMap::new()),
            durable: Mutex::new(BTreeMap::new()),
            cleaned: Mutex::new(false),
            removed: std::sync::atomic::AtomicU32::new(0),
        })
    }

    fn state<T>(&self, f: impl FnOnce(&mut BTreeMap<u64, NodeState>) -> T) -> T {
        f(&mut self.nodes.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn ip(&self, id: u64) -> Ipv4Addr {
        Ipv4Addr::new(
            self.base[0],
            self.base[1],
            self.base[2],
            10 + u8::try_from(id).expect("small ids"),
        )
    }

    /// The node's client port, as the driver reaches it.
    pub fn client_addr(&self, id: u64) -> SocketAddr {
        SocketAddr::from((self.ip(id), CLIENT_PORT))
    }

    /// The node's peer address, as the others dial it.
    pub fn peer_addr(&self, id: u64) -> String {
        format!("{}:{PEER_PORT}", self.ip(id))
    }

    fn name(&self, id: u64) -> String {
        format!("hf-{}-n{id}", self.plan.run)
    }

    /// The server's arguments. A node of the group's first members is given
    /// them all; a node that joins takes none (the leader tells it), and one
    /// that starts from a seed has its store already.
    fn server_args(&self, id: u64, bootstrap: bool, joining: bool) -> Vec<String> {
        let mut args: Vec<String> = [
            "--store",
            "/data/store",
            "--wal",
            "/data/wal",
            "--listen",
            "0.0.0.0:8080",
            "--node-id",
            &id.to_string(),
            "--peer-listen",
            "0.0.0.0:7000",
            "--peer-ca",
            &format!("/certs/node{id}-ca.pem"),
            "--peer-cert",
            &format!("/certs/node{id}.pem"),
            "--peer-key",
            &format!("/certs/node{id}-key.pem"),
            "--tls-cert",
            "/certs/client.pem",
            "--tls-key",
            "/certs/client-key.pem",
            "--tokens",
            "/certs/tokens",
            "--config",
            "/conf/faults.toml",
            "--search-threads",
            "2",
            // The log and the checkpoints turn over within a minute of writes,
            // so that a node that was away is sent a checkpoint, and not the log.
            "--checkpoint-entries",
            "400",
            "--raft-log-keep",
            "50",
            "--raft-log-keep-ms",
            "0",
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        if !joining {
            for &peer in &self.members {
                args.push("--peer".into());
                args.push(format!("{peer}={}", self.peer_addr(peer)));
            }
        }
        if bootstrap {
            args.push("--bootstrap".into());
        }
        args.extend(self.plan.flags.iter().cloned());
        args
    }

    /// Make the node's volume and container and start it.
    pub fn add_node(&self, id: u64, bootstrap: bool, joining: bool) -> Result<(), String> {
        let name = self.name(id);
        let volume = format!("{name}-data");
        let mut create = vec![
            "volume".to_owned(),
            "create".to_owned(),
            "--label".to_owned(),
            format!("hashtally.faults={}", self.plan.run),
        ];
        if let Some(size) = &self.plan.volume_size {
            // A tmpfs the volume's own, with the room it is told; it is kept by
            // `hold`, below, and not by the node's container, whose stop
            // unmounts it.
            create.extend(
                ["--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt"]
                    .map(str::to_owned)
                    .into_iter()
                    .chain([format!("o=size={size}")]),
            );
        }
        create.push(volume.clone());
        docker(&create.iter().map(String::as_str).collect::<Vec<_>>())?;
        if self.plan.volume_size.is_some() {
            self.hold(&volume)?;
        }
        // A run that has the release before starts on it.
        let release = if self.previous_image.is_some() {
            Release::Previous
        } else {
            Release::Next
        };
        self.state(|nodes| {
            nodes.insert(
                id,
                NodeState {
                    name,
                    volume,
                    started: false,
                    paused: false,
                    pid: None,
                    release,
                    bootstrap,
                    joining,
                },
            );
        });
        self.run_container(id, bootstrap, joining)
    }

    /// Keep a volume mounted for the run, by a container that does nothing and
    /// is labelled and removed as the rest are. Docker unmounts a tmpfs volume
    /// when the last container using it stops, and its contents are gone.
    pub fn hold(&self, volume: &str) -> Result<(), String> {
        docker(&[
            "run",
            "-d",
            "--name",
            &format!("{volume}-hold"),
            "--label",
            &self.label(),
            "--network",
            "none",
            "--memory",
            "16m",
            "--entrypoint",
            "sleep",
            "-v",
            &format!("{volume}:/hold"),
            &self.image,
            "infinity",
        ])
        .map(|_| ())
    }

    /// Start a container over a volume that is there (and may hold a seed).
    pub fn run_container(&self, id: u64, bootstrap: bool, joining: bool) -> Result<(), String> {
        self.launch(id, bootstrap, joining)?;
        self.state(|n| n.get_mut(&id).expect("a node").started = true);
        self.prepare_net(id)
    }

    /// The image of a build.
    pub fn image_of(&self, release: Release) -> &str {
        match (release, &self.previous_image) {
            (Release::Previous, Some(previous)) => previous,
            _ => &self.image,
        }
    }

    /// Make the node's container, from the image of the build it runs, and start
    /// it. The network is not made: a node that is refused by its build ends
    /// at once.
    fn launch(&self, id: u64, bootstrap: bool, joining: bool) -> Result<(), String> {
        let (name, volume, release) =
            self.state(|n| (n[&id].name.clone(), n[&id].volume.clone(), n[&id].release));
        let image = self.image_of(release).to_owned();
        let label = format!("hashtally.faults={}", self.plan.run);
        let ip = self.ip(id).to_string();
        let certs = format!("{}:/certs:ro", self.plan.dir.join("certs").display());
        let conf = format!("{}:/conf:ro", self.plan.dir.join("conf").display());
        let mut data = format!("{volume}:/data");
        let mut more: Vec<String> = Vec::new();
        if let Some(power) = &self.plan.power {
            let host = self.node_dir(id);
            std::fs::create_dir_all(&host).map_err(|e| e.to_string())?;
            let owner = std::fs::metadata(&host).map_err(|e| e.to_string())?;
            data = format!("{}:/data", host.display());
            // As the user the driver is, who is to put the files back.
            more.extend(["--user".into(), format!("{}:{}", owner.uid(), owner.gid())]);
            let shim = self.plan.dir.join("shim");
            more.extend(["-v".into(), format!("{}:/shim:ro", shim.display())]);
            let mut env = vec![
                "LD_PRELOAD=/shim/libhtshim.so".to_owned(),
                format!("HTSHIM_JOURNAL=/data/{JOURNAL}"),
                format!("HTSHIM_OFF=/data/{SWITCH}"),
            ];
            env.extend(power.lie.iter().map(|text| format!("HTSHIM_LIE={text}")));
            more.extend(env.into_iter().flat_map(|e| ["-e".into(), e]));
        }
        let mut args: Vec<String> = [
            "run",
            "-d",
            "--name",
            &name,
            "--hostname",
            &format!("n{id}"),
            "--network",
            &self.network,
            "--ip",
            &ip,
            "--memory",
            &self.plan.memory,
            "--memory-swap",
            &self.plan.memory,
            "--cpus",
            "2",
            "--pids-limit",
            "1024",
            "--cap-add",
            "NET_ADMIN",
            "--label",
            &label,
            "-v",
            &data,
            "-v",
            &certs,
            "-v",
            &conf,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        for mount in &self.plan.mounts {
            args.extend(["-v".to_owned(), mount.clone()]);
        }
        args.extend(more);
        args.push(image);
        args.extend(self.server_args(id, bootstrap, joining));
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        docker(&refs).map(|_| ())
    }

    /// What the container of a node that is about to be replaced logged, kept
    /// in the run's directory (the new container starts a log of its own).
    fn keep_logs(&self, id: u64) {
        let n = self
            .removed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let release = self.release_of(id);
        let _ = std::fs::write(
            self.plan
                .dir
                .join(format!("node{id}-replaced-{n}-{release:?}.log")),
            self.logs(id),
        );
    }

    /// The build a node runs.
    pub fn release_of(&self, id: u64) -> Release {
        self.state(|n| n[&id].release)
    }

    /// Stop a node as an operator does (SIGTERM, then SIGKILL after `wait`):
    /// its exit code. The container stays, stopped.
    pub fn stop(&self, id: u64, wait: Duration) -> Result<i64, String> {
        let name = self.state(|n| n[&id].name.clone());
        docker_for(
            &["stop", "-t", &wait.as_secs().to_string(), &name],
            wait + Duration::from_secs(60),
        )?;
        self.state(|n| {
            let s = n.get_mut(&id).expect("a node");
            s.started = false;
            s.paused = false;
        });
        docker(&["inspect", "-f", "{{.State.ExitCode}}", &name])?
            .parse()
            .map_err(|e| format!("the exit code of {name}: {e}"))
    }

    /// Put a build in the place of the one a stopped node ran: the container is
    /// made again from the image of `release`, over the node's volume, at its
    /// address, with the arguments it had.
    pub fn install(&self, id: u64, release: Release) -> Result<(), String> {
        let (name, bootstrap, joining) =
            self.state(|n| (n[&id].name.clone(), n[&id].bootstrap, n[&id].joining));
        self.keep_logs(id);
        docker(&["rm", "-f", &name])?;
        self.state(|n| n.get_mut(&id).expect("a node").release = release);
        self.run_container(id, bootstrap, joining)
    }

    /// Put a build in the place of the one a stopped node ran, for a build that
    /// is expected to refuse the node's files: how it ended, what it logged, and
    /// the node left stopped. The container is removed, so that `install` puts
    /// a build in its place after it.
    pub fn install_refused(
        &self,
        id: u64,
        release: Release,
        limit: Duration,
    ) -> Result<(i64, String), String> {
        let (name, bootstrap, joining) =
            self.state(|n| (n[&id].name.clone(), n[&id].bootstrap, n[&id].joining));
        self.keep_logs(id);
        docker(&["rm", "-f", &name])?;
        self.state(|n| n.get_mut(&id).expect("a node").release = release);
        self.launch(id, bootstrap, joining)?;
        let ended = self.wait(limit, |_| (!self.is_running(id)).then_some(()));
        let logs = self.logs(id);
        if ended.is_none() {
            let _ = docker(&["rm", "-f", &name]);
            return Err(format!(
                "{} did not refuse the node's files: it ran on for {} s, and logged: {logs}",
                release.name(),
                limit.as_secs()
            ));
        }
        let code = docker(&["inspect", "-f", "{{.State.ExitCode}}", &name])?
            .parse()
            .map_err(|e| format!("the exit code of {name}: {e}"))?;
        Ok((code, logs))
    }

    /// Run a shell script over a node's volume, read only, in the image of the
    /// build the node last ran (the node may be stopped): what it printed.
    pub fn read_volume(&self, id: u64, script: &str) -> Result<String, String> {
        let (volume, release) = self.state(|n| (n[&id].volume.clone(), n[&id].release));
        docker_for(
            &[
                "run",
                "--rm",
                "--memory",
                "256m",
                "--entrypoint",
                "sh",
                "-v",
                &format!("{volume}:/data:ro"),
                self.image_of(release),
                "-c",
                script,
            ],
            Duration::from_secs(120),
        )
    }

    /// Make the node's network what a fault needs it to be: the qdiscs, the
    /// chain, and whatever faults are in force for it.
    fn prepare_net(&self, id: u64) -> Result<(), String> {
        const SETUP: &str = "tc qdisc del dev eth0 root 2>/dev/null; \
            tc qdisc add dev eth0 root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 && \
            tc qdisc add dev eth0 parent 1:3 handle 30: netem limit 10000 && \
            tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dport 7000 0xffff flowid 1:3 && \
            tc filter add dev eth0 protocol ip parent 1:0 prio 2 u32 match ip sport 7000 0xffff flowid 1:3 && \
            { iptables -N HT 2>/dev/null || iptables -F HT; } && \
            { iptables -C OUTPUT -j HT 2>/dev/null || iptables -I OUTPUT 1 -j HT; } && \
            { iptables -C INPUT -j HT 2>/dev/null || iptables -I INPUT 1 -j HT; }";
        if self.plan.power.is_some() {
            let name = self.state(|n| n[&id].name.clone());
            let pid = docker(&["inspect", "-f", "{{.State.Pid}}", &name])?;
            self.state(|n| n.get_mut(&id).expect("a node").pid = pid.parse().ok());
        }
        // A node that stopped at once says why in its log.
        self.exec(id, SETUP).map_err(|e| {
            let name = self.state(|n| n[&id].name.clone());
            let state = docker(&[
                "inspect",
                "-f",
                "{{.State.Status}} exit {{.State.ExitCode}} oom {{.State.OOMKilled}} {{.State.Error}}",
                &name,
            ])
            .unwrap_or_default();
            // Both of the node's streams: it says why it stopped on stderr.
            let said = Command::new("sh")
                .arg("-c")
                .arg(format!("docker logs --tail 20 {name} 2>&1"))
                .output()
                .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                .unwrap_or_default();
            format!("{e}\nthe container: {state}\nthe node says:\n{said}")
        })?;
        let netem = self
            .netem
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .copied();
        if let Some(netem) = netem.filter(|n| !n.is_none()) {
            self.set_netem(id, netem)?;
        }
        let mine: Vec<(u64, u64)> = self
            .cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .copied()
            .filter(|(from, _)| *from == id)
            .collect();
        for (from, to) in mine {
            self.exec(from, &format!("iptables -A HT -d {} -j DROP", self.ip(to)))?;
        }
        Ok(())
    }

    /// Run a shell command in the node's container.
    pub fn exec(&self, id: u64, script: &str) -> Result<String, String> {
        self.exec_for(id, script, Duration::from_secs(60))
    }

    /// [`Cluster::exec`], with a limit of the caller's.
    pub fn exec_for(&self, id: u64, script: &str, limit: Duration) -> Result<String, String> {
        let name = self.state(|n| n[&id].name.clone());
        // As root, whoever the server runs as, and not under its shim.
        docker_for(
            &[
                "exec",
                "-u",
                "0",
                "-e",
                "LD_PRELOAD=",
                &name,
                "sh",
                "-c",
                script,
            ],
            limit,
        )
    }

    /// The name of the network of the run, for a container that joins it.
    pub fn network(&self) -> &str {
        &self.network
    }

    /// An address of the network's subnet, by its last byte: the nodes have 10
    /// and their ids, the gateway is 1.
    pub fn host(&self, last: u8) -> Ipv4Addr {
        Ipv4Addr::new(self.base[0], self.base[1], self.base[2], last)
    }

    /// The label everything of the run carries, as `--label` takes it.
    pub fn label(&self) -> String {
        format!("hashtally.faults={}", self.plan.run)
    }

    /// Send a signal to the node's process (`TERM`, `HUP`).
    pub fn signal(&self, id: u64, signal: &str) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["kill", "-s", signal, &name]).map(|_| ())
    }

    /// Change what a node's container may use: `docker update`'s arguments.
    pub fn update(&self, id: u64, args: &[&str]) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        let mut full = vec!["update"];
        full.extend_from_slice(args);
        full.push(&name);
        docker(&full).map(|_| ())
    }

    pub fn set_netem(&self, id: u64, netem: Netem) -> Result<(), String> {
        self.netem
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, netem);
        self.exec(
            id,
            &format!(
                "tc qdisc change dev eth0 parent 1:3 handle 30: netem {}",
                netem.args()
            ),
        )
        .map(|_| ())
    }

    /// Drop what `from` sends to `to` on the peer network.
    pub fn cut(&self, from: u64, to: u64) -> Result<(), String> {
        self.cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((from, to));
        self.exec(from, &format!("iptables -A HT -d {} -j DROP", self.ip(to)))
            .map(|_| ())
    }

    /// Cut both directions between two nodes.
    pub fn cut_both(&self, a: u64, b: u64) -> Result<(), String> {
        let (x, y) = (self.cut(a, b), self.cut(b, a));
        x.and(y)
    }

    /// Cut `id` off from every other member of `others`, both ways.
    pub fn isolate(&self, id: u64, others: &[u64]) -> Result<(), String> {
        let mut result = Ok(());
        for &other in others.iter().filter(|&&o| o != id) {
            result = result.and(self.cut_both(id, other));
        }
        result
    }

    /// Cut `id` off from every other member of `others`, both ways and at one
    /// moment, by one command in its own network. When that was: docker may take
    /// its time to say that the command has ended.
    pub fn isolate_at_once(&self, id: u64, others: &[u64]) -> Result<Instant, String> {
        let ips: Vec<String> = others
            .iter()
            .filter(|&&o| o != id)
            .map(|&o| self.ip(o).to_string())
            .collect();
        let ips = ips.join(",");
        let said = self.exec(
            id,
            &format!(
                "iptables -A HT -d {ips} -j DROP && iptables -A HT -s {ips} -j DROP && date +%s%N"
            ),
        )?;
        let nanos: u64 = said
            .parse()
            .map_err(|e| format!("the time of the cut, {said:?}: {e}"))?;
        let ago = SystemTime::now()
            .duration_since(UNIX_EPOCH + Duration::from_nanos(nanos))
            .unwrap_or_default();
        Instant::now()
            .checked_sub(ago)
            .ok_or_else(|| format!("the cut was {ago:?} ago, before the clock began"))
    }

    /// Lift every cut.
    pub fn heal(&self) -> Result<(), String> {
        self.cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        let running: Vec<u64> = self.state(|n| {
            n.iter()
                .filter(|(_, s)| s.started && !s.paused)
                .map(|(&id, _)| id)
                .collect()
        });
        let mut result = Ok(());
        for id in running {
            // A node that was killed between the listing and now has no cuts left.
            if let Err(e) = self.exec(id, "iptables -F HT")
                && self.is_running(id)
            {
                result = result.and(Err(e));
            }
        }
        result
    }

    /// Stop every netem.
    pub fn clear_netem(&self) -> Result<(), String> {
        let ids: Vec<u64> = self
            .netem
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        let mut result = Ok(());
        for id in ids {
            let r = self.set_netem(id, Netem::none());
            if r.is_err() && self.is_running(id) {
                result = result.and(r);
            }
        }
        result
    }

    pub fn is_running(&self, id: u64) -> bool {
        let name = self.state(|n| n.get(&id).map(|s| s.name.clone()));
        name.is_some_and(|name| {
            docker(&["inspect", "-f", "{{.State.Running}}", &name]).is_ok_and(|s| s == "true")
        })
    }

    /// SIGKILL: the process ends where it is.
    pub fn kill(&self, id: u64) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["kill", "-s", "KILL", &name])?;
        self.state(|n| {
            let s = n.get_mut(&id).expect("a node");
            s.started = false;
            s.paused = false;
        });
        Ok(())
    }

    /// SIGKILL through docker's socket, which sends it within a millisecond or two:
    /// the `docker kill` command takes longer to start than a finalize takes to
    /// be answered. Falls back to the command when the socket cannot be spoken to.
    pub fn kill_fast(&self, id: u64) -> Result<(), String> {
        use std::io::{Read, Write};
        use std::os::unix::net::UnixStream;

        let name = self.state(|n| n[&id].name.clone());
        let sent = (|| -> std::io::Result<bool> {
            let mut socket = UnixStream::connect("/var/run/docker.sock")?;
            socket.set_read_timeout(Some(Duration::from_secs(10)))?;
            write!(
                socket,
                "POST /containers/{name}/kill?signal=KILL HTTP/1.1\r\nHost: docker\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )?;
            let mut head = [0u8; 12];
            socket.read_exact(&mut head)?;
            Ok(&head == b"HTTP/1.1 204")
        })();
        if sent.unwrap_or(false) {
            self.state(|n| {
                let s = n.get_mut(&id).expect("a node");
                (s.started, s.paused, s.pid) = (false, false, None);
            });
            Ok(())
        } else {
            self.kill(id)
        }
    }

    /// Where a node that can lose its power has its files, on the host.
    fn node_dir(&self, id: u64) -> PathBuf {
        self.plan.dir.join(format!("data{id}"))
    }

    /// The vote a node that is down has on its disk, as (term, node); `None`
    /// when it has none that can be read. The first 16 bytes of its vote file
    /// (`src/raft/vote.rs`) are the two.
    pub fn vote(&self, id: u64) -> Option<(u64, u64)> {
        let bytes = std::fs::read(self.node_dir(id).join("wal/vote")).ok()?;
        let (numbers, _) = bytes.as_chunks::<8>();
        Some((
            u64::from_le_bytes(*numbers.first()?),
            u64::from_le_bytes(*numbers.get(1)?),
        ))
    }

    /// Kill nodes that can lose their power, at one moment: by a signal to their
    /// processes, since docker can take seconds to send one. With `off` their
    /// power is cut first: from the turn of their switches nothing they do is
    /// durable. They are to be buried ([`Cluster::bury`]) before anything else is
    /// done with them.
    pub fn strike(&self, ids: &[u64], off: bool) -> Result<(), String> {
        let mut pids = Vec::new();
        for &id in ids {
            let pid = self
                .state(|n| n[&id].pid)
                .ok_or_else(|| format!("the process of node {id} is not known"))?;
            // The number may be another program's by now, if the node has ended.
            let command = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
            if !String::from_utf8_lossy(&command).contains("hashtally-server") {
                return Err(format!("process {pid} is not the server of node {id}"));
            }
            pids.push(pid.to_string());
        }
        if off {
            for &id in ids {
                std::fs::write(self.node_dir(id).join(SWITCH), b"")
                    .map_err(|e| format!("turning a switch: {e}"))?;
            }
        }
        let killed = Command::new("kill")
            .arg("-KILL")
            .args(&pids)
            .status()
            .map_err(|e| format!("running kill: {e}"))?;
        if !killed.success() {
            return Err(format!("kill of {pids:?}: {killed}"));
        }
        self.state(|n| {
            for id in ids {
                let s = n.get_mut(id).expect("a node");
                (s.started, s.paused, s.pid) = (false, false, None);
            }
        });
        Ok(())
    }

    /// Wait until docker, too, knows that nodes that were struck are dead.
    pub fn bury(&self, ids: &[u64]) -> Result<(), String> {
        let names: Vec<String> = self.state(|n| ids.iter().map(|id| n[id].name.clone()).collect());
        let mut args = vec!["wait"];
        args.extend(names.iter().map(String::as_str));
        docker(&args).map(|_| ())
    }

    /// Take from nodes whose power was cut, and that are buried, what they had
    /// not synced, as `cut` says. What was lost of each.
    pub fn lose_unsynced(
        &self,
        ids: &[u64],
        cut: Cut,
        rng: &mut Rng,
    ) -> Result<Vec<Reverted>, String> {
        let say = |what: &str, e: std::io::Error| format!("{what}: {e}");
        let mut lost = Vec::new();
        for &id in ids {
            let dir = self.node_dir(id);
            let (store, wal, journal) = (dir.join("store"), dir.join("wal"), dir.join(JOURNAL));
            let files = [store.as_path(), wal.as_path()];
            // A node that was killed and not cut off kept its page cache: its
            // journal goes on, and so does what it had not synced.
            let mut all = self.durable.lock().unwrap_or_else(PoisonError::into_inner);
            let durable = all.entry(id).or_default();
            let bytes = std::fs::read(&journal).map_err(|e| say("reading a journal", e))?;
            durable.replay(&bytes)?;
            lost.push(
                durable
                    .revert(&files, cut, rng)
                    .map_err(|e| say("putting the files back", e))?,
            );
            // What is there now is what the disk holds.
            *durable = Durable::baseline(&files).map_err(|e| say("reading the files", e))?;
            std::fs::remove_file(&journal).map_err(|e| say("ending a journal", e))?;
            std::fs::remove_file(dir.join(SWITCH)).map_err(|e| say("turning a switch", e))?;
        }
        Ok(lost)
    }

    /// Start a node that was killed: same volume, same address, a new network
    /// namespace that gets the faults made again.
    pub fn restart(&self, id: u64) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["start", &name])?;
        self.state(|n| n.get_mut(&id).expect("a node").started = true);
        self.prepare_net(id)
    }

    pub fn pause(&self, id: u64) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["pause", &name])?;
        self.state(|n| n.get_mut(&id).expect("a node").paused = true);
        Ok(())
    }

    pub fn unpause(&self, id: u64) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["unpause", &name])?;
        self.state(|n| n.get_mut(&id).expect("a node").paused = false);
        Ok(())
    }

    /// Whether the node is up (started, not paused).
    pub fn up(&self, id: u64) -> bool {
        self.state(|n| n.get(&id).is_some_and(|s| s.started && !s.paused))
    }

    /// The nodes that are known: started or not.
    pub fn ids(&self) -> Vec<u64> {
        self.state(|n| n.keys().copied().collect())
    }

    /// Take a node out of the cluster for good: its container and its volume.
    pub fn remove(&self, id: u64) {
        if let Some(s) = self.state(|n| n.remove(&id)) {
            let _ = docker(&["rm", "-f", &s.name]);
            let _ = docker(&["rm", "-f", &format!("{}-hold", s.volume)]);
            let _ = docker(&["volume", "rm", "-f", &s.volume]);
        }
        self.netem
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&id);
        self.cuts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(a, b)| *a != id && *b != id);
    }

    /// Make the volume of a node that is to run `release` and run a command over
    /// it, for a seed: the volume is the node's to start from, and the node is
    /// one that joins a group.
    pub fn volume_job(&self, id: u64, release: Release, args: &[&str]) -> Result<String, String> {
        let name = self.name(id);
        let volume = format!("{name}-data");
        docker(&[
            "volume",
            "create",
            "--label",
            &format!("hashtally.faults={}", self.plan.run),
            &volume,
        ])?;
        self.state(|nodes| {
            nodes.insert(
                id,
                NodeState {
                    name: name.clone(),
                    volume: volume.clone(),
                    started: false,
                    paused: false,
                    pid: None,
                    release,
                    bootstrap: false,
                    joining: true,
                },
            );
        });
        let mut full: Vec<String> = [
            "run",
            "--rm",
            "--memory",
            "256m",
            "-v",
            &format!("{volume}:/data"),
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        full.extend(args.iter().map(ToString::to_string));
        let refs: Vec<&str> = full.iter().map(String::as_str).collect();
        docker_for(&refs, Duration::from_secs(120))
    }

    /// Copy a directory out of a node's container.
    pub fn copy_out(&self, id: u64, path: &str, to: &Path) -> Result<(), String> {
        let name = self.state(|n| n[&id].name.clone());
        docker(&["cp", &format!("{name}:{path}"), &to.display().to_string()]).map(|_| ())
    }

    /// What the node logged.
    pub fn logs(&self, id: u64) -> String {
        let Some(name) = self.state(|n| n.get(&id).map(|s| s.name.clone())) else {
            return String::new();
        };
        docker_for(&["logs", &name], Duration::from_secs(60)).unwrap_or_default()
    }

    /// Whether the disks of the nodes lie about what is durable.
    pub fn disk_lies(&self) -> bool {
        self.plan
            .power
            .as_ref()
            .is_some_and(|power| power.lie.is_some())
    }

    /// `GET path` on a node, or `None` if it does not answer in time.
    pub fn get(&self, id: u64, path: &str) -> Option<crate::client::Response> {
        let mut client = Client::connect_within(
            self.client_addr(id),
            Duration::from_millis(1500),
            Duration::from_millis(3000),
        )
        .ok()?;
        client.get(path).ok()
    }

    /// A request to a node's client port; `None` if it does not answer in time.
    pub fn request(
        &self,
        id: u64,
        method: &str,
        path: &str,
        body: &[u8],
        limit: Duration,
    ) -> Option<crate::client::Response> {
        let mut client =
            Client::connect_within(self.client_addr(id), Duration::from_millis(1500), limit)
                .ok()?;
        client.send(method, path, &[], body).ok()
    }

    /// A node's `/status`.
    pub fn status(&self, id: u64) -> Option<Value> {
        let answer = self.get(id, "/status")?;
        if answer.status != 200 {
            return None;
        }
        serde_json::from_slice(&answer.body).ok()
    }

    /// Wait until `condition` holds, or `limit` passes.
    pub fn wait<T>(&self, limit: Duration, condition: impl FnMut(&Self) -> Option<T>) -> Option<T> {
        self.poll(limit, Duration::from_millis(100), condition)
    }

    /// [`Cluster::wait`], looking again `every` so often.
    pub fn poll<T>(
        &self,
        limit: Duration,
        every: Duration,
        mut condition: impl FnMut(&Self) -> Option<T>,
    ) -> Option<T> {
        let started = Instant::now();
        loop {
            if let Some(found) = condition(self) {
                return Some(found);
            }
            if started.elapsed() > limit {
                return None;
            }
            thread::sleep(every);
        }
    }

    /// What each of the nodes that are up says of itself.
    pub fn views(&self, ids: &[u64]) -> Vec<NodeView> {
        thread::scope(|scope| {
            let tasks: Vec<_> = ids
                .iter()
                .map(|&id| scope.spawn(move || (id, self.status(id))))
                .collect();
            tasks
                .into_iter()
                .filter_map(|t| {
                    let (id, status) = t.join().ok()?;
                    let group = status?.get("group")?.clone();
                    Some(NodeView {
                        id,
                        state: group["state"].as_str().unwrap_or("").to_owned(),
                        leader: group["leader"].as_u64(),
                        term: group["term"].as_u64().unwrap_or(0),
                        applied: group["applied"].as_u64().unwrap_or(0),
                        committed: group["committed"].as_u64().unwrap_or(0),
                        voters: group["voters"].as_array().map_or_else(Vec::new, |v| {
                            v.iter().filter_map(Value::as_u64).collect()
                        }),
                    })
                })
                .collect()
        })
    }

    /// Stop and remove everything this made. Safe to call twice.
    pub fn cleanup(&self, keep_image: bool) {
        let mut cleaned = self.cleaned.lock().unwrap_or_else(PoisonError::into_inner);
        if *cleaned {
            return;
        }
        *cleaned = true;
        let label = format!("label=hashtally.faults={}", self.plan.run);
        let list = |kind: &[&str]| -> Vec<String> {
            let mut args = kind.to_vec();
            args.extend(["--filter", &label, "-q"]);
            docker(&args)
                .map(|s| s.lines().map(str::to_owned).collect())
                .unwrap_or_default()
        };
        for id in list(&["ps", "-a"]) {
            let _ = docker(&["rm", "-f", &id]);
        }
        for v in list(&["volume", "ls"]) {
            let _ = docker(&["volume", "rm", "-f", &v]);
        }
        let _ = docker(&["network", "rm", &self.network]);
        if !keep_image {
            let _ = docker(&["rmi", "-f", &self.image]);
            if let Some(previous) = &self.previous_image {
                let _ = docker(&["rmi", "-f", previous]);
            }
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.cleanup(false);
    }
}

/// What a node says of itself in `/status`.
#[derive(Clone, Debug)]
pub struct NodeView {
    pub id: u64,
    pub state: String,
    pub leader: Option<u64>,
    pub term: u64,
    pub applied: u64,
    pub committed: u64,
    pub voters: Vec<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn netem_arguments() {
        assert_eq!(Netem::none().args(), "limit 10000");
        let n = Netem {
            delay_ms: 40,
            jitter_ms: 20,
            loss_pct: 2.0,
            duplicate_pct: 1.0,
            reorder_pct: 10.0,
        };
        assert_eq!(
            n.args(),
            "limit 10000 delay 40ms 20ms loss 2% 25% duplicate 1% reorder 10% 50%"
        );
        // Reordering without a delay gets one.
        let n = Netem {
            reorder_pct: 5.0,
            ..Netem::none()
        };
        assert!(n.args().contains("delay 2ms"));
    }
}
