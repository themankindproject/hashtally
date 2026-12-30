//! A rolling upgrade and a rollback, under load (ticket 38; the README's
//! "Upgrades").
//!
//! Two builds of the server run in the containers: the release before this one
//! (built from the commit before the release numbers, `FAULTS_PREVIOUS_SERVER`)
//! and this one, built with the `next-formats` feature, which makes the log's
//! segments a second format once a group is finalized, so that there is a format
//! on disk that the release before cannot read. The group starts on the release
//! before and the driver writes and reads through all three nodes throughout;
//! the history is then checked like any other (Porcupine, the positions, the
//! digests of every node at the end).
//!
//! - **upgrade**: the nodes are stopped with SIGTERM and run again on this
//!   release, one at a time, the followers first, each caught up before the
//!   next; leadership is then handed to an upgraded node and the old leader is
//!   upgraded. While one node is still on the release before, the finalize
//!   that is asked is refused and names it. Then the group is finalized: the
//!   nodes write the new formats (checkpoints of format 3, segments of format
//!   2), say so in `/status`, refuse a peer of the release before and a peer two
//!   releases away; a node that is stopped and run again keeps its level, and
//!   the release before, run over the files of a finalized node, ends and
//!   leaves them as they were.
//! - **rollback**: every node is upgraded and then every node is put back on
//!   the release before, the same way, without a finalize: the release before
//!   reads what this release wrote.
//!
//! What is asked of the nodes is asked of their ports, as an operator does:
//! `/status`, the admin routes, and a hello at the peer port over the run's
//! authority. The files are read from the volumes.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use hashtally_server::release::{OLDEST, RELEASE};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde_json::Value;

use crate::cluster::{PEER_PORT, Release};
use crate::schedule::{Scenario, Script, text};

/// The kinds of frame of the peer port that a hello is answered with.
const HELLO: u8 = 1;
const REPLY: u8 = 0x80;
const ERROR: u8 = 0xFF;
/// The role of a hello: a connection that replicates.
const REPLICATION: u8 = 1;
/// The id the driver says it is: a node that is not a member.
const DRIVER_NODE: u64 = 8;

/// A frame of the peer port.
#[derive(Debug)]
pub struct Frame {
    pub kind: u8,
    pub body: Vec<u8>,
}

/// The TLS configuration of a node of the run's authority (the one of node 8,
/// which is no member of the group): a hello is sent as a peer sends it.
#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider; it is the one the server is built on"
)]
fn peer_config(certs: &Path) -> Arc<ClientConfig> {
    let read =
        |name: &str| std::fs::read(certs.join(name)).expect("a file of the run's certificates");
    let mut roots = RootCertStore::empty();
    for ca in CertificateDer::pem_slice_iter(&read("node8-ca.pem")) {
        roots.add(ca.expect("a certificate")).expect("a root");
    }
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&read("node8.pem"))
        .collect::<Result<_, _>>()
        .expect("a certificate chain");
    let key = PrivateKeyDer::from_pem_slice(&read("node8-key.pem")).expect("a key");
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3")
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .expect("a client certificate"),
    )
}

/// Say hello to the peer port at `addr` as a node that runs `protocol`, and
/// read what comes back.
pub fn hello(certs: &Path, addr: SocketAddr, protocol: u16) -> io::Result<Frame> {
    let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
    tcp.set_read_timeout(Some(Duration::from_secs(10)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(10)))?;
    let name = ServerName::try_from("hashtally-peer").expect("a DNS name");
    let connection = ClientConnection::new(peer_config(certs), name).map_err(io::Error::other)?;
    let mut stream = StreamOwned::new(connection, tcp);
    let mut body = protocol.to_le_bytes().to_vec();
    body.extend_from_slice(&DRIVER_NODE.to_le_bytes());
    body.push(REPLICATION);
    let mut frame = vec![HELLO, 0, 0, 0];
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame)?;
    stream.flush()?;
    let mut head = [0u8; 8];
    stream.read_exact(&mut head)?;
    let len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
    if len > 1 << 16 {
        return Err(io::Error::other(format!("a frame of {len} bytes")));
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok(Frame {
        kind: head[0],
        body,
    })
}

/// The findings of an upgrade, by the name the checker reports them under:
/// what the service did that the rules of an upgrade do not allow.
mod kinds {
    /// A node wrote a format the release before cannot read, or said it does,
    /// while the group was not finalized.
    pub const EARLY_FORMAT: &str = "format-before-finalize";
    /// A node's level, or what it writes at it, is not the group's.
    pub const LEVEL: &str = "level-wrong";
    /// A hello, a finalize or a start over files was taken or refused against
    /// the rules.
    pub const RULE: &str = "upgrade-rule";
    /// The release before did not start over what this release wrote before the
    /// finalize.
    pub const ROLLBACK: &str = "rollback-refused";
}

/// A check that says what it found.
fn expect(holds: bool, what: impl FnOnce() -> String) -> Result<(), String> {
    if holds { Ok(()) } else { Err(what()) }
}

impl Scenario<'_> {
    fn say(&self, message: &str) {
        eprintln!(
            "[{:7.1}s] {message}",
            self.shared.history.now() as f64 / 1e9
        );
    }

    /// A check of what the service did: when it does not hold, a finding of
    /// `kind`, which the checker reports, and the run ends with it.
    fn found(&self, kind: &str, holds: bool, what: impl FnOnce() -> String) -> Result<(), String> {
        if holds {
            return Ok(());
        }
        let message = what();
        self.shared.history.finding(kind, &message);
        Err(message)
    }

    /// The run of an upgrade or a rollback: what goes wrong is told to the
    /// history, where the checker reports it.
    pub fn upgrade(&mut self, script: Script) {
        let result = match script {
            Script::Upgrade => self.rolling_upgrade(),
            Script::Rollback => self.rollback(),
            Script::Smoke | Script::Random | Script::Failover(_) | Script::Losses(..) => return,
        };
        if let Err(e) = result {
            self.shared.history.problem(&e);
        }
    }

    /// Something to run on before anything is changed: the nodes are on the
    /// release before (its `/status` has no release in it), and each has
    /// written a checkpoint, so that this release reads one that the release
    /// before wrote.
    fn before_upgrade(&self) -> Result<(), String> {
        std::thread::sleep(Duration::from_secs(3));
        for &id in &self.members {
            expect(self.cluster.release_of(id) == Release::Previous, || {
                format!("node {id} does not start on the release before")
            })?;
            let status = self
                .cluster
                .status(id)
                .ok_or_else(|| format!("node {id} does not answer /status"))?;
            expect(status.get("release").is_none(), || {
                format!(
                    "node {id} says what release it is: the server under it is not the release before"
                )
            })?;
        }
        let limit = self.patience(Duration::from_secs(240));
        let ids = self.members.clone();
        self.cluster
            .wait(limit, |c| {
                ids.iter()
                    .all(|&id| {
                        c.status(id)
                            .is_some_and(|s| s["group"]["snapshot"].as_u64().is_some())
                    })
                    .then_some(())
            })
            .ok_or_else(|| {
                format!(
                    "not every node had a checkpoint in {:.0} s: the writes did not come to the entries a checkpoint is made at",
                    limit.as_secs_f64()
                )
            })
    }

    /// A node's `release` object of `/status`.
    fn release_of_status(&self, id: u64) -> Result<Value, String> {
        let status = self
            .cluster
            .status(id)
            .ok_or_else(|| format!("node {id} does not answer /status"))?;
        status
            .get("release")
            .cloned()
            .ok_or_else(|| format!("node {id}'s /status has no release: {status}"))
    }

    /// What this release says of itself: its release, the level it writes at,
    /// whether the group is finalized, and the formats it writes.
    fn expect_level(&self, id: u64, finalized: bool) -> Result<(), String> {
        let release = self.release_of_status(id)?;
        let level = if finalized { RELEASE } else { OLDEST };
        let formats = &release["formats"];
        let (wal, checkpoint) = if finalized { (2, 3) } else { (1, 2) };
        let said = |what: &str| {
            format!(
                "node {id} says {release}, and a group that is{} finalized is at level {level} (segments of format {wal}, checkpoints of format {checkpoint}): {what}",
                if finalized { "" } else { " not" }
            )
        };
        self.found(
            kinds::LEVEL,
            release["release"].as_u64() == Some(u64::from(RELEASE))
                && release["oldest"].as_u64() == Some(u64::from(OLDEST))
                && release["level"].as_u64() == Some(u64::from(level))
                && release["finalized"].as_bool() == Some(finalized),
            || said("the level is not the group's"),
        )?;
        // Formats a group that is not finalized must not write are the finding
        // that a rollback would meet; after the finalize it is the level that
        // is wrong.
        self.found(
            if finalized {
                kinds::LEVEL
            } else {
                kinds::EARLY_FORMAT
            },
            formats["wal_segment"].as_u64() == Some(wal)
                && formats["checkpoint"].as_u64() == Some(checkpoint),
            || said("the formats are not the level's (a server built without the next-formats feature does not write a second format)"),
        )
    }

    /// The formats of the segments of a node's log, by first index.
    fn wal_formats(&self, id: u64) -> Result<Vec<(u64, u16)>, String> {
        let listed = self.cluster.exec(
            id,
            "for f in /data/wal/*.wal; do echo \"$(basename $f .wal) $(od -An -tu2 -j4 -N2 $f)\"; done",
        )?;
        listed
            .lines()
            .map(|line| {
                let mut words = line.split_whitespace();
                let first = words.next().and_then(|w| w.parse().ok());
                let format = words.next().and_then(|w| w.parse().ok());
                first
                    .zip(format)
                    .ok_or_else(|| format!("node {id}: a segment listed as {line:?}"))
            })
            .collect()
    }

    /// The format of the newest checkpoint of a node, and the level it records
    /// if it is a format that records one, read from a copy of it.
    fn checkpoint_of(&self, id: u64) -> Result<(u16, Option<u16>), String> {
        let to = self.cluster.plan.dir.join(format!("pin-{id}"));
        self.newest_pin(id, &to)?;
        let manifest =
            hashtally::Manifest::read(&to).map_err(|e| format!("node {id}'s checkpoint: {e}"))?;
        let meta = manifest.metadata();
        let _ = std::fs::remove_dir_all(&to);
        expect(meta.len() >= 34 && meta[..4] == *b"HTCP", || {
            format!("node {id}'s checkpoint records {meta:?}")
        })?;
        let format = u16::from_le_bytes([meta[4], meta[5]]);
        let level = (format >= 3).then(|| u16::from_le_bytes([meta[32], meta[33]]));
        Ok((format, level))
    }

    /// A checkpoint of the node's own, made now (it is asked of that node, and
    /// not forwarded).
    fn checkpoint_now(&self, id: u64) -> Result<(), String> {
        let answer = self
            .cluster
            .request(
                id,
                "POST",
                "/v1/admin/checkpoint",
                &[],
                self.patience(Duration::from_secs(300)),
            )
            .ok_or_else(|| format!("node {id} did not answer a checkpoint"))?;
        expect(answer.status == 200, || {
            format!(
                "node {id} answered a checkpoint with {}: {}",
                answer.status,
                String::from_utf8_lossy(&answer.body)
            )
        })
    }

    /// What a node's peer port does with a hello of each release. Its own and
    /// the one before are peers, the one before only while the group is not
    /// finalized; one two away is refused, and so is anything else the node
    /// does not take, with what is wrong said.
    fn expect_hellos(&self, id: u64, finalized: bool) -> Result<(), String> {
        let certs = self.cluster.plan.dir.join("certs");
        let addr = SocketAddr::from((self.cluster.ip(id), PEER_PORT));
        let ask = |protocol: u16| {
            hello(&certs, addr, protocol)
                .map_err(|e| format!("a hello of release {protocol} to node {id}: {e}"))
        };
        let own = ask(RELEASE)?;
        self.found(
            kinds::RULE,
            own.kind == (HELLO | REPLY) && own.body.get(..2) == Some(&RELEASE.to_le_bytes()[..]),
            || format!("node {id} answered a hello of release {RELEASE} with {own:?}"),
        )?;
        let before = ask(OLDEST)?;
        if finalized {
            let said = String::from_utf8_lossy(&before.body).into_owned();
            self.found(
                kinds::RULE,
                before.kind == ERROR
                    && said.contains("finalized at release")
                    && said.contains("restore from the archive"),
                || {
                    format!(
                        "a finalized node {id} answered a hello of release {OLDEST} with {before:?} ({said})"
                    )
                },
            )?;
        } else {
            self.found(
                kinds::RULE,
                before.kind == (HELLO | REPLY)
                    && before.body.get(..2) == Some(&RELEASE.to_le_bytes()[..]),
                || format!("node {id} answered a hello of release {OLDEST} with {before:?}"),
            )?;
        }
        let far = ask(RELEASE + 2)?;
        let said = String::from_utf8_lossy(&far.body).into_owned();
        self.found(
            kinds::RULE,
            far.kind == ERROR && said.contains("more than one"),
            || {
                format!(
                    "node {id} answered a hello of release {} with {far:?} ({said})",
                    RELEASE + 2
                )
            },
        )
    }

    /// Wait for a node to be a follower that has what the leader has, near
    /// enough that the next node may be stopped.
    fn caught_up(&self, id: u64) -> Result<(), String> {
        let limit = self.patience(Duration::from_secs(240));
        let ids = self.members.clone();
        self.cluster
            .wait(limit, |c| {
                let views = c.views(&ids);
                let me = views.iter().find(|v| v.id == id)?;
                let leader = views.iter().find(|v| v.state == "leader")?;
                (views.len() == ids.len()
                    && me.leader == Some(leader.id)
                    && me.applied + 50 >= leader.committed)
                    .then_some(())
            })
            .ok_or_else(|| {
                format!(
                    "node {id} did not catch up within {:.0} s",
                    limit.as_secs_f64()
                )
            })
    }

    /// Stop a node and run `to` in its place, over its files; it is waited for
    /// until it is ready.
    fn swap(&self, id: u64, to: Release) -> Result<(), String> {
        let history = &self.shared.history;
        let start = history.now();
        // With `FAULTS_DRAIN` the clients leave the node while it is changed, as
        // they do behind a balancer that asks `/readyz`: what stalls is then the
        // group's own writes. Without it they go on sending to it, and wait for it.
        let drain = std::env::var_os("FAULTS_DRAIN").is_some_and(|v| v != "0");
        if drain {
            self.publish_nodes(None, Some(id));
        }
        history.node(id, "stop");
        let code = self
            .cluster
            .stop(id, self.patience(Duration::from_secs(120)))?;
        expect(code == 0, || {
            format!("node {id} ended with exit code {code} when it was asked to stop")
        })?;
        // The time of the start is taken before the node can answer anything.
        history.node(id, "start");
        self.cluster.install(id, to)?;
        let limit = self.patience(Duration::from_secs(120));
        let ready = self.cluster.wait(limit, |c| {
            c.get(id, "/readyz").filter(|a| a.status == 200).map(|_| ())
        });
        let rolled_back = to == Release::Previous;
        let said = || {
            format!(
                "node {id} was not ready {:.0} s after it was started on {}\n{}",
                limit.as_secs_f64(),
                to.name(),
                self.cluster
                    .logs(id)
                    .lines()
                    .rev()
                    .take(12)
                    .collect::<Vec<_>>()
                    .join("\n")
            )
        };
        if rolled_back {
            // What this release wrote before the finalize is what the release
            // before must be able to start from.
            self.found(kinds::ROLLBACK, ready.is_some(), said)?;
        } else {
            ready.ok_or_else(said)?;
        }
        if drain {
            self.publish_nodes(None, None);
        }
        let kind = if to == Release::Next {
            "upgrade"
        } else {
            "rollback"
        };
        history.fault(
            kind,
            start,
            history.now(),
            &[id],
            &format!("node {id} on {}", to.name()),
        );
        Ok(())
    }

    /// Hand leadership from `from` to `to`.
    fn hand_over(&self, from: u64, to: u64) -> Result<(), String> {
        let history = &self.shared.history;
        let start = history.now();
        let moved = self.admin(
            "POST",
            &format!("/v1/admin/transfer-leader?to={to}"),
            &[],
            self.patience(Duration::from_secs(60)),
        )?;
        expect(moved["leader"].as_u64() == Some(to), || {
            format!("the hand-off to node {to} was answered, and node {to} does not lead: {moved}")
        })?;
        history.fault(
            "transfer",
            start,
            history.now(),
            &[from, to],
            &format!("transfer leader {from} -> {to}"),
        );
        self.say(&format!("leadership: {from} -> {to}"));
        Ok(())
    }

    /// Put every node on `to`, the way an operator does: the nodes that are
    /// not the leader first, one at a time, each caught up before the next;
    /// then leadership goes to a node that is on `to` and the old leader is
    /// the last. `before` is called before each node is changed, with the nodes
    /// that are not on `to` yet. At most `most` nodes are changed: the run may
    /// go on from where it stopped.
    fn roll(
        &self,
        to: Release,
        most: usize,
        mut before: impl FnMut(&Self, &[u64]) -> Result<(), String>,
    ) -> Result<(), String> {
        for _ in 0..most {
            let behind: Vec<u64> = self
                .members
                .iter()
                .copied()
                .filter(|&id| self.cluster.release_of(id) != to)
                .collect();
            if behind.is_empty() {
                break;
            }
            let leader = self
                .wait_leader(self.patience(Duration::from_secs(90)))
                .ok_or("no leader within 90 s")?;
            let next = if let Some(&follower) = behind.iter().find(|&&id| id != leader.id) {
                follower
            } else {
                // Only the leader is left: leadership goes to a node that is
                // on the build already.
                let to_node = self
                    .members
                    .iter()
                    .copied()
                    .find(|&id| id != leader.id && self.cluster.release_of(id) == to)
                    .ok_or("no node on the new build to lead")?;
                self.hand_over(leader.id, to_node)?;
                leader.id
            };
            before(self, &behind)?;
            self.say(&format!(
                "node {next} on {} ({} not on it yet)",
                to.name(),
                behind.len()
            ));
            self.swap(next, to)?;
            self.caught_up(next)?;
        }
        Ok(())
    }

    /// Ask the leader to finalize, once, without waiting: the status and the
    /// body of what it says.
    fn finalize_once(&self) -> Result<(u16, Value), String> {
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(90)))
            .ok_or("no leader within 90 s")?;
        let answer = self
            .cluster
            .request(
                leader.id,
                "POST",
                "/v1/admin/finalize",
                &[],
                Duration::from_secs(60),
            )
            .ok_or_else(|| format!("node {} did not answer a finalize", leader.id))?;
        let body = serde_json::from_slice(&answer.body).unwrap_or(Value::Null);
        Ok((answer.status, body))
    }

    /// A finalize that is asked while a node is on the release before is
    /// refused, with that node named and the release it says.
    fn expect_finalize_refused(&self, behind: &[u64]) -> Result<(), String> {
        let (status, body) = self.finalize_once()?;
        let named: Vec<(u64, Option<u64>)> = body["nodes"]
            .as_array()
            .map(|nodes| {
                nodes
                    .iter()
                    .map(|n| (n["node"].as_u64().unwrap_or(0), n["release"].as_u64()))
                    .collect()
            })
            .unwrap_or_default();
        let want: Vec<(u64, Option<u64>)> = behind
            .iter()
            .map(|&id| (id, Some(u64::from(OLDEST))))
            .collect();
        self.found(
            kinds::RULE,
            status == 409 && text(&body, "reason") == "not_all_current" && named == want,
            || {
                format!(
                    "a finalize with node {behind:?} on the release before was answered {status} {body}, not a 409 that names {want:?}"
                )
            },
        )?;
        // The leader's peers say the same, in its status.
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(60)))
            .ok_or("no leader within 60 s")?
            .id;
        let peers = self.release_of_status(leader)?["peers"].clone();
        for &id in behind {
            let seen = peers
                .as_array()
                .and_then(|p| p.iter().find(|p| p["node"].as_u64() == Some(id)))
                .and_then(|p| p["release"].as_u64());
            self.found(kinds::RULE, seen == Some(u64::from(OLDEST)), || {
                format!(
                    "the leader {leader} does not say node {id} is on release {OLDEST}: {peers}"
                )
            })?;
        }
        self.say(&format!(
            "finalize refused while {behind:?} is on the release before: {body}"
        ));
        Ok(())
    }

    /// The files of a stopped node's log and checkpoints, as they are: what a
    /// build that refuses them must leave as it found them.
    fn fingerprint(&self, id: u64) -> Result<String, String> {
        self.cluster.read_volume(
            id,
            "cd /data && stat -c '%n %s %Y' wal/* | sort && sha256sum wal/*.wal | sort && ls store/pins | sort",
        )
    }

    /// Every node says it is at `level`, within `limit`.
    fn wait_level(&self, finalized: bool) -> Result<(), String> {
        let limit = self.patience(Duration::from_secs(120));
        let ids = self.members.clone();
        self.cluster
            .wait(limit, |c| {
                ids.iter()
                    .all(|&id| {
                        c.status(id)
                            .is_some_and(|s| s["release"]["finalized"].as_bool() == Some(finalized))
                    })
                    .then_some(())
            })
            .ok_or_else(|| {
                format!(
                    "the nodes did not all say finalized is {finalized} within {:.0} s",
                    limit.as_secs_f64()
                )
            })
    }

    /// Every node has made a segment of its log in the second format, since the
    /// group was finalized: the segments are small enough for that to be soon.
    fn wait_new_segments(&self, old: &[(u64, Vec<(u64, u16)>)]) -> Result<(), String> {
        let limit = self.patience(Duration::from_secs(180));
        self.cluster
            .wait(limit, |_| {
                old.iter()
                    .all(|(id, before)| {
                        self.wal_formats(*id).is_ok_and(|now| {
                            now.iter().any(|(first, format)| {
                                *format == 2 && !before.iter().any(|(f, _)| f == first)
                            })
                        })
                    })
                    .then_some(())
            })
            .ok_or_else(|| {
                format!(
                    "a node did not make a segment of format 2 within {:.0} s of the finalize",
                    limit.as_secs_f64()
                )
            })
    }

    /// A node that is stopped or killed is started on `to`, over its files, and
    /// waited for until it is ready.
    fn restart(&self, id: u64, to: Release) -> Result<(), String> {
        self.shared.history.node(id, "start");
        self.cluster.install(id, to)?;
        let limit = self.patience(Duration::from_secs(120));
        self.cluster
            .wait(limit, |c| {
                c.get(id, "/readyz").filter(|a| a.status == 200).map(|_| ())
            })
            .ok_or_else(|| {
                format!(
                    "node {id} was not ready after it was started on {}",
                    to.name()
                )
            })
    }

    /// A node of `from` goes and a new one that runs `to` takes its place, seeded
    /// from a checkpoint of a node that runs `to` (or, when none does, of one
    /// that runs `from`), as an operator replaces a node that is lost in the middle
    /// of an upgrade or of a rollback. The one that goes is not the leader.
    fn replace_during(&mut self, from: Release, to: Release) -> Result<(), String> {
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(90)))
            .ok_or("no leader within 90 s")?
            .id;
        let out = self
            .members
            .iter()
            .copied()
            .find(|&id| id != leader && self.cluster.release_of(id) == from)
            .ok_or_else(|| format!("no node of {} to replace", from.name()))?;
        // A node of the release the new one runs, if there is one; going back,
        // there is none, and the checkpoint is one that `from` wrote and `to` reads.
        let donor = self
            .members
            .iter()
            .copied()
            .filter(|&id| id != out)
            .find(|&id| self.cluster.release_of(id) == to)
            .or_else(|| self.members.iter().copied().find(|&id| id != out))
            .ok_or("no node to take a checkpoint from")?;
        let replaced = self.done.replaced;
        self.say(&format!(
            "node {out} ({}) is replaced by a node of {}, seeded from node {donor}",
            from.name(),
            to.name()
        ));
        self.replace_chosen(to, Some(out), Some(donor));
        expect(self.done.replaced == replaced + 1, || {
            format!("node {out} was not replaced by a node of {}", to.name())
        })?;
        self.caught_up(*self.members.last().expect("a member"))
    }

    /// The finalize, asked of the leader, which is killed while it is made: the
    /// group elects another, the finalize is asked again (it is refused while the
    /// old leader is down, naming it, unless the entry was committed already),
    /// and the old leader is started again, to learn from its log and its peers
    /// that the group is finalized. The answer that finalizes.
    fn finalize_through_a_lost_leader(&mut self) -> Result<Value, String> {
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(90)))
            .ok_or("no leader within 90 s")?
            .id;
        // From none to a little longer than a finalize takes to be answered, so
        // that the process is lost before the entry is written, after it is in
        // the log of the leader, and after it is committed.
        let delay = Duration::from_millis(self.rng.between(0, 60));
        let history = &self.shared.history;
        let cluster = &self.cluster;
        let (first, killed) = std::thread::scope(|scope| {
            let asking = scope.spawn(|| {
                cluster.request(
                    leader,
                    "POST",
                    "/v1/admin/finalize",
                    &[],
                    Duration::from_secs(40),
                )
            });
            std::thread::sleep(delay);
            let killed = cluster.kill_fast(leader);
            (asking.join().ok().flatten(), killed)
        });
        killed?;
        history.node(leader, "kill");
        // Docker is told by the process that it ended, a moment later.
        self.cluster.bury(&[leader])?;
        let first = first.map(|a| (a.status, String::from_utf8_lossy(&a.body).into_owned()));
        self.say(&format!(
            "finalize asked of leader {leader}, which was killed {} ms after: {}",
            delay.as_millis(),
            first.map_or("no answer".to_owned(), |(status, body)| format!(
                "{status} {body}"
            ))
        ));
        // Another leads. Asked of it while the old leader is down, a finalize is
        // refused and names that node, or the group is finalized already.
        let limit = self.patience(Duration::from_secs(90));
        let mut asked = None;
        let started = std::time::Instant::now();
        while started.elapsed() < limit {
            let (status, body) = self.finalize_once()?;
            if status == 200 || status == 409 {
                asked = Some((status, body));
                break;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        let (status, body) =
            asked.ok_or("no leader answered a finalize while the old one was down")?;
        let names_it = status == 409
            && text(&body, "reason") == "not_all_current"
            && body["nodes"].as_array().is_some_and(|n| {
                n.len() == 1 && n[0]["node"].as_u64() == Some(leader) && n[0]["release"].is_null()
            });
        let done_already = status == 200 && body["changed"] == false;
        self.found(kinds::RULE, names_it || done_already, || {
            format!(
                "a finalize asked while node {leader} was down was answered {status} {body}: it names that node, or says the group is finalized already"
            )
        })?;
        self.restart(leader, Release::Next)?;
        self.caught_up(leader)?;
        let limit = self.patience(Duration::from_secs(90));
        let started = std::time::Instant::now();
        let answer = loop {
            let (status, body) = self.finalize_once()?;
            if status == 200 {
                break body;
            }
            if started.elapsed() > limit {
                return Err(format!(
                    "the finalize was not made after the leader came back: {status} {body}"
                ));
            }
            std::thread::sleep(Duration::from_millis(500));
        };
        Ok(answer)
    }

    /// The upgrade.
    #[allow(
        clippy::too_many_lines,
        reason = "a run is its steps in order, each checked as it is done"
    )]
    fn rolling_upgrade(&mut self) -> Result<(), String> {
        self.before_upgrade()?;
        let began = self.shared.history.now();
        self.say("upgrade: the nodes run the release before");
        // One follower is upgraded; then a node of the release before is lost
        // and its place taken by a node of this release, seeded from the one
        // that was upgraded: this release reads what the release before wrote
        // and takes up the log of a leader that is of the release before.
        self.roll(Release::Next, 1, |_, _| Ok(()))?;
        self.replace_during(Release::Previous, Release::Next)?;
        // The rest. One node is left on the release before: the leader is on
        // this one by then, and a finalize is refused, naming the node.
        self.roll(Release::Next, usize::MAX, |s, behind| {
            if behind.len() == 1 {
                s.expect_finalize_refused(behind)?;
            }
            Ok(())
        })?;
        self.say("upgrade: every node runs this release; the group is not finalized");

        // This release over what the release before wrote: it started, and
        // took the log, the checkpoints and the stores. Until the finalize it
        // writes what the release before reads.
        for &id in &self.members {
            self.expect_level(id, false)?;
            self.found(
                kinds::EARLY_FORMAT,
                self.wal_formats(id)?.iter().all(|(_, f)| *f == 1),
                || format!("node {id} wrote a segment that is not of format 1 before the finalize"),
            )?;
        }
        self.checkpoint_now(self.members[0])?;
        let (format, level) = self.checkpoint_of(self.members[0])?;
        self.found(kinds::EARLY_FORMAT, format == 2 && level.is_none(), || {
            format!(
                "a checkpoint made before the finalize is of format {format}, level {level:?}: format 2, the release before's, was wanted"
            )
        })?;
        self.expect_hellos(self.members[0], false)?;

        // The finalize: asked of the leader, which asks the others, and is lost
        // while it does.
        let finalized_at = self.shared.history.now();
        let answer = self.finalize_through_a_lost_leader()?;
        self.found(
            kinds::RULE,
            answer["release"].as_u64() == Some(u64::from(RELEASE))
                && (answer["changed"] == false || answer["index"].as_u64().is_some()),
            || format!("the finalize answered {answer}"),
        )?;
        self.say(&format!("finalized: {answer}"));
        self.wait_level(true)?;
        self.shared.history.fault(
            "finalize",
            finalized_at,
            self.shared.history.now(),
            &self.members,
            &format!("finalize at {answer}"),
        );
        // Asked again, it changes nothing.
        let again = self.admin(
            "POST",
            "/v1/admin/finalize",
            &[],
            self.patience(Duration::from_secs(60)),
        )?;
        self.found(
            kinds::RULE,
            again["changed"] == false && again["index"].is_null(),
            || format!("a second finalize answered {again}"),
        )?;

        // A node that loses its process at once, before it has made a
        // checkpoint of the finalized group (it may have, if the group's
        // entries came to the number a checkpoint is made at: it is said), is
        // started again and says it is finalized: its level is read from the
        // log it keeps and from its peers, not from a checkpoint.
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(60)))
            .ok_or("no leader within 60 s")?;
        let victim = self
            .members
            .iter()
            .copied()
            .find(|&id| id != leader.id)
            .ok_or("no follower")?;
        let (format, _) = self.checkpoint_of(victim)?;
        self.cluster.kill(victim)?;
        self.shared.history.node(victim, "kill");
        self.restart(victim, Release::Next)?;
        self.say(&format!(
            "node {victim} was killed after the finalize with a checkpoint of format {format} as its newest, and started again"
        ));
        self.wait_level(true)?;
        self.caught_up(victim)?;

        let old: Vec<(u64, Vec<(u64, u16)>)> = self
            .members
            .iter()
            .map(|&id| Ok((id, self.wal_formats(id)?)))
            .collect::<Result<_, String>>()?;
        for &id in &self.members.clone() {
            self.expect_level(id, true)?;
            self.expect_hellos(id, true)?;
        }
        // From the finalize on the nodes write this release's formats: the
        // segments they make, and the checkpoints.
        self.wait_new_segments(&old)?;
        // A checkpoint that is asked for begins when the node's write buffer is
        // cheap to flush, which under a steady stream of writes can be half a
        // minute: the three are asked for at once.
        let ids = self.members.clone();
        let this = &*self;
        let asked: Vec<Result<(), String>> = std::thread::scope(|scope| {
            let tasks: Vec<_> = ids
                .iter()
                .map(|&id| scope.spawn(move || this.checkpoint_now(id)))
                .collect();
            tasks
                .into_iter()
                .map(|t| {
                    t.join()
                        .unwrap_or_else(|_| Err("a checkpoint request panicked".into()))
                })
                .collect()
        });
        for answer in asked {
            answer?;
        }
        for &id in &ids {
            let (format, level) = self.checkpoint_of(id)?;
            self.found(kinds::LEVEL, format == 3 && level == Some(RELEASE), || {
                format!(
                    "node {id}'s checkpoint after the finalize is of format {format}, level {level:?}: format 3 at level {RELEASE} was wanted"
                )
            })?;
        }
        self.say("finalized: segments of format 2 and checkpoints of format 3 on every node");

        // A node that is stopped and run again keeps its level (it reads it
        // from its checkpoint and its log), before it has heard from anyone.
        let leader = self
            .wait_leader(self.patience(Duration::from_secs(60)))
            .ok_or("no leader within 60 s")?;
        let followers: Vec<u64> = self
            .members
            .iter()
            .copied()
            .filter(|&id| id != leader.id)
            .collect();
        let (again, refused) = (followers[0], followers[1]);
        self.swap(again, Release::Next)?;
        self.expect_level(again, true)?;
        self.caught_up(again)?;
        // The release before, run over a finalized node's files, ends at once
        // and says why, and leaves them as they were.
        self.shared.history.node(refused, "stop");
        let code = self
            .cluster
            .stop(refused, self.patience(Duration::from_secs(120)))?;
        expect(code == 0, || {
            format!("node {refused} ended with exit code {code} when it was asked to stop")
        })?;
        let files = self.fingerprint(refused)?;
        let (code, logs) = self.cluster.install_refused(
            refused,
            Release::Previous,
            self.patience(Duration::from_secs(60)),
        )?;
        self.found(
            kinds::RULE,
            code != 0 && logs.contains("format") && logs.contains("not read"),
            || {
                format!(
                    "the release before, run over finalized files, ended with code {code} and logged: {logs}"
                )
            },
        )?;
        self.found(kinds::RULE, self.fingerprint(refused)? == files, || {
            format!("the release before changed the files of node {refused} before it refused them")
        })?;
        self.say(&format!(
            "the release before refused the files of a finalized node: exit {code}"
        ));
        self.restart(refused, Release::Next)?;
        self.caught_up(refused)?;
        self.expect_level(refused, true)?;
        // Some time to write before the run ends, on the new formats.
        std::thread::sleep(self.patience(Duration::from_secs(8)));
        self.shared.history.fault(
            "upgrade-run",
            began,
            self.shared.history.now(),
            &self.members,
            "a rolling upgrade and a finalize",
        );
        Ok(())
    }

    /// The rollback: upgraded, and put back, with no finalize between.
    fn rollback(&mut self) -> Result<(), String> {
        self.before_upgrade()?;
        let began = self.shared.history.now();
        self.roll(Release::Next, usize::MAX, |_, _| Ok(()))?;
        self.say("rollback: every node runs this release; the group is not finalized");
        // Some writes on this release alone, and a checkpoint of its own: all
        // of it in the formats of the release before.
        std::thread::sleep(self.patience(Duration::from_secs(10)));
        for &id in &self.members {
            self.expect_level(id, false)?;
            self.found(
                kinds::EARLY_FORMAT,
                self.wal_formats(id)?.iter().all(|(_, f)| *f == 1),
                || format!("node {id} wrote a segment that is not of format 1 before the finalize"),
            )?;
        }
        // A checkpoint of this release's own, still of the release before's
        // format (asked for on one node: it begins when the node's write buffer
        // is cheap to flush, which under a steady stream of writes can be half
        // a minute).
        let id = self.members[0];
        self.checkpoint_now(id)?;
        let (format, level) = self.checkpoint_of(id)?;
        self.found(kinds::EARLY_FORMAT, format == 2 && level.is_none(), || {
            format!(
                "node {id}'s checkpoint before the finalize is of format {format}, level {level:?}: format 2 was wanted"
            )
        })?;
        // A node of this release is lost, and the node that takes its place
        // runs the release before: it is seeded from a checkpoint this release
        // wrote, and takes up the log of a leader that is of this release.
        self.replace_during(Release::Next, Release::Previous)?;
        // And back: the release before runs over what this release wrote.
        self.roll(Release::Previous, usize::MAX, |_, _| Ok(()))?;
        self.say("rollback: every node runs the release before again");
        for &id in &self.members {
            let status = self
                .cluster
                .status(id)
                .ok_or_else(|| format!("node {id} does not answer /status"))?;
            self.found(kinds::ROLLBACK, status.get("release").is_none(), || {
                format!(
                    "node {id} says what release it is after it was put back on the release before"
                )
            })?;
        }
        std::thread::sleep(self.patience(Duration::from_secs(8)));
        self.shared.history.fault(
            "rollback-run",
            began,
            self.shared.history.now(),
            &self.members,
            "an upgrade and a rollback before the finalize",
        );
        Ok(())
    }
}

/// How long writes waited, read from the history of a run: the longest time
/// with no write answered, over each node's upgrade or rollback, each
/// hand-off of leadership and the finalize, and over the whole run, for the
/// group and, for a node that was changed, for the writes that were sent to it.
pub fn stalls(history: &Path) -> Vec<String> {
    stalls_in(&std::fs::read_to_string(history).unwrap_or_default())
}

fn stalls_in(history: &str) -> Vec<String> {
    use std::fmt::Write as _;

    let mut answered: Vec<(u64, u64)> = Vec::new();
    let mut faults: Vec<(String, u64, u64, Vec<u64>)> = Vec::new();
    for line in history.lines() {
        let Ok(entry) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        match entry["e"].as_str() {
            Some("write") if entry["outcome"] == "ok" => {
                if let (Some(ret), Some(node)) = (entry["ret"].as_u64(), entry["node"].as_u64()) {
                    answered.push((ret, node));
                }
            }
            Some("fault") => {
                let kind = text(&entry, "kind");
                if let (true, Some(start), Some(end)) = (
                    ["upgrade", "rollback", "transfer", "finalize"].contains(&kind),
                    entry["start"].as_u64(),
                    entry["end"].as_u64(),
                ) {
                    let nodes = entry["nodes"]
                        .as_array()
                        .map(|n| n.iter().filter_map(Value::as_u64).collect())
                        .unwrap_or_default();
                    faults.push((kind.to_owned(), start, end, nodes));
                }
            }
            _ => {}
        }
    }
    answered.sort_unstable();
    // The longest gap between two answers that overlaps `[from, to]`, among
    // the answers of `node` or of all.
    let longest = |from: u64, to: u64, node: Option<u64>| -> Option<(f64, f64)> {
        let times: Vec<u64> = answered
            .iter()
            .filter(|(_, n)| node.is_none_or(|node| node == *n))
            .map(|(t, _)| *t)
            .collect();
        times
            .windows(2)
            .filter(|w| w[1] > from && w[0] < to)
            .map(|w| (w[1] - w[0], w[0]))
            .max()
            .map(|(gap, at)| (gap as f64 / 1e9, at as f64 / 1e9))
    };
    let mut lines = Vec::new();
    for (kind, start, end, nodes) in &faults {
        let Some((group, at)) = longest(*start, *end, None) else {
            continue;
        };
        let what = match kind.as_str() {
            "upgrade" | "rollback" => format!("{kind} of node {}", nodes.first().map_or(0, |n| *n)),
            other => other.to_owned(),
        };
        let mut line = format!(
            "write stall at the {what} ({:.1} s to {:.1} s into the run): none answered for {group:.2} s (from {at:.1} s)",
            *start as f64 / 1e9,
            *end as f64 / 1e9
        );
        if matches!(kind.as_str(), "upgrade" | "rollback")
            && let Some(node) = nodes.first()
            && let Some((through, _)) = longest(*start, *end, Some(*node))
        {
            let _ = write!(line, "; through node {node} itself {through:.2} s");
        }
        lines.push(line);
    }
    if let Some((first, last)) = answered.first().zip(answered.last())
        && let Some((gap, at)) = longest(first.0, last.0, None)
    {
        lines.push(format!(
            "longest time in the whole run with no write answered: {gap:.2} s (from {at:.1} s)"
        ));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stall_is_the_longest_time_between_answers_that_a_fault_overlaps() {
        let write = |ret: u64, node: u64| {
            format!(r#"{{"e":"write","outcome":"ok","ret":{ret},"node":{node}}}"#)
        };
        let fault = |kind: &str, start: u64, end: u64, node: u64| {
            format!(
                r#"{{"e":"fault","kind":"{kind}","start":{start},"end":{end},"nodes":[{node}]}}"#
            )
        };
        let history = [
            // Answers: none from 1.0 s to 1.7 s, steady after it, and, of node 2,
            // only at 0.5 s and at 2.5 s.
            write(100_000_000, 1),
            write(500_000_000, 2),
            write(1_000_000_000, 1),
            write(1_700_000_000, 3),
            write(1_800_000_000, 1),
            write(1_900_000_000, 1),
            write(2_000_000_000, 1),
            write(2_100_000_000, 1),
            write(2_500_000_000, 2),
            write(2_600_000_000, 1),
            fault("upgrade", 900_000_000, 2_400_000_000, 2),
            fault("transfer", 2_000_000_000, 2_100_000_000, 1),
            // A hand-off long after the last answer overlaps no gap.
            fault("transfer", 20_000_000_000, 20_100_000_000, 1),
            r#"{"e":"write","outcome":"indeterminate","ret":9000000000,"node":1}"#.to_owned(),
        ]
        .join("\n");
        let lines = stalls_in(&history);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(
            lines[0].contains("upgrade of node 2")
                && lines[0].contains("none answered for 0.70 s (from 1.0 s)")
                && lines[0].contains("through node 2 itself 2.00 s"),
            "{lines:?}"
        );
        assert!(
            lines[1].contains("the transfer") && lines[1].contains("none answered for 0.10 s"),
            "{lines:?}"
        );
        assert!(
            lines[2].contains("whole run") && lines[2].contains("0.70 s (from 1.0 s)"),
            "{lines:?}"
        );
    }
}
