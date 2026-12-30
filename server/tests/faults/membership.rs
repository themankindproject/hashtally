//! A node replaced while the network misbehaves: the ticket 24 machinery
//! (seed, learner, promote, remove) under netem, with a node dead and the
//! learner cut off while it catches up.
//!
//! One of the three is killed (it is the leader a third of the time) and its
//! volume is thrown away. The newest checkpoint of another node is copied out
//! of its container and into the volume of a new node, which is seeded from it
//! (`hashtally-server seed`), started as a learner and added by the leader. While
//! it catches up it is cut off from the group for a few seconds. When it has
//! caught up it is promoted and the dead node is removed. The clients use the new
//! node as soon as it has been added. Every request of the changes is sent again
//! as the API says (each is idempotent), to whichever node the answers point to.

use std::time::{Duration, Instant};

use serde_json::Value;

use crate::cluster::Release;
use crate::schedule::{Scenario, addr_body, text};

impl Scenario<'_> {
    /// Send an admin request to the group until a leader answers 200, following
    /// the leader the answers name; the answer's body.
    pub(crate) fn admin(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
        limit: Duration,
    ) -> Result<Value, String> {
        let started = Instant::now();
        let mut hint: Option<u64> = None;
        let mut last = String::from("no answer");
        while started.elapsed() < limit {
            let mut order: Vec<u64> = hint.into_iter().collect();
            order.extend(self.members.iter().copied().filter(|id| Some(*id) != hint));
            for id in order {
                if !self.cluster.up(id) {
                    continue;
                }
                let Some(answer) =
                    self.cluster
                        .request(id, method, path, body, Duration::from_secs(35))
                else {
                    last = format!("node {id} did not answer");
                    continue;
                };
                let json: Value = serde_json::from_slice(&answer.body).unwrap_or(Value::Null);
                last = format!(
                    "node {id}: {} {}",
                    answer.status,
                    String::from_utf8_lossy(&answer.body)
                );
                match answer.status {
                    200 => return Ok(json),
                    421 => {
                        hint = json["leader"].as_u64();
                    }
                    // Not caught up, a change in progress, no leader, not committed
                    // yet: wait and send it again.
                    409 | 503 | 504 => {
                        if matches!(
                            text(&json, "reason"),
                            "last_voter" | "address_taken" | "joint" | "no_group"
                        ) {
                            return Err(last);
                        }
                        break;
                    }
                    _ => return Err(last),
                }
            }
            std::thread::sleep(Duration::from_millis(400));
        }
        Err(format!(
            "{method} {path} not done in {:.0} s; last: {last}",
            limit.as_secs_f64()
        ))
    }

    /// The newest checkpoint of a node, copied out to `to`.
    pub(crate) fn newest_pin(&self, donor: u64, to: &std::path::Path) -> Result<(), String> {
        let started = Instant::now();
        loop {
            let pin = self
                .cluster
                .exec(
                    donor,
                    "ls /data/store/pins 2>/dev/null | sort -t- -k1,1n | tail -1",
                )
                .unwrap_or_default();
            if !pin.is_empty() {
                let _ = std::fs::remove_dir_all(to);
                match self
                    .cluster
                    .copy_out(donor, &format!("/data/store/pins/{pin}"), to)
                {
                    Ok(()) => return Ok(()),
                    // A newer checkpoint replaced it while it was copied.
                    Err(e) if started.elapsed() > self.patience(Duration::from_secs(120)) => {
                        return Err(e);
                    }
                    Err(_) => {}
                }
            } else if started.elapsed() > self.patience(Duration::from_secs(180)) {
                return Err(format!("node {donor} has no checkpoint"));
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// Replace one node of the group by a new one.
    pub fn replace_node(&mut self) {
        self.replace_node_on(Release::Next);
    }

    /// Replace one node of the group by a new one that runs `release`, seeded
    /// from a checkpoint of whichever build the donor runs.
    pub fn replace_node_on(&mut self, release: Release) {
        self.replace_chosen(release, None, None);
    }

    /// The same, for the node that goes and the node whose checkpoint the new
    /// one is seeded from, when they are named: drawn from the seed otherwise.
    pub fn replace_chosen(&mut self, release: Release, out: Option<u64>, donor: Option<u64>) {
        let history = &self.shared.history;
        let started = history.now();
        let Some(leader) = self.wait_leader_for_membership() else {
            history.problem("no leader to replace a node under within 60 s");
            return;
        };
        let up = self.members.clone();
        let victim = out.unwrap_or_else(|| {
            if self.rng.chance(34) {
                leader.id
            } else {
                let others: Vec<u64> = up.iter().copied().filter(|&id| id != leader.id).collect();
                *self.rng.pick(&others)
            }
        });
        let donor = donor.unwrap_or_else(|| {
            *self.rng.pick(
                &up.iter()
                    .copied()
                    .filter(|&id| id != victim)
                    .collect::<Vec<_>>(),
            )
        });
        let new = self.cluster.ids().into_iter().max().unwrap_or(0) + 1;
        eprintln!(
            "replacing node {victim} (leader: {}) by node {new}, seeded from node {donor}",
            victim == leader.id
        );
        let netem = self.netem_round();
        eprintln!("  netem {netem}");

        match self.replace(victim, donor, new, release) {
            Ok(detail) => {
                self.done.replaced += 1;
                history.fault("replace", started, history.now(), &[victim, new], &detail);
                eprintln!("  replaced: {detail}");
            }
            Err(e) => {
                history.problem(&format!("replacing node {victim} by {new}: {e}"));
                // Leave the group as it is for the rest of the run.
            }
        }
    }

    fn wait_leader_for_membership(&self) -> Option<crate::cluster::NodeView> {
        let ids = self.members.clone();
        self.cluster
            .wait(self.patience(Duration::from_secs(60)), |c| {
                let views = c.views(&ids);
                let leader = views
                    .iter()
                    .filter(|v| v.state == "leader")
                    .max_by_key(|v| v.term)?;
                (views.iter().filter(|v| v.leader == Some(leader.id)).count() * 2 > ids.len())
                    .then(|| leader.clone())
            })
    }

    fn replace(
        &mut self,
        victim: u64,
        donor: u64,
        new: u64,
        release: Release,
    ) -> Result<String, String> {
        let history = &self.shared.history;
        let began = Instant::now();
        // The node is lost, and its disk with it.
        self.cluster.kill(victim)?;
        history.node(victim, "kill");
        // A checkpoint of another node, in the new node's volume.
        let dir = self.cluster.plan.dir.join(format!("seed-{new}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let pin = dir.join("pin");
        self.newest_pin(donor, &pin)?;
        let script = format!(
            "cp -r /incoming /data/incoming && hashtally-server seed --checkpoint /data/incoming \
             --store /data/store --wal /data/wal --node-id {new}"
        );
        let mount = format!("{}:/incoming:ro", pin.display());
        let image = self.cluster.image_of(release).to_owned();
        let seeded = self.cluster.volume_job(
            new,
            release,
            &["-v", &mount, "--entrypoint", "sh", &image, "-c", &script],
        )?;
        let seed_ms = began.elapsed().as_millis();
        // It starts as a learner with no leader and no peers to name.
        history.node(new, "start");
        self.cluster.run_container(new, false, true)?;
        self.cluster
            .wait(self.patience(Duration::from_secs(60)), |c| {
                c.get(new, "/readyz")
                    .filter(|a| a.status == 200)
                    .map(|_| ())
            })
            .ok_or("the new node was not ready in time after it was started")?;
        let long = self.patience(Duration::from_secs(150));
        let added = self.admin(
            "PUT",
            &format!("/v1/admin/members/{new}"),
            &addr_body(&self.cluster.peer_addr(new)),
            long,
        )?;
        let joined = Instant::now();
        // The clients may use it from here: it answers searches from what it
        // has applied, and forwards writes.
        self.publish_nodes(Some(new), Some(victim));
        // Cut it off while it catches up.
        let others: Vec<u64> = self
            .members
            .iter()
            .copied()
            .filter(|&id| id != victim)
            .collect();
        let isolated = self
            .cluster
            .isolate(new, &[others.clone(), vec![new]].concat())
            .is_ok();
        // The time of the cut is taken when the last rule is in: a write that
        // began before it was made when the node could still be reached.
        let cut_at = history.now();
        std::thread::sleep(Duration::from_secs(4));
        let cut_end = history.now();
        if isolated {
            let _ = self.cluster.heal();
            history.fault(
                "isolate",
                cut_at,
                cut_end,
                &[new],
                "the learner, while it caught up",
            );
        }
        let promoted = self.admin(
            "POST",
            &format!("/v1/admin/members/{new}/promote"),
            &[],
            long,
        )?;
        let caught_up_ms = joined.elapsed().as_millis();
        let removed = self.admin("DELETE", &format!("/v1/admin/members/{victim}"), &[], long)?;
        history.node(victim, "remove");
        self.members.retain(|&id| id != victim);
        self.members.push(new);
        self.publish_nodes(None, Some(victim));
        self.cluster.remove(victim);
        Ok(format!(
            "node {victim} out, node {new} in (seed {seed_ms} ms, caught up and promoted {caught_up_ms} ms, {:.1} s in all; \
             seeded {}; added changed={}, promoted changed={}, removed changed={})",
            began.elapsed().as_secs_f64(),
            seeded.lines().last().unwrap_or(""),
            added["changed"],
            promoted["changed"],
            removed["changed"],
        ))
    }

    /// Tell the clients which nodes there are.
    pub(crate) fn publish_nodes(&self, add: Option<u64>, remove: Option<u64>) {
        let mut ids = self.members.clone();
        if let Some(add) = add {
            ids.push(add);
        }
        ids.retain(|id| Some(*id) != remove);
        ids.sort_unstable();
        ids.dedup();
        self.shared.nodes.set(
            ids.into_iter()
                .map(|id| (id, self.cluster.client_addr(id)))
                .collect(),
        );
    }
}
