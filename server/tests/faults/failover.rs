//! Failover rounds (specification, "Phases and gates": the standing test of
//! phase 4): the leader is lost again and again under the clients' writes, and
//! every time another node must lead within the limit.
//!
//! A round loses the leader (SIGKILL, cut off from both others, or its power
//! cut: what it had not synced is lost with it), waits for
//! another node to lead in a later term, lets the clients write to it for a
//! moment, gives the lost node back and waits until the group agrees again.
//! There is no rest between rounds: the next leader is lost while the node of
//! the last round may still be catching up. The history of the clients goes to the
//! checker as in every run, so a write that was answered and is lost is found
//! there; what is held here is the time, that leaders only ever follow in the
//! order of their terms and ids, and that no node forgets a vote.
//!
//! In some rounds the power of all three nodes is cut at one moment. No other
//! node can take over then, so nothing is asked of the time; but it is what
//! finds a node that answers an append or a vote before it is on its disk: a
//! write is safe on the disks of two nodes, or it was never safe.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use crate::cluster::{Cluster, Netem, NodeView};
use crate::power::Cut;
use crate::schedule::Scenario;

/// How a leader is lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum How {
    /// SIGKILL, which keeps what the page cache holds.
    Kill,
    /// Cut off from both others.
    Isolate,
    /// Its power cut.
    PowerCut,
    /// The power of the whole group cut.
    Blackout,
}

impl How {
    /// The one called `name`, as `FAILOVER_HOW` has it.
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "kill" => Some(Self::Kill),
            "isolate" => Some(Self::Isolate),
            "power-cut" => Some(Self::PowerCut),
            "blackout" => Some(Self::Blackout),
            _ => None,
        }
    }

    /// One drawn by weight.
    fn draw(rng: &mut crate::rng::Rng) -> Self {
        match rng.below(100) {
            0..40 => Self::Kill,
            40..80 => Self::Isolate,
            80..95 => Self::PowerCut,
            _ => Self::Blackout,
        }
    }
}

/// One leader lost.
#[derive(Clone, Debug)]
pub struct Lost {
    pub round: u32,
    pub how: How,
    /// The worst netem of the nodes that were left to elect a leader.
    pub netem: &'static str,
    /// Until another node led; `None` when none did.
    pub leader_ms: Option<u64>,
    /// Until a write was answered after that.
    pub write_ms: Option<u64>,
    /// Terms the election took: one, and one more for each that nobody won.
    pub terms: u64,
    /// What the nodes said while there was no leader, each time it changed.
    pub saw: Vec<String>,
}

/// The leaders each term was seen with.
///
/// Leaders are ordered by term and then by node (`leader_id_adv` of openraft),
/// so that a term may have two: a node of a higher id may be voted for after
/// one of a lower id, never the other way round. A node that forgot its vote
/// could vote the other way.
#[derive(Debug, Default)]
pub struct Terms(BTreeMap<u64, BTreeSet<u64>>);

impl Terms {
    /// Take in what the nodes say at one moment; the leaders that no vote could
    /// have made.
    pub fn see(&mut self, views: &[NodeView]) -> Vec<String> {
        let mut leaders: Vec<_> = views.iter().filter(|v| v.state == "leader").collect();
        leaders.sort_by_key(|v| (v.term, v.id));
        let mut wrong = Vec::new();
        for v in leaders {
            let seen = self.0.entry(v.term).or_default();
            if let Some(&last) = seen.last()
                && last > v.id
                && !seen.contains(&v.id)
            {
                wrong.push(format!(
                    "node {} began to lead term {} after node {last} had",
                    v.id, v.term
                ));
            }
            seen.insert(v.id);
        }
        wrong
    }
}

/// How bad a netem is, for the report.
fn grade(netem: Netem) -> (u8, &'static str) {
    match netem.delay_ms {
        0 => (0, "none"),
        1..=10 => (1, "5 ms"),
        11..=50 => (2, "40 ms, 1%"),
        _ => (3, "100 ms, 5%"),
    }
}

/// How often the nodes are asked who leads.
const LOOK: Duration = Duration::from_millis(25);

/// A takeover that is slower than this has what the nodes said logged.
const SLOW_MS: u64 = 4_000;

/// What was seen of the nodes while a leader was lost.
struct Watched {
    /// The new leader, and when it was seen.
    new: Option<(Instant, NodeView)>,
    /// What the nodes said each time it changed, asked and answered when.
    saw: Vec<(Instant, Instant, String)>,
    /// Leaders that no vote could have made.
    wrong: Vec<String>,
}

/// Ask the nodes `ids` who leads until one does that comes after `old`, a
/// leader's term and id, or the time `until` has passed, once it is set.
fn watch(
    cluster: &Cluster,
    ids: &[u64],
    old: (u64, u64),
    until: &OnceLock<Instant>,
    terms: &mut Terms,
) -> Watched {
    let mut watched = Watched {
        new: None,
        saw: Vec::new(),
        wrong: Vec::new(),
    };
    loop {
        let from = Instant::now();
        let views = cluster.views(ids);
        let to = Instant::now();
        let said: Vec<String> = views
            .iter()
            .map(|v| {
                format!(
                    "node {} {} in term {}, committed {}",
                    v.id, v.state, v.term, v.committed
                )
            })
            .collect();
        let said = said.join("; ");
        if watched.saw.last().is_none_or(|(_, _, last)| *last != said) {
            watched.saw.push((from, to, said));
        }
        watched.wrong.extend(terms.see(&views));
        watched.new = views
            .into_iter()
            .find(|v| v.state == "leader" && (v.term, v.id) > old)
            .map(|v| (to, v));
        if watched.new.is_some() || until.get().is_some_and(|until| to > *until) {
            return watched;
        }
        std::thread::sleep(LOOK);
    }
}

impl Scenario<'_> {
    /// Lose the leader `rounds` times: as it is drawn, or always as `only`
    /// says, when what was not synced is lost to the last byte.
    pub fn failover_rounds(&mut self, rounds: u32, only: Option<How>) -> Vec<Lost> {
        let mut lost = Vec::new();
        let mut terms = Terms::default();
        if self.cluster.disk_lies()
            && let Err(e) = self.keep_membership()
        {
            self.shared.history.problem(&e);
            return lost;
        }
        for round in 1..=rounds {
            let how = only.unwrap_or_else(|| How::draw(&mut self.rng));
            let cut = only.map_or_else(|| Cut::pick(&mut self.rng), |_| Cut::Drop);
            let Some(one) = self.lose_leader(round, how, cut, &mut terms) else {
                break;
            };
            self.log(&format!(
                "round {round}/{rounds}: {how:?}, netem {}: a leader after {:?} ms ({} terms), a write after {:?} ms",
                one.netem, one.leader_ms, one.terms, one.write_ms
            ));
            if one.leader_ms.is_none_or(|ms| ms > SLOW_MS) {
                self.log(&format!(
                    "round {round} was slow; the nodes said:\n  {}",
                    one.saw.join("\n  ")
                ));
            }
            let led = one.leader_ms.is_some();
            lost.push(one);
            self.restore();
            let limit = self.patience(Duration::from_secs(90));
            if !led || !self.settle(limit) {
                self.shared.history.problem(&format!(
                    "the group had not settled after round {round}: nothing moved for {:.0} s",
                    limit.as_secs_f64()
                ));
                break;
            }
        }
        lost
    }

    /// Have every node make a checkpoint, once clients have written. A disk that lies
    /// about the log may lose all of it, down to the first entry, which says who
    /// the members are: nodes that all lost that one never elect anybody, and
    /// there is no service left to find anything out about. A checkpoint
    /// says it too, and is not lied about.
    fn keep_membership(&mut self) -> Result<(), String> {
        let limit = self.patience(Duration::from_secs(60));
        let ids = self.members.clone();
        self.cluster
            .wait(limit, |c| {
                let views = c.views(&ids);
                (views.len() == ids.len() && views.iter().all(|v| v.applied >= 20)).then_some(())
            })
            .ok_or("the nodes had not applied 20 entries to checkpoint")?;
        for id in ids {
            let answer = self
                .cluster
                .request(id, "POST", "/v1/admin/checkpoint", &[], limit)
                .ok_or_else(|| format!("node {id} did not answer for its checkpoint"))?;
            if answer.status != 200 {
                return Err(format!(
                    "node {id} made no checkpoint: {} {}",
                    answer.status,
                    String::from_utf8_lossy(&answer.body)
                ));
            }
        }
        Ok(())
    }

    /// A netem for each node, drawn for the round, and how bad each is.
    fn draw_netem(&mut self, ids: &[u64]) -> BTreeMap<u64, (u8, &'static str)> {
        let mut drawn = BTreeMap::new();
        for &id in ids {
            let netem = self.weather.netem(&mut self.rng);
            if let Err(e) = self.cluster.set_netem(id, netem) {
                self.log(&format!("netem on node {id}: {e}"));
            }
            drawn.insert(id, grade(netem));
        }
        drawn
    }

    /// Lose `gone`, the leader, and with a blackout the others too, which are
    /// started again at once. When it was lost, in the history's time and on
    /// the clock.
    fn strike(
        &mut self,
        how: How,
        gone: u64,
        cut: Cut,
        told: &[NodeView],
    ) -> Result<(u64, Instant), String> {
        let ids = self.members.clone();
        if how == How::Isolate {
            let at = self.cluster.isolate_at_once(gone, &ids)?;
            let ago = u64::try_from(at.elapsed().as_nanos()).unwrap_or(u64::MAX);
            return Ok((self.shared.history.now().saturating_sub(ago), at));
        }
        let dead = if how == How::Blackout {
            ids
        } else {
            vec![gone]
        };
        let at = (self.shared.history.now(), Instant::now());
        self.cluster.strike(&dead, how != How::Kill)?;
        for &id in &dead {
            self.shared.history.node(id, "kill");
        }
        if how == How::Blackout {
            self.bury(how, &dead, cut, told)?;
            self.restore();
        }
        Ok(at)
    }

    /// Make nodes that were struck ready to start again: docker knows that they
    /// are dead, and one whose power was cut has lost what it had not synced.
    /// What it had answered it must still have: its vote is looked at here, its
    /// log by the checker.
    fn bury(&mut self, how: How, dead: &[u64], cut: Cut, told: &[NodeView]) -> Result<(), String> {
        self.cluster.bury(dead)?;
        if how == How::Kill {
            return Ok(());
        }
        let lost = self.cluster.lose_unsynced(dead, cut, &mut self.rng)?;
        self.done.bytes_lost += lost.iter().map(|l| l.bytes_lost).sum::<u64>();
        for v in told.iter().filter(|v| dead.contains(&v.id)) {
            let kept = self.cluster.vote(v.id);
            let before = (v.term, v.leader.unwrap_or(0));
            if kept.is_none_or(|kept| kept < before) {
                self.shared.history.finding(
                    "forgotten-vote",
                    &format!(
                        "node {} had voted for (term, node) {before:?} and has {kept:?} after its power was cut",
                        v.id
                    ),
                );
            }
        }
        Ok(())
    }

    /// One round, up to the moment the lost node is given back; `None` when
    /// there was no leader to lose.
    fn lose_leader(&mut self, round: u32, how: How, cut: Cut, terms: &mut Terms) -> Option<Lost> {
        let ids = self.members.clone();
        // What each node said before the netem was set, so well before the cut:
        // a vote it had told of by then is one it had answered.
        let told = self.cluster.views(&ids);
        let worst = self.draw_netem(&ids);
        let Some(leader) = self.wait_leader(self.patience(Duration::from_secs(60))) else {
            self.shared.history.problem("no leader to lose within 60 s");
            return None;
        };
        let gone = leader.id;
        let others: Vec<u64> = ids.iter().copied().filter(|&id| id != gone).collect();
        let asked = if how == How::Blackout { &ids } else { &others };
        let limit = self.patience(self.takeover_limit);
        // The nodes are watched from before the leader is lost, so that nothing
        // that takes its time here (docker) is taken for the group's.
        let cluster = self.cluster;
        let until = OnceLock::new();
        let (struck, watched) = std::thread::scope(|scope| {
            let watcher = scope.spawn(|| watch(cluster, asked, (leader.term, gone), &until, terms));
            let struck = self.strike(how, gone, cut, &told);
            let _ = until.set(match &struck {
                Ok((_, began)) => *began + limit,
                Err(_) => Instant::now(),
            });
            (struck, watcher.join().expect("the watcher ends"))
        });
        let history = &self.shared.history;
        for wrong in &watched.wrong {
            history.finding("leader-order", wrong);
        }
        let (start, began) = match struck {
            Ok(at) => at,
            Err(e) => {
                history.problem(&format!("{how:?} of node {gone}: {e}"));
                return None;
            }
        };
        let since = |at: Instant| at.saturating_duration_since(began).as_millis() as u64;
        let leader_ms = watched.new.as_ref().map(|(at, _)| since(*at));
        let new = watched.new.map(|(_, view)| view);
        let saw = watched
            .saw
            .into_iter()
            .map(|(from, to, said)| format!("{} to {} ms: {said}", since(from), since(to)))
            .collect();
        let mut write_ms = None;
        if new.is_some() {
            let answered = self.shared.counters.answered.load(SeqCst);
            write_ms = self
                .cluster
                .poll(self.patience(Duration::from_secs(20)), LOOK, |_| {
                    (self.shared.counters.answered.load(SeqCst) > answered).then_some(())
                })
                .map(|()| began.elapsed().as_millis() as u64);
            std::thread::sleep(Duration::from_millis(self.rng.between(200, 1_000)));
        } else {
            history.problem(&format!(
                "round {round}: no other node led within {:.0} s of losing node {gone}",
                self.patience(self.takeover_limit).as_secs_f64()
            ));
        }
        let detail = format!("{how:?}, round {round}: a leader after {leader_ms:?} ms");
        let end = history.now();
        if how == How::Isolate {
            if let Err(e) = self.cluster.heal() {
                history.problem(&format!("healing: {e}"));
            }
            history.fault("isolate", start, end, &[gone], &detail);
        } else {
            let dead = if how == How::Blackout {
                &ids[..]
            } else {
                &[gone]
            };
            history.fault("kill", start, end, dead, &detail);
        }
        if matches!(how, How::Kill | How::PowerCut)
            && let Err(e) = self.bury(how, &[gone], cut, &told)
        {
            self.shared
                .history
                .problem(&format!("{how:?} of node {gone}: {e}"));
            return None;
        }
        Some(Lost {
            round,
            how,
            netem: others
                .iter()
                .map(|id| worst[id])
                .max()
                .map_or("none", |(_, name)| name),
            leader_ms,
            write_ms,
            terms: new.map_or(0, |v| v.term - leader.term),
            saw,
        })
    }
}

/// The least, the median, the 90th and 99th percentiles and the most of some
/// times, as one line.
fn spread(mut ms: Vec<u64>) -> String {
    ms.sort_unstable();
    let Some(last) = ms.len().checked_sub(1) else {
        return "none".to_owned();
    };
    let at = |q: usize| ms[(last * q).div_ceil(100)];
    format!(
        "{} rounds, min {}, median {}, p90 {}, p99 {}, max {} ms",
        ms.len(),
        ms[0],
        at(50),
        at(90),
        at(99),
        ms[last]
    )
}

/// What the rounds took, in all and by how the leader was lost, the netem and
/// the terms.
pub fn report(lost: &[Lost]) -> String {
    let mut lines = vec![
        format!(
            "a leader: {}",
            spread(
                lost.iter()
                    .filter(|l| l.how != How::Blackout)
                    .filter_map(|l| l.leader_ms)
                    .collect()
            )
        ),
        format!(
            "a write:  {}",
            spread(lost.iter().filter_map(|l| l.write_ms).collect())
        ),
    ];
    let mut by: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for l in lost {
        if let Some(ms) = l.leader_ms {
            by.entry(format!("{:?}", l.how)).or_default().push(ms);
            if l.how != How::Blackout {
                by.entry(format!("netem {}", l.netem)).or_default().push(ms);
                by.entry(format!("{} terms", l.terms)).or_default().push(ms);
            }
        }
    }
    lines.extend(
        by.into_iter()
            .map(|(k, ms)| format!("  {k}: {}", spread(ms))),
    );
    lines.join("\n")
}

/// The rounds in which no other node led within `limit`, of those that left
/// another node to lead.
pub fn late(lost: &[Lost], limit: Duration) -> Vec<&Lost> {
    lost.iter()
        .filter(|l| l.how != How::Blackout)
        .filter(|l| {
            l.leader_ms
                .is_none_or(|ms| Duration::from_millis(ms) > limit)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(id: u64, state: &str, term: u64) -> NodeView {
        NodeView {
            id,
            state: state.into(),
            leader: None,
            term,
            applied: 0,
            committed: 0,
            voters: vec![1, 2, 3],
        }
    }

    #[test]
    fn leaders_follow_in_the_order_of_terms_and_ids() {
        const NONE: [&str; 0] = [];
        let mut terms = Terms::default();
        // One leader, said twice; then a node of a higher id in the same term,
        // with the first still saying that it leads.
        assert_eq!(terms.see(&[view(1, "leader", 5)]), NONE);
        assert_eq!(terms.see(&[view(1, "leader", 5)]), NONE);
        let both = [view(3, "leader", 5), view(1, "leader", 5)];
        assert_eq!(terms.see(&both), NONE);
        // A follower is no leader, and an earlier term does not count.
        assert_eq!(terms.see(&[view(2, "follower", 5)]), NONE);
        assert_eq!(terms.see(&[view(2, "leader", 6)]), NONE);
        // Node 2 cannot be voted for in term 5 any more: node 3 was.
        let wrong = terms.see(&[view(2, "leader", 5)]);
        assert_eq!(
            wrong,
            ["node 2 began to lead term 5 after node 3 had"],
            "{terms:?}"
        );
    }

    fn lost(how: How, leader_ms: Option<u64>) -> Lost {
        Lost {
            round: 1,
            how,
            netem: "none",
            leader_ms,
            write_ms: leader_ms,
            terms: 1,
            saw: Vec::new(),
        }
    }

    #[test]
    fn a_round_is_late_without_a_leader_or_past_the_limit() {
        let rounds = [
            lost(How::Kill, Some(5_000)),
            lost(How::Kill, Some(5_001)),
            lost(How::Isolate, None),
            // No other node can lead when all of them are down.
            lost(How::Blackout, Some(9_000)),
        ];
        let late = late(&rounds, Duration::from_secs(5));
        let ms: Vec<_> = late.iter().map(|l| l.leader_ms).collect();
        assert_eq!(ms, [Some(5_001), None]);
    }

    #[test]
    fn a_spread_is_of_the_times_themselves() {
        assert_eq!(spread(Vec::new()), "none");
        assert_eq!(
            spread(vec![7]),
            "1 rounds, min 7, median 7, p90 7, p99 7, max 7 ms"
        );
        assert_eq!(
            spread((1..=101).rev().collect()),
            "101 rounds, min 1, median 51, p90 91, p99 100, max 101 ms"
        );
    }
}
