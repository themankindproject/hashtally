//! What is done to the group, in rounds: a fault is made, held for a while,
//! lifted, and the group is given time to settle. The schedule is drawn from the
//! run's seed (the faults, not the instants they land on); a smoke run goes
//! through one of each in a fixed order instead.
//!
//! The faults, each with what must hold of it (the checker holds the history to
//! the rest):
//!
//! - **isolate the leader**: cut from both others, both ways. The others elect
//!   one of themselves (measured, and bounded) and take writes; the old leader
//!   answers none (the checker: no write begun and answered inside the cut).
//! - **isolate a follower**: the same, for a node that is not the leader.
//! - **bridge**: two nodes cut from each other, both reached by the third.
//! - **one way**: what one node sends to another is dropped, and not the way back.
//! - **kill -9** a node (the leader or not) and start it again: a node that was
//!   away long enough is sent a checkpoint.
//! - **pause** a node (`docker pause`): its sockets stay open and it answers none.
//! - **replace a node**: one is wiped, a new one is seeded from another's
//!   checkpoint, joins as a learner, is promoted and the old one removed, with
//!   the network misbehaving (netem on, and a leader isolated in the middle).
//!
//! Beside these, netem is on all the time with a profile drawn for each round and
//! each node.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::cluster::{Cluster, Netem, NodeView};
use crate::failover::{How, Lost};
use crate::rng::Rng;
use crate::workload::Shared;

/// How the faults of a run are chosen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Script {
    /// One of each, in a fixed order.
    Smoke,
    /// Drawn from the seed until the time is up.
    Random,
    /// The leader lost this many times, with no rest (`failover.rs`).
    Failover(u32),
    /// The leader lost this many times, always in this way.
    Losses(How, u32),
    /// A rolling upgrade from the release before and a finalize (`upgrade.rs`).
    Upgrade,
    /// An upgrade and a rollback to the release before, with no finalize.
    Rollback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    IsolateLeader,
    IsolateFollower,
    Bridge,
    OneWay,
    KillLeader,
    KillFollower,
    PauseLeader,
    PauseFollower,
    /// Leadership handed to a voter (`POST /v1/admin/transfer-leader`) while
    /// the clients write: nothing is lost, no write that was answered is lost.
    TransferLeader,
    Quiet,
}

impl Fault {
    fn name(self) -> &'static str {
        match self {
            Self::IsolateLeader => "isolate leader",
            Self::IsolateFollower => "isolate follower",
            Self::Bridge => "bridge",
            Self::OneWay => "one way",
            Self::KillLeader => "kill leader",
            Self::KillFollower => "kill follower",
            Self::PauseLeader => "pause leader",
            Self::PauseFollower => "pause follower",
            Self::TransferLeader => "transfer leader",
            Self::Quiet => "quiet",
        }
    }
}

/// A fault drawn by weight.
pub fn draw(rng: &mut Rng) -> Fault {
    match rng.below(100) {
        0..22 => Fault::IsolateLeader,
        22..32 => Fault::IsolateFollower,
        32..42 => Fault::Bridge,
        42..52 => Fault::OneWay,
        52..64 => Fault::KillLeader,
        64..74 => Fault::KillFollower,
        74..82 => Fault::PauseLeader,
        82..90 => Fault::PauseFollower,
        90..97 => Fault::TransferLeader,
        _ => Fault::Quiet,
    }
}

/// How the netem of a run is chosen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weather {
    /// None, for a run that measures the group without it.
    Clear,
    /// Drawn for each node and round.
    Drawn,
    /// The worst that may be drawn, on every node in every round.
    Worst,
}

impl Weather {
    /// `FAULTS_NETEM`: 0, 1 or 2, in the order above.
    pub fn from_number(n: u64) -> Self {
        match n {
            0 => Self::Clear,
            1 => Self::Drawn,
            _ => Self::Worst,
        }
    }

    /// The netem of one node for a round. The same draws are made whatever it is.
    pub fn netem(self, rng: &mut Rng) -> Netem {
        let drawn = rng.below(100);
        match self {
            Self::Clear => Netem::none(),
            Self::Drawn => profile(drawn),
            Self::Worst => profile(99),
        }
    }
}

/// The netem of one node for a round, of a number below 100.
fn profile(drawn: u64) -> Netem {
    match drawn {
        0..30 => Netem::none(),
        30..55 => Netem {
            delay_ms: 5,
            jitter_ms: 3,
            ..Netem::none()
        },
        55..80 => Netem {
            delay_ms: 40,
            jitter_ms: 20,
            loss_pct: 1.0,
            ..Netem::none()
        },
        _ => Netem {
            delay_ms: 100,
            jitter_ms: 60,
            loss_pct: 5.0,
            duplicate_pct: 2.0,
            reorder_pct: 10.0,
        },
    }
}

/// How long the others have to answer a write after a leader that was cut off
/// has been replaced, before the cut is lifted.
const WRITE_AFTER_TAKEOVER: Duration = Duration::from_secs(4);

/// What a run of the schedule did.
#[derive(Debug, Default)]
pub struct Done {
    pub rounds: u32,
    pub by_fault: Vec<(String, u32)>,
    /// Milliseconds the other nodes took to elect a leader after the old one
    /// was isolated, killed or paused, with which it was.
    pub takeovers_ms: Vec<(String, u64)>,
    pub replaced: u32,
    /// The leaders lost in failover rounds.
    pub lost: Vec<Lost>,
    /// Bytes the power cuts took: what was written and not synced.
    pub bytes_lost: u64,
}

/// The driver's view of the group while it makes faults in it.
pub struct Scenario<'a> {
    /// The netem on the peer traffic.
    pub weather: Weather,
    pub cluster: &'a Cluster,
    pub shared: &'a Shared,
    pub members: Vec<u64>,
    pub rng: Rng,
    pub takeover_limit: Duration,
    /// How much slower than it should be the machine is, as the group's own
    /// formation showed (1 for a machine at rest): the time that things that
    /// are about the clock are given is multiplied by it. What is about
    /// safety (the checker's) is not.
    pub slow: f64,
    pub done: Done,
}

impl Scenario<'_> {
    pub(crate) fn log(&self, message: &str) {
        eprintln!(
            "[{:7.1}s] {message}",
            self.shared.history.now() as f64 / 1e9
        );
    }

    /// `base`, as long as the machine's speed says it takes.
    pub fn patience(&self, base: Duration) -> Duration {
        base.mul_f64(self.slow)
    }

    fn up_members(&self) -> Vec<u64> {
        self.members
            .iter()
            .copied()
            .filter(|&id| self.cluster.up(id))
            .collect()
    }

    /// Wait for a leader that the other nodes agree on.
    pub(crate) fn wait_leader(&self, limit: Duration) -> Option<NodeView> {
        self.cluster.wait(limit, |_| {
            let ids = self.up_members();
            let views = self.cluster.views(&ids);
            let leader = views
                .iter()
                .filter(|v| v.state == "leader")
                .max_by_key(|v| v.term)?;
            let agree = views.iter().filter(|v| v.leader == Some(leader.id)).count();
            (agree * 2 > ids.len()).then(|| leader.clone())
        })
    }

    /// Every node up and agreeing on a leader, and none far behind. Gives up
    /// when nothing has moved for `stall` (the slowest node's position, the
    /// leader, the term), or after six times that: a node that is catching up
    /// on a disk that syncs in seconds (another workload's doing) is slow, not
    /// stuck, and is given the time; one that does not move is a finding.
    pub fn settle(&self, stall: Duration) -> bool {
        let began = Instant::now();
        let mut moved = Instant::now();
        let (mut low, mut leader_was, mut term_was) = (0, None, 0);
        loop {
            let ids = self.up_members();
            let views = self.cluster.views(&ids);
            if views.len() == ids.len() && !ids.is_empty() {
                let leader = views[0].leader;
                let agreed = leader.is_some_and(|leader| {
                    views.iter().any(|v| v.id == leader && v.state == "leader")
                        && views.iter().all(|v| v.leader == Some(leader))
                });
                let lo = views.iter().map(|v| v.applied).min().unwrap_or(0);
                let hi = views.iter().map(|v| v.applied).max().unwrap_or(0);
                if agreed && hi - lo <= 300 {
                    return true;
                }
                let term = views.iter().map(|v| v.term).max().unwrap_or(0);
                if lo > low || leader != leader_was || term != term_was {
                    moved = Instant::now();
                }
                (low, leader_was, term_was) = (lo, leader, term);
            }
            if moved.elapsed() > stall || began.elapsed() > stall * 6 {
                return false;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Put every node back: started, running, uncut.
    pub fn restore(&self) {
        for id in self.members.clone() {
            if !self.cluster.up(id) && self.cluster.is_running(id) {
                if let Err(e) = self.cluster.unpause(id) {
                    self.shared
                        .history
                        .problem(&format!("unpausing node {id}: {e}"));
                } else {
                    self.shared.history.node(id, "resume");
                }
            } else if !self.cluster.is_running(id) {
                self.start_node(id);
            }
        }
        if let Err(e) = self.cluster.heal() {
            self.shared
                .history
                .problem(&format!("lifting the cuts: {e}"));
        }
    }

    fn start_node(&self, id: u64) {
        // The time of the start is taken before the node can answer anything.
        self.shared.history.node(id, "start");
        if let Err(e) = self.cluster.restart(id) {
            self.shared
                .history
                .problem(&format!("starting node {id}: {e}"));
            return;
        }
        let limit = self.patience(Duration::from_secs(120));
        let ready = self.cluster.wait(limit, |c| {
            c.get(id, "/readyz").filter(|a| a.status == 200).map(|_| ())
        });
        if ready.is_none() {
            self.shared.history.problem(&format!(
                "node {id} was not ready {:.0} s after it was started",
                limit.as_secs_f64()
            ));
        }
    }

    /// A netem for each node that is up.
    pub(crate) fn netem_round(&mut self) -> String {
        let mut said = Vec::new();
        for id in self.up_members() {
            let netem = self.weather.netem(&mut self.rng);
            if self.weather == Weather::Clear {
                continue;
            }
            if let Err(e) = self.cluster.set_netem(id, netem) {
                self.log(&format!("netem on node {id}: {e}"));
            }
            said.push(format!("n{id}: {}", netem.describe()));
        }
        said.join("; ")
    }

    /// Wait for a node other than `gone` to lead in a term above `term`, as the
    /// time it took; a problem for the history if none does in time.
    fn takeover(&mut self, gone: u64, term: u64, began: Instant, what: &str) -> String {
        let others: Vec<u64> = self
            .up_members()
            .into_iter()
            .filter(|&id| id != gone)
            .collect();
        let new = self.cluster.wait(self.patience(self.takeover_limit), |c| {
            c.views(&others)
                .into_iter()
                .find(|v| v.state == "leader" && v.term > term)
        });
        if let Some(new) = new {
            let ms = began.elapsed().as_millis() as u64;
            self.done.takeovers_ms.push((what.to_owned(), ms));
            format!("node {} took over in {ms} ms (term {})", new.id, new.term)
        } else {
            self.shared.history.problem(&format!(
                "no other node took over from {what} {gone} within {:.0} s",
                self.patience(self.takeover_limit).as_secs_f64()
            ));
            "no takeover".to_owned()
        }
    }

    fn pick_follower(&mut self, leader: u64) -> Option<u64> {
        let followers: Vec<u64> = self
            .up_members()
            .into_iter()
            .filter(|&id| id != leader)
            .collect();
        (!followers.is_empty()).then(|| *self.rng.pick(&followers))
    }

    /// The node a fault is made against: the leader, or one that is not.
    fn victim(&mut self, leading: bool, leader: u64) -> Option<u64> {
        if leading {
            Some(leader)
        } else {
            self.pick_follower(leader)
        }
    }

    /// Make a fault, hold it for `hold`, lift it.
    pub fn round(&mut self, fault: Fault, hold: Duration) {
        let netem = self.netem_round();
        self.log(&format!(
            "{} for {:.0}s; netem {netem}",
            fault.name(),
            hold.as_secs_f64()
        ));
        let Some(leader) = self.wait_leader(self.patience(Duration::from_secs(60))) else {
            self.shared
                .history
                .problem("no leader to make a fault against within 60 s");
            return;
        };
        let made = match fault {
            Fault::IsolateLeader | Fault::IsolateFollower => {
                self.isolate_round(fault, &leader, hold)
            }
            Fault::Bridge | Fault::OneWay => self.cut_round(fault == Fault::Bridge, hold),
            Fault::KillLeader | Fault::KillFollower => self.kill_round(fault, &leader, hold),
            Fault::TransferLeader => self.transfer_round(&leader, hold),
            Fault::PauseLeader | Fault::PauseFollower => self.pause_round(fault, &leader, hold),
            Fault::Quiet => {
                let start = self.shared.history.now();
                std::thread::sleep(hold);
                self.shared.history.fault(
                    "quiet",
                    start,
                    self.shared.history.now(),
                    &[],
                    "netem only",
                );
                Some(())
            }
        };
        if made.is_none() {
            return;
        }
        match self
            .done
            .by_fault
            .iter_mut()
            .find(|(n, _)| n == fault.name())
        {
            Some((_, n)) => *n += 1,
            None => self.done.by_fault.push((fault.name().to_owned(), 1)),
        }
        self.done.rounds += 1;
    }

    /// Wait out what is left of `hold` since `began`.
    fn hold_until(hold: Duration, began: Instant) {
        if let Some(left) = hold.checked_sub(began.elapsed()) {
            std::thread::sleep(left);
        }
    }

    /// A node cut off from every other, both ways.
    fn isolate_round(&mut self, fault: Fault, leader: &NodeView, hold: Duration) -> Option<()> {
        let victim = self.victim(fault == Fault::IsolateLeader, leader.id)?;
        let history = &self.shared.history;
        let up = self.up_members();
        if let Err(e) = self.cluster.isolate(victim, &up) {
            history.problem(&format!("isolating node {victim}: {e}"));
        }
        let start = history.now();
        let began = Instant::now();
        let mut detail = format!("{}; ", fault.name());
        let mut hold = hold;
        if fault == Fault::IsolateLeader {
            let before = self.done.takeovers_ms.len();
            detail += &self.takeover(victim, leader.term, began, "isolated leader");
            // The others are given time to answer writes once a leader is
            // there: a takeover that took most of the hold (a vote lost to the
            // netem, a machine that is late) is followed by as much as it
            // takes, so that the cut is never over before they could.
            if let Some(&(_, took)) = self.done.takeovers_ms.get(before) {
                hold = hold.max(Duration::from_millis(took) + self.patience(WRITE_AFTER_TAKEOVER));
            }
            // The old leader, as it sees itself in the cut.
            if let Some(old) = self.cluster.views(&[victim]).first() {
                let _ = write!(
                    detail,
                    "; the old leader says {} (term {})",
                    old.state, old.term
                );
            }
        }
        Self::hold_until(hold, began);
        let end = history.now();
        if let Err(e) = self.cluster.heal() {
            history.problem(&format!("healing: {e}"));
        }
        history.fault("isolate", start, end, &[victim], &detail);
        self.log(&detail);
        Some(())
    }

    /// Two nodes cut from each other (`both`), or one direction of the two.
    fn cut_round(&mut self, both: bool, hold: Duration) -> Option<()> {
        let up = self.up_members();
        if up.len() < 2 {
            return None;
        }
        let a = *self.rng.pick(&up);
        let b = *self
            .rng
            .pick(&up.iter().copied().filter(|&x| x != a).collect::<Vec<_>>());
        let history = &self.shared.history;
        let made = if both {
            self.cluster.cut_both(a, b)
        } else {
            self.cluster.cut(a, b)
        };
        if let Err(e) = made {
            history.problem(&format!("cutting {a} and {b}: {e}"));
        }
        let start = history.now();
        std::thread::sleep(hold);
        let end = history.now();
        if let Err(e) = self.cluster.heal() {
            history.problem(&format!("healing: {e}"));
        }
        history.fault(
            if both { "bridge" } else { "oneway" },
            start,
            end,
            &[a, b],
            &format!("{a} {} {b}", if both { "<-/->" } else { "--/->" }),
        );
        Some(())
    }

    /// A node killed with SIGKILL and started again.
    fn kill_round(&mut self, fault: Fault, leader: &NodeView, hold: Duration) -> Option<()> {
        let victim = self.victim(fault == Fault::KillLeader, leader.id)?;
        let history = &self.shared.history;
        let start = history.now();
        if let Err(e) = self.cluster.kill(victim) {
            history.problem(&format!("killing node {victim}: {e}"));
            return None;
        }
        history.node(victim, "kill");
        let began = Instant::now();
        let mut detail = fault.name().to_owned();
        if fault == Fault::KillLeader {
            let took = self.takeover(victim, leader.term, began, "killed leader");
            let _ = write!(detail, "; {took}");
        }
        Self::hold_until(hold, began);
        self.start_node(victim);
        history.fault("kill", start, history.now(), &[victim], &detail);
        Some(())
    }

    /// Leadership handed to a follower while the clients write, and handed
    /// back before the round ends: the route answers when the voter leads, in
    /// the time it took; the checker has the rest (a write that was answered
    /// and is lost, a read that goes back).
    fn transfer_round(&mut self, leader: &NodeView, hold: Duration) -> Option<()> {
        let to = self.pick_follower(leader.id)?;
        let history = &self.shared.history;
        let start = history.now();
        let began = Instant::now();
        let mut detail = format!("{} to node {to}", Fault::TransferLeader.name());
        let mut from = leader.id;
        // There and back: the second hand-off is asked of the new leader.
        for target in [to, leader.id] {
            let asked = Instant::now();
            let path = format!("/v1/admin/transfer-leader?to={target}");
            match self.admin("POST", &path, &[], self.patience(Duration::from_secs(30))) {
                Ok(moved) if moved["leader"].as_u64() == Some(target) => {
                    let ms = asked.elapsed().as_millis() as u64;
                    self.done.takeovers_ms.push(("hand-off".to_owned(), ms));
                    let _ = write!(detail, "; {from} -> {target} in {ms} ms");
                }
                Ok(moved) => {
                    self.shared.history.problem(&format!(
                        "the hand-off to node {target} was answered and node {target} did not lead: {moved}"
                    ));
                    break;
                }
                Err(e) => {
                    self.shared
                        .history
                        .problem(&format!("the hand-off to node {target} failed: {e}"));
                    break;
                }
            }
            from = target;
            // A moment of writes at each leader.
            std::thread::sleep(Duration::from_millis(1_500));
        }
        Self::hold_until(hold, began);
        self.shared.history.fault(
            "transfer",
            start,
            self.shared.history.now(),
            &[leader.id, to],
            &detail,
        );
        self.log(&detail);
        Some(())
    }

    /// A node paused and let go.
    fn pause_round(&mut self, fault: Fault, leader: &NodeView, hold: Duration) -> Option<()> {
        let victim = self.victim(fault == Fault::PauseLeader, leader.id)?;
        let history = &self.shared.history;
        if let Err(e) = self.cluster.pause(victim) {
            history.problem(&format!("pausing node {victim}: {e}"));
            return None;
        }
        history.node(victim, "pause");
        let start = history.now();
        let began = Instant::now();
        let mut detail = fault.name().to_owned();
        if fault == Fault::PauseLeader {
            let took = self.takeover(victim, leader.term, began, "paused leader");
            let _ = write!(detail, "; {took}");
        }
        Self::hold_until(hold, began);
        let end = history.now();
        if let Err(e) = self.cluster.unpause(victim) {
            history.problem(&format!("resuming node {victim}: {e}"));
        }
        history.node(victim, "resume");
        history.fault("pause", start, end, &[victim], &detail);
        Some(())
    }

    /// After a round: everything back, the group settled, and some time of
    /// plain operation.
    pub fn recover(&mut self) {
        self.restore();
        let limit = self.patience(Duration::from_secs(90));
        if !self.settle(limit) {
            self.shared.history.problem(&format!(
                "the group had not settled after a fault was lifted: nothing moved for {:.0} s",
                limit.as_secs_f64()
            ));
        }
        let rest = self.rng.between(2, 5);
        if self.rng.chance(50) {
            for id in self.up_members() {
                let _ = self.cluster.set_netem(id, Netem::none());
            }
        }
        std::thread::sleep(Duration::from_secs(rest));
    }

    /// Run the schedule: `script` for `seconds`.
    pub fn run(&mut self, script: Script, seconds: u64, replace: bool) {
        match script {
            Script::Smoke | Script::Random => {}
            Script::Failover(rounds) => {
                self.done.lost = self.failover_rounds(rounds, None);
                return;
            }
            Script::Losses(how, rounds) => {
                self.done.lost = self.failover_rounds(rounds, Some(how));
                return;
            }
            Script::Upgrade | Script::Rollback => {
                self.upgrade(script);
                return;
            }
        }
        let started = Instant::now();
        let end = Duration::from_secs(seconds);
        let mut replace_at = replace.then(|| Duration::from_secs(seconds * 2 / 5));
        let plan: Vec<(Fault, u64)> = match script {
            Script::Smoke => vec![
                (Fault::Quiet, 4),
                (Fault::TransferLeader, 5),
                (Fault::IsolateLeader, 9),
                (Fault::KillLeader, 4),
                (Fault::Bridge, 5),
                (Fault::PauseFollower, 4),
                (Fault::OneWay, 5),
                (Fault::IsolateFollower, 5),
            ],
            _ => Vec::new(),
        };
        let mut next = plan.into_iter();
        loop {
            if script == Script::Random && started.elapsed() >= end {
                break;
            }
            if replace_at.is_some_and(|at| started.elapsed() >= at) {
                replace_at = None;
                self.replace_node();
                self.recover();
                continue;
            }
            let (fault, hold) = if script == Script::Smoke {
                match next.next() {
                    Some(step) => step,
                    None => break,
                }
            } else {
                let fault = draw(&mut self.rng);
                let hold = match fault {
                    Fault::IsolateLeader => self.rng.between(8, 14),
                    Fault::Quiet => self.rng.between(2, 5),
                    _ => self.rng.between(4, 10),
                };
                (fault, hold)
            };
            self.round(fault, Duration::from_secs(hold));
            self.recover();
        }
        if replace_at.is_some() {
            // The run was too short for the time it was set for.
            self.replace_node();
            self.recover();
        }
    }
}

/// A `serde_json` object's string field.
pub fn text<'v>(value: &'v Value, field: &str) -> &'v str {
    value[field].as_str().unwrap_or("")
}

/// The body of a membership request.
pub fn addr_body(addr: &str) -> Vec<u8> {
    json!({"addr": addr}).to_string().into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_seed_draws_the_same_faults() {
        let faults = |seed| {
            let mut rng = Rng::stream(seed, 7);
            (0..50)
                .map(|_| (draw(&mut rng), Weather::Drawn.netem(&mut rng)))
                .collect::<Vec<_>>()
        };
        assert_eq!(faults(3), faults(3));
        assert_ne!(faults(3), faults(4));
        let all: std::collections::BTreeSet<_> = faults(3).iter().map(|(f, _)| f.name()).collect();
        assert!(all.len() >= 5, "a fifty rounds draws most kinds: {all:?}");
    }
}
