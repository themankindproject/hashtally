//! The writers: threads that send a node writes from a seeded stream, each
//! one request at a time on its own keys, and write down what was answered.
//!
//! A writer's answer to a request is checked as it arrives (the status of
//! each operation is the one the model gives, the log positions of a
//! request are consecutive and above those of the requests before it).
//! A request that is sent and not answered, because the node was killed, is
//! kept: the node may have logged all of it, a part of it from its start, or
//! none.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use serde_json::Value;

use crate::client::{Client, Response};
use crate::model::{Model, Op, Status, key_of, row_bytes, uuid};
use crate::rng::Rng;

/// How long a writer waits for an answer: a node that is killed closes the
/// connection, so this is only for one that hangs.
const ANSWER_LIMIT: Duration = Duration::from_secs(30);

/// The keys at the front of a writer's range that most of its writes go to,
/// so that a key is written again and again, at versions that pass, equal
/// and trail what it has.
const HOT_KEYS: usize = 6;

/// What a writer did in a round.
#[derive(Debug, Default)]
pub struct Outcome {
    /// The log positions of the operations that were answered, in the order
    /// sent.
    pub acked: Vec<u64>,
    /// The operations of the request that was sent and not answered, in
    /// order: empty when the writer stopped between requests.
    pub in_flight: Vec<Op>,
    /// What the node answered that the rules do not allow, if anything.
    pub violation: Option<String>,
}

/// One writer.
#[derive(Debug)]
pub struct Worker {
    /// Its number, which also says which keys are its own.
    pub id: usize,
    /// What the node holds of its keys, as far as answers say: the writes
    /// answered, and those of a request that was cut off which the node was
    /// found to have kept.
    pub model: Model,
    /// The highest version it has sent for each key, answered or not.
    sent: Vec<u64>,
    /// The writer's own stream of choices.
    rng: Rng,
    /// The next variant of an upsert.
    variant: u32,
    /// The log position of the last operation answered to it.
    last_lsn: u64,
}

/// How a writer spaces its requests.
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    /// The longest it waits between two requests, in microseconds; 0 for
    /// none. Different paces make different numbers of writes share a sync.
    pub think_us: u64,
}

impl Worker {
    /// Writer `id` of keys `id * keys` to `(id + 1) * keys`.
    pub fn new(id: usize, keys: usize, seed: u64) -> Self {
        Self {
            id,
            model: Model::new(id * keys, keys),
            sent: vec![0; keys],
            rng: Rng::stream(seed, 1000 + id as u64),
            variant: 1,
            last_lsn: 0,
        }
    }

    /// Send requests to `addr` until `stop` is set or the node goes away.
    /// `answered` counts the requests that were answered, for the round to
    /// know when the first was.
    pub fn run(
        &mut self,
        addr: SocketAddr,
        stop: &AtomicBool,
        pace: Pace,
        answered: &AtomicU64,
    ) -> Outcome {
        let mut outcome = Outcome::default();
        let Ok(mut client) = Client::connect(addr, ANSWER_LIMIT) else {
            return outcome;
        };
        while !stop.load(Relaxed) {
            if pace.think_us > 0 && self.rng.chance(50) {
                std::thread::sleep(Duration::from_micros(self.rng.below(pace.think_us)));
            }
            let ops = self.next_request();
            let mut after = self.model.clone();
            let expected: Vec<Status> = ops.iter().map(|&op| after.apply(op)).collect();
            for op in &ops {
                let at = op.key() - self.model.base;
                self.sent[at] = self.sent[at].max(op.version());
            }
            let Ok(answer) = self.send(&mut client, &ops) else {
                outcome.in_flight = ops;
                return outcome;
            };
            if answer.status == 504 {
                // The node held the write back for longer than it will and
                // dropped it unapplied: a disk that does not sync for ten
                // seconds, with a busy machine around it. Nothing happened to
                // the write, and so nothing to the model.
                continue;
            }
            match self.check(&ops, &expected, &answer) {
                Ok(lsns) => {
                    self.model = after;
                    self.last_lsn = *lsns.last().expect("a request has an operation");
                    outcome.acked.extend(lsns);
                    answered.fetch_add(1, Relaxed);
                }
                Err(violation) => {
                    outcome.violation = Some(violation);
                    outcome.in_flight = ops;
                    return outcome;
                }
            }
        }
        outcome
    }

    /// The next request: one operation, now by its own route, now as a
    /// batch of one, or a batch of two to six.
    fn next_request(&mut self) -> Vec<Op> {
        let count = match self.rng.below(100) {
            0..=59 => 1,
            _ => self.rng.between(2, 6),
        };
        (0..count).map(|_| self.next_op()).collect()
    }

    /// The next operation: mostly upserts at new versions, and the rest
    /// writes the version rule turns away (an old or the same version of a
    /// key) and removals.
    fn next_op(&mut self) -> Op {
        let keys = self.model.keys.len();
        let local = if self.rng.chance(60) {
            self.rng.below(HOT_KEYS.min(keys) as u64) as usize
        } else {
            self.rng.below(keys as u64) as usize
        };
        let key = self.model.base + local;
        let known = self.model.keys[local];
        let top = known.map_or(0, |k| k.version).max(self.sent[local]);
        self.variant += 1;
        let variant = self.variant;
        let fresh = |rng: &mut Rng| top + rng.between(1, 3);
        let behind = |rng: &mut Rng, k: crate::model::Known| {
            rng.between(k.version.saturating_sub(4).max(1), k.version)
        };
        match (self.rng.below(100), known) {
            (55..=64, Some(k)) => Op::Upsert {
                key,
                version: behind(&mut self.rng, k),
                variant,
            },
            (65..=82, _) => Op::Remove {
                key,
                version: fresh(&mut self.rng),
            },
            (83..=92, Some(k)) => Op::Remove {
                key,
                version: behind(&mut self.rng, k),
            },
            (93..=99, Some(k)) => Op::Upsert {
                key,
                version: k.version,
                variant,
            },
            _ => Op::Upsert {
                key,
                version: fresh(&mut self.rng),
                variant,
            },
        }
    }

    /// Send `ops`: one by its own route, or all as a batch.
    fn send(&mut self, client: &mut Client, ops: &[Op]) -> std::io::Result<Response> {
        if let [op] = ops
            && self.rng.chance(70)
        {
            let key = uuid(&key_of(op.key()));
            return match *op {
                Op::Upsert { .. } => client.send(
                    "PUT",
                    &format!("/v1/refs/{key}"),
                    &[("x-version", op.version().to_string())],
                    &row_bytes(&op.rows()),
                ),
                Op::Remove { version, .. } => client.send(
                    "DELETE",
                    &format!("/v1/refs/{key}?version={version}"),
                    &[],
                    &[],
                ),
            };
        }
        let mut body = Vec::new();
        for op in ops {
            let rows = op.rows();
            body.push(match op {
                Op::Upsert { .. } => 1,
                Op::Remove { .. } => 2,
            });
            body.extend_from_slice(&key_of(op.key()));
            body.extend_from_slice(&op.version().to_le_bytes());
            body.extend_from_slice(&(rows.len() as u32).to_le_bytes());
            body.extend_from_slice(&row_bytes(&rows));
        }
        client.send("POST", "/v1/refs:batch", &[], &body)
    }

    /// Whether `answer` is the answer the rules give `ops`: a 200, the
    /// statuses of `expected`, and log positions that are consecutive and
    /// above any this writer was given before. The positions.
    fn check(
        &self,
        ops: &[Op],
        expected: &[Status],
        answer: &Response,
    ) -> Result<Vec<u64>, String> {
        let fail = |what: String| {
            format!(
                "writer {}: {what}\n  sent {ops:?}\n  expected {expected:?}\n  answer {} {}",
                self.id,
                answer.status,
                String::from_utf8_lossy(&answer.body)
            )
        };
        if answer.status != 200 {
            return Err(fail("the node refused a write".into()));
        }
        let body: Value = serde_json::from_slice(&answer.body)
            .map_err(|e| fail(format!("an answer that is not JSON: {e}")))?;
        let results: Vec<&Value> = match body.get("results") {
            Some(results) => results
                .as_array()
                .map_or_else(Vec::new, |r| r.iter().collect()),
            None => vec![&body],
        };
        if results.len() != ops.len() {
            return Err(fail(format!(
                "{} results for {} operations",
                results.len(),
                ops.len()
            )));
        }
        let mut lsns = Vec::with_capacity(ops.len());
        for (result, want) in results.into_iter().zip(expected) {
            let status = result["status"].as_str().and_then(Status::parse);
            let lsn = result["lsn"].as_u64();
            let (Some(status), Some(lsn)) = (status, lsn) else {
                return Err(fail(format!("a result without status and lsn: {result}")));
            };
            if status != *want {
                return Err(fail(format!(
                    "an operation was answered {status:?} at lsn {lsn}, and the version rule gives {want:?}"
                )));
            }
            lsns.push(lsn);
        }
        let before = lsns.first().copied().unwrap_or(0);
        if before <= self.last_lsn || lsns.windows(2).any(|w| w[1] != w[0] + 1) {
            return Err(fail(format!(
                "log positions {lsns:?} are not consecutive and above {}",
                self.last_lsn
            )));
        }
        Ok(lsns)
    }
}
