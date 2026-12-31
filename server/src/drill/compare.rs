//! What a drill compares between two sides (the restored catalog and a live
//! node, or two restores of one position): the reference digests, line by
//! line, and the fixed searches, answer by answer.
//!
//! A side is anything that answers the two routes the comparison needs, the
//! digests and a search, as the node's own routes do: the restored catalog is
//! served by a node of this process, the live node is reached over TLS. Both
//! digests are streamed and merged by key, so no more than a few chunks of
//! either is held, whatever the size of the catalog.

use std::fmt::Display;
use std::time::Duration;

use bytes::Bytes;
use http_body::Body;
use http_body_util::BodyExt;
use ring::digest::{Context, SHA256};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;

use super::queries::Query;
use crate::uuid::Uuid;

/// How long a frame of the digests may take: the pass over the postings makes
/// every sum before the first line, which at the design size is minutes.
pub(super) const DIGEST_WAIT: Duration = Duration::from_mins(30);

/// The most differences a report names.
const EXAMPLES: usize = 5;

/// What a search answered: the status, the JSON, and the log position the
/// answer says the node had applied.
#[derive(Clone, Debug)]
pub(super) struct Answer {
    pub(super) status: u16,
    pub(super) body: Value,
    pub(super) lsn: Option<u64>,
}

/// One end of a comparison.
pub(super) trait Side: Sync {
    /// How the verdict names it.
    fn name(&self) -> String;

    /// The digest lines of its catalog, streamed.
    fn digests(
        &self,
        threads: usize,
    ) -> impl std::future::Future<Output = Result<Lines, String>> + Send;

    /// A search of the rows in `body`, with `query` (`?preset=..` or nothing)
    /// after the path.
    fn search(
        &self,
        body: &[u8],
        query: &str,
    ) -> impl std::future::Future<Output = Result<Answer, String>> + Send;

    /// The log position the side has applied, from a search of one row; none
    /// for a side that has no log.
    fn position(
        &self,
        query: &str,
    ) -> impl std::future::Future<Output = Result<Option<u64>, String>> + Send {
        async move {
            let answer = self.search(&[0; 8], query).await?;
            if answer.status == 200 {
                Ok(answer.lsn)
            } else {
                Err(format!(
                    "{} answered {} to a search for its position",
                    self.name(),
                    answer.status
                ))
            }
        }
    }
}

/// The lines of a streamed answer, one at a time.
#[derive(Debug)]
pub(super) struct Lines {
    chunks: mpsc::Receiver<Result<Bytes, String>>,
    buffer: Vec<u8>,
}

/// Read `body` on a task of its own and hand its lines out as they complete.
/// A frame that takes longer than `wait`, or a body that fails, is an error:
/// an answer cut short never reads as a whole one.
pub(super) fn lines<B>(body: B, wait: Duration) -> Lines
where
    B: Body<Data = Bytes> + Send + Unpin + 'static,
    B::Error: Display + Send,
{
    let (send, chunks) = mpsc::channel(4);
    tokio::spawn(async move {
        let mut body = body;
        loop {
            match tokio::time::timeout(wait, body.frame()).await {
                Err(_) => {
                    let _ = send
                        .send(Err("timed out waiting for the digests".into()))
                        .await;
                    return;
                }
                Ok(None) => return,
                Ok(Some(Err(e))) => {
                    let _ = send.send(Err(e.to_string())).await;
                    return;
                }
                Ok(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data()
                        && send.send(Ok(data)).await.is_err()
                    {
                        return;
                    }
                }
            }
        }
    });
    Lines {
        chunks,
        buffer: Vec::new(),
    }
}

impl Lines {
    /// The next line, without its newline; `None` at the end of the answer.
    pub(super) async fn next(&mut self) -> Result<Option<String>, String> {
        loop {
            if let Some(end) = self.buffer.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buffer.drain(..=end).take(end).collect();
                return String::from_utf8(line)
                    .map(Some)
                    .map_err(|_| "a line of the digests is not text".to_owned());
            }
            match self.chunks.recv().await {
                Some(Ok(bytes)) => self.buffer.extend_from_slice(&bytes),
                Some(Err(e)) => return Err(e),
                None if self.buffer.is_empty() => return Ok(None),
                None => return Err("the digests ended in the middle of a line".into()),
            }
        }
    }
}

/// What two streams of digests said.
#[derive(Clone, Debug, Default, Serialize)]
pub struct DigestReport {
    /// Lines of the side compared (the restored catalog).
    pub lines: u64,
    /// Lines of the side it is compared with.
    pub other_lines: u64,
    /// Keys on both sides whose lines differ.
    pub differing: u64,
    /// Keys only the compared side has.
    pub only_here: u64,
    /// Keys only the other side has.
    pub only_there: u64,
    /// The first differences, as lines.
    pub examples: Vec<String>,
    /// The SHA-256 of the compared side's lines, each with its newline: what a
    /// model of the writes reproduces from the digests it expects.
    pub sha256: String,
}

impl DigestReport {
    /// No line differs and none is missing from either side.
    #[must_use]
    pub fn equal(&self) -> bool {
        self.differing == 0 && self.only_here == 0 && self.only_there == 0
    }
}

/// The key of a digest line: the text between the quotes after `"key":`.
fn key_of(line: &str) -> &str {
    line.strip_prefix("{\"key\":\"")
        .and_then(|rest| rest.split('"').next())
        .unwrap_or(line)
}

fn example(report: &mut DigestReport, text: String) {
    if report.examples.len() < EXAMPLES {
        report.examples.push(text);
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Compare the digests of `here` with those of `there`, both streamed and
/// merged by key. Both are asked at once: each makes its sums before its first
/// line, which is most of its time.
pub(super) async fn digests<H: Side, T: Side>(
    here: &H,
    there: &T,
    threads: (usize, usize),
) -> Result<DigestReport, String> {
    let (a, b) = tokio::join!(here.digests(threads.0), there.digests(threads.1));
    let (mut a, mut b) = (
        a.map_err(|e| format!("{}: {e}", here.name()))?,
        b.map_err(|e| format!("{}: {e}", there.name()))?,
    );
    let mut report = DigestReport::default();
    let mut hash = Context::new(&SHA256);
    let (mut left, mut right) = (
        a.next()
            .await
            .map_err(|e| format!("{}: {e}", here.name()))?,
        b.next()
            .await
            .map_err(|e| format!("{}: {e}", there.name()))?,
    );
    loop {
        // The side whose key is smaller, or both, is taken next.
        let order = match (&left, &right) {
            (None, None) => break,
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(x), Some(y)) => key_of(x).cmp(key_of(y)),
        };
        let take_left = order != std::cmp::Ordering::Greater;
        let take_right = order != std::cmp::Ordering::Less;
        match (&left, &right) {
            (Some(x), Some(y)) if order.is_eq() && x != y => {
                report.differing += 1;
                example(&mut report, format!("{x} <> {y}"));
            }
            (Some(x), _) if order.is_lt() => {
                report.only_here += 1;
                example(&mut report, format!("only {}: {x}", here.name()));
            }
            (_, Some(y)) if order.is_gt() => {
                report.only_there += 1;
                example(&mut report, format!("only {}: {y}", there.name()));
            }
            _ => {}
        }
        if take_left {
            if let Some(x) = &left {
                report.lines += 1;
                hash.update(x.as_bytes());
                hash.update(b"\n");
            }
            left = a
                .next()
                .await
                .map_err(|e| format!("{}: {e}", here.name()))?;
        }
        if take_right {
            if right.is_some() {
                report.other_lines += 1;
            }
            right = b
                .next()
                .await
                .map_err(|e| format!("{}: {e}", there.name()))?;
        }
    }
    report.sha256 = hex(hash.finish().as_ref());
    Ok(report)
}

/// What a side answered, kept so that the side itself can go before the other
/// is made: a restored catalog that is served holds the directories of its
/// segments (about 24 bytes a distinct hash of each), and the next restore
/// needs that memory. Kept are its digest lines (about 100 bytes a reference)
/// and its answers to the fixed searches.
#[derive(Debug)]
pub(super) struct Recorded {
    name: String,
    digests: Bytes,
    answers: Vec<(Vec<u8>, Answer)>,
}

/// Ask `side` for all that [`digests`] and [`searches`] ask of a side.
pub(super) async fn record<S: Side>(
    side: &S,
    threads: usize,
    queries: &[Query],
    query: &str,
) -> Result<Recorded, String> {
    let named = |e: String| format!("{}: {e}", side.name());
    let mut lines = side.digests(threads).await.map_err(named)?;
    let mut digests = Vec::new();
    while let Some(line) = lines.next().await.map_err(named)? {
        digests.extend_from_slice(line.as_bytes());
        digests.push(b'\n');
    }
    let mut answers = Vec::with_capacity(queries.len());
    for search in queries {
        let answer = asked(side, &search.body, query).await.map_err(named)?;
        answers.push((search.body.clone(), answer));
    }
    Ok(Recorded {
        name: side.name(),
        digests: digests.into(),
        answers,
    })
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "a side that answers from what it holds, with nothing to wait for"
)]
impl Side for Recorded {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn digests(&self, _threads: usize) -> Result<Lines, String> {
        let body = http_body_util::Full::new(self.digests.clone());
        Ok(lines(body, DIGEST_WAIT))
    }

    async fn search(&self, body: &[u8], _query: &str) -> Result<Answer, String> {
        self.answers
            .iter()
            .find(|(asked, _)| asked == body)
            .map(|(_, answer)| answer.clone())
            .ok_or_else(|| "a search that was not recorded".to_owned())
    }
}

/// The digests of `side`, hashed and counted: a report with nothing to compare
/// them with, which a model of the writes can still check by the SHA-256.
pub(super) async fn fingerprint<S: Side>(side: &S, threads: usize) -> Result<DigestReport, String> {
    let mut lines = side
        .digests(threads)
        .await
        .map_err(|e| format!("{}: {e}", side.name()))?;
    let mut report = DigestReport::default();
    let mut hash = Context::new(&SHA256);
    while let Some(line) = lines
        .next()
        .await
        .map_err(|e| format!("{}: {e}", side.name()))?
    {
        report.lines += 1;
        hash.update(line.as_bytes());
        hash.update(b"\n");
    }
    report.sha256 = hex(hash.finish().as_ref());
    Ok(report)
}

/// What the fixed searches said.
#[derive(Clone, Debug, Default, Serialize)]
pub struct SearchReport {
    /// Searches sent to both sides.
    pub run: usize,
    /// Answers that were the same on both: the status, and the candidates (their
    /// keys, votes, best bins and noise statistics).
    pub equal: usize,
    /// Answers that differed.
    pub differing: usize,
    /// Answers of the other side that said a log position other than the one
    /// asked for: it had moved, and the comparison says nothing of such a search.
    pub moved: usize,
    /// Searches with at least one candidate on the compared side.
    pub with_candidates: usize,
    /// Searches cut from a reference, and how many of them found it first on the
    /// compared side (a check of the searches, not of the restore).
    pub clips: usize,
    /// See `clips`.
    pub found_source: usize,
    /// The first differences.
    pub examples: Vec<String>,
}

impl SearchReport {
    /// Every search was sent, was answered the same by both, and none was of a
    /// side that had moved.
    #[must_use]
    pub fn equal_all(&self) -> bool {
        self.run > 0 && self.equal == self.run && self.differing == 0 && self.moved == 0
    }
}

/// The candidates of an answer without what a node alone knows: the id it gave
/// a reference (the key names it).
fn normalized(answer: &Answer) -> Value {
    if answer.status != 200 {
        return Value::Null;
    }
    let mut candidates = answer
        .body
        .get("candidates")
        .cloned()
        .unwrap_or(Value::Null);
    if let Value::Array(list) = &mut candidates {
        for candidate in list {
            if let Value::Object(fields) = candidate {
                fields.remove("reference");
            }
        }
    }
    candidates
}

/// A search that was refused for want of room or time is sent again.
async fn asked<S: Side>(side: &S, body: &[u8], query: &str) -> Result<Answer, String> {
    let mut answer = side.search(body, query).await?;
    for _ in 0..5 {
        if answer.status != 503 && answer.status != 504 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        answer = side.search(body, query).await?;
    }
    Ok(answer)
}

/// Send each search to both sides and compare the answers. `expect` is the log
/// position `there` must say it had applied for an answer to count: a node that
/// takes writes moves, and answers of two positions are not comparable.
pub(super) async fn searches<H: Side, T: Side>(
    here: &H,
    there: &T,
    queries: &[Query],
    query: &str,
    expect: Option<u64>,
) -> Result<SearchReport, String> {
    let mut report = SearchReport::default();
    for (n, search) in queries.iter().enumerate() {
        let a = asked(here, &search.body, query)
            .await
            .map_err(|e| format!("{}: {e}", here.name()))?;
        let b = asked(there, &search.body, query)
            .await
            .map_err(|e| format!("{}: {e}", there.name()))?;
        report.run += 1;
        let candidates = a
            .body
            .get("candidates")
            .and_then(Value::as_array)
            .filter(|_| a.status == 200);
        if candidates.is_some_and(|c| !c.is_empty()) {
            report.with_candidates += 1;
        }
        if let Some(key) = search.source {
            report.clips += 1;
            let wanted = Uuid(key).to_string();
            if candidates.is_some_and(|list| {
                list.iter()
                    .any(|c| c.get("key").and_then(Value::as_str) == Some(wanted.as_str()))
            }) {
                report.found_source += 1;
            }
        }
        if let Some(expect) = expect
            && b.status == 200
            && b.lsn != Some(expect)
        {
            report.moved += 1;
            continue;
        }
        if a.status == b.status && normalized(&a) == normalized(&b) {
            report.equal += 1;
        } else {
            report.differing += 1;
            if report.examples.len() < EXAMPLES {
                report.examples.push(format!(
                    "search {n}: {} answered {} with {} candidates, {} answered {} with {}",
                    here.name(),
                    a.status,
                    count(&a),
                    there.name(),
                    b.status,
                    count(&b),
                ));
            }
        }
    }
    Ok(report)
}

fn count(answer: &Answer) -> usize {
    answer
        .body
        .get("candidates")
        .and_then(Value::as_array)
        .map_or(0, Vec::len)
}

#[cfg(test)]
mod tests {
    use http_body_util::Full;

    use super::*;

    /// A side that answers from what it was given.
    struct Fixed {
        name: &'static str,
        lines: Vec<String>,
        answer: fn(&[u8]) -> Answer,
    }

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "a side that answers from what it holds, with nothing to wait for"
    )]
    impl Side for Fixed {
        fn name(&self) -> String {
            self.name.to_owned()
        }

        async fn digests(&self, _threads: usize) -> Result<Lines, String> {
            let mut text = self.lines.join("\n");
            if !self.lines.is_empty() {
                text.push('\n');
            }
            Ok(lines(Full::new(Bytes::from(text)), Duration::from_secs(5)))
        }

        async fn search(&self, body: &[u8], _query: &str) -> Result<Answer, String> {
            Ok((self.answer)(body))
        }
    }

    fn line(key: u8, version: u64, checksum: u64) -> String {
        format!(
            r#"{{"key":"00000000-0000-0000-0000-0000000000{key:02x}","version":{version},"rows":3,"checksum":"{checksum}"}}"#
        )
    }

    fn side(name: &'static str, lines: Vec<String>) -> Fixed {
        Fixed {
            name,
            lines,
            answer: |_| Answer {
                status: 200,
                body: Value::Null,
                lsn: None,
            },
        }
    }

    #[tokio::test]
    async fn digests_that_agree_are_equal_and_hashed_once() {
        let all: Vec<String> = (1..=5).map(|k| line(k, 1, u64::from(k))).collect();
        let report = digests(&side("a", all.clone()), &side("b", all), (1, 1))
            .await
            .unwrap();
        assert!(report.equal(), "{report:?}");
        assert_eq!((report.lines, report.other_lines), (5, 5));
        // The SHA-256 of the five lines, each with its newline.
        let mut hash = Context::new(&SHA256);
        for k in 1..=5u8 {
            hash.update(line(k, 1, u64::from(k)).as_bytes());
            hash.update(b"\n");
        }
        assert_eq!(report.sha256, hex(hash.finish().as_ref()));
    }

    #[tokio::test]
    async fn a_line_that_differs_a_key_that_is_missing_and_one_that_is_extra_are_each_counted() {
        let here = vec![line(1, 1, 1), line(2, 1, 2), line(4, 1, 4), line(6, 2, 6)];
        // 2 differs in its checksum, 3 is only there, 4 is only here, 5 is only
        // there, and 6 differs in its version.
        let there = vec![
            line(1, 1, 1),
            line(2, 1, 99),
            line(3, 1, 3),
            line(5, 1, 5),
            line(6, 1, 6),
        ];
        let report = digests(&side("restored", here), &side("follower", there), (1, 1))
            .await
            .unwrap();
        assert!(!report.equal());
        assert_eq!(
            (report.differing, report.only_here, report.only_there),
            (2, 1, 2),
            "{report:?}"
        );
        assert_eq!((report.lines, report.other_lines), (4, 5));
        assert_eq!(report.examples.len(), 5);
        assert!(report.examples[0].contains("<>"), "{:?}", report.examples);
    }

    #[tokio::test]
    async fn a_side_with_no_lines_against_one_with_lines_differs_by_all_of_them() {
        let some: Vec<String> = (1..=3).map(|k| line(k, 1, 1)).collect();
        let report = digests(&side("a", Vec::new()), &side("b", some.clone()), (1, 1))
            .await
            .unwrap();
        assert_eq!(
            (report.lines, report.other_lines, report.only_there),
            (0, 3, 3)
        );
        let report = digests(&side("a", Vec::new()), &side("b", Vec::new()), (1, 1))
            .await
            .unwrap();
        assert!(report.equal() && report.lines == 0);
    }

    #[tokio::test]
    async fn an_answer_that_ends_in_the_middle_of_a_line_is_an_error_and_not_an_answer() {
        let mut cut = lines(
            Full::new(Bytes::from("{\"key\":\"00\n{\"key\":\"1")),
            Duration::from_secs(5),
        );
        assert_eq!(cut.next().await.unwrap().as_deref(), Some("{\"key\":\"00"));
        let e = cut.next().await.unwrap_err();
        assert!(e.contains("middle of a line"), "{e}");
    }

    fn answered(status: u16, body: &str, lsn: Option<u64>) -> Answer {
        Answer {
            status,
            body: serde_json::from_str(body).unwrap(),
            lsn,
        }
    }

    fn query(source: bool) -> Query {
        Query {
            body: vec![0; 16],
            source: source.then_some([7; 16]),
        }
    }

    const FOUND: &str = r#"{"lsn":9,"candidates":[{"key":"07070707-0707-0707-0707-070707070707","reference":4,"total_votes":9,"delta":3}]}"#;
    const FOUND_AS_REFERENCE_11: &str = r#"{"lsn":9,"candidates":[{"key":"07070707-0707-0707-0707-070707070707","reference":11,"total_votes":9,"delta":3}]}"#;
    const FOUND_WITH_FEWER_VOTES: &str = r#"{"lsn":9,"candidates":[{"key":"07070707-0707-0707-0707-070707070707","reference":4,"total_votes":8,"delta":3}]}"#;

    #[tokio::test]
    async fn searches_equal_but_for_the_id_a_node_gave_a_reference_are_equal() {
        let here = Fixed {
            answer: |_| answered(200, FOUND, None),
            ..side("restored", Vec::new())
        };
        let there = Fixed {
            answer: |_| answered(200, FOUND_AS_REFERENCE_11, Some(9)),
            ..side("follower", Vec::new())
        };
        let report = searches(&here, &there, &[query(true), query(false)], "", Some(9))
            .await
            .unwrap();
        assert!(report.equal_all(), "{report:?}");
        assert_eq!(
            (
                report.run,
                report.with_candidates,
                report.clips,
                report.found_source
            ),
            (2, 2, 1, 1)
        );
    }

    #[tokio::test]
    async fn a_search_whose_votes_differ_is_a_difference_and_one_of_another_position_is_a_move() {
        let here = Fixed {
            answer: |_| answered(200, FOUND, None),
            ..side("restored", Vec::new())
        };
        let fewer = Fixed {
            answer: |_| answered(200, FOUND_WITH_FEWER_VOTES, Some(9)),
            ..side("follower", Vec::new())
        };
        let report = searches(&here, &fewer, &[query(true)], "", Some(9))
            .await
            .unwrap();
        assert!(!report.equal_all());
        assert_eq!((report.differing, report.moved, report.equal), (1, 0, 0));
        assert!(
            report.examples[0].contains("search 0"),
            "{:?}",
            report.examples
        );

        let moved = Fixed {
            answer: |_| answered(200, FOUND, Some(10)),
            ..side("follower", Vec::new())
        };
        let report = searches(&here, &moved, &[query(true)], "", Some(9))
            .await
            .unwrap();
        assert!(!report.equal_all());
        assert_eq!((report.differing, report.moved, report.equal), (0, 1, 0));
        // Without a position to hold the other side to, it is the answers.
        let report = searches(&here, &moved, &[query(true)], "", None)
            .await
            .unwrap();
        assert!(report.equal_all(), "{report:?}");
    }

    #[tokio::test]
    async fn a_recorded_side_compares_as_the_side_it_was_recorded_from() {
        let all: Vec<String> = (1..=3).map(|k| line(k, 1, u64::from(k))).collect();
        let here = Fixed {
            answer: |_| answered(200, FOUND, None),
            ..side("restored", all.clone())
        };
        let queries = [query(true)];
        let recorded = record(&here, 1, &queries, "").await.unwrap();
        assert_eq!(recorded.name(), "restored");

        let same = digests(&recorded, &side("other", all), (1, 1))
            .await
            .unwrap();
        assert!(same.equal() && same.lines == 3, "{same:?}");
        let short = digests(&recorded, &side("other", vec![line(1, 1, 1)]), (1, 1))
            .await
            .unwrap();
        assert_eq!(short.only_here, 2, "{short:?}");

        let fewer = Fixed {
            answer: |_| answered(200, FOUND_WITH_FEWER_VOTES, None),
            ..side("other", Vec::new())
        };
        let report = searches(&recorded, &fewer, &queries, "", None)
            .await
            .unwrap();
        assert_eq!((report.differing, report.found_source), (1, 1));
    }

    #[tokio::test]
    async fn a_status_that_differs_is_a_difference() {
        let here = Fixed {
            answer: |_| answered(200, FOUND, None),
            ..side("restored", Vec::new())
        };
        let refused = Fixed {
            answer: |_| answered(422, r#"{"error":"too many votes"}"#, None),
            ..side("follower", Vec::new())
        };
        let report = searches(&here, &refused, &[query(false)], "", None)
            .await
            .unwrap();
        assert_eq!((report.differing, report.equal), (1, 0));
        assert!(
            !SearchReport::default().equal_all(),
            "nothing run is not equal"
        );
    }
}
