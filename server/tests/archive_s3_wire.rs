//! The S3 backend's requests on the wire, against a scripted server on
//! loopback: what is signed, what is sent again and what is not, and the
//! order of a multipart upload. Failures that a real server will not produce
//! on demand are made here. The behaviour against a real server is
//! `tests/archive.rs`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hashtally_server::archive::{Archive, Credentials, Error, S3Archive, S3Config, Stored};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// The Last-Modified time the fake's answers carry, 2013-05-24T00:00:00Z,
/// as Unix seconds.
const MODIFIED: u64 = 1_369_353_600;

const MIB: usize = 1024 * 1024;

/// What the server was sent.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Seen {
    fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }
}

/// What the server does about a request.
enum Answer {
    Reply(u16, Vec<(&'static str, String)>, Vec<u8>),
    /// Close the connection without a word.
    Hang,
    /// Promise `claimed` bytes, send the body, close.
    Cut {
        claimed: usize,
        body: Vec<u8>,
    },
}

impl Answer {
    fn status(code: u16) -> Self {
        Self::Reply(code, Vec::new(), Vec::new())
    }

    fn xml(code: u16, body: &str) -> Self {
        Self::Reply(
            code,
            vec![("content-type", "application/xml".to_owned())],
            body.as_bytes().to_vec(),
        )
    }

    fn error(code: u16, s3_code: &str, message: &str) -> Self {
        Self::xml(
            code,
            &format!("<Error><Code>{s3_code}</Code><Message>{message}</Message></Error>"),
        )
    }
}

/// A scripted server: every request is kept, and the handler answers.
struct Fake {
    endpoint: String,
    authority: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Fake {
    fn requests(&self) -> Vec<Seen> {
        self.seen.lock().expect("lock").clone()
    }
}

fn decode(s: &str) -> String {
    let mut out = Vec::new();
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).expect("hex"));
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).expect("utf-8")
}

async fn read_request(reader: &mut BufReader<tokio::net::TcpStream>) -> Option<Seen> {
    let mut line = String::new();
    if reader.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = HashMap::new();
    loop {
        let mut h = String::new();
        reader.read_line(&mut h).await.ok()?;
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        let (name, value) = h.split_once(':')?;
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    assert!(
        !headers.contains_key("transfer-encoding"),
        "a body of known size is sent with its length, not chunked: {headers:?}"
    );
    let len: usize = headers
        .get("content-length")
        .map_or(0, |l| l.parse().expect("length"));
    let mut body = vec![0; len];
    reader.read_exact(&mut body).await.ok()?;
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let query = query
        .split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (decode(k), decode(v))
        })
        .collect();
    Some(Seen {
        method,
        path: decode(path),
        query,
        headers,
        body,
    })
}

async fn serve_connection(
    stream: tokio::net::TcpStream,
    seen: Arc<Mutex<Vec<Seen>>>,
    handler: Arc<dyn Fn(&Seen) -> Answer + Send + Sync>,
) {
    let mut reader = BufReader::new(stream);
    while let Some(request) = read_request(&mut reader).await {
        seen.lock().expect("lock").push(request.clone());
        let stream = reader.get_mut();
        match handler(&request) {
            Answer::Hang => return,
            Answer::Cut { claimed, body } => {
                let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {claimed}\r\n\r\n");
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                return;
            }
            Answer::Reply(status, mut headers, body) => {
                if !headers.iter().any(|(k, _)| *k == "content-length") {
                    headers.push(("content-length", body.len().to_string()));
                }
                let mut head = format!("HTTP/1.1 {status} X\r\n");
                for (k, v) in headers {
                    let _ = write!(head, "{k}: {v}\r\n");
                }
                head.push_str("\r\n");
                if stream.write_all(head.as_bytes()).await.is_err()
                    || stream.write_all(&body).await.is_err()
                {
                    return;
                }
            }
        }
    }
}

async fn serve(handler: impl Fn(&Seen) -> Answer + Send + Sync + 'static) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let handler: Arc<dyn Fn(&Seen) -> Answer + Send + Sync> = Arc::new(handler);
    let log = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(serve_connection(stream, log.clone(), handler.clone()));
        }
    });
    Fake {
        endpoint: format!("http://{addr}"),
        authority: addr.to_string(),
        seen,
    }
}

fn archive(fake: &Fake, edit: impl FnOnce(&mut S3Config)) -> S3Archive {
    let mut config = S3Config::new("wire-bucket");
    config.endpoint = Some(fake.endpoint.clone());
    config.credentials = Some(Credentials::new(
        "AKIDEXAMPLE",
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    ));
    config.prefix = "pre".to_owned();
    config.part_size = 5 * MIB as u64;
    config.parallel_parts = 2;
    config.retries = 4;
    edit(&mut config);
    S3Archive::new(config).expect("a valid configuration")
}

/// A scratch directory with one file of `bytes` in it.
struct Source {
    dir: PathBuf,
    file: PathBuf,
}

impl Source {
    fn new(bytes: &[u8]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        let file = dir.join("source");
        std::fs::write(&file, bytes).expect("file");
        Self { dir, file }
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bytes(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i.wrapping_mul(31) >> 3) as u8).collect()
}

const SLOW_DOWN: &str = "Please reduce your request rate.";

#[tokio::test]
async fn every_request_is_signed_and_names_its_object() {
    let fake = serve(|_| Answer::status(200)).await;
    let a = archive(&fake, |_| {});
    let src = Source::new(b"hello, archive");
    a.put("log/0001.seg", &src.file).await.expect("put");
    let seen = fake.requests();
    assert_eq!(seen.len(), 1);
    let r = &seen[0];
    assert_eq!(
        (r.method.as_str(), r.path.as_str()),
        ("PUT", "/wire-bucket/pre/log/0001.seg")
    );
    assert_eq!(r.body, b"hello, archive");
    assert_eq!(r.header("host"), fake.authority);
    assert_eq!(r.header("content-length"), "14");
    assert_eq!(r.header("x-amz-content-sha256"), "UNSIGNED-PAYLOAD");
    let date = r.header("x-amz-date");
    assert!(
        date.len() == 16 && date.ends_with('Z') && date.as_bytes()[8] == b'T',
        "{date}"
    );
    let auth = r.header("authorization");
    let scope = format!("AKIDEXAMPLE/{}/us-east-1/s3/aws4_request", &date[..8]);
    assert!(
        auth.starts_with(&format!("AWS4-HMAC-SHA256 Credential={scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=")),
        "{auth}"
    );
    let signature = auth.rsplit("Signature=").next().expect("signature");
    assert!(
        signature.len() == 64 && signature.bytes().all(|b| b.is_ascii_hexdigit()),
        "{auth}"
    );
}

#[tokio::test]
async fn a_session_token_is_sent_and_signed() {
    let fake = serve(|_| Answer::status(200)).await;
    let a = archive(&fake, |c| {
        c.credentials =
            Some(Credentials::new("ASIAEXAMPLE", "secret").with_session_token("the-session-token"));
    });
    let src = Source::new(b"x");
    a.put("k", &src.file).await.expect("put");
    let r = &fake.requests()[0];
    assert_eq!(r.header("x-amz-security-token"), "the-session-token");
    assert!(
        r.header("authorization")
            .contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token,")
    );
}

#[tokio::test]
async fn a_503_is_sent_again() {
    let n = AtomicUsize::new(0);
    let fake = serve(move |_| {
        if n.fetch_add(1, Ordering::SeqCst) < 2 {
            Answer::error(503, "SlowDown", SLOW_DOWN)
        } else {
            Answer::status(200)
        }
    })
    .await;
    let a = archive(&fake, |_| {});
    let src = Source::new(&bytes(70_000));
    a.put("k", &src.file)
        .await
        .expect("the third try is answered");
    let seen = fake.requests();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter().all(|r| r.body == bytes(70_000)),
        "every try sends the whole file"
    );
    // Each try is signed on its own.
    assert!(
        seen.iter()
            .all(|r| r.header("authorization").contains("Signature="))
    );
}

#[tokio::test]
async fn it_gives_up_after_the_retries() {
    let fake =
        serve(|_| Answer::error(500, "InternalError", "We encountered an internal error.")).await;
    let a = archive(&fake, |c| c.retries = 2);
    let src = Source::new(b"x");
    let err = a.put("k", &src.file).await.expect_err("fails");
    match &err {
        Error::Remote {
            status: Some(500),
            code,
            message,
            ..
        } => {
            assert_eq!(code, "InternalError");
            assert!(message.contains("internal error"), "{message}");
        }
        other => panic!("{other}"),
    }
    assert_eq!(fake.requests().len(), 3, "the request and two retries");
}

#[tokio::test]
async fn a_403_is_not_sent_again() {
    let fake = serve(|_| Answer::error(403, "AccessDenied", "Access Denied")).await;
    let a = archive(&fake, |_| {});
    let src = Source::new(b"x");
    let err = a.put("k", &src.file).await.expect_err("refused");
    assert!(
        matches!(&err, Error::Remote { status: Some(403), code, .. } if code == "AccessDenied"),
        "{err}"
    );
    assert_eq!(fake.requests().len(), 1);
    assert!(err.to_string().contains("AccessDenied"), "{err}");
}

#[tokio::test]
async fn a_dropped_connection_is_sent_again() {
    let n = AtomicUsize::new(0);
    let fake = serve(move |_| {
        if n.fetch_add(1, Ordering::SeqCst) == 0 {
            Answer::Hang
        } else {
            Answer::status(200)
        }
    })
    .await;
    let a = archive(&fake, |_| {});
    let src = Source::new(b"x");
    a.put("k", &src.file)
        .await
        .expect("the second try is answered");
    assert_eq!(fake.requests().len(), 2);
}

#[tokio::test]
async fn a_conditional_put_sends_if_none_match_and_reads_a_412() {
    let fake = serve(|r| {
        if r.method == "PUT" && r.path.ends_with("/taken") {
            Answer::error(
                412,
                "PreconditionFailed",
                "At least one of the preconditions you specified did not hold.",
            )
        } else {
            Answer::status(200)
        }
    })
    .await;
    let a = archive(&fake, |_| {});
    let src = Source::new(b"x");
    assert_eq!(
        a.put_if_absent("free", &src.file).await.expect("free"),
        Stored::New
    );
    assert_eq!(
        a.put_if_absent("taken", &src.file).await.expect("taken"),
        Stored::Existing
    );
    let seen = fake.requests();
    assert_eq!(seen.len(), 2, "a 412 is not sent again");
    assert!(seen.iter().all(|r| r.header("if-none-match") == "*"));
    assert!(seen.iter().all(|r| {
        r.header("authorization")
            .contains("SignedHeaders=host;if-none-match;x-amz-content-sha256;x-amz-date,")
    }));
    // A plain put does not ask.
    a.put("free", &src.file).await.expect("put");
    assert_eq!(fake.requests()[2].header("if-none-match"), "");
}

#[tokio::test]
async fn a_download_cut_short_starts_over_and_leaves_no_part_file() {
    let data = bytes(100_000);
    let n = AtomicUsize::new(0);
    let whole = data.clone();
    let fake = serve(move |_| {
        if n.fetch_add(1, Ordering::SeqCst) == 0 {
            Answer::Cut {
                claimed: 100_000,
                body: whole[..40_000].to_vec(),
            }
        } else {
            Answer::Reply(200, Vec::new(), whole.clone())
        }
    })
    .await;
    let a = archive(&fake, |_| {});
    let scratch = Source::new(b"");
    let dest = scratch.dir.join("downloaded");
    let size = a.get("k", &dest).await.expect("the second try is whole");
    assert_eq!(size, 100_000);
    assert!(std::fs::read(&dest).expect("read") == data);
    assert_eq!(fake.requests().len(), 2);
    let leftovers: Vec<_> = std::fs::read_dir(&scratch.dir)
        .expect("dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".part"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[tokio::test]
async fn a_failed_download_leaves_the_old_file() {
    let fake = serve(|_| Answer::error(403, "AccessDenied", "Access Denied")).await;
    let a = archive(&fake, |_| {});
    let scratch = Source::new(b"old");
    a.get("k", &scratch.file).await.expect_err("refused");
    assert_eq!(std::fs::read(&scratch.file).expect("read"), b"old");
}

#[tokio::test]
async fn head_and_delete_read_the_answers() {
    let fake = serve(|r| match (r.method.as_str(), r.path.as_str()) {
        ("HEAD", p) if p.ends_with("/there") => Answer::Reply(
            200,
            vec![
                ("content-length", "5".to_owned()),
                ("last-modified", "Fri, 24 May 2013 00:00:00 GMT".to_owned()),
            ],
            Vec::new(),
        ),
        ("HEAD", p) if p.ends_with("/nothing") => {
            Answer::Reply(404, vec![("content-length", "0".to_owned())], Vec::new())
        }
        ("HEAD", _) => Answer::Reply(403, vec![("content-length", "0".to_owned())], Vec::new()),
        ("DELETE", p) if p.ends_with("/nothing") => {
            Answer::error(404, "NoSuchKey", "The specified key does not exist.")
        }
        _ => Answer::status(204),
    })
    .await;
    let a = archive(&fake, |_| {});
    let info = a.head("there").await.expect("head").expect("present");
    assert_eq!((info.key.as_str(), info.size), ("there", 5));
    assert_eq!(
        info.modified,
        std::time::UNIX_EPOCH + Duration::from_secs(MODIFIED)
    );
    assert_eq!(a.head("nothing").await.expect("head"), None);
    let err = a.head("forbidden").await.expect_err("403 is not absence");
    assert!(
        matches!(
            err,
            Error::Remote {
                status: Some(403),
                ..
            }
        ),
        "{err}"
    );
    a.delete("there").await.expect("delete");
    a.delete("nothing")
        .await
        .expect("deleting what is not there");
}

/// The multipart server: parts are kept, a complete reads them.
fn multipart(fail_part: Option<usize>, complete: fn() -> Answer) -> impl Fn(&Seen) -> Answer {
    move |r| match (
        r.method.as_str(),
        r.query.get("partNumber"),
        r.query.get("uploadId"),
        r.query.contains_key("uploads"),
    ) {
        ("POST", _, _, true) => Answer::xml(
            200,
            "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>UPLOAD-7</UploadId></InitiateMultipartUploadResult>",
        ),
        ("PUT", Some(n), Some(id), _) => {
            assert_eq!(id, "UPLOAD-7");
            let n: usize = n.parse().expect("part number");
            if fail_part == Some(n) {
                Answer::error(403, "AccessDenied", "Access Denied")
            } else {
                Answer::Reply(200, vec![("etag", format!("\"etag-{n}\""))], Vec::new())
            }
        }
        ("POST", _, Some(_), _) => complete(),
        ("DELETE", _, Some(_), _) => Answer::status(204),
        other => panic!("unexpected request {other:?} {}", r.path),
    }
}

fn completed() -> Answer {
    Answer::xml(
        200,
        "<CompleteMultipartUploadResult><Location>x</Location><ETag>\"final\"</ETag></CompleteMultipartUploadResult>",
    )
}

#[tokio::test]
async fn a_large_file_goes_in_parts_in_order() {
    let data = bytes(11 * MIB);
    let fake = serve(multipart(None, completed)).await;
    let a = archive(&fake, |_| {});
    let src = Source::new(&data);
    a.put("big/segment", &src.file).await.expect("put");
    let seen = fake.requests();

    // Start, then three parts of 5, 5 and 1 MiB, then the finish.
    assert_eq!(seen[0].method, "POST");
    assert!(seen[0].query.contains_key("uploads"));
    assert_eq!(seen[0].path, "/wire-bucket/pre/big/segment");
    let mut parts: Vec<&Seen> = seen
        .iter()
        .filter(|r| r.query.contains_key("partNumber"))
        .collect();
    parts.sort_by_key(|r| r.query["partNumber"].parse::<usize>().expect("n"));
    let sizes: Vec<usize> = parts.iter().map(|r| r.body.len()).collect();
    assert_eq!(sizes, [5 * MIB, 5 * MIB, MIB]);
    let joined: Vec<u8> = parts.iter().flat_map(|r| r.body.iter().copied()).collect();
    assert!(joined == data, "the parts are the file, in order");
    for part in &parts {
        assert_eq!(part.method, "PUT");
        assert_eq!(part.query["uploadId"], "UPLOAD-7");
        assert_eq!(part.header("x-amz-content-sha256"), "UNSIGNED-PAYLOAD");
        assert_eq!(part.header("content-length"), part.body.len().to_string());
    }
    let last = seen.last().expect("requests");
    assert_eq!(
        (last.method.as_str(), last.query["uploadId"].as_str()),
        ("POST", "UPLOAD-7")
    );
    assert_eq!(
        String::from_utf8_lossy(&last.body),
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>\"etag-1\"</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>\"etag-2\"</ETag></Part>\
         <Part><PartNumber>3</PartNumber><ETag>\"etag-3\"</ETag></Part>\
         </CompleteMultipartUpload>"
    );
    assert_eq!(seen.len(), 5, "no abort: {seen:#?}");
}

#[tokio::test]
async fn a_part_that_fails_aborts_the_upload() {
    let fake = serve(multipart(Some(2), completed)).await;
    let a = archive(&fake, |_| {});
    let src = Source::new(&bytes(11 * MIB));
    let err = a
        .put("big", &src.file)
        .await
        .expect_err("a part is refused");
    assert!(
        matches!(
            &err,
            Error::Remote {
                status: Some(403),
                ..
            }
        ),
        "{err}"
    );
    let seen = fake.requests();
    assert!(
        seen.iter().all(|r| !(r.method == "POST"
            && r.query.contains_key("uploadId")
            && !r.query.contains_key("uploads"))),
        "never completed"
    );
    let abort = seen.last().expect("requests");
    assert_eq!(
        (abort.method.as_str(), abort.query["uploadId"].as_str()),
        ("DELETE", "UPLOAD-7")
    );
}

#[tokio::test]
async fn an_error_in_a_200_to_the_complete_is_an_error() {
    let fake = serve(multipart(None, || {
        Answer::xml(200, "<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message></Error>")
    }))
    .await;
    let a = archive(&fake, |c| c.retries = 1);
    let src = Source::new(&bytes(6 * MIB));
    let err = a
        .put("big", &src.file)
        .await
        .expect_err("the complete failed");
    assert!(
        matches!(&err, Error::Remote { code, .. } if code == "InternalError"),
        "{err}"
    );
    let seen = fake.requests();
    let completes = seen
        .iter()
        .filter(|r| r.method == "POST" && r.query.contains_key("uploadId"))
        .count();
    assert_eq!(completes, 2, "InternalError is sent again once");
    assert_eq!(
        seen.last().expect("requests").method,
        "DELETE",
        "then aborted"
    );
}

#[tokio::test]
async fn a_conditional_multipart_put_that_loses_aborts() {
    let fake = serve(multipart(None, || {
        Answer::error(412, "PreconditionFailed", "no")
    }))
    .await;
    let a = archive(&fake, |_| {});
    let src = Source::new(&bytes(6 * MIB));
    assert_eq!(
        a.put_if_absent("big", &src.file).await.expect("lost"),
        Stored::Existing
    );
    let seen = fake.requests();
    let complete = seen
        .iter()
        .find(|r| r.method == "POST" && r.query.contains_key("uploadId"))
        .expect("a complete");
    assert_eq!(complete.header("if-none-match"), "*");
    assert_eq!(seen.last().expect("requests").method, "DELETE");
}

#[tokio::test]
async fn a_listing_follows_its_continuation_tokens() {
    let fake = serve(|r| {
        assert_eq!(r.method, "GET");
        assert_eq!(r.path, "/wire-bucket");
        assert_eq!(r.query["list-type"], "2");
        // The prefix is the archive's own, then the caller's.
        assert_eq!(r.query["prefix"], "pre/log/");
        match r.query.get("continuation-token").map(String::as_str) {
            None => {
                assert_eq!(r.query["start-after"], "pre/log/0001");
                Answer::xml(200, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>1/ab+c=</NextContinuationToken>\
                    <Contents><Key>pre/log/0002</Key><LastModified>2013-05-24T00:00:00.000Z</LastModified><Size>20</Size></Contents>\
                    <Contents><Key>pre/log/0003</Key><LastModified>2013-05-25T00:00:00.000Z</LastModified><Size>30</Size></Contents></ListBucketResult>")
            }
            Some("1/ab+c=") => {
                assert!(!r.query.contains_key("start-after"), "only the first page is asked from a key");
                Answer::xml(200, "<ListBucketResult><IsTruncated>false</IsTruncated>\
                    <Contents><Key>pre/log/0004</Key><LastModified>2013-05-26T00:00:00.000Z</LastModified><Size>40</Size></Contents>\
                    <Contents><Key>other/not-ours</Key><LastModified>2013-05-26T00:00:00.000Z</LastModified><Size>1</Size></Contents>\
                    </ListBucketResult>")
            }
            Some(other) => panic!("token {other:?}"),
        }
    })
    .await;
    let a = archive(&fake, |_| {});
    let listed = a.list("log/", Some("log/0001")).await.expect("list");
    let seen: Vec<(&str, u64)> = listed.iter().map(|o| (o.key.as_str(), o.size)).collect();
    assert_eq!(seen, [("log/0002", 20), ("log/0003", 30), ("log/0004", 40)]);
    assert_eq!(
        listed[0].modified,
        std::time::UNIX_EPOCH + Duration::from_secs(MODIFIED)
    );
    assert_eq!(fake.requests().len(), 2);
}

#[tokio::test]
async fn nothing_is_sent_for_an_invalid_key() {
    let fake = serve(|_| Answer::status(200)).await;
    let a = archive(&fake, |_| {});
    let src = Source::new(b"x");
    assert!(matches!(
        a.put("../escape", &src.file).await,
        Err(Error::InvalidKey { .. })
    ));
    assert!(matches!(a.head("a b").await, Err(Error::InvalidKey { .. })));
    assert!(fake.requests().is_empty());
}
