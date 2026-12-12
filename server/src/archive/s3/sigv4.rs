//! AWS Signature Version 4 for S3, with the payload unsigned.
//!
//! `x-amz-content-sha256: UNSIGNED-PAYLOAD` lets a request stream a file
//! without a pass over it to hash it first; S3 accepts it over TLS and over
//! plain HTTP. The headers, the path and the query are still signed, and
//! the request a signature is for cannot be changed without invalidating it.

use std::fmt::Write as _;

use ring::{digest, hmac};

/// The payload hash of a request whose body is not signed.
pub(super) const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

/// Percent-encode `s` as `SigV4` asks: every byte but `A-Z a-z 0-9 - . _ ~`
/// is `%XX`, with `/` kept as it is in a path.
pub(super) fn encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(char::from(b));
            }
            b'/' if keep_slash => out.push('/'),
            _ => {
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

/// The canonical query string for `params`: names and values encoded,
/// sorted by name, `name=value` joined by `&`. It is also the string a
/// request sends, so that the two cannot differ.
pub(super) fn canonical_query(params: &[(&str, &str)]) -> String {
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(name, value)| (encode(name, false), encode(value, false)))
        .collect();
    encoded.sort_unstable();
    let mut out = String::new();
    for (i, (name, value)) in encoded.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(name);
        out.push('=');
        out.push_str(value);
    }
    out
}

/// A request as the signature sees it.
#[derive(Debug)]
pub(super) struct Canonical<'a> {
    pub(super) method: &'a str,
    /// The path, percent-encoded.
    pub(super) path: &'a str,
    /// The query, from [`canonical_query`].
    pub(super) query: &'a str,
    /// Every header that is signed: lower-case names, sorted by name.
    pub(super) headers: &'a [(String, String)],
    pub(super) payload_hash: &'a str,
}

impl Canonical<'_> {
    /// The canonical request, and the list of header names it signs.
    fn render(&self) -> (String, String) {
        let mut text = format!("{}\n{}\n{}\n", self.method, self.path, self.query);
        let mut signed = String::new();
        for (name, value) in self.headers {
            let _ = writeln!(text, "{name}:{}", value.trim());
            if !signed.is_empty() {
                signed.push(';');
            }
            signed.push_str(name);
        }
        let _ = write!(text, "\n{signed}\n{}", self.payload_hash);
        (text, signed)
    }
}

/// What a signature is made with.
#[derive(Debug)]
pub(super) struct Signer<'a> {
    pub(super) access_key_id: &'a str,
    pub(super) secret_access_key: &'a str,
    pub(super) region: &'a str,
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> hmac::Tag {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
}

/// The value of the `Authorization` header for `request`, made at
/// `amz_date` (`YYYYMMDDTHHMMSSZ`). It costs one SHA-256 of the canonical
/// request and five HMACs, a few microseconds.
pub(super) fn authorization(key: &Signer<'_>, amz_date: &str, request: &Canonical<'_>) -> String {
    let day = &amz_date[..8];
    let scope = format!("{day}/{}/s3/aws4_request", key.region);
    let (canonical, signed_headers) = request.render();
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex(digest::digest(&digest::SHA256, canonical.as_bytes()).as_ref())
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", key.secret_access_key).as_bytes(),
        day.as_bytes(),
    );
    let k_region = hmac_sha256(k_date.as_ref(), key.region.as_bytes());
    let k_service = hmac_sha256(k_region.as_ref(), b"s3");
    let k_signing = hmac_sha256(k_service.as_ref(), b"aws4_request");
    let signature = hex(hmac_sha256(k_signing.as_ref(), to_sign.as_bytes()).as_ref());
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        key.access_key_id
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: Signer<'static> = Signer {
        access_key_id: "AKIAIOSFODNN7EXAMPLE",
        secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        region: "us-east-1",
    };
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn headers(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
            .collect()
    }

    /// "GET Object" in Amazon's documentation of the `Authorization`
    /// header: the same keys, request and date give the same signature.
    #[test]
    fn matches_amazons_get_object_example() {
        let headers = headers(&[
            ("host", "examplebucket.s3.amazonaws.com"),
            ("range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", "20130524T000000Z"),
        ]);
        let request = Canonical {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
            payload_hash: EMPTY_SHA256,
        };
        assert_eq!(
            authorization(&KEY, "20130524T000000Z", &request),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    /// "GET Bucket (List Objects)" in the same documentation: a query.
    #[test]
    fn matches_amazons_list_example() {
        let headers = headers(&[
            ("host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", "20130524T000000Z"),
        ]);
        let query = canonical_query(&[("prefix", "J"), ("max-keys", "2")]);
        assert_eq!(query, "max-keys=2&prefix=J");
        let request = Canonical {
            method: "GET",
            path: "/",
            query: &query,
            headers: &headers,
            payload_hash: EMPTY_SHA256,
        };
        let auth = authorization(&KEY, "20130524T000000Z", &request);
        assert!(
            auth.ends_with(
                "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
            ),
            "{auth}"
        );
    }

    #[test]
    fn encodes_as_sigv4_asks() {
        assert_eq!(encode("AZaz09-._~", false), "AZaz09-._~");
        assert_eq!(encode("a/b c", true), "a/b%20c");
        assert_eq!(encode("a/b c", false), "a%2Fb%20c");
        assert_eq!(encode("k=v:w+x", true), "k%3Dv%3Aw%2Bx");
        assert_eq!(encode("\u{e9}", true), "%C3%A9");
        assert_eq!(
            canonical_query(&[("uploads", ""), ("b", "x y"), ("a", "1")]),
            "a=1&b=x%20y&uploads="
        );
    }
}
