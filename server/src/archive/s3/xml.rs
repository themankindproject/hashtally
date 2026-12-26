//! The little XML S3 speaks: elements with no attributes, found by name. A
//! response is a few kilobytes of lists and codes, and this reads just that.

use std::borrow::Cow;

/// The content of the first `<name>` element of `xml`, and what follows it.
fn element<'a>(xml: &'a str, name: &str) -> Option<(&'a str, &'a str)> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some((&xml[start..end], &xml[end + close.len()..]))
}

/// The text of the first `<name>` element, with its entities decoded.
pub(super) fn text<'a>(xml: &'a str, name: &str) -> Option<Cow<'a, str>> {
    element(xml, name).map(|(inner, _)| unescape(inner))
}

/// The content of every `<name>` element, in order, undecoded.
pub(super) fn elements<'a>(xml: &'a str, name: &'a str) -> impl Iterator<Item = &'a str> {
    let mut rest = xml;
    std::iter::from_fn(move || {
        let (inner, after) = element(rest, name)?;
        rest = after;
        Some(inner)
    })
}

/// The longest entity, `&` and `;` included: `&#x10FFFF;`.
const MAX_ENTITY: usize = 10;

/// Decode `&amp;`, `&lt;`, `&gt;`, `&quot;`, `&apos;` and numeric references. A
/// `&` that starts none of them stays as it is.
fn unescape(s: &str) -> Cow<'_, str> {
    if !s.contains('&') {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        // An entity is short: the longest is `#x10FFFF`. Looking for its end
        // no further than that keeps a text of many `&` and no `;` linear (it
        // was a search to the end of the text from each `&`).
        let end = rest.bytes().take(MAX_ENTITY).position(|b| b == b';');
        let decoded = end.and_then(|end| {
            let c = match &rest[1..end] {
                "amp" => '&',
                "lt" => '<',
                "gt" => '>',
                "quot" => '"',
                "apos" => '\'',
                e => {
                    let code = match e.strip_prefix("#x") {
                        Some(hex) => u32::from_str_radix(hex, 16).ok(),
                        None => e.strip_prefix('#').and_then(|d| d.parse().ok()),
                    };
                    char::from_u32(code?)?
                }
            };
            Some((c, end + 1))
        });
        if let Some((c, used)) = decoded {
            out.push(c);
            rest = &rest[used..];
        } else {
            out.push('&');
            rest = &rest[1..];
        }
    }
    out.push_str(rest);
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LISTING: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><Prefix>p/</Prefix><KeyCount>2</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken><Contents><Key>p/a&amp;b</Key><LastModified>2013-05-24T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag><Size>12</Size><StorageClass>STANDARD</StorageClass></Contents><Contents><Key>p/c</Key><LastModified>2013-05-25T00:00:00.000Z</LastModified><Size>0</Size></Contents></ListBucketResult>"#;

    #[test]
    fn finds_scalars_and_lists() {
        assert_eq!(text(LISTING, "IsTruncated").as_deref(), Some("true"));
        assert_eq!(
            text(LISTING, "NextContinuationToken").as_deref(),
            Some("1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=")
        );
        assert_eq!(text(LISTING, "Missing"), None);
        let keys: Vec<_> = elements(LISTING, "Contents")
            .map(|c| {
                (
                    text(c, "Key").unwrap().into_owned(),
                    text(c, "Size").unwrap().into_owned(),
                )
            })
            .collect();
        assert_eq!(
            keys,
            [
                ("p/a&b".to_owned(), "12".to_owned()),
                ("p/c".to_owned(), "0".to_owned())
            ]
        );
        // `Key` is not `KeyCount`.
        assert_eq!(text(LISTING, "Key").as_deref(), Some("p/a&b"));
    }

    #[test]
    fn decodes_entities() {
        assert_eq!(unescape("plain"), "plain");
        assert_eq!(unescape("a&lt;b&gt;&amp;&quot;&apos;"), "a<b>&\"'");
        assert_eq!(unescape("&#65;&#x42;&#x1F600;"), "AB😀");
        // Not entities: left alone.
        assert_eq!(
            unescape("a & b &c; &#xZZ; &#1114112; tail&"),
            "a & b &c; &#xZZ; &#1114112; tail&"
        );
    }

    /// A page of nothing but `&`, which a service could send (a page may be 16
    /// MiB), was read in time that grows with the square of its length.
    #[test]
    fn a_text_of_ampersands_with_no_semicolon_is_decoded_in_linear_time() {
        // A mebibyte: the quadratic reading took half a minute over it, this
        // a tenth of a second, even in a build with no optimization.
        let text = "&".repeat(1 << 20);
        let started = std::time::Instant::now();
        assert_eq!(unescape(&text), text);
        let doubled = format!("<Key>{}</Key>", "&amp;".repeat(1 << 18));
        assert_eq!(super::text(&doubled, "Key").unwrap().len(), 1 << 18);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
        // The longest entity is still one; one past it is not.
        assert_eq!(unescape("&#x10FFFF;"), "\u{10FFFF}");
        assert_eq!(unescape("&#x0000041;"), "&#x0000041;");
    }

    #[test]
    fn reads_an_error_body() {
        let body = "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>4442587FB7D0A2F9</RequestId></Error>";
        assert_eq!(text(body, "Code").as_deref(), Some("SlowDown"));
        assert_eq!(
            text(body, "Message").as_deref(),
            Some("Please reduce your request rate.")
        );
    }
}
