//! When a certificate ends, read from its DER.
//!
//! The one field of a certificate the node reports (`notAfter`, see
//! [`not_after`]) is found by walking the few elements before it, as RFC 5280
//! lays them out, so that no X.509 parser is a dependency of the build. Nothing
//! else of the certificate is read, and nothing of it is checked: rustls has
//! done that by the time the node serves it.

/// The element at the start of `input`: its tag, its content and what follows
/// it. `None` for a length that is not DER's or runs past the input.
fn element(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let size = usize::from(first & 0x7f);
        // Four bytes of length are 4 GiB: more than a certificate.
        if size == 0 || size > 4 || rest.len() < size {
            return None;
        }
        let (bytes, rest) = rest.split_at(size);
        let length = bytes
            .iter()
            .fold(0usize, |length, &byte| length << 8 | usize::from(byte));
        (length, rest)
    };
    (rest.len() >= length).then(|| {
        let (content, after) = rest.split_at(length);
        (tag, content, after)
    })
}

/// The day number of a date of the proleptic Gregorian calendar, counted from
/// 1970-01-01 (Howard Hinnant's `days_from_civil`).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// A `UTCTime` (`YYMMDDHHMMSSZ`) or a `GeneralizedTime` (`YYYYMMDDHHMMSSZ`) as
/// Unix seconds.
fn time(tag: u8, text: &[u8]) -> Option<u64> {
    let digits = text.strip_suffix(b"Z")?;
    if !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let number = |from: usize, to: usize| -> Option<i64> {
        std::str::from_utf8(digits.get(from..to)?)
            .ok()?
            .parse()
            .ok()
    };
    let (year, rest) = match (tag, digits.len()) {
        // RFC 5280: a two-digit year of 50 or more is in the 1900s.
        (0x17, 12) => (
            number(0, 2)? + if number(0, 2)? >= 50 { 1900 } else { 2000 },
            2,
        ),
        (0x18, 14) => (number(0, 4)?, 4),
        _ => return None,
    };
    let (month, day) = (number(rest, rest + 2)?, number(rest + 2, rest + 4)?);
    let (hour, minute, second) = (
        number(rest + 4, rest + 6)?,
        number(rest + 6, rest + 8)?,
        number(rest + 8, rest + 10)?,
    );
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let seconds = days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second;
    u64::try_from(seconds).ok()
}

/// When the certificate in `der` ends (`notAfter`), in Unix seconds; `None` for
/// bytes that are not a certificate laid out as RFC 5280 says.
pub(crate) fn not_after(der: &[u8]) -> Option<u64> {
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signature }
    let (0x30, certificate, _) = element(der)? else {
        return None;
    };
    // TBSCertificate ::= SEQUENCE { [0] version OPTIONAL, serialNumber,
    //   signature, issuer, validity, ... }
    let (0x30, tbs, _) = element(certificate)? else {
        return None;
    };
    let (mut tag, _, mut rest) = element(tbs)?;
    if tag == 0xa0 {
        (tag, _, rest) = element(rest)?;
    }
    // The serial number, the signature algorithm and the issuer.
    if tag != 0x02 {
        return None;
    }
    for expected in [0x30, 0x30] {
        let (tag, _, after) = element(rest)?;
        if tag != expected {
            return None;
        }
        rest = after;
    }
    // Validity ::= SEQUENCE { notBefore Time, notAfter Time }
    let (0x30, validity, _) = element(rest)? else {
        return None;
    };
    let (_, _, after_start) = element(validity)?;
    let (tag, end, _) = element(after_start)?;
    time(tag, end)
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair, date_time_ymd};

    use super::*;

    /// A self-signed certificate that ends at the given time, DER.
    fn certificate(end: (i32, u8, u8)) -> Vec<u8> {
        let mut params = CertificateParams::new(vec!["node".to_owned()]).expect("parameters");
        params.not_before = date_time_ymd(2020, 1, 1);
        params.not_after = date_time_ymd(end.0, end.1, end.2);
        let key = KeyPair::generate().expect("a key");
        params
            .self_signed(&key)
            .expect("a certificate")
            .der()
            .to_vec()
    }

    #[test]
    fn a_certificate_ends_when_it_says() {
        for (end, want) in [
            // A UTCTime, either side of the turn of the century of its two
            // digits, and the last day it can hold.
            ((2000, 1, 1), 946_684_800),
            ((2030, 1, 1), 1_893_456_000),
            ((2049, 12, 31), 2_524_521_600),
            // A GeneralizedTime, from 2050, a leap day, and far on.
            ((2050, 1, 1), 2_524_608_000),
            ((2052, 2, 29), 2_592_777_600),
            ((2100, 3, 1), 4_107_542_400),
        ] {
            assert_eq!(not_after(&certificate(end)), Some(want), "{end:?}");
        }
    }

    #[test]
    fn what_is_not_a_certificate_ends_never() {
        let good = certificate((2030, 1, 1));
        assert_eq!(not_after(&[]), None);
        assert_eq!(not_after(b"-----BEGIN CERTIFICATE-----"), None);
        // Every cut of a certificate, and a byte of its front changed: an
        // answer or nothing, and never a panic.
        for cut in 0..good.len() {
            let _ = not_after(&good[..cut]);
        }
        for at in 0..60 {
            let mut bad = good.clone();
            bad[at] ^= 0xff;
            let _ = not_after(&bad);
        }
        assert_eq!(not_after(&good[..good.len() / 2]), None);
    }

    #[test]
    fn times_are_read_as_utc_and_a_bad_one_is_refused() {
        // Two digits of year: 50 to 99 are the 1900s, 00 to 49 the 2000s.
        assert_eq!(time(0x17, b"700101000000Z"), Some(0));
        assert_eq!(time(0x17, b"991231235959Z"), Some(946_684_799));
        assert_eq!(
            time(0x17, b"691231235959Z"),
            None,
            "69 is 1969, before the epoch"
        );
        assert_eq!(time(0x17, b"491231235959Z"), Some(2_524_607_999));
        assert_eq!(time(0x17, b"7001010000Z"), None, "without its seconds");
        assert_eq!(
            time(0x17, b"20300101000000Z"),
            None,
            "a year of four digits"
        );
        assert_eq!(time(0x17, b"700101000000"), None, "without its Z");
        assert_eq!(time(0x18, b"19691231235959Z"), None, "before 1970");
        assert_eq!(time(0x18, b"20301301000000Z"), None, "a month of 13");
        assert_eq!(time(0x18, b"20300101000000+0100"), None, "an offset");
        assert_eq!(time(0x18, b"20300101000000Z"), Some(1_893_456_000));
        assert_eq!(time(0x18, b"2030010100000xZ"), None);
    }
}
