//! Times at the command line and in the log: RFC 3339 in, UTC out.
//!
//! The service has no calendar crate: the conversions are Howard Hinnant's
//! civil-date algorithms, which are exact for every date from 1970 on.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The days since 1970-01-01 of a date in the proleptic Gregorian calendar.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let shifted = (i64::from(month) + 9) % 12;
    let day_of_year = (153 * shifted + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The year, month and day of the day `days` after 1970-01-01.
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

const fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in(year: i64, month: u32) -> u32 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `at` as `2026-12-10T12:15:00.123Z`: UTC, to the millisecond.
#[must_use]
pub fn format(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let (secs, millis) = (since.as_secs(), since.subsec_millis());
    let (year, month, day) = civil_from_days(secs / 86_400);
    let of_day = secs % 86_400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60,
    )
}

/// A time as RFC 3339 writes it: `2026-12-10T12:15:00Z`, with a fraction of a second
/// if there is one (up to nine digits) and either `Z` or an offset from UTC
/// (`+05:30`). The zone is required: a time with none is nobody's.
///
/// # Errors
///
/// A message saying what is wrong with the text.
pub fn parse(text: &str) -> Result<SystemTime, String> {
    let bad = |why: &str| {
        format!("cannot read {text:?} as a time: {why} (write it as 2026-12-10T12:15:00Z)")
    };
    let b = text.as_bytes();
    // YYYY-MM-DDTHH:MM:SS
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return Err(bad(
            "the date and time are not in the form YYYY-MM-DDTHH:MM:SS",
        ));
    }
    let number = |from: usize, to: usize| -> Result<i64, String> {
        // None where the cut is inside a character of more than a byte.
        text.get(from..to)
            .filter(|digits| digits.bytes().all(|c| c.is_ascii_digit()))
            .ok_or_else(|| bad("a number has a character that is not a digit"))?
            .parse()
            .map_err(|_| bad("a number is too large"))
    };
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let (hour, minute, second) = (number(11, 13)?, number(14, 16)?, number(17, 19)?);
    if !(1970..=9999).contains(&year) {
        return Err(bad("the year is outside 1970 to 9999"));
    }
    let (month, day) = (month as u32, day as u32);
    if !(1..=12).contains(&month) || day < 1 || day > days_in(year, month) {
        return Err(bad("no such date"));
    }
    if hour > 23 || minute > 59 || second > 59 {
        return Err(bad("no such time of day"));
    }
    let mut at = 19;
    let mut nanos = 0u32;
    if b[at] == b'.' {
        let digits = b[at + 1..]
            .iter()
            .take_while(|c| c.is_ascii_digit())
            .count();
        if digits == 0 || digits > 9 {
            return Err(bad("the fraction of a second has one to nine digits"));
        }
        let fraction: u32 = text[at + 1..at + 1 + digits]
            .parse()
            .map_err(|_| bad("the fraction of a second is not a number"))?;
        nanos = fraction * 10u32.pow(9 - digits as u32);
        at += 1 + digits;
    }
    let offset = match &text[at..] {
        "Z" | "z" => 0,
        zone if zone.len() == 6
            && matches!(zone.as_bytes()[0], b'+' | b'-')
            && zone.as_bytes()[3] == b':' =>
        {
            let hours = number(at + 1, at + 3)?;
            let minutes = number(at + 4, at + 6)?;
            if hours > 23 || minutes > 59 {
                return Err(bad("no such offset"));
            }
            let seconds = hours * 3600 + minutes * 60;
            if zone.starts_with('-') {
                -seconds
            } else {
                seconds
            }
        }
        _ => return Err(bad("the zone is neither Z nor an offset such as +05:30")),
    };
    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - offset;
    u64::try_from(secs)
        .map(|secs| UNIX_EPOCH + Duration::new(secs, nanos))
        .map_err(|_| bad("it is before 1970"))
}

/// The Unix time in milliseconds, saturating.
#[must_use]
pub fn millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(secs: u64, millis: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(secs * 1000 + millis)
    }

    #[test]
    fn times_are_written_in_utc_and_read_back_whatever_the_zone() {
        for (secs, text) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (951_782_400, "2000-02-29T00:00:00.000Z"),
            (1_709_209_199, "2024-02-29T12:19:59.000Z"),
            (4_102_444_800, "2100-01-01T00:00:00.000Z"),
            (1_700_000_000, "2023-11-14T22:13:20.000Z"),
        ] {
            assert_eq!(format(at(secs, 0)), text);
            assert_eq!(parse(text).unwrap(), at(secs, 0), "{text}");
        }
        assert_eq!(format(at(1_700_000_000, 123)), "2023-11-14T22:13:20.123Z");
        assert_eq!(
            parse("2023-11-14T22:13:20.123Z").unwrap(),
            at(1_700_000_000, 123)
        );
        assert_eq!(
            parse("2023-11-14T22:13:20.5Z").unwrap(),
            at(1_700_000_000, 500)
        );
        assert_eq!(
            parse("2023-11-15T03:43:20+05:30").unwrap(),
            at(1_700_000_000, 0),
            "an offset east of UTC"
        );
        assert_eq!(
            parse("2023-11-14T17:13:20-05:00").unwrap(),
            at(1_700_000_000, 0),
            "an offset west of UTC"
        );
        assert_eq!(
            parse("2023-11-14t22:13:20z").unwrap(),
            at(1_700_000_000, 0),
            "the letters in lower case"
        );
    }

    #[test]
    fn text_that_is_not_a_time_is_refused_with_the_form_to_write() {
        for text in [
            "",
            "yesterday",
            "2023-11-14",
            "2023-11-14T22:13:20",
            "2023-11-14 22:13:20Z",
            "2023-13-14T22:13:20Z",
            "2023-02-29T22:13:20Z",
            "2023-11-31T22:13:20Z",
            "2023-11-14T24:13:20Z",
            "2023-11-14T22:60:20Z",
            "2023-11-14T22:13:60Z",
            "2023-11-14T22:13:20.Z",
            "2023-11-14T22:13:20.1234567890Z",
            "2023-11-14T22:13:20+5:30",
            "2023-11-14T22:13:20+24:00",
            "1969-12-31T23:59:59Z",
            "2023-1x-14T22:13:20Z",
            "2023-11-14T22:13:20Zjunk",
            // Characters of more than a byte, across each place the text is cut.
            "é023-11-14T22:13:20Z",
            "202é-11-14T22:13:20Z",
            "2023-é-14T22:13:20Z",
            "2023-11-14T22:13:0éZ",
            "2023-11-14T22:13:éZ",
            "2023-11-14T22:13:20é",
            "2023-11-14T22:13:20.5é",
            "2023-11-14T22:13:20+é:30",
            "2023-11-14T22:13:20+05:é",
        ] {
            let e = parse(text).expect_err(text);
            assert!(e.contains("2026-12-10T12:15:00Z"), "{text}: {e}");
        }
    }
}
