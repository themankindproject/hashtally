//! The kept set: [`plan`] and what it returns. The rules are in the [parent
//! module](super).

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::Policy;
use crate::archive::checkpoints::Point;

const DAY: u64 = 86_400;

/// Whole seconds since the epoch (the archive's times are to the second on S3);
/// 0 for a time before it.
fn secs(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// The number of the day a time is in, counted from 1970-01-01.
fn day_number(secs: u64) -> i64 {
    i64::try_from(secs / DAY).unwrap_or(i64::MAX)
}

/// Days from 1970-01-01 to a date of the proleptic Gregorian calendar
/// (Howard Hinnant's `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = i64::from((month + 9) % 12); // March is 0
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The date of a day number counted from 1970-01-01 (`civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 31,
    }
}

/// The calendar month a time is in, as one number.
fn month_of(secs: u64) -> u64 {
    let (year, month, _) = civil_from_days(day_number(secs));
    (year * 12 + i64::from(month) - 1) as u64
}

/// The time `months` calendar months before `secs`, at the same time of day;
/// on the last day of a shorter month when there is no such day (31 March less
/// a month is 28 or 29 February).
fn months_before(secs: u64, months: u32) -> u64 {
    let (year, month, day) = civil_from_days(day_number(secs));
    let total = year * 12 + i64::from(month) - 1 - i64::from(months);
    let (year, month) = (total.div_euclid(12), (total.rem_euclid(12) + 1) as u32);
    let day = day.min(days_in_month(year, month));
    let days = days_from_civil(year, month, day);
    u64::try_from(days).map_or(0, |d| d * DAY + secs % DAY)
}

/// Why a checkpoint is kept. A checkpoint may be kept for several reasons.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "five reasons that hold independently"
)]
pub struct Why {
    /// It was written within the window (and the margin).
    pub window: bool,
    /// It is the newest written before the window, which a restore to the
    /// window's first moments starts from; or one written after it that
    /// cannot be restored from (see [`plan`]), and kept beside it.
    pub anchor: bool,
    /// It is the last of its UTC day, and within the daily retention.
    pub daily: bool,
    /// It is the last of its UTC month, and within the monthly retention.
    pub monthly: bool,
    /// It is the newest checkpoint of the archive.
    pub newest: bool,
}

impl Why {
    fn any(self) -> bool {
        self.window || self.anchor || self.daily || self.monthly || self.newest
    }
}

/// A checkpoint the policy keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keep {
    /// The key of its description.
    pub key: String,
    /// The log position it is as of.
    pub index: u64,
    /// The term of that position.
    pub term: u64,
    /// When its description was written, by the archive's clock.
    pub modified: SystemTime,
    /// Why it is kept.
    pub why: Why,
}

/// What the policy keeps of an archive at a moment: the checkpoints, and how
/// much of the log.
///
/// The keys of a listing sort as the positions they name, and so do the
/// checkpoints here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kept {
    now: SystemTime,
    window: Duration,
    checkpoints: Vec<Keep>,
    floor: Option<u64>,
}

impl Kept {
    /// The checkpoints kept, in log order.
    #[must_use]
    pub fn checkpoints(&self) -> &[Keep] {
        &self.checkpoints
    }

    /// Whether the description under `key` is kept.
    #[must_use]
    pub fn keeps(&self, key: &str) -> bool {
        self.checkpoints
            .binary_search_by(|k| k.key.as_str().cmp(key))
            .is_ok()
    }

    /// The position below which no log is kept: the log after it is, to the
    /// end of the archive, and a chunk of it that ends at or below it is not
    /// needed. `None` when the whole log is kept: no checkpoint is older than
    /// the window yet, so the first restore may start from nothing.
    #[must_use]
    pub fn log_floor(&self) -> Option<u64> {
        self.floor
    }

    /// The moment the window opens, by the archive's clock: the time a restore
    /// to a time may go back to. The archive keeps an hour more
    /// ([`Policy::margin`]).
    #[must_use]
    pub fn window_start(&self) -> SystemTime {
        self.now.checked_sub(self.window).unwrap_or(UNIX_EPOCH)
    }

    /// The checkpoint a restore to the log position `position` starts from,
    /// when the archive promises it: the newest kept checkpoint at or before
    /// the position, provided that the log from it to the position is kept
    /// (the position is at or above [`log_floor`](Self::log_floor)) or none is
    /// needed (the position is the checkpoint's own). `None` for a position
    /// that no promise covers: below every kept checkpoint, or between a daily
    /// or a monthly checkpoint and the next, outside the window.
    ///
    /// The log must also reach the position: the archive's end is the other
    /// limit, and [`log::cover`](crate::archive::log::cover) reports it.
    #[must_use]
    pub fn checkpoint_for(&self, position: u64) -> Option<&Keep> {
        let at = self.checkpoints.partition_point(|k| k.index <= position);
        let best = self.checkpoints[..at].last()?;
        match self.floor {
            Some(floor) if position < floor => (best.index == position).then_some(best),
            _ => Some(best),
        }
    }
}

/// What `policy` keeps of the checkpoints in `points` (the descriptions, as
/// [`checkpoints::list`](crate::archive::checkpoints::list) gives them), at
/// `now` by the archive's clock. Pure: the same listing and moment give the
/// same set whoever asks, which is what lets two collectors both delete from
/// it, and a restore plan from it.
///
/// `usable` says whether a checkpoint can be restored from: a description
/// whose objects are not all there cannot, and must not be the anchor, or the
/// window's first moments would have nothing to start from. Such a checkpoint
/// is kept all the same (an object may come back with the next upload), and the
/// anchor is the newest usable one before it. Pass `|_| true` when nothing is
/// known to be missing.
pub fn plan<'a>(
    points: impl IntoIterator<Item = &'a Point>,
    now: SystemTime,
    policy: &Policy,
    usable: impl Fn(&Point) -> bool,
) -> Kept {
    let mut sorted: Vec<&Point> = points.into_iter().collect();
    sorted.sort_unstable_by_key(|p| (p.index, p.term));
    let mut why = vec![Why::default(); sorted.len()];
    let t = secs(now);
    let start = t.saturating_sub((policy.window + policy.margin).as_secs());

    for (p, w) in sorted.iter().zip(&mut why) {
        w.window = secs(p.modified) >= start;
    }
    // The anchor: the highest position among the checkpoints written before the
    // window. Every position of the window is at or above it, since a checkpoint
    // is as of a moment before its description was written.
    let mut floor = None;
    for (p, w) in sorted.iter().zip(&mut why).rev() {
        if secs(p.modified) < start {
            w.anchor = true;
            if usable(p) {
                floor = Some(p.index);
                break;
            }
        }
    }
    if !policy.daily.is_zero() {
        let cutoff = t.saturating_sub(policy.daily.as_secs());
        last_of(&sorted, &mut why, cutoff, |s| s / DAY, |w| &mut w.daily);
    }
    if policy.monthly > 0 {
        let cutoff = months_before(t, policy.monthly);
        last_of(&sorted, &mut why, cutoff, month_of, |w| &mut w.monthly);
    }
    if let Some(w) = why.last_mut() {
        w.newest = true;
    }

    let checkpoints = sorted
        .iter()
        .zip(why)
        .filter(|(_, w)| w.any())
        .map(|(p, why)| Keep {
            key: p.key.clone(),
            index: p.index,
            term: p.term,
            modified: p.modified,
            why,
        })
        .collect();
    Kept {
        now,
        window: policy.window,
        checkpoints,
        floor,
    }
}

/// Mark the last checkpoint of each period (`period` maps a time to the number
/// of its period) that was written at or after `cutoff`.
fn last_of(
    sorted: &[&Point],
    why: &mut [Why],
    cutoff: u64,
    period: impl Fn(u64) -> u64,
    mark: impl Fn(&mut Why) -> &mut bool,
) {
    let mut last: HashMap<u64, usize> = HashMap::new();
    for (i, p) in sorted.iter().enumerate() {
        last.insert(period(secs(p.modified)), i);
    }
    for &i in last.values() {
        if secs(sorted[i].modified) >= cutoff {
            *mark(&mut why[i]) = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::archive::checkpoints::{Position, point_key};

    const START_2027: u64 = 1_798_761_600; // 2027-01-01T00:00:00Z
    const HOUR: u64 = 3600;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn point(index: u64, modified: u64) -> Point {
        Point {
            key: point_key(Position {
                term: 1,
                node: 1,
                index,
            }),
            index,
            term: 1,
            modified: at(modified),
        }
    }

    fn indexes(kept: &Kept) -> Vec<u64> {
        kept.checkpoints().iter().map(|k| k.index).collect()
    }

    #[test]
    fn calendar_arithmetic_matches_known_dates() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2027, 1, 1) as u64 * DAY, START_2027);
        for days in [-1, 0, 59, 60, 11_016, 11_017, 20_000, 24_000, 47_540] {
            let (y, m, d) = civil_from_days(days);
            assert_eq!(days_from_civil(y, m, d), days);
        }
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        // 31 March less a month is the last day of February.
        let march_31 = days_from_civil(2028, 3, 31) as u64 * DAY + 5 * HOUR;
        assert_eq!(
            months_before(march_31, 1),
            days_from_civil(2028, 2, 29) as u64 * DAY + 5 * HOUR
        );
        let march_31 = days_from_civil(2027, 3, 31) as u64 * DAY;
        assert_eq!(
            months_before(march_31, 1),
            days_from_civil(2027, 2, 28) as u64 * DAY
        );
        // Twelve months before a leap day is the day before the 1st of March.
        let leap_day = days_from_civil(2028, 2, 29) as u64 * DAY + 1;
        assert_eq!(
            months_before(leap_day, 12),
            days_from_civil(2027, 2, 28) as u64 * DAY + 1
        );
        // Across a year, and before the epoch.
        let jan = days_from_civil(2027, 1, 15) as u64 * DAY;
        assert_eq!(
            months_before(jan, 13),
            days_from_civil(2025, 12, 15) as u64 * DAY
        );
        assert_eq!(months_before(DAY, 24), 0);
        assert_eq!(month_of(START_2027), 2027 * 12);
        assert_eq!(month_of(START_2027 - 1), 2026 * 12 + 11);
    }

    #[test]
    fn an_archive_younger_than_the_window_keeps_everything_and_all_the_log() {
        let now = START_2027 + 3 * DAY;
        let points: Vec<Point> = (0..10).map(|i| point(100 + i, now - i * HOUR)).collect();
        let kept = plan(&points, at(now), &Policy::default(), |_| true);
        assert_eq!(kept.checkpoints().len(), 10);
        assert_eq!(
            kept.log_floor(),
            None,
            "no checkpoint is older than the window"
        );
        assert!(kept.checkpoints().iter().all(|k| k.why.window));
        // Any position from the first checkpoint on is restorable.
        assert_eq!(kept.checkpoint_for(100).map(|k| k.index), Some(100));
        assert_eq!(kept.checkpoint_for(250).map(|k| k.index), Some(109));
        assert!(
            kept.checkpoint_for(99).is_none(),
            "nothing before the first"
        );
    }

    #[test]
    fn the_anchor_is_the_newest_checkpoint_written_before_the_window() {
        let policy = Policy {
            daily: Duration::ZERO,
            monthly: 0,
            ..Policy::default()
        };
        let now = START_2027 + 40 * DAY;
        let edge = now - (14 * DAY + HOUR); // where the window opens
        let points = vec![
            point(10, edge - 3 * HOUR),
            point(20, edge - 2 * HOUR),
            point(30, edge - 1), // the anchor: a second before
            point(40, edge),     // the first inside
            point(50, now - HOUR),
        ];
        let kept = plan(&points, at(now), &policy, |_| true);
        assert_eq!(indexes(&kept), [30, 40, 50]);
        assert_eq!(kept.log_floor(), Some(30));
        let why: Vec<_> = kept.checkpoints().iter().map(|k| k.why).collect();
        assert!(why[0].anchor && !why[0].window);
        assert!(why[1].window && !why[1].anchor);
        assert!(why[2].window && why[2].newest);
        // The window promises every position from the anchor's; below it, only
        // the kept checkpoints' own.
        assert_eq!(kept.checkpoint_for(30).map(|k| k.index), Some(30));
        assert_eq!(kept.checkpoint_for(35).map(|k| k.index), Some(30));
        assert_eq!(kept.checkpoint_for(45).map(|k| k.index), Some(40));
        assert_eq!(kept.checkpoint_for(1_000).map(|k| k.index), Some(50));
        assert!(kept.checkpoint_for(29).is_none());
        assert!(kept.checkpoint_for(10).is_none(), "10 is not kept");
        assert!(kept.keeps(&point(40, 0).key));
        assert!(!kept.keeps(&point(20, 0).key));
        assert_eq!(kept.window_start(), at(now - 14 * DAY));
    }

    #[test]
    fn the_newest_checkpoint_is_kept_however_old() {
        let now = START_2027 + 400 * DAY;
        for policy in [
            Policy::default(),
            Policy {
                daily: Duration::ZERO,
                monthly: 0,
                ..Policy::default()
            },
        ] {
            let points = vec![point(5, START_2027), point(9, START_2027 + DAY)];
            let kept = plan(&points, at(now), &policy, |_| true);
            let newest = kept.checkpoints().last().expect("a checkpoint");
            assert_eq!(newest.index, 9);
            assert!(newest.why.newest && newest.why.anchor);
            assert_eq!(
                plan(&points[..0], at(now), &policy, |_| true).checkpoints(),
                []
            );
        }
    }

    #[test]
    fn an_anchor_that_cannot_be_restored_from_is_kept_and_the_one_before_it_too() {
        let policy = Policy {
            daily: Duration::ZERO,
            monthly: 0,
            ..Policy::default()
        };
        let now = START_2027 + 40 * DAY;
        let edge = now - (14 * DAY + HOUR);
        let points = vec![
            point(10, edge - 3 * HOUR),
            point(20, edge - 2 * HOUR),
            point(30, edge - HOUR),
            point(40, edge + HOUR),
        ];
        let broken = point(30, 0).key;
        let kept = plan(&points, at(now), &policy, |p| p.key != broken);
        assert_eq!(indexes(&kept), [20, 30, 40]);
        assert_eq!(
            kept.log_floor(),
            Some(20),
            "the log is kept from the usable one"
        );
        // Nothing usable before the window: all the log is kept.
        let none = plan(&points, at(now), &policy, |p| p.index >= 40);
        assert_eq!(none.log_floor(), None);
        assert_eq!(indexes(&none), [10, 20, 30, 40]);
    }

    #[test]
    fn a_checkpoint_written_out_of_order_does_not_move_the_floor_below_it() {
        let policy = Policy {
            daily: Duration::ZERO,
            monthly: 0,
            ..Policy::default()
        };
        let now = START_2027 + 40 * DAY;
        let edge = now - (14 * DAY + HOUR);
        // A node that lagged wrote position 90 after position 100.
        let points = vec![
            point(80, edge - 5 * HOUR),
            point(100, edge - 4 * HOUR),
            point(90, edge - 3 * HOUR),
            point(110, edge + HOUR),
        ];
        let kept = plan(&points, at(now), &policy, |_| true);
        assert_eq!(
            kept.log_floor(),
            Some(100),
            "the highest position before the window"
        );
        assert_eq!(indexes(&kept), [100, 110]);
    }

    /// A calendar written out the long way, to check [`plan`] against: the
    /// date and the time of day of each moment, which no arithmetic of epoch
    /// seconds went into.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Civil {
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
    }

    impl Civil {
        fn month_length(year: i32, month: u32) -> u32 {
            let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            match month {
                1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
                4 | 6 | 9 | 11 => 30,
                _ if leap => 29,
                _ => 28,
            }
        }

        fn plus_minutes(mut self, minutes: u32) -> Self {
            self.minute += minutes;
            while self.minute >= 60 {
                self.minute -= 60;
                self.hour += 1;
            }
            if self.hour >= 24 {
                self.hour -= 24;
                self.day += 1;
            }
            if self.day > Self::month_length(self.year, self.month) {
                self.day = 1;
                self.month += 1;
            }
            if self.month > 12 {
                self.month = 1;
                self.year += 1;
            }
            self
        }

        /// The same moment `months` calendar months before, the day clamped.
        fn minus_months(self, months: u32) -> Self {
            let total = self.year * 12 + self.month.cast_signed() - 1 - months.cast_signed();
            let (year, month) = (total.div_euclid(12), (total.rem_euclid(12) + 1) as u32);
            Self {
                year,
                month,
                day: self.day.min(Self::month_length(year, month)),
                ..self
            }
        }
    }

    /// The expected kept set of a simulated archive, by the rules in words:
    /// each rule by a pass of its own over the checkpoints, with no code of
    /// [`plan`]'s.
    fn expected(
        points: &[(Point, Civil)],
        now: (u64, Civil),
        policy: &Policy,
    ) -> (BTreeSet<u64>, Option<u64>) {
        let (now_secs, now_civil) = now;
        let age = |p: &Point| now_secs.saturating_sub(secs(p.modified));
        let window = (policy.window + policy.margin).as_secs();
        let mut kept = BTreeSet::new();
        for (p, _) in points {
            if age(p) <= window {
                kept.insert(p.index);
            }
        }
        let anchor = points
            .iter()
            .filter(|(p, _)| age(p) > window)
            .map(|(p, _)| p.index)
            .max();
        kept.extend(anchor);
        kept.extend(points.iter().map(|(p, _)| p.index).max());
        let monthly_cutoff = now_civil.minus_months(policy.monthly);
        // The last checkpoint of each calendar day and month, by the dates the
        // checkpoints were given.
        let mut day_last: HashMap<(i32, u32, u32), u64> = HashMap::new();
        let mut month_last: HashMap<(i32, u32), u64> = HashMap::new();
        for (p, c) in points {
            let day = day_last.entry((c.year, c.month, c.day)).or_default();
            *day = (*day).max(p.index);
            let month = month_last.entry((c.year, c.month)).or_default();
            *month = (*month).max(p.index);
        }
        for (p, civil) in points {
            let last_of_day = day_last[&(civil.year, civil.month, civil.day)] == p.index;
            let last_of_month = month_last[&(civil.year, civil.month)] == p.index;
            if last_of_day && !policy.daily.is_zero() && age(p) <= policy.daily.as_secs() {
                kept.insert(p.index);
            }
            if last_of_month && policy.monthly > 0 && *civil >= monthly_cutoff {
                kept.insert(p.index);
            }
        }
        (kept, anchor)
    }

    /// A checkpoint every 15 minutes for three years from 2027-01-01 (the
    /// calendar has a leap day in it), and the kept set of 40 moments, from the
    /// first day to the end, each against the rules done the long way.
    #[test]
    fn three_simulated_years_keep_exactly_what_the_rules_name() {
        let mut civil = Civil {
            year: 2027,
            month: 1,
            day: 1,
            hour: 0,
            minute: 0,
        };
        let total: u64 = 3 * 365 * 96 + 96; // three years, one a leap year
        let mut points = Vec::new();
        for i in 0..total {
            points.push((point(1_000 + i * 37, START_2027 + i * 900), civil));
            civil = civil.plus_minutes(15);
        }
        // Expected sizes of the full policy in the steady state: the window,
        // then a daily from there to 35 days, then twelve months.
        let policy = Policy::default();
        let mut sizes = Vec::new();
        for k in 0..40u64 {
            let j = (total - 1) * k / 39;
            let (p, c) = &points[j as usize];
            let now = (secs(p.modified) + 300, c.plus_minutes(5));
            let kept = plan(points.iter().map(|(p, _)| p), at(now.0), &policy, |_| true);
            let (want, anchor) = expected(&points, now, &policy);
            let got: BTreeSet<u64> = kept.checkpoints().iter().map(|k| k.index).collect();
            assert_eq!(got, want, "at {:?}", now.1);
            assert_eq!(kept.log_floor(), anchor, "the floor at {:?}", now.1);
            sizes.push((now.1, got.len()));
        }
        // The last moment, 2029-12-31 23:50: the window opens at 2029-12-17 22:50
        // (1,348 checkpoints) and the anchor is before it; the days from 11-27 to
        // 12-16 are 20 more; of the months, December is in the window and November
        // is a day, so January to October add 10.
        let (when, size) = *sizes.last().expect("sizes");
        assert_eq!(size, 1_348 + 1 + 20 + 10, "{size} kept at {when:?}");
        // A policy that keeps nothing but the window.
        let narrow = Policy {
            daily: Duration::ZERO,
            monthly: 0,
            ..policy
        };
        let (p, c) = &points[points.len() - 1];
        let now = (secs(p.modified) + 300, c.plus_minutes(5));
        let kept = plan(points.iter().map(|(p, _)| p), at(now.0), &narrow, |_| true);
        let (want, _) = expected(&points, now, &narrow);
        let got: BTreeSet<u64> = kept.checkpoints().iter().map(|k| k.index).collect();
        assert_eq!(got, want);
        assert_eq!(got.len(), 1_348 + 1);
    }
}
