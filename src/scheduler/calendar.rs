//! Map local clock labels to instants consistently for cron and reminders.
use super::Cron;
use anyhow::{Result, ensure};
use jiff::{
    Timestamp,
    civil::{Date, DateTime},
    tz::{AmbiguousOffset, TimeZone},
};

pub(crate) fn zone(name: &str) -> Result<TimeZone> {
    ensure!(
        !name.is_empty()
            && name.len() <= 255
            && name.split('/').all(|part| !part.is_empty()
                && !part.starts_with('.')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-+.".contains(&b))),
        "invalid timezone name"
    );
    let tz = TimeZone::get(name)?;
    ensure!(tz.iana_name().is_some(), "expected an IANA time zone");
    Ok(tz)
}

pub(crate) fn local(zone: &TimeZone, at: u64) -> Option<DateTime> {
    Some(zone.to_datetime(Timestamp::from_second(at.try_into().ok()?).ok()?))
}

pub(crate) fn display(at: u64, name: &str) -> String {
    match zone(name).ok().and_then(|tz| local(&tz, at)) {
        Some(dt) => format!("{} {} {name}", dt.date(), dt.time()),
        None => format!("{at} (Unix)"),
    }
}

fn resolve(tz: &TimeZone, date: Date, minute: u16) -> Option<u64> {
    if minute >= 1440 {
        return None;
    }
    let dt = date.at((minute / 60) as i8, (minute % 60) as i8, 0, 0);
    let ambiguous = tz.to_ambiguous_timestamp(dt);
    let gap = matches!(ambiguous.offset(), AmbiguousOffset::Gap { .. });
    let earlier = ambiguous.earlier().ok()?;
    // A spring gap is collapsed onto its first valid minute (02:30 -> 03:00,
    // not 03:30). A fall fold is represented by its first occurrence only.
    let at = if gap {
        tz.following(earlier).next()?.timestamp()
    } else {
        earlier
    };
    at.as_second().try_into().ok()
}

pub(crate) fn daily_after(tz: &TimeZone, after: u64, minute: u16) -> Option<u64> {
    let date = local(tz, after)?.date();
    if let Some(candidate) = resolve(tz, date, minute)
        && candidate > after
    {
        return Some(candidate);
    }
    resolve(tz, date.tomorrow().ok()?, minute)
}

impl Cron {
    pub(super) fn matches_date(&self, date: Date) -> bool {
        let weekday = date.weekday().to_sunday_zero_offset() as u64;
        let dow = self.weekday.has(weekday) || (weekday == 0 && self.weekday.has(7));
        let dom = self.day.has(date.day() as u64);
        self.month.has(date.month() as u64)
            && if self.day.star || self.weekday.star {
                dom && dow
            } else {
                dom || dow
            }
    }

    fn minutes(&self) -> impl DoubleEndedIterator<Item = u16> + '_ {
        (0..24u16)
            .filter(|h| self.hour.has((*h).into()))
            .flat_map(|h| {
                (0..60u16)
                    .filter(|m| self.minute.has((*m).into()))
                    .map(move |m| h * 60 + m)
            })
    }

    // Bounds are exclusive at the last claim and inclusive at the current
    // instant. Only one result per window, even across a clock change.
    pub(super) fn latest(&self, tz: &TimeZone, after: u64, through: u64) -> Option<u64> {
        if after >= through {
            return None;
        }
        let mut date = local(tz, through)?.date();
        let first = local(tz, after)?.date();
        while date >= first {
            if self.matches_date(date) {
                for minute in self.minutes().rev() {
                    if let Some(at) = resolve(tz, date, minute)
                        && at <= through
                    {
                        return (at > after).then_some(at);
                    }
                }
            }
            date = date.yesterday().ok()?;
        }
        None
    }
}

impl Cron {
    /// Beyond eight years even Feb 29 has recurred across a century boundary.
    pub(crate) fn next_after(&self, tz: &TimeZone, after: u64) -> Option<u64> {
        let mut date = local(tz, after)?.date();
        for _ in 0..=366 * 8 {
            if self.matches_date(date) {
                for minute in self.minutes() {
                    if let Some(at) = resolve(tz, date, minute)
                        && at > after
                    {
                        return Some(at);
                    }
                }
            }
            date = date.tomorrow().ok()?;
        }
        None
    }

    pub(crate) fn prompt_frequency_allowed(&self) -> bool {
        let mut minutes = self.minutes();
        let Some(first) = minutes.next() else {
            return false;
        };
        let mut previous = first;
        for minute in minutes {
            if minute - previous < 15 {
                return false;
            }
            previous = minute;
        }
        if 1440 + first - previous >= 15 {
            return true;
        }
        // Check midnight only when adjacent calendar dates may both match.
        let mut date = jiff::civil::date(2000, 1, 1);
        let mut matched = false;
        for _ in 0..146097 {
            let today = self.matches_date(date);
            if matched && today {
                return false;
            }
            matched = today;
            date = date.tomorrow().unwrap();
        }
        true
    }
}
