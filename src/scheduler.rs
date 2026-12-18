//! Timers produce queue entries, never prompt workers or send IMs directly.
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use tokio::{process::Command, sync::mpsc, task::JoinSet, time};
use tokio_util::sync::CancellationToken;

use crate::config::{Config, ScheduleConfig};

pub(crate) enum Timing {
    Every(Duration),
    Cron(Cron),
}

impl Timing {
    pub fn parse(job: &ScheduleConfig) -> Result<Self> {
        match (job.every_secs, &job.cron) {
            (Some(n), None) if n > 0 => Ok(Self::Every(Duration::from_secs(n))),
            (None, Some(expr)) => Ok(Self::Cron(Cron::parse(expr)?)),
            _ => bail!("set exactly one positive every_secs or five-field cron"),
        }
    }
}

// A bit per allowed value; remember leading stars for cron's DOM/DOW rule.
struct Field {
    bits: u64,
    star: bool,
}

impl Field {
    fn parse(s: &str, min: u32, max: u32, names: &[&str]) -> Result<Self> {
        let number = |word: &str| -> Result<u32> {
            if let Some(i) = names.iter().position(|n| n.eq_ignore_ascii_case(word)) {
                return Ok(min + i as u32);
            }
            ensure!(
                word.bytes().all(|b| b.is_ascii_digit()),
                "invalid cron value"
            );
            Ok(word.parse()?)
        };
        let mut bits = 0;
        for item in s.split(',') {
            let (range, step) = match item.split_once('/') {
                Some((range, step)) => {
                    ensure!(
                        step.bytes().all(|b| b.is_ascii_digit()),
                        "invalid cron step"
                    );
                    (range, step.parse::<u32>()?)
                }
                None => (item, 1),
            };
            let (lo, hi) = if range == "*" {
                (min, max)
            } else if let Some((a, b)) = range.split_once('-') {
                (number(a)?, number(b)?)
            } else {
                let value = number(range)?;
                (value, if item.contains('/') { max } else { value })
            };
            ensure!(
                min <= lo && lo <= hi && hi <= max && step > 0,
                "invalid cron range or step"
            );
            for value in (lo..=hi).step_by(step as usize) {
                bits |= 1u64 << value;
            }
        }
        Ok(Self {
            bits,
            star: s.starts_with('*'),
        })
    }

    fn has(&self, n: u64) -> bool {
        self.bits & (1 << n) != 0
    }
}

pub(crate) struct Cron {
    minute: Field,
    hour: Field,
    day: Field,
    month: Field,
    weekday: Field,
}

impl Cron {
    fn parse(expr: &str) -> Result<Self> {
        let fields: Vec<_> = expr.split_whitespace().collect();
        let [minute, hour, day, month, weekday] = fields.as_slice() else {
            bail!("expected five cron fields")
        };
        Ok(Self {
            minute: Field::parse(minute, 0, 59, &[])?,
            hour: Field::parse(hour, 0, 23, &[])?,
            day: Field::parse(day, 1, 31, &[])?,
            month: Field::parse(
                month,
                1,
                12,
                &[
                    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov",
                    "dec",
                ],
            )?,
            weekday: Field::parse(
                weekday,
                0,
                7,
                &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
            )?,
        })
    }

    fn matches(&self, seconds: u64) -> bool {
        if !self.minute.has(seconds / 60 % 60) || !self.hour.has(seconds / 3600 % 24) {
            return false;
        }
        let days = seconds / 86400;
        let weekday = (days + 4) % 7; // 1970-01-01 was Thursday.
        let dow = self.weekday.has(weekday) || (weekday == 0 && self.weekday.has(7));
        let (_, month, day) = utc_date(days);
        let dom = self.day.has(day);
        self.month.has(month)
            && if self.day.star || self.weekday.star {
                dom && dow
            } else {
                dom || dow
            }
    }
}

pub(crate) fn utc_date(days: u64) -> (u64, u64, u64) {
    // Gregorian dates repeat every 400 years.
    let mut remaining = days % 146097;
    let mut year = 1970 + days / 146097 * 400;
    loop {
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let length = if leap { 366 } else { 365 };
        if remaining < length {
            let mut lengths = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
            if leap {
                lengths[1] = 29;
            }
            for (i, n) in lengths.into_iter().enumerate() {
                if remaining < n {
                    return (year, i as u64 + 1, remaining + 1);
                }
                remaining -= n;
            }
            unreachable!()
        }
        remaining -= length;
        year += 1;
    }
}

fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

#[derive(Default)]
pub(crate) struct Status(Mutex<Option<(u64, &'static str)>>);

impl Status {
    fn begin(&self) -> bool {
        let mut last = self.0.lock().unwrap();
        if matches!(*last, Some((_, "running"))) {
            return false;
        }
        *last = Some((now().as_secs(), "running"));
        true
    }

    pub fn finish(&self, outcome: &'static str) {
        if let Some((_, status)) = self.0.lock().unwrap().as_mut() {
            *status = outcome;
        }
    }

    pub fn describe(&self) -> String {
        match *self.0.lock().unwrap() {
            None => "never run".into(),
            Some((when, outcome)) => {
                let (year, month, day) = utc_date(when / 86400);
                format!(
                    "{outcome} ({year}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC)",
                    when / 3600 % 24,
                    when / 60 % 60,
                    when % 60
                )
            }
        }
    }
}

async fn gate(config: &Config, job: &ScheduleConfig) -> Result<bool> {
    let Some((exe, args)) = job.gate_command.split_first() else {
        return Ok(true);
    };
    let agent = config
        .agents
        .iter()
        .find(|a| a.name == job.agent)
        .context("unknown agent")?;
    let status = Command::new(exe)
        .args(args)
        .current_dir(&agent.home_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await?;
    Ok(status.success())
}

async fn run(
    config: Arc<Config>,
    index: usize,
    timing: Timing,
    status: Arc<Status>,
    tx: mpsc::Sender<usize>,
) {
    let job = &config.schedules[index];
    let mut interval = if let Timing::Every(period) = timing {
        let Some(first) = time::Instant::now().checked_add(period) else {
            return;
        };
        let mut timer = time::interval_at(first, period);
        timer.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        Some(timer)
    } else {
        None
    };
    let mut last_minute = now().as_secs() / 60;
    loop {
        if let Some(timer) = &mut interval {
            timer.tick().await;
        } else if let Timing::Cron(cron) = &timing {
            let stamp = now();
            time::sleep(Duration::from_secs((stamp.as_secs() / 60 + 1) * 60) - stamp).await;
            let seconds = now().as_secs();
            if seconds / 60 == last_minute {
                continue;
            }
            last_minute = seconds / 60;
            if !cron.matches(seconds) {
                continue;
            }
        }
        if !status.begin() {
            continue;
        }
        match gate(&config, job).await {
            Ok(true) => {
                if tx.send(index).await.is_err() {
                    return;
                }
            }
            Ok(false) => status.finish("gated"),
            Err(error) => {
                tracing::warn!(job=%job.name, %error, "schedule gate failed");
                status.finish("gate error");
            }
        }
    }
}

pub(crate) fn start(
    config: &Arc<Config>,
    statuses: &[Arc<Status>],
    tasks: &mut JoinSet<()>,
    shutdown: &CancellationToken,
) -> Result<mpsc::Receiver<usize>> {
    let (tx, rx) = mpsc::channel(32);
    for (index, job) in config.schedules.iter().enumerate() {
        let future = run(
            config.clone(),
            index,
            Timing::parse(job)?,
            statuses[index].clone(),
            tx.clone(),
        );
        let token = shutdown.clone();
        tasks.spawn(async move {
            tokio::select! { biased; _ = token.cancelled() => {}, _ = future => {} }
        });
    }
    Ok(rx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_calendar_and_cron_day_rules() {
        let epoch = 0;
        let leap = 1_709_164_800; // 2024-02-29 00:00 UTC, Thursday
        assert!(Cron::parse("0 0 1 jan *").unwrap().matches(epoch));
        assert!(Cron::parse("0 0 29 2 *").unwrap().matches(leap));
        assert!(!Cron::parse("0 0 29 2 *").unwrap().matches(leap + 86400));
        assert!(Cron::parse("0 0 * * 7").unwrap().matches(3 * 86400));
        assert!(Cron::parse("0 0 * * 0").unwrap().matches(3 * 86400));
        assert!(!Cron::parse("0 0 * * 0").unwrap().matches(epoch));
        assert!(Cron::parse("0 0 30 FEB thu").unwrap().matches(leap));
        assert!(Cron::parse("0 0 29 feb sun").unwrap().matches(leap));
        assert!(!Cron::parse("0 0 28 feb sun").unwrap().matches(leap));
        assert_eq!(utc_date(11016), (2000, 2, 29));
        assert_eq!(utc_date(47541), (2100, 3, 1));
        assert_eq!(utc_date(146097), (2370, 1, 1));
    }

    #[test]
    fn ranges_steps_lists_and_invalid_fields() {
        let cron = Cron::parse("*/15,59 8-16/2 * jan,mar mon-fri").unwrap();
        for (hour, minute, expected) in [
            (8, 0, true),
            (9, 0, false),
            (10, 15, true),
            (16, 59, true),
            (16, 58, false),
            (18, 0, false),
        ] {
            assert_eq!(cron.matches(hour * 3600 + minute * 60 + 42), expected);
        }
        for bad in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * 32 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "3-2 * * * *",
            "* * * * mon,",
            "1//2 * * * *",
            "* * * * -1",
            "* * * abc *",
        ] {
            assert!(Cron::parse(bad).is_err(), "{bad}");
        }
    }
}
