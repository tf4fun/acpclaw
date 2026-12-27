//! Timers produce queue entries, never prompt workers or send IMs directly.
mod calendar;
mod journal;
pub(crate) use calendar::{daily_after, display, local, zone};
pub(crate) use journal::Failures;
use journal::Journal;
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
    pub(crate) fn parse(expr: &str) -> Result<Self> {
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

    #[cfg(test)]
    fn matches(&self, seconds: u64) -> bool {
        let dt = local(&jiff::tz::TimeZone::UTC, seconds).unwrap();
        self.matches_date(dt.date())
            && self.hour.has(dt.hour() as u64)
            && self.minute.has(dt.minute() as u64)
    }
}

pub(crate) fn utc_date(days: u64) -> (u64, u64, u64) {
    // Map every input into 1970..=2369, then restore whole Gregorian cycles.
    const CYCLE: u64 = 146_097;
    let date = local(&jiff::tz::TimeZone::UTC, (days % CYCLE) * 86400)
        .expect("the first 400 years after the epoch are in range")
        .date();
    (
        date.year() as u64 + days / CYCLE * 400,
        date.month() as u64,
        date.day() as u64,
    )
}

fn now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

#[derive(Default)]
pub(crate) struct Status(Mutex<JobStatus>);

#[derive(Default)]
struct JobStatus {
    last: String,
    reset: bool,
    retry_secs: Option<u64>,
    recovered: bool,
}

impl Status {
    fn update(&self, last: &Option<(u64, String)>, zone: &str) {
        if let Some((at, outcome)) = last {
            self.0.lock().unwrap().last = format!("{outcome} ({})", display(*at, zone));
        }
    }
    pub fn describe(&self) -> String {
        let status = self.0.lock().unwrap();
        let mut text = if status.last.is_empty() {
            "never run".to_string()
        } else {
            status.last.clone()
        };
        if status.reset {
            text.push_str(" · schedules.json 损坏，已备份并重置，未补跑旧任务");
        }
        if let Some(seconds) = status.retry_secs {
            text.push_str(&format!(" · 定时状态暂不可用，{seconds} 秒后重试"));
        } else if status.recovered {
            text.push_str(" · 定时状态已恢复，故障期间未认领的轮次已跳过");
        }
        text
    }
}

pub(crate) fn retry_delay(failures: u32) -> Duration {
    Duration::from_secs((1 << failures.saturating_sub(1).min(6)).min(60))
}

/// Failure to access the scheduling journal is local to the affected job.
/// Never retry dispatch itself. Persist the skipped occurrence before
/// proceeding and keep an in-memory alert latch while storage is offline.
struct Recovery<'a> {
    status: &'a Status,
    job: &'a ScheduleConfig,
    events: &'a mpsc::Sender<Event>,
    failures: u32,
}

impl Recovery<'_> {
    async fn wait(&mut self, error: anyhow::Error, reason: &'static str) {
        self.failures = self.failures.saturating_add(1);
        let delay = retry_delay(self.failures);
        self.status.0.lock().unwrap().retry_secs = Some(delay.as_secs());
        tracing::error!(job=%self.job.name,%error,?delay,"schedule state unavailable, retrying");
        if self.failures == 3 {
            // A full router or slow IM delivery must not stall storage recovery.
            let alert = Event::Notice {
                deliver: self.job.deliver.clone(),
                text: failure_text(&self.job.name, reason, 0),
                sent: None,
            };
            if self.events.try_send(alert).is_err() {
                tracing::warn!(job=%self.job.name,"could not queue schedule storage alert");
            }
        }
        time::sleep(delay).await;
    }

    async fn save(&mut self, db: &Journal, entry: &mut journal::Entry, claim: bool) -> bool {
        loop {
            if self.failures > 0 {
                entry.processed = entry.processed.max(now().as_secs());
            }
            match db.save(&self.job.name, entry).await {
                Ok(()) => {
                    if self.failures == 0 {
                        return true;
                    }
                    self.failures = 0;
                    let mut status = self.status.0.lock().unwrap();
                    status.retry_secs = None;
                    status.recovered = true;
                    return false;
                }
                Err(error) => {
                    if claim && let Some((_, outcome)) = &mut entry.last {
                        *outcome = "skipped (state write failed)".into();
                    }
                    self.wait(error, "状态写入失败，已暂停并自动重试").await;
                }
            }
        }
    }
}

pub(crate) fn silent(text: &str) -> bool {
    text.trim_end()
        .lines()
        .next_back()
        .is_some_and(|line| line.trim() == "[SILENT]")
}

pub(crate) fn skipped_note(count: usize) -> String {
    if count > 0 {
        format!("\n有 {count} 项操作因需要审批被跳过")
    } else {
        String::new()
    }
}

pub(crate) fn failure_text(name: &str, reason: &str, skipped: usize) -> String {
    let title = if name
        .chars()
        .all(|c| c.is_alphanumeric() || " _-.".contains(c))
    {
        crate::acp::clean_summary(name)
            .chars()
            .take(100)
            .collect::<String>()
    } else {
        "（名称已隐藏）".into()
    };
    format!(
        "定时任务「{title}」失败（{reason}）。请查看 /jobs 和守护进程日志，检查配置与 agent 状态。{}",
        skipped_note(skipped)
    )
}

pub(crate) struct Reminder {
    pub sender: String,
    pub cancelled: CancellationToken,
}

pub(crate) struct Run {
    pub timeout: Duration,
    pub reminder: Option<Reminder>,
    pub policy: crate::acp::Scheduled,
    pub done: Option<tokio::sync::oneshot::Sender<&'static str>>,
}

pub(crate) enum Event {
    Prompt {
        agent: String,
        deliver: crate::types::ChatKey,
        prompt: String,
        run: Run,
    },
    Notice {
        deliver: crate::types::ChatKey,
        text: String,
        sent: Option<tokio::sync::oneshot::Sender<bool>>,
    },
}

pub(crate) async fn dispatch(
    tx: &mpsc::Sender<Event>,
    agent: &str,
    deliver: &crate::types::ChatKey,
    prompt: &str,
    reminder: Option<Reminder>,
    mode: Option<crate::config::PermissionMode>,
    timeout_secs: u64,
) -> (&'static str, usize) {
    let (done, rx) = tokio::sync::oneshot::channel();
    let policy = crate::acp::Scheduled {
        permission_mode: mode,
        ..Default::default()
    };
    let skipped = policy.skipped.clone();
    let event = Event::Prompt {
        agent: agent.to_owned(),
        deliver: deliver.clone(),
        prompt: prompt.to_owned(),
        run: Run {
            timeout: Duration::from_secs(timeout_secs),
            reminder,
            policy,
            done: Some(done),
        },
    };
    if tx.send(event).await.is_err() {
        return ("cancelled", 0);
    }
    let outcome = rx.await.unwrap_or("failed");
    (outcome, skipped.load(std::sync::atomic::Ordering::Relaxed))
}

pub(crate) async fn notify(
    tx: &mpsc::Sender<Event>,
    deliver: &crate::types::ChatKey,
    text: String,
) -> bool {
    let (sent, rx) = tokio::sync::oneshot::channel();
    tx.send(Event::Notice {
        deliver: deliver.clone(),
        text,
        sent: Some(sent),
    })
    .await
    .is_ok()
        && rx.await.unwrap_or(false)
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
    let mut command = Command::new(exe);
    for key in config.channels.secret_env_names() {
        command.env_remove(key);
    }
    command.process_group(0);
    let mut child = command
        .args(args)
        .current_dir(&agent.home_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    struct Group(Option<rustix::process::Pid>);
    impl Drop for Group {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
            }
        }
    }
    let mut group = Group(
        child
            .id()
            .and_then(|pid| rustix::process::Pid::from_raw(pid.cast_signed())),
    );
    match time::timeout(Duration::from_secs(60), child.wait()).await {
        Ok(status) => {
            let status = status?;
            group.0 = None;
            Ok(status.success())
        }
        Err(_) => {
            drop(group);
            let _ = child.kill().await;
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "schedule gate timed out after 60 seconds",
            )
            .into())
        }
    }
}

async fn run(
    config: Arc<Config>,
    index: usize,
    timing: Timing,
    status: Arc<Status>,
    tx: mpsc::Sender<Event>,
    db: Arc<tokio::sync::OnceCell<Journal>>,
) -> Result<()> {
    let job = &config.schedules[index];
    let tz_name = job
        .timezone
        .as_deref()
        .or(config.timezone.as_deref())
        .unwrap_or("UTC");
    let display_zone = config.timezone.as_deref().unwrap_or(tz_name);
    let tz = zone(tz_name)?;
    let mut recovery = Recovery {
        status: &status,
        job,
        events: &tx,
        failures: 0,
    };
    let db = loop {
        let init = || async {
            let dir = config.state_dir.clone();
            tokio::task::spawn_blocking(move || Journal::open(&dir)).await?
        };
        match db.get_or_try_init(init).await {
            Ok(db) => break db,
            Err(error) => recovery.wait(error, "状态读取失败，已暂停并自动重试").await,
        }
    };
    status.0.lock().unwrap().reset = db.reset;
    let mut entry = db.load(job, tz_name, now().as_secs());
    if let Some((_, outcome)) = &mut entry.last
        && outcome == "running"
    {
        *outcome = "interrupted".into();
    }
    status.update(&entry.last, display_zone);
    // Persist the baseline on first startup, even for a job that has never fired.
    recovery.save(db, &mut entry, false).await;
    // Stay on the original monotonic clock grid, like the independent
    // 0.4 timer. Skip slots spent running a job (or recovering storage)
    // without firing immediately or drifting by the job's runtime.
    let mut tick = time::Instant::now();
    let mut startup = true;
    loop {
        let scheduled = if let Timing::Every(period) = timing {
            let secs = period.as_secs();
            let delta = (tick.elapsed().as_secs() / secs + 1)
                .checked_mul(secs)
                .context("interval too large")?;
            tick = tick
                .checked_add(Duration::from_secs(delta))
                .context("interval too large")?;
            time::sleep_until(tick).await;
            now().as_secs()
        } else if let Timing::Cron(cron) = &timing {
            if !startup {
                let stamp = now();
                time::sleep(Duration::from_secs((stamp.as_secs() / 60 + 1) * 60) - stamp).await;
            }
            let due = entry.due(job, cron, &tz, now().as_secs(), startup);
            startup = false;
            let Some(due) = due else { continue };
            due
        } else {
            unreachable!()
        };

        entry.claim(scheduled);
        let claimed = recovery.save(db, &mut entry, true).await;
        status.update(&entry.last, display_zone);
        if !claimed {
            continue;
        }
        let (outcome, skipped) = match gate(&config, job).await {
            Ok(true) => {
                dispatch(
                    &tx,
                    &job.agent,
                    &job.deliver,
                    &job.prompt,
                    None,
                    job.permission_mode,
                    job.timeout_secs,
                )
                .await
            }
            Ok(false) => ("gated", 0),
            Err(error) => {
                tracing::warn!(job=%job.name,%error,"schedule gate failed");
                let timeout = error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::TimedOut);
                (if timeout { "timeout" } else { "gate error" }, 0)
            }
        };
        let finished = now().as_secs();
        entry.processed = entry.processed.max(finished);
        entry.last = Some((scheduled, outcome.into()));
        status.update(&entry.last, display_zone);
        let alert = entry.failures.notify(outcome, finished);
        // Claim the alert before attempting delivery, too.
        recovery.save(db, &mut entry, false).await;
        if alert && !notify(&tx, &job.deliver, failure_text(&job.name, outcome, skipped)).await {
            entry.last = Some((
                scheduled,
                format!("{outcome}, notification delivery failed"),
            ));
            status.update(&entry.last, display_zone);
            recovery.save(db, &mut entry, false).await;
        }
    }
}

pub(crate) fn start(
    config: &Arc<Config>,
    statuses: &[Arc<Status>],
    unloaded: impl Fn(crate::types::ChannelKind) -> bool,
    tasks: &mut JoinSet<()>,
    shutdown: &CancellationToken,
    tx: mpsc::Sender<Event>,
) -> Result<()> {
    let db = Arc::new(tokio::sync::OnceCell::new());
    for (index, job) in config.schedules.iter().enumerate() {
        let status = statuses[index].clone();
        if unloaded(job.deliver.channel) {
            status.0.lock().unwrap().last = "通道未加载，恢复后重启以继续调度".into();
            continue;
        }
        let future = run(
            config.clone(),
            index,
            Timing::parse(job)?,
            status.clone(),
            tx.clone(),
            db.clone(),
        );
        let token = shutdown.clone();
        tasks.spawn(async move {
            if let Some(Err(error)) = token.run_until_cancelled(future).await {
                tracing::error!(%error,index,"scheduling disabled for job");
                status.0.lock().unwrap().last = "schedule state unavailable".into();
            }
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn randomized_cron_and_timezones_agree_on_last_and_next_instant() {
        let mut cases = crate::test_inputs::Cases(0x51c1_0c05);
        let clocks = [
            "UTC",
            "Asia/Shanghai",
            "America/New_York",
            "Europe/Berlin",
            "Australia/Lord_Howe",
        ];
        for n in 0..300 {
            let zone_name = clocks[cases.below(clocks.len())];
            let tz = zone(zone_name).unwrap();
            let base = match n % 3 {
                0 => epoch("2025-03-09T00:00Z"),
                1 => epoch("2025-11-02T00:00Z"),
                _ => epoch("2025-01-01T00:00Z") + cases.below(365 * 86400) as u64,
            };
            let now = base + cases.below(10 * 3600) as u64;
            let minute = cases.below(60);
            let hour = cases.below(24);
            let cron = Cron::parse(&format!("{minute} {hour} * * *")).unwrap();
            let due = cron.next_after(&tz, now).unwrap();
            assert!(due > now && due - now <= 26 * 3600, "{zone_name} {now}");
            assert_eq!(
                daily_after(&tz, now, (hour * 60 + minute) as u16),
                Some(due)
            );
            assert_eq!(cron.latest(&tz, now, due - 1), None);
            assert_eq!(cron.latest(&tz, now, due), Some(due));
            assert_eq!(cron.latest(&tz, due, due + 1), None);

            // Independent UTC oracle with a randomized list, range and step.
            let step = 1 + cases.below(30);
            let last = hour + cases.below(24 - hour);
            let rule = Cron::parse(&format!("{minute},*/{step} {hour}-{last} * * *")).unwrap();
            let expected = (now / 60 + 1..=now / 60 + 1440)
                .find(|m| {
                    let h = (*m / 60 % 24) as usize;
                    let value = (*m % 60) as usize;
                    (hour..=last).contains(&h) && (value == minute || value % step == 0)
                })
                .unwrap()
                * 60;
            assert_eq!(
                rule.next_after(&jiff::tz::TimeZone::UTC, now),
                Some(expected)
            );
            let junk = cases.text(&["*/", "1-2", ",", "jan", " * * * *", "18446744073709551615"]);
            if let Ok(parsed) = Cron::parse(&junk) {
                assert!(parsed.next_after(&tz, now).is_none_or(|t| t > now));
            }
            assert!(zone(&format!("../{junk}")).is_err());
            assert!(zone(&format!("{zone_name}/../UTC")).is_err());
            if let Ok(z) = zone(&junk) {
                assert!(z.iana_name().is_some());
            }
        }
    }

    #[test]
    fn randomized_silent_is_literal_and_only_the_final_line_matters() {
        let mut cases = crate::test_inputs::Cases(0x510e_1777);
        for _ in 0..3000 {
            let prefix = cases.text(&["[SILENT]", "\n[SILENT]\n", "[silent]", "MEDIA:"]);
            let last = prefix.rsplit('\n').map(str::trim).find(|s| !s.is_empty());
            assert_eq!(silent(&prefix), last == Some("[SILENT]"), "{prefix:?}");
            assert!(silent(&format!("{prefix}\n \t[SILENT]\r\n\n  ")));
            assert!(!silent(&format!("{prefix}\n[SILENT]\nmore")));
            assert!(!silent(&format!("{prefix}\nmention [SILENT]")));
        }
    }

    fn epoch(s: &str) -> u64 {
        s.parse::<jiff::Timestamp>().unwrap().as_second() as u64
    }

    #[test]
    fn civil_clock_skips_gaps_once_and_uses_first_fold() {
        let ny = zone("America/New_York").unwrap();
        for (before, clock, due, next) in [
            (
                "2025-03-09T05:00Z",
                150,
                "2025-03-09T07:00Z",
                "2025-03-10T06:30Z",
            ),
            (
                "2025-11-02T04:00Z",
                90,
                "2025-11-02T05:30Z",
                "2025-11-03T06:30Z",
            ),
        ] {
            let cron = Cron::parse(&format!("30 {} * * *", clock / 60)).unwrap();
            let (before, due, next) = (epoch(before), epoch(due), epoch(next));
            assert_eq!(daily_after(&ny, before, clock), Some(due));
            assert_eq!(daily_after(&ny, due, clock), Some(next));
            assert_eq!(cron.latest(&ny, before, due), Some(due));
            assert_eq!(cron.latest(&ny, due, next - 1), None);
            assert_eq!(cron.latest(&ny, due, next), Some(next));
        }
    }

    #[test]
    fn schedule_journal_archives_empty_invalid_and_oversized_files_but_refuses_links() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let path = dir.join("schedules.json");
        for bad in [vec![], vec![0xff], vec![b'x'; 4 * 1024 * 1024 + 1]] {
            std::fs::write(&path, &bad).unwrap();
            assert!(Journal::open(dir).unwrap().reset);
            assert!(!path.exists());
            assert!(std::fs::read_dir(dir).unwrap().flatten().any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("schedules.json.corrupt-")
                    && std::fs::read(e.path()).unwrap() == bad
            }));
        }
        let target = dir.join("target");
        std::fs::write(&target, b"broken").unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(Journal::open(dir).is_err());
        assert!(path.is_symlink());
        assert_eq!(std::fs::read(target).unwrap(), b"broken");
    }

    #[tokio::test(start_paused = true)]
    async fn storage_alert_does_not_wait_for_delivery_or_queue_space_before_retry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("schedules.json");
        let job = retry_config(root.path()).schedules.remove(0);
        let db = Journal::open(root.path()).unwrap();
        let mut entry = db.load(&job, "UTC", 1);
        entry.claim(3);
        let status = Status::default();
        let (tx, mut rx) = mpsc::channel(1);
        let mut recovery = Recovery {
            status: &status,
            events: &tx,
            job: &job,
            failures: 0,
        };
        let fault = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DiskFull);
        let retry = recovery.save(&db, &mut entry, true);
        tokio::pin!(retry);
        let notice = tokio::select! {
            _ = &mut retry => panic!("claim succeeded before recovery"),
            notice = rx.recv() => notice,
        };
        let Some(Event::Notice { sent: None, .. }) = notice else {
            panic!("missing storage alert")
        };
        assert_eq!(fault.writes(), 3);
        drop(fault);
        // No receipt. The skipped claim must commit after the four-second delay.
        time::advance(Duration::from_secs(4)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            tokio::select! {
                result = &mut retry => { assert!(!result); break; }
                _ = tokio::task::yield_now() => assert!(std::time::Instant::now()<deadline, "blocked by receipt"),
            }
        }
        assert!(path.exists() && status.describe().contains("已恢复"));
        assert!(rx.try_recv().is_err());

        let _full = tx.reserve().await.unwrap();
        let mut blocked = Recovery {
            status: &status,
            events: &tx,
            job: &job,
            failures: 2,
        };
        time::timeout(
            Duration::from_secs(5),
            blocked.wait(anyhow::anyhow!("offline"), "mock"),
        )
        .await
        .expect("full notification queue stalled the retry");
    }

    fn retry_config(dir: &std::path::Path) -> Config {
        let mut cfg: Config = toml::from_str(
            r#"
            [[agents]]
            name="a"
            home_dir="."
            command=["true"]
            [[schedules]]
            name="demo"
            agent="a"
            every_secs=10
            prompt="test"
            deliver={channel="weixin",chat_type="dm",chat_id="test"}
        "#,
        )
        .unwrap();
        cfg.state_dir = dir.to_owned();
        cfg
    }

    #[tokio::test(start_paused = true)]
    async fn pending_outcome_is_visible_while_result_and_notification_writes_retry() {
        let root = tempfile::tempdir().unwrap();
        let cfg = retry_config(root.path());
        let path = root.path().join("schedules.json");
        let (tx, mut rx) = mpsc::channel(4);
        let status = Arc::new(Status::default());
        let timer = tokio::spawn(run(
            Arc::new(cfg),
            0,
            Timing::Every(Duration::from_secs(10)),
            status.clone(),
            tx,
            Default::default(),
        ));
        let Some(Event::Prompt { run, .. }) = rx.recv().await else {
            panic!("missing prompt")
        };
        let fault = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DiskFull);
        run.done.unwrap().send("timeout").unwrap();
        let Some(Event::Notice { text, .. }) = rx.recv().await else {
            panic!("missing storage alert")
        };
        assert!(text.contains("状态写入失败"));
        let pending = status.describe();
        assert!(
            pending.contains("timeout") && pending.contains("重试") && !pending.contains("running"),
            "{pending}"
        );
        drop(fault);
        let Some(Event::Notice { sent, text, .. }) = rx.recv().await else {
            panic!("missing job alert")
        };
        assert!(text.contains("timeout"));
        let _fault = crate::storage_faults::inject(&path, crate::storage_faults::Fault::DiskFull);
        sent.unwrap().send(false).unwrap();
        let Some(Event::Notice { text, .. }) = rx.recv().await else {
            panic!("missing second storage alert")
        };
        assert!(text.contains("状态写入失败"));
        let pending = status.describe();
        assert!(
            pending.contains("timeout, notification delivery failed") && pending.contains("重试"),
            "{pending}"
        );
        timer.abort();
        let _ = timer.await;
    }

    #[tokio::test(start_paused = true)]
    async fn v04_interval_skips_overlaps_without_drifting_or_running_back_to_back() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg: Config = toml::from_str(
            r#"
            [[agents]]
            name="a"
            home_dir="."
            command=["true"]
            [[schedules]]
            name="demo"
            agent="a"
            every_secs=10
            prompt="test"
            deliver={channel="weixin",chat_type="dm",chat_id="test"}
        "#,
        )
        .unwrap();
        cfg.state_dir = root.path().to_owned();
        let (events, mut rx) = mpsc::channel(4);
        let timer = tokio::spawn(run(
            Arc::new(cfg),
            0,
            Timing::Every(Duration::from_secs(10)),
            Default::default(),
            events,
            Default::default(),
        ));
        let start = time::Instant::now();
        for (scheduled, elapsed) in [(10, 15), (30, 1), (40, 31), (80, 0)] {
            let Some(Event::Prompt { run, .. }) = rx.recv().await else {
                panic!("missing interval")
            };
            assert_eq!(start.elapsed().as_secs(), scheduled);
            time::advance(Duration::from_secs(elapsed)).await;
            run.done.unwrap().send("ok").unwrap();
        }
        timer.abort();
        assert!(timer.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn cron_claim_precedes_dispatch_and_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut job: ScheduleConfig = toml::from_str(
            r#"
        name="job"
        agent="a"
        cron="*/5 * * * *"
        prompt="brief"
        catch_up_secs=1200
        deliver={channel="weixin",chat_type="dm",chat_id="me"}
        "#,
        )
        .unwrap();
        let at = epoch("2025-05-01T00:01Z");
        let cron = Cron::parse(job.cron.as_deref().unwrap()).unwrap();
        let utc = zone("UTC").unwrap();
        let open = || Journal::open(dir.path()).unwrap();
        let db = open();
        let entry = db.load(&job, "UTC", at);
        assert_eq!(entry.due(&job, &cron, &utc, at, true), None);
        db.save(&job.name, &entry).await.unwrap();
        let db = open();
        let mut entry = db.load(&job, "UTC", at + 901);
        assert_eq!(entry.due(&job, &cron, &utc, at + 901, true), Some(at + 840));
        entry.claim(at + 840);
        db.save(&job.name, &entry).await.unwrap();
        let db = open();
        let entry = db.load(&job, "UTC", at + 902);
        assert_eq!(entry.due(&job, &cron, &utc, at + 902, true), None);
        assert_eq!(
            entry.due(&job, &cron, &utc, at + 1201, false),
            Some(at + 1140)
        );
        assert_eq!(
            db.load(&job, "Asia/Shanghai", at + 1201).processed,
            at + 1201
        );
        job.catch_up_secs = Some(30);
        assert_eq!(entry.due(&job, &cron, &utc, at + 1201, true), None);
        job.catch_up_secs = None;
        assert_eq!(entry.due(&job, &cron, &utc, at + 1201, true), None);
        job.cron = Some("* * * * *".into());
        assert_eq!(db.load(&job, "UTC", at + 1201).processed, at + 1201);
    }

    #[test]
    fn scheduled_failure_names_cannot_disclose_authorization_values() {
        for unsafe_name in [
            "Authorization Bearer PRIVATE",
            "Basic PRIVATE",
            "Bearer PRIVATE",
            "token=PRIVATE",
        ] {
            let notice = failure_text(unsafe_name, "timeout", 1);
            assert!(!notice.contains("PRIVATE"), "{notice}");
            assert!(notice.contains("/jobs"));
        }
        assert!(failure_text("token parsing", "failed", 0).contains("token parsing"));
        assert!(failure_text("整理周报 2", "failed", 0).contains("整理周报 2"));
    }

    #[test]
    fn scheduled_failure_cooldowns_track_each_reason_and_reset_on_success() {
        let mut state = Failures::default();
        for (outcome, at, send) in [
            ("failed", 0, true),
            ("failed", 3600, false),
            ("timeout", 3601, true),
            ("gate error", 3602, false),
            ("failed", 8000, false),
            ("failed", 86400, true),
            ("ok", 86401, false),
            ("busy", 86402, false),
            ("busy", 86403, false),
            ("busy", 86404, true),
            ("cancelled", 86405, false),
            ("gated", 86406, false),
            ("delivery failed", 86407, false),
            ("silent", 86408, false),
            ("failed", 86409, true),
        ] {
            assert_eq!(state.notify(outcome, at), send, "{outcome} {at}");
        }
        let msg = failure_text("token=secret /private/id\n/approve xyz", "timeout", 2);
        assert!(msg.contains("有 2 项操作因需要审批被跳过"));
        assert!(!msg.contains("secret") && !msg.contains("/private") && !msg.contains("/approve"));
        assert!(failure_text(&"长".repeat(500), "failed", 0).chars().count() <= 300);
    }

    #[test]
    fn silent_marker_is_an_exact_last_nonempty_line() {
        for text in [" [SILENT] \n", "a\r\n  [SILENT]\r\n  ", "ok\n[SILENT]"] {
            assert!(silent(text));
        }
        for text in [
            "",
            "[silent]",
            "[SILENT] ok",
            "say [SILENT]",
            "[SILENT]\nMEDIA:a",
        ] {
            assert!(!silent(text));
        }
    }

    #[tokio::test]
    async fn gate_scrubs_channel_secrets_and_times_out_the_process_group() {
        let name = "scheduler::tests::gate_scrubs_channel_secrets_and_times_out_the_process_group";
        use tokio::{
            io::AsyncReadExt,
            net::{UnixListener, UnixStream},
        };
        if std::env::var_os("MOCK_GATE_DESCENDANT").is_some() {
            // Hold the socket until killed or the parent test goes away.
            let mut stream = UnixStream::connect("started.sock").await.unwrap();
            let _ = stream.read_u8().await;
            return;
        }
        if std::env::var_os("MOCK_GATE_TEST").is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", name])
                .env("MOCK_GATE_TEST", "1")
                .env("QQ_CLIENT_SECRET", "dummy")
                .env("MOCK_GATE_CREDENTIAL", "dummy")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let mut cfg: Config = toml::from_str(
            r#"
        [[agents]]
        name="a"
        home_dir="."
        command=["true"]
        [channels.weixin]
        token_env="MOCK_GATE_CREDENTIAL"
        [[schedules]]
        name="sample"
        every_secs=60
        prompt="hello"
        agent="a"
        deliver={channel="weixin",chat_type="dm",chat_id="a"}
        "#,
        )
        .unwrap();
        cfg.agents[0].home_dir = dir.path().to_owned();
        cfg.schedules[0].gate_command = vec![
            "sh".into(),
            "-c".into(),
            r#"test -z "$MOCK_GATE_CREDENTIAL$QQ_CLIENT_SECRET""#.into(),
        ];
        assert!(gate(&cfg, &cfg.schedules[0]).await.unwrap());
        let socket = UnixListener::bind(dir.path().join("started.sock")).unwrap();
        cfg.schedules[0].gate_command = vec![
            "sh".into(),
            "-c".into(),
            r#"MOCK_GATE_DESCENDANT=1 "$@" & wait"#.into(),
            "gate".into(),
            std::env::current_exe().unwrap().to_str().unwrap().into(),
            "--exact".into(),
            name.into(),
        ];
        let task = tokio::spawn(async move { gate(&cfg, &cfg.schedules[0]).await });
        let (mut descendant, _) = time::timeout(Duration::from_secs(5), socket.accept())
            .await
            .expect("gate descendant did not start")
            .unwrap();
        time::pause();
        time::advance(Duration::from_secs(61)).await;
        time::resume();
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        let bytes = time::timeout(Duration::from_secs(5), descendant.read(&mut [0]))
            .await
            .expect("gate descendant survived timeout")
            .unwrap();
        assert_eq!(bytes, 0);
    }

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
        assert_eq!(utc_date(u64::MAX / 86400), (584_554_051_223, 11, 9));
        assert_eq!(utc_date(u64::MAX), (50_505_469_855_535_079, 2, 21));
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
