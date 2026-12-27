use super::{RouterShared, channel_allows, deliver_text, route};
use crate::mcp::{Action, Kind, When};
use crate::scheduler::{self, Cron, Failures};
use crate::types::{ChatKey, ChatType, InboundMessage, OutboundMessage, ReplyContext};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

const DAY: u64 = 86400;
use crate::scheduler::{daily_after, display, local, zone};
const LIMIT: usize = 256;
const PER_OWNER: usize = 16;
const USAGE: &str =
    "用法：/remind 10m 内容、/remind daily 08:00 内容（{timezone}）、/reminders、/cancel 编号";
const FILE: &str = "reminders.json";
const UNAVAILABLE: &str =
    "提醒暂不可用，正在自动重试。请检查 reminders.json，若被外部更改请恢复原文件或核对后重启。";

pub(super) type Answer = Result<String, &'static str>;

pub(super) struct Request {
    pub reply: tokio::sync::oneshot::Sender<Answer>,
    pub receipt: Option<(ReplyContext, Arc<std::sync::atomic::AtomicUsize>)>,
    pub tool: Option<(Action, CancellationToken)>,
    pub message: InboundMessage,
    pub agent: String,
}

#[derive(Default)]
struct Plan {
    due: u64,
    minute: Option<u16>,
    cron: Option<String>,
    timezone: Option<String>,
}

fn clock(value: &str) -> Option<u16> {
    let (hour, minute) = value.split_once(':')?;
    if hour.len() != 2 || minute.len() != 2 {
        return None;
    }
    let (hour, minute) = (number(hour)?, number(minute)?);
    (hour < 24 && minute < 60).then_some((hour * 60 + minute) as u16)
}

impl When {
    fn resolve(&self, now: u64, configured: Option<&str>, kind: Kind) -> Result<Plan> {
        let mut plan = Plan::default();
        plan.due = match self {
            Self::Delay { after_secs } => {
                ensure!((1..=365 * DAY).contains(after_secs));
                now.checked_add(*after_secs)
                    .ok_or_else(|| anyhow::anyhow!("time out of range"))?
            }
            Self::Absolute { at } => {
                // Jiff accepts ISO extensions (comma fractions and offsets
                // through 25:59), and maps leap seconds back to :59. Reject
                // those forms instead of silently scheduling another instant.
                ensure!(at.is_ascii() && (20..=64).contains(&at.len()));
                let bytes = at.as_bytes();
                ensure!(
                    matches!(bytes[10], b'T' | b't')
                        && bytes[16] == b':'
                        && &at[17..19] != "60"
                        && !at.contains(',')
                );
                if !at.ends_with(['Z', 'z']) {
                    let offset = &at[at.len() - 6..];
                    ensure!(
                        at.len() >= 25
                            && offset.starts_with(['+', '-'])
                            && offset.as_bytes()[3] == b':'
                            && offset[1..3].parse::<u8>()? < 24
                    );
                }
                let time = at.parse::<jiff::Timestamp>()?;
                u64::try_from(time.as_second())? + u64::from(time.subsec_nanosecond() > 0)
            }
            Self::Daily { daily } => {
                let minute = clock(daily).ok_or_else(|| anyhow::anyhow!("invalid clock"))?;
                plan.minute = Some(minute);
                let tz = zone(configured.unwrap_or("Asia/Shanghai"))?;
                daily_after(&tz, now, minute).ok_or_else(|| anyhow::anyhow!("invalid date"))?
            }
            Self::Cron { cron, timezone } => {
                ensure!(cron.len() <= 256 && !cron.chars().any(char::is_control));
                let rule = Cron::parse(cron)?;
                ensure!(kind == Kind::Message || rule.prompt_frequency_allowed());
                let name = timezone.as_deref().or(configured).unwrap_or("UTC");
                plan.timezone = Some(name.to_owned());
                plan.cron = Some(cron.clone());
                rule.next_after(&zone(name)?, now)
                    .ok_or_else(|| anyhow::anyhow!("invalid cron date"))?
            }
        };
        ensure!(plan.due > now && plan.due <= 253402300799);
        Ok(plan)
    }
}

pub(super) fn matches(text: &str) -> bool {
    matches!(word(text.trim()).0, "/remind" | "/reminders" | "/cancel")
}

#[derive(Debug, PartialEq)]
enum Command<'a> {
    Add(u64, Option<u16>, &'a str),
    List,
    Cancel(u64),
    Invalid,
}

fn number(s: &str) -> Option<u64> {
    s.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| s.parse().ok())?
}

fn word(s: &str) -> (&str, &str) {
    let (first, rest) = s.split_once(char::is_whitespace).unwrap_or((s, ""));
    (first, rest.trim_start())
}

fn valid_legacy_text(s: &str) -> bool {
    !s.trim().is_empty()
        && s.len() <= 512
        && !s.contains("MEDIA:")
        && !s.chars().any(char::is_control)
}

fn unsafe_format(c: char) -> bool {
    matches!(c,'\u{061c}' | '\u{200e}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

fn valid_text(s: &str) -> bool {
    valid_legacy_text(s) && !s.chars().any(unsafe_format)
}

fn add<'a>(args: &'a str, now: u64, name: &str) -> Option<Command<'a>> {
    let (when, rest) = word(args);
    let (due, wall, text) = if when == "daily" {
        let (time, text) = word(rest);
        let minute = clock(time)?;
        (
            daily_after(&zone(name).ok()?, now, minute)?,
            Some(minute),
            text,
        )
    } else {
        let factor = match when.as_bytes().last()? {
            b's' => 1,
            b'm' => 60,
            b'h' => 3600,
            b'd' => DAY,
            _ => return None,
        };
        let delay = number(&when[..when.len() - 1])?.checked_mul(factor)?;
        (now.checked_add(delay)?, None, rest)
    };
    if !(1..=365 * DAY).contains(&due.checked_sub(now)?) || !valid_text(text) {
        return None;
    }
    Some(Command::Add(due, wall, text))
}

fn parse_in<'a>(text: &'a str, now: u64, timezone: &str) -> Option<Command<'a>> {
    let (name, args) = word(text.trim());
    Some(match name {
        "/remind" => add(args, now, timezone).unwrap_or(Command::Invalid),
        "/reminders" if args.is_empty() => Command::List,
        "/reminders" => Command::Invalid,
        "/cancel" => number(args)
            .filter(|&id| id > 0)
            .map(Command::Cancel)
            .unwrap_or(Command::Invalid),
        _ => return None,
    })
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Failure {
    Busy,
    Access,
    Unavailable,
    Timeout,
    Delivery,
    Execution,
}

impl Failure {
    fn describe(self) -> &'static str {
        match self {
            Self::Busy => "队列已满，未执行",
            Self::Access => "权限或路由已变更，未执行",
            Self::Unavailable => "agent 或通道不可用",
            Self::Timeout => "执行超时",
            Self::Delivery => "投递失败",
            Self::Execution => "执行失败",
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<Kind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cron: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failures: Option<Failures>,
    id: u64,
    chat: ChatKey,
    peer: String,
    agent: String,
    source: String,
    text: String,
    daily: bool,
    // Keep the requested clock time even when today's occurrence was
    // shifted by a DST gap. Old files only have the due instant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wall_minute: Option<u16>,
    due: u64,
    failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<Failure>,
}

impl Item {
    fn owned(&self, m: &InboundMessage) -> bool {
        self.chat == m.chat && self.peer == m.peer_id
    }

    fn wall(&self, tz: &jiff::tz::TimeZone) -> Option<u16> {
        self.wall_minute.or_else(|| {
            let dt = local(tz, self.due)?;
            Some(dt.hour() as u16 * 60 + dt.minute() as u16)
        })
    }

    fn describe(&self, name: &str) -> String {
        let date = if self.daily
            && let Some(minute) = zone(name).ok().and_then(|tz| self.wall(&tz))
        {
            format!("每天 {:02}:{:02}:00 {name}", minute / 60, minute % 60)
        } else {
            display(self.due, name)
        };
        let status = if self.failed {
            let reason = self
                .reason
                .map_or("已认领，结果未确认，不重复执行", Failure::describe);
            format!("（上次失败或未确认：{reason}）")
        } else if matches!(self.reason, Some(Failure::Busy)) {
            "（队列满，等待重试）".into()
        } else {
            String::new()
        };
        let repeat = if let (Some(expr), Some(tz)) = (&self.cron, &self.timezone) {
            format!(" cron {expr} ({tz})")
        } else {
            String::new()
        };
        let kind = if self.kind == Some(Kind::Prompt) {
            "任务 "
        } else {
            ""
        };
        format!(
            "#{} {kind}{date}{repeat}{status} {}",
            self.id,
            self.text.replace(unsafe_format, " ")
        )
    }

    fn recurring(&self) -> bool {
        self.daily || self.cron.is_some()
    }

    fn allowed(&self, shared: &RouterShared) -> bool {
        let probe = InboundMessage {
            quote: None,
            chat: self.chat.clone(),
            peer_id: self.peer.clone(),
            msg_id: String::new(),
            attachments: vec![],
            text: String::new(),
            reply_context: None,
        };
        shared.channels.contains_key(&self.chat.channel)
            && channel_allows(&shared.config, self.chat.channel, &self.peer)
            && matches!(route(&shared.config,&probe),Ok(Some(turn)) if turn.agent==self.agent)
    }

    async fn send(&self, shared: &RouterShared, stop: &CancellationToken) -> bool {
        let channel = &shared.channels[&self.chat.channel];
        let send = async {
            if self.kind == Some(Kind::Message) {
                channel
                    .send_chunk(OutboundMessage {
                        chat: self.chat.clone(),
                        reply_context: ReplyContext::Proactive,
                        text: self.text.clone(),
                    })
                    .await
                    .is_ok()
            } else {
                let text = format!(
                    "提醒 #{}：{}",
                    self.id,
                    self.text.replace(unsafe_format, " ")
                );
                deliver_text(channel, &self.chat, &ReplyContext::Proactive, &text, stop).await
            }
        };
        stop.run_until_cancelled(tokio::time::timeout(Duration::from_secs(30), send))
            .await
            .is_some_and(|r| r.unwrap_or(false))
    }

    fn advance(&mut self, at: u64, default_zone: &str) -> Result<()> {
        // Absorb up to a minute of pickup jitter without shifting a prompt's
        // 15-minute cadence. Longer catch-ups still leave a full 15 minutes
        // before another run, including across DST changes.
        let after = if self.kind == Some(Kind::Prompt) {
            let anchor = if at.saturating_sub(self.due) <= 60 {
                self.due
            } else {
                at
            };
            at.max(anchor.saturating_add(899))
        } else {
            at
        };
        if self.daily {
            let tz = zone(default_zone)?;
            let minute = self
                .wall(&tz)
                .ok_or_else(|| anyhow::anyhow!("invalid reminder date"))?;
            self.wall_minute = Some(minute);
            self.due = daily_after(&tz, after, minute)
                .ok_or_else(|| anyhow::anyhow!("no next reminder date"))?;
        } else if let Some(expr) = &self.cron {
            let tz = zone(self.timezone.as_deref().unwrap_or("UTC"))?;
            self.due = Cron::parse(expr)?
                .next_after(&tz, after)
                .ok_or_else(|| anyhow::anyhow!("no next cron date"))?;
        }
        Ok(())
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    last: u64,
    items: Vec<Item>,
}

fn read(dir: &Path) -> Result<Option<Vec<u8>>> {
    let path = dir.join(FILE);
    match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        meta => {
            let meta = meta?;
            ensure!(
                meta.is_file() && meta.len() <= 2 * 1024 * 1024,
                "invalid reminder file"
            );
            Ok(Some(fs::read(path)?))
        }
    }
}

struct Store {
    dir: PathBuf,
    state: State,
    previous: Option<Vec<u8>>,
}

impl Store {
    fn open(dir: PathBuf) -> Result<Self> {
        let previous = read(&dir)?;
        let state: State = match &previous {
            Some(bytes) => serde_json::from_slice(bytes)?,
            None => State::default(),
        };
        ensure!(state.items.len() <= LIMIT, "too many reminders");
        let mut last = 0;
        for i in &state.items {
            ensure!(
                i.id > last
                    && i.id <= state.last
                    && i.chat.chat_type == ChatType::Dm
                    && [&i.chat.chat_id, &i.peer, &i.agent, &i.source, &i.text]
                        .into_iter()
                        .all(|s| if i.kind.is_none() {
                            valid_legacy_text(s)
                        } else {
                            valid_text(s)
                        })
                    && (1..=253402300799).contains(&i.due)
                    && (!i.daily || i.due % 60 == 0)
                    && i.wall_minute.is_none_or(|m| i.daily && m < 1440)
                    && state
                        .items
                        .iter()
                        .filter(|j| j.chat == i.chat && j.peer == i.peer)
                        .count()
                        <= PER_OWNER,
                "invalid reminder"
            );
            if let Some(expr) = &i.cron {
                ensure!(
                    expr.len() <= 256
                        && !i.daily
                        && i.kind.is_some()
                        && !expr.chars().any(char::is_control)
                );
                let rule = Cron::parse(expr)?;
                ensure!(i.kind != Some(Kind::Prompt) || rule.prompt_frequency_allowed());
                zone(i.timezone.as_deref().unwrap_or("UTC"))?;
            } else {
                ensure!(i.timezone.is_none());
            }
            last = i.id;
        }
        Ok(Self {
            dir,
            state,
            previous,
        })
    }

    async fn save(&mut self) -> Result<()> {
        let bytes = serde_json::to_string(&self.state)?;
        let dir = self.dir.clone();
        let expected = self.previous.clone();
        let written = tokio::task::spawn_blocking(move || {
            ensure!(read(&dir)? == expected, "reminder file changed externally");
            crate::state::write_atomic_blocking(&dir, &dir.join(FILE), &bytes)?;
            Ok(bytes.into_bytes())
        })
        .await??;
        self.previous = Some(written);
        Ok(())
    }

    /// Discard any uncommitted in-memory mutation. Once we have observed
    /// a valid snapshot, never adopt a different one behind the user's back.
    async fn recover(dir: PathBuf, last: Option<&Store>) -> Result<Store> {
        let store = tokio::task::spawn_blocking(move || Store::open(dir)).await??;
        ensure!(
            last.is_none_or(|s| store.previous == s.previous),
            "reminder file changed externally"
        );
        Ok(store)
    }

    async fn command(
        &mut self,
        req: &Request,
        shared: &RouterShared,
        pending: &Pending,
    ) -> Result<Answer> {
        let configured = shared.config.timezone.as_deref();
        let timezone = configured.unwrap_or("Asia/Shanghai");
        let m = &req.message;
        let at = now();
        let mut plan = Plan::default();
        let mut kind = None;
        let cmd = match &req.tool {
            Some((_, end)) if end.is_cancelled() => return Ok(Err("No active turn")),
            Some((Action::List {}, _)) => Some(Command::List),
            Some((Action::Cancel { id }, _)) => Some(Command::Cancel(*id)),
            Some((
                Action::Create {
                    kind: k,
                    when,
                    text,
                },
                _,
            )) => {
                if !valid_text(text) {
                    return Ok(Err(
                        "Use a single line up to 512 bytes without media directives",
                    ));
                }
                let Ok(parsed) = when.resolve(at, configured, *k) else {
                    return Ok(Err(
                        "Invalid future time, zone or interval (repeating prompts require 15 minutes)",
                    ));
                };
                plan = parsed;
                kind = Some(*k);
                Some(Command::Add(plan.due, plan.minute, text.as_str()))
            }
            None => parse_in(&m.text, at, timezone),
        };
        let items = &mut self.state.items;
        let owned = |i: &&Item| i.owned(m);
        let answer = match cmd {
            Some(Command::List) => {
                let lines: Vec<_> = items
                    .iter()
                    .filter(owned)
                    .map(|i| i.describe(timezone))
                    .collect();
                if lines.is_empty() {
                    "暂无提醒。".into()
                } else {
                    lines.join("\n")
                }
            }
            Some(Command::Cancel(id)) => {
                let Some(index) = items.iter().position(|i| i.id == id && i.owned(m)) else {
                    return Ok(Err("未找到该提醒。"));
                };
                if let Some((_, token)) = pending.running.get(&id) {
                    super::queue::revoke(shared, token);
                }
                items.remove(index);
                self.save().await?;
                format!("已取消提醒 #{id}。")
            }
            Some(Command::Add(due, wall_minute, text)) => {
                if let Some(old) = items.iter().filter(owned).find(|i| i.source == m.msg_id) {
                    return Ok(Ok(format!("已有提醒 #{}。", old.id)));
                }
                if items.len() >= LIMIT || items.iter().filter(owned).count() >= PER_OWNER {
                    return Ok(Err("提醒已达上限，请先取消旧提醒。"));
                }
                if ![&m.chat.chat_id, &m.peer_id, &req.agent, &m.msg_id]
                    .into_iter()
                    .all(|s| valid_text(s))
                {
                    return Ok(Err(UNAVAILABLE));
                }
                let Some(id) = self.state.last.checked_add(1) else {
                    return Ok(Err("编号已达上限。"));
                };
                self.state.last = id;
                let item = Item {
                    id,
                    chat: m.chat.clone(),
                    peer: m.peer_id.clone(),
                    source: m.msg_id.clone(),
                    agent: req.agent.clone(),
                    text: text.into(),
                    due,
                    daily: wall_minute.is_some(),
                    wall_minute,
                    failed: false,
                    reason: None,
                    kind,
                    cron: plan.cron,
                    timezone: plan.timezone,
                    failures: None,
                };
                let mut reply = format!("已设置提醒 {}", item.describe(timezone));
                if kind.is_some() {
                    reply.push_str(&format!(" · /cancel {id}"));
                }
                items.push(item);
                self.save().await?;
                reply
            }
            _ => USAGE.replace("{timezone}", timezone),
        };
        Ok(Ok(answer))
    }

    async fn tick(
        &mut self,
        shared: &Arc<RouterShared>,
        events: &mpsc::Sender<scheduler::Event>,
        pending: &mut Pending,
        stop: &CancellationToken,
    ) -> Result<()> {
        let at = now();
        while !stop.is_cancelled() && pending.tasks.len() < 8 {
            let Some(item) = self.state.items.iter_mut().find(|i| {
                i.due <= at
                    && (i.recurring() || !i.failed)
                    && !shared.unloaded(i.chat.channel)
                    && !pending.running.contains_key(&i.id)
                    && !pending.running.values().any(|(c, _)| c == &i.chat)
            }) else {
                break;
            };
            // Claim before any external I/O. A crash leaves this occurrence
            // unconfirmed and the next recurrence already scheduled.
            item.failed = true;
            item.reason = None;
            item.advance(at, shared.config.reminder_zone())?;
            let item = item.clone();
            self.save().await?;
            let cancel = stop.child_token();
            pending
                .running
                .insert(item.id, (item.chat.clone(), cancel.clone()));
            let (shared, events) = (shared.clone(), events.clone());
            pending.tasks.spawn(async move {
                let (outcome, skipped) = if !item.allowed(&shared) {
                    ("access changed", 0)
                } else if item.kind == Some(Kind::Prompt) {
                    scheduler::dispatch(
                        &events,
                        &item.agent,
                        &item.chat,
                        &item.text,
                        Some(scheduler::Reminder {
                            sender: item.peer.clone(),
                            cancelled: cancel,
                        }),
                        None,
                        crate::config::default_schedule_timeout(),
                    )
                    .await
                } else if item.send(&shared, &cancel).await {
                    ("ok", 0)
                } else {
                    ("delivery failed", 0)
                };
                (item.id, outcome, skipped)
            });
        }
        Ok(())
    }

    async fn complete(
        &mut self,
        id: u64,
        outcome: &str,
        skipped: usize,
        events: &mpsc::Sender<scheduler::Event>,
        pending: &mut Pending,
    ) -> Result<()> {
        pending.running.remove(&id);
        let Some(index) = self.state.items.iter().position(|i| i.id == id) else {
            return Ok(());
        };
        let item = &mut self.state.items[index];
        let chat = item.chat.clone();
        let mut alert = false;
        let at = now();
        let one_shot = !item.recurring();
        let mut retry = None;
        if item.kind == Some(Kind::Prompt) {
            let failures = item.failures.get_or_insert_with(Default::default);
            alert = failures.notify(outcome, at);
            // The queue only reports busy before pickup. Never repeat an
            // ambiguous or partially executed prompt, even after a restart.
            if one_shot && outcome == "busy" {
                retry = failures.busy_retry_delay();
                alert = retry.is_none();
            }
        }
        if matches!(outcome, "ok" | "silent" | "cancelled") {
            if one_shot {
                self.state.items.remove(index);
            } else {
                item.failed = false;
                item.reason = None;
            }
        } else {
            item.failed = retry.is_none();
            item.reason = Some(match outcome {
                "busy" => Failure::Busy,
                "access changed" => Failure::Access,
                "channel disabled" | "unavailable" => Failure::Unavailable,
                "timeout" => Failure::Timeout,
                "delivery failed" => Failure::Delivery,
                _ => Failure::Execution,
            });
            if let Some(delay) = retry {
                item.due = at.saturating_add(delay);
            }
        }
        pending.completion = Some(Completion {
            notice: alert.then(|| {
                let text = scheduler::failure_text(&format!("提醒 {id}"), outcome, skipped)
                    .replace("/jobs", "/reminders");
                (chat, text)
            }),
        });
        self.commit_result(events, pending).await
    }

    // Retry the same result after a write failure, without consuming another
    // busy attempt or applying the notification cooldown a second time.
    async fn commit_result(
        &mut self,
        events: &mpsc::Sender<scheduler::Event>,
        pending: &mut Pending,
    ) -> Result<()> {
        self.save().await?;
        if let Some((chat, text)) = pending.completion.take().and_then(|done| done.notice) {
            let events = events.clone();
            pending.tasks.spawn(async move {
                let _ = scheduler::notify(&events, &chat, text).await;
                (0, "notice", 0)
            });
        }
        Ok(())
    }
}

struct Completion {
    notice: Option<(ChatKey, String)>,
}

#[derive(Default)]
struct Pending {
    completion: Option<Completion>,
    running: std::collections::HashMap<u64, (ChatKey, CancellationToken)>,
    tasks: JoinSet<(u64, &'static str, usize)>,
}

fn now() -> u64 {
    UNIX_EPOCH.elapsed().unwrap_or_default().as_secs()
}

pub(super) async fn run(
    shared: Arc<RouterShared>,
    mut requests: mpsc::Receiver<Request>,
    events: mpsc::Sender<scheduler::Event>,
    stop: CancellationToken,
) {
    // Queue requests during the initial read so startup cannot race the
    // first command. Only an actual storage failure enters retry mode.
    let mut store = match Store::recover(shared.config.state_dir.clone(), None).await {
        Ok(store) => Some(store),
        Err(error) => {
            tracing::warn!(%error,"cannot open reminders, retrying");
            None
        }
    };
    let mut failures = u32::from(store.is_none());
    let mut retry = tokio::time::Instant::now() + scheduler::retry_delay(failures);
    let mut receipts = JoinSet::new();
    let mut pending = Pending::default();
    let mut timer = tokio::time::interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        shared
            .reminder_error
            .store(failures > 0, std::sync::atomic::Ordering::Relaxed);
        let step = tokio::select! {
            biased;
            _=stop.cancelled()=>break,
            Some(_)=receipts.join_next(),if !receipts.is_empty()=>Ok(()),
            _=tokio::time::sleep_until(retry), if failures>0=>{
                let result = if pending.completion.is_some() {
                    // A failed completion is still in the store. save() also
                    // checks that the on-disk snapshot has not been replaced.
                    store.as_mut().unwrap().commit_result(&events,&mut pending).await
                } else {
                    match Store::recover(shared.config.state_dir.clone(),store.as_ref()).await {
                        Err(error)=>Err(error),
                        Ok(recovered)=>{
                            store=Some(recovered);
                            // Reading works even on a full disk. Retry due
                            // claims before resetting the write backoff.
                            store.as_mut().unwrap().tick(&shared,&events,&mut pending,&stop).await
                        }
                    }
                };
                if result.is_ok() {
                    tracing::info!("reminder state recovered");
                    failures=0;
                }
                result
            }
            Some(result)=pending.tasks.join_next(),if failures==0 && !pending.tasks.is_empty()=>{
                match (result,&mut store) {
                    (Ok((id,outcome,skipped)),Some(s)) if id!=0=>{
                        s.complete(id,outcome,skipped,&events,&mut pending).await
                    }
                    (Err(e),_)=>Err(e.into()),
                    _=>Ok(()),
                }
            }
            _=timer.tick(),if failures==0 && store.is_some()=>store.as_mut().unwrap().tick(&shared,&events,&mut pending,&stop).await,
            Some(req)=requests.recv()=>{
                let result=if req.message.chat.chat_type!=ChatType::Dm{
                    Ok(Err("请在私聊中管理提醒。"))
                } else if failures==0 && let Some(s)=&mut store {
                    s.command(&req,&shared,&pending).await
                } else { Ok(Err(UNAVAILABLE)) };
                match result {
                    Ok(answer)=>{
                        // From the commit onwards the gateway owns the receipt.
                        // Losing the MCP caller must not cancel this delivery.
                        if let (Ok(text), Some((base,sequence)))=(&answer,req.receipt) {
                            let chat=req.message.chat;
                            let channel=shared.channels[&chat.channel].clone();
                            let reply_context=super::reply_context(&base,&chat,sequence.fetch_add(1,std::sync::atomic::Ordering::SeqCst));
                            let message=OutboundMessage{chat:chat.clone(),reply_context,text:text.clone()};
                            shared.replies(chat.channel).spawn(&chat,&mut receipts,&stop,async move {
                                let result=if channel.send_chunk(message).await.is_ok(){answer}else{
                                    Err("Already created. Confirmation failed. Check /reminders before retrying.")
                                };
                                let sent=result.is_ok();
                                let _=req.reply.send(result);
                                sent
                            });
                        } else {
                            let _=req.reply.send(answer);
                        }
                        Ok(())
                    }
                    Err(error)=>{let _=req.reply.send(Err(UNAVAILABLE));Err(error)}
                }
            }
        };
        if let Err(error) = step {
            failures = failures.saturating_add(1);
            let delay = scheduler::retry_delay(failures);
            retry = tokio::time::Instant::now() + delay;
            tracing::warn!(%error,?delay,"reminder state failure, retrying");
        }
    }
    pending.tasks.shutdown().await;
    receipts.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prompt_claim() -> Item {
        serde_json::from_value(serde_json::json!({
            "id":1, "chat":{"channel":"weixin","chat_type":"dm","chat_id":"me"},
            "peer":"me", "agent":"a", "source":"orig", "text":"brief",
            "daily":false, "due":900000, "failed":true, "kind":"prompt"
        }))
        .unwrap()
    }

    #[test]
    fn quarter_hour_prompt_keeps_cadence_when_picked_up_slightly_late() {
        let mut item = prompt_claim();
        item.cron = Some("*/15 * * * *".into());
        item.timezone = Some("UTC".into());
        for late in [0, 1, 30, 60] {
            item.due = 900000;
            item.advance(900000 + late, "UTC").unwrap();
            assert_eq!(item.due, 900900, "late by {late}s");
        }
        item.due = 900000;
        item.advance(900800, "UTC").unwrap();
        assert_eq!(item.due, 901800);
    }

    fn claimed_store(dir: &Path) -> Store {
        let state = State {
            last: 1,
            items: vec![prompt_claim()],
        };
        fs::write(dir.join(FILE), serde_json::to_vec(&state).unwrap()).unwrap();
        Store::open(dir.to_owned()).unwrap()
    }

    #[tokio::test]
    async fn one_shot_busy_retries_only_before_execution_then_notifies_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = claimed_store(dir.path());
        let (tx, mut rx) = mpsc::channel(4);
        let mut pending = Pending::default();
        for _ in 0..2 {
            let before = now();
            store
                .complete(1, "busy", 0, &tx, &mut pending)
                .await
                .unwrap();
            assert!(pending.tasks.is_empty());
            store = Store::open(dir.path().to_owned()).unwrap();
            let item = &mut store.state.items[0];
            assert!(!item.failed && item.due > before);
            assert!(item.describe("UTC").contains("重试"));
            item.failed = true;
            store.save().await.unwrap();
        }
        store
            .complete(1, "busy", 0, &tx, &mut pending)
            .await
            .unwrap();
        assert_eq!(pending.tasks.len(), 1);
        let Some(scheduler::Event::Notice { sent, text, .. }) = rx.recv().await else {
            panic!()
        };
        assert!(text.contains("/reminders") && text.contains("busy"));
        sent.unwrap().send(true).unwrap();
        pending.tasks.join_next().await.unwrap().unwrap();
        let item = &Store::open(dir.path().to_owned()).unwrap().state.items[0];
        assert!(item.failed && item.describe("UTC").contains("队列"));
    }

    #[tokio::test]
    async fn one_shot_failures_explain_why_they_are_not_replayed_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (tx, _rx) = mpsc::channel(4);
        for (result, reason) in [
            ("access changed", "权限"),
            ("unavailable", "不可用"),
            ("timeout", "超时"),
            ("delivery failed", "投递失败"),
            ("failed", "执行失败"),
            ("", "已认领"),
        ] {
            let mut store = claimed_store(dir.path());
            let mut pending = Pending::default();
            if !result.is_empty() {
                store
                    .complete(1, result, 0, &tx, &mut pending)
                    .await
                    .unwrap();
            }
            let item = &Store::open(dir.path().to_owned()).unwrap().state.items[0];
            assert!(
                item.failed && item.describe("UTC").contains(reason),
                "{result}"
            );
        }
    }

    #[test]
    fn tool_times_require_explicit_offsets_and_bound_prompt_frequency() {
        use crate::mcp::{Kind, When};
        let epoch = |s: &str| s.parse::<jiff::Timestamp>().unwrap().as_second() as u64;
        let now = epoch("2025-05-01T00:00:00Z");
        let resolve = |s: &str, kind| {
            serde_json::from_str::<When>(s)
                .unwrap()
                .resolve(now, Some("Asia/Tokyo"), kind)
        };
        for (when, target) in [
            (r#"{"after_secs":15}"#, "2025-05-01T00:00:15Z"),
            (
                r#"{"at":"2025-05-01T01:00:00-03:00"}"#,
                "2025-05-01T04:00:00Z",
            ),
            (r#"{"daily":"10:50"}"#, "2025-05-01T01:50:00Z"),
            (r#"{"cron":"*/15 * * * *"}"#, "2025-05-01T00:15:00Z"),
            (
                r#"{"cron":"0 9 * * *","timezone":"Asia/Shanghai"}"#,
                "2025-05-01T01:00:00Z",
            ),
        ] {
            assert_eq!(
                resolve(when, Kind::Prompt).unwrap().due,
                epoch(target),
                "{when}"
            );
        }
        for invalid in [
            r#"{"after_secs":0}"#,
            r#"{"at":"2025-05-01T05:00:00"}"#,
            r#"{"at":"2024-05-01T05:00:00Z"}"#,
            r#"{"daily":"24:01"}"#,
            r#"{"cron":"59,0 * * * *"}"#,
            r#"{"cron":"*/14 * * * *"}"#,
            r#"{"cron":"0 0 30 2 *"}"#,
            r#"{"cron":"* * * * *","timezone":"Invalid/Zone"}"#,
        ] {
            assert!(resolve(invalid, Kind::Prompt).is_err(), "{invalid}");
        }
        assert!(resolve(r#"{"cron":"* * * * *"}"#, Kind::Message).is_ok());
    }

    #[test]
    fn absolute_time_requires_an_rfc3339_clock_and_offset() {
        let due = |at: &str| {
            When::Absolute { at: at.into() }
                .resolve(0, None, Kind::Message)
                .map(|plan| plan.due)
        };
        for invalid in [
            "2030-01-01T01:00:00+25:00",
            "2030-01-01T01:00:00-24:00",
            "2030-01-01T01:00:00,5Z",
            "2030-01-01T01:00:60Z",
            "2030-01-01T01:00:00+01:00:05",
            "2030-01-01T01:00:00+01:00[UTC]",
        ] {
            assert!(due(invalid).is_err(), "{invalid}");
        }
        assert_eq!(due("1970-01-01t00:00:01.125z").unwrap(), 2);
        assert_eq!(due("1970-01-02T00:00:00+23:59").unwrap(), 60);
    }

    #[test]
    fn prompt_daily_catch_up_does_not_run_again_in_five_minutes() {
        let mut item:Item=serde_json::from_value(serde_json::json!({"id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"me"},"peer":"me","agent":"a","source":"orig","text":"brief","daily":true,"due":86400,"wall_minute":0,"failed":false,"kind":"prompt"})).unwrap();
        let now = 2 * DAY - 300;
        item.advance(now, "UTC").unwrap();
        assert_eq!(item.due, 3 * DAY);
        item.kind = Some(Kind::Message);
        item.advance(now, "UTC").unwrap();
        assert_eq!(item.due, 2 * DAY);
    }

    #[test]
    fn legacy_reminder_with_unicode_separators_does_not_disable_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let old = "查收\u{2028}周报\u{202e}";
        let bytes=serde_json::to_vec(&serde_json::json!({"last":1,"items":[{"id":1,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"me"},"peer":"me","agent":"a","source":"old","text":old,"daily":false,"due":172800,"failed":false}]})).unwrap();
        fs::write(dir.path().join(FILE), &bytes).unwrap();
        let state = Store::open(dir.path().to_owned()).unwrap().state;
        assert_eq!(state.items[0].text, old);
        assert!(
            !state.items[0]
                .describe("UTC")
                .contains(['\u{2028}', '\u{202e}'])
        );
        assert!(!valid_text(old));
        assert_eq!(fs::read(dir.path().join(FILE)).unwrap(), bytes);
    }

    #[test]
    fn old_reminder_file_loads_and_local_daily_time_is_preserved() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(FILE), r#"{"last":5,"items":[{"id":5,"chat":{"channel":"weixin","chat_type":"dm","chat_id":"alice"},"peer":"alice","agent":"a","source":"id","text":"hi","daily":true,"due":86400,"failed":false}]}"#).unwrap();
        let state = Store::open(dir.path().to_owned()).unwrap().state;
        let item = &state.items[0];
        assert!(
            item.describe("Asia/Shanghai")
                .contains("08:00:00 Asia/Shanghai")
        );
        assert!(item.describe("Asia/Tokyo").contains("09:00:00 Asia/Tokyo"));
        let time = |s: &str| s.parse::<jiff::Timestamp>().unwrap().as_second() as u64;
        let now = time("2025-03-09T05:00Z");
        assert_eq!(
            parse_in("/remind daily 02:30 test", now, "America/New_York"),
            Some(Command::Add(time("2025-03-09T07:00Z"), Some(150), "test"))
        );
    }

    #[test]
    fn reminders_time_and_syntax() {
        fn parse(text: &str, now: u64) -> Option<Command<'_>> {
            parse_in(text, now, "Asia/Shanghai")
        }
        for (unit, seconds) in [("s", 1), ("m", 60), ("h", 3600), ("d", 86400)] {
            assert_eq!(
                parse(&format!("/remind 2{unit} 喝 水"), 10),
                Some(Command::Add(10 + 2 * seconds, None, "喝 水"))
            );
        }
        assert_eq!(
            parse("/remind daily 08:00 起床", 0),
            Some(Command::Add(86400, Some(480), "起床"))
        );
        assert_eq!(
            parse("/remind daily 00:01 睡觉", 1),
            Some(Command::Add(57660, Some(1), "睡觉"))
        );
        for bad in [
            "/remind",
            "/remind 0s x",
            "/remind 1日 x",
            "/remind 1m",
            "/remind 18446744073709551615d x",
            "/remind daily 24:00 x",
            "/remind daily 8:00 x",
            "/cancel 1 x",
            "/reminders x",
            "/remind 1s a\nMEDIA:/tmp/file",
        ] {
            assert_eq!(parse(bad, 0), Some(Command::Invalid));
        }
        assert_eq!(parse("/reminder x", 0), None);
        assert_eq!(parse(" /cancel 12 ", 0), Some(Command::Cancel(12)));
        assert_eq!(parse("/reminders", 0), Some(Command::List));
    }
}
