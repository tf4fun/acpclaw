use super::{RouterShared, channel_allows, deliver_text, reply_base_for, route};
use crate::types::{ChatKey, ChatType, InboundMessage, ReplyContext};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const DAY: u64 = 86400;
const BEIJING: u64 = 8 * 3600;
const LIMIT: usize = 256;
const PER_OWNER: usize = 16;
const USAGE: &str =
    "用法：/remind 10m 内容、/remind daily 08:00 内容（北京时间）、/reminders、/cancel 编号";
const FILE: &str = "reminders.json";
const UNAVAILABLE: &str = "提醒暂不可用，请检查提醒状态文件。";

pub(super) struct Request {
    pub message: InboundMessage,
    pub agent: String,
}

pub(super) fn matches(text: &str) -> bool {
    matches!(word(text.trim()).0, "/remind" | "/reminders" | "/cancel")
}

#[derive(Debug, PartialEq)]
enum Command<'a> {
    Add(u64, bool, &'a str),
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

fn valid_text(s: &str) -> bool {
    !s.trim().is_empty()
        && s.len() <= 512
        && !s.contains("MEDIA:")
        && !s.chars().any(char::is_control)
}

fn add(args: &str, now: u64) -> Option<Command<'_>> {
    let (when, rest) = word(args);
    let (delay, text) = if when == "daily" {
        let (time, text) = word(rest);
        let (h, m) = time.split_once(':')?;
        if h.len() != 2 || m.len() != 2 {
            return None;
        }
        let (h, m) = (number(h)?, number(m)?);
        if h >= 24 || m >= 60 {
            return None;
        }
        let local = (now % DAY + BEIJING) % DAY;
        ((h * 3600 + m * 60 + DAY - local - 1) % DAY + 1, text)
    } else {
        let factor = match when.as_bytes().last()? {
            b's' => 1,
            b'm' => 60,
            b'h' => 3600,
            b'd' => DAY,
            _ => return None,
        };
        (number(&when[..when.len() - 1])?.checked_mul(factor)?, rest)
    };
    if !(1..=365 * DAY).contains(&delay) || !valid_text(text) {
        return None;
    }
    Some(Command::Add(now.checked_add(delay)?, when == "daily", text))
}

fn parse(text: &str, now: u64) -> Option<Command<'_>> {
    let (name, args) = word(text.trim());
    Some(match name {
        "/remind" => add(args, now).unwrap_or(Command::Invalid),
        "/reminders" if args.is_empty() => Command::List,
        "/reminders" => Command::Invalid,
        "/cancel" => number(args)
            .filter(|&id| id > 0)
            .map(Command::Cancel)
            .unwrap_or(Command::Invalid),
        _ => return None,
    })
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
    id: u64,
    chat: ChatKey,
    peer: String,
    agent: String,
    source: String,
    text: String,
    daily: bool,
    due: u64,
    failed: bool,
}

impl Item {
    fn owned(&self, m: &InboundMessage) -> bool {
        self.chat == m.chat && self.peer == m.peer_id
    }

    fn describe(&self) -> String {
        let local = self.due + BEIJING;
        let (y, m, d) = crate::scheduler::utc_date(local / DAY);
        let date = if self.daily {
            "每天".into()
        } else {
            format!("{y}-{m:02}-{d:02}")
        };
        let status = if self.failed {
            "（上次发送失败或未确认）"
        } else {
            ""
        };
        format!(
            "#{} {date} {:02}:{:02}:{:02} 北京时间{status} {}",
            self.id,
            local / 3600 % 24,
            local / 60 % 60,
            local % 60,
            self.text
        )
    }

    async fn send(&self, shared: &RouterShared, stop: &CancellationToken) -> bool {
        let Some(channel) = shared.channels.get(&self.chat.channel) else {
            return false;
        };
        let probe = InboundMessage {
            chat: self.chat.clone(),
            peer_id: self.peer.clone(),
            msg_id: String::new(),
            attachments: vec![],
            text: String::new(),
            reply_context: None,
        };
        if !channel_allows(&shared.config, self.chat.channel, &self.peer)
            || !matches!(route(&shared.config, &probe), Ok(Some(turn)) if turn.agent == self.agent)
        {
            return false;
        }
        let text = format!("提醒 #{}：{}", self.id, self.text);
        tokio::time::timeout(
            Duration::from_secs(30),
            deliver_text(channel, &self.chat, &ReplyContext::Proactive, &text, stop),
        )
        .await
        .unwrap_or(false)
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
                        .all(|s| valid_text(s))
                    && (1..=253402300799).contains(&i.due)
                    && (!i.daily || i.due % 60 == 0)
                    && state
                        .items
                        .iter()
                        .filter(|j| j.chat == i.chat && j.peer == i.peer)
                        .count()
                        <= PER_OWNER,
                "invalid reminder"
            );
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
        let expected = self.previous.take();
        self.previous = Some(
            tokio::task::spawn_blocking(move || -> Result<_> {
                ensure!(read(&dir)? == expected, "reminder file changed");
                crate::state::write_atomic_blocking(&dir, &dir.join(FILE), &bytes)?;
                Ok(bytes.into_bytes())
            })
            .await??,
        );
        Ok(())
    }

    async fn command(&mut self, req: &Request) -> Result<String> {
        let m = &req.message;
        let items = &mut self.state.items;
        let owned = |i: &&Item| i.owned(m);
        match parse(&m.text, now()) {
            Some(Command::List) => {
                let lines: Vec<_> = items.iter().filter(owned).map(Item::describe).collect();
                Ok(if lines.is_empty() {
                    "暂无提醒。".into()
                } else {
                    lines.join("\n")
                })
            }
            Some(Command::Cancel(id)) => {
                let Some(index) = items.iter().position(|i| i.id == id && i.owned(m)) else {
                    return Ok("未找到该提醒。".into());
                };
                items.remove(index);
                self.save().await?;
                Ok(format!("已取消提醒 #{id}。"))
            }
            Some(Command::Add(due, daily, text)) => {
                if let Some(old) = items.iter().filter(owned).find(|i| i.source == m.msg_id) {
                    return Ok(format!("已有提醒 #{}。", old.id));
                }
                if items.len() >= LIMIT || items.iter().filter(owned).count() >= PER_OWNER {
                    return Ok("提醒已达上限，请先取消旧提醒。".into());
                }
                if ![&m.chat.chat_id, &m.peer_id, &req.agent, &m.msg_id]
                    .into_iter()
                    .all(|s| valid_text(s))
                {
                    return Ok(UNAVAILABLE.into());
                }
                let Some(id) = self.state.last.checked_add(1) else {
                    return Ok("编号已达上限。".into());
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
                    daily,
                    failed: false,
                };
                let reply = format!("已设置提醒 {}", item.describe());
                items.push(item);
                self.save().await?;
                Ok(reply)
            }
            _ => Ok(USAGE.into()),
        }
    }

    async fn tick(&mut self, shared: &RouterShared, stop: &CancellationToken) -> Result<()> {
        let at = now();
        while !stop.is_cancelled() {
            let Some(index) = self
                .state
                .items
                .iter()
                .position(|i| i.due <= at && (i.daily || !i.failed))
            else {
                break;
            };
            // Persist the claim before I/O. A crash leaves an unconfirmed occurrence,
            // never an automatic second attempt at a possibly delivered message.
            let item = &mut self.state.items[index];
            item.failed = true;
            if item.daily {
                item.due += ((at - item.due) / DAY + 1) * DAY;
            }
            self.save().await?;
            if self.state.items[index].send(shared, stop).await {
                if self.state.items[index].daily {
                    self.state.items[index].failed = false;
                } else {
                    self.state.items.remove(index);
                }
                self.save().await?;
            }
        }
        Ok(())
    }
}

fn now() -> u64 {
    UNIX_EPOCH.elapsed().unwrap_or_default().as_secs()
}

pub(super) async fn run(
    shared: Arc<RouterShared>,
    mut requests: mpsc::Receiver<Request>,
    stop: CancellationToken,
) {
    let dir = shared.config.state_dir.clone();
    let mut store = tokio::task::spawn_blocking(move || Store::open(dir))
        .await
        .ok()
        .and_then(Result::ok);
    if store.is_none() {
        tracing::warn!("reminder state unavailable");
    }
    let mut timer = tokio::time::interval(Duration::from_secs(1));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = timer.tick(), if store.is_some() => {
                if let Some(s) = &mut store && s.tick(&shared, &stop).await.is_err() {
                    tracing::warn!("reminder state write failed; disabling reminders");
                    store = None;
                }
            }
            Some(req) = requests.recv() => {
                let m = &req.message;
                let reply = if m.chat.chat_type != ChatType::Dm {
                    "请在私聊中管理提醒。".into()
                } else if let Some(s) = &mut store {
                    match s.command(&req).await {
                        Ok(reply) => reply,
                        Err(_) => {
                            tracing::warn!("reminder state write failed; disabling reminders");
                            store = None;
                            UNAVAILABLE.into()
                        }
                    }
                } else {
                    UNAVAILABLE.into()
                };
                let channel = &shared.channels[&m.chat.channel];
                deliver_text(channel, &m.chat, &reply_base_for(m), &reply, &stop).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reminders_time_and_syntax() {
        for (unit, seconds) in [("s", 1), ("m", 60), ("h", 3600), ("d", 86400)] {
            assert_eq!(
                parse(&format!("/remind 2{unit} 喝 水"), 10),
                Some(Command::Add(10 + 2 * seconds, false, "喝 水"))
            );
        }
        assert_eq!(
            parse("/remind daily 08:00 起床", 0),
            Some(Command::Add(86400, true, "起床"))
        );
        assert_eq!(
            parse("/remind daily 00:01 睡觉", 1),
            Some(Command::Add(57660, true, "睡觉"))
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
