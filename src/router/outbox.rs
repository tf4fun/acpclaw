use super::{Channel, InboundMessage, ReplyContext, deliver};
use crate::types::{ChatKey, ChatType};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

const TTL: u64 = 24 * 60 * 60;
const CAPACITY: usize = 32;
const MAX_TEXT: usize = 16 * 1024;
const MAX_FILE: u64 = 4 * 1024 * 1024;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Key {
    agent: String,
    chat: ChatKey,
    peer: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: Key,
    id: String,
    created: u64,
    text: String,
    media: bool,
}

impl Entry {
    fn live(&self, now: u64) -> bool {
        now.saturating_sub(self.created) < TTL
    }

    fn validate(&self) -> Result<()> {
        ensure!(self.key.chat.chat_type == ChatType::Dm);
        for value in [&self.key.agent, &self.key.chat.chat_id, &self.key.peer] {
            ensure!(!value.is_empty() && value.len() <= 1024);
        }
        ensure!(self.text.len() <= MAX_TEXT && !self.text.contains("MEDIA:"));
        ensure!(self.media || !self.text.is_empty());
        uuid::Uuid::parse_str(&self.id)?;
        Ok(())
    }
}

// Serialize the entire read/modify/rename, including if the awaiting task is
// cancelled. Never hold the lock while talking to a channel.
async fn update<T: Send + 'static>(
    dir: &Path,
    op: impl FnOnce(&mut Vec<Entry>, u64) -> Result<T> + Send + 'static,
) -> Result<T> {
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || {
        static LOCK: Mutex<()> = Mutex::new(());
        let _guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let path = dir.join("outbox.json");
        let mut entries: Vec<Entry> = match fs::symlink_metadata(&path) {
            Ok(meta) => {
                ensure!(meta.is_file() && meta.len() <= MAX_FILE);
                serde_json::from_slice(&fs::read(&path)?)?
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        ensure!(entries.len() <= CAPACITY);
        for (i, entry) in entries.iter().enumerate() {
            entry.validate()?;
            ensure!(
                !entries[..i]
                    .iter()
                    .any(|e| e.key == entry.key || e.id == entry.id)
            );
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        // Mutations only remove entries or append a fresh id.
        let version = |rows: &[Entry]| (rows.len(), rows.last().map(|e| e.id.clone()));
        let previous = version(&entries);
        entries.retain(|e| e.live(now));
        let result = op(&mut entries, now)?;
        if version(&entries) != previous {
            crate::state::write_atomic_blocking(&dir, &path, &serde_json::to_string(&entries)?)?;
        }
        Ok(result)
    })
    .await?
}

pub(super) fn clip(text: &mut String, max: usize) {
    if text.len() > max {
        let suffix = "\n（已截断）";
        let mut end = max - suffix.len();
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push_str(suffix);
    }
}

async fn save(dir: &Path, key: Key, text: &str, media: bool) -> Result<()> {
    let mut text = text.to_owned();
    clip(&mut text, MAX_TEXT);
    update(dir, move |entries, created| {
        let entry = Entry {
            key,
            id: uuid::Uuid::new_v4().to_string(),
            created,
            text,
            media,
        };
        entry.validate()?;
        entries.retain(|e| e.key != entry.key);
        if entries.len() == CAPACITY {
            entries.remove(0);
        }
        entries.push(entry);
        Ok(())
    })
    .await
}

async fn lookup(dir: &Path, key: Key) -> Result<Option<Entry>> {
    update(dir, move |entries, _| {
        Ok(entries.iter().find(|e| e.key == key).cloned())
    })
    .await
}

async fn clear(dir: &Path, sent: Entry) -> Result<()> {
    update(dir, move |entries, _| {
        entries.retain(|e| e.key != sent.key || e.id != sent.id);
        Ok(())
    })
    .await
}

pub(super) async fn record(
    dir: &Path,
    agent: String,
    chat: ChatKey,
    peer: String,
    text: &str,
    reply: &str,
) {
    if chat.chat_type != ChatType::Dm {
        return;
    }
    let key = Key { agent, chat, peer };
    // A reply may also quote its attachment path outside the directive.
    let paths: Vec<_> = reply
        .lines()
        .filter_map(|line| line.trim().strip_prefix("MEDIA:"))
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .collect();
    let mut media = !paths.is_empty();
    let mut body = String::new();
    for line in text.split_inclusive('\n') {
        if line.contains("MEDIA:")
            || line.contains(".inbox/")
            || line.contains("[Attachment saved:")
            || paths.iter().any(|path| line.contains(*path))
        {
            media = true;
        } else {
            body.push_str(line);
        }
    }
    if save(dir, key, &body, media).await.is_err() {
        tracing::warn!("failed to save undelivered reply");
    }
}

pub(super) async fn handle(
    dir: &Path,
    agent: &str,
    message: &InboundMessage,
    channel: &Arc<dyn Channel>,
    base: &ReplyContext,
    shutdown: &CancellationToken,
) -> bool {
    let chat = &message.chat;
    let sequence = AtomicUsize::new(0);
    let response = if chat.chat_type != ChatType::Dm {
        "请在私聊中发送 /last。"
    } else if message.text.trim() != "/last" {
        "用法：/last（不带参数）"
    } else {
        let key = Key {
            agent: agent.into(),
            chat: chat.clone(),
            peer: message.peer_id.clone(),
        };
        match lookup(dir, key).await {
            Ok(None) => "没有可补领的回复。",
            Err(_) => "补领记录暂时不可用，请检查 outbox.json。",
            Ok(Some(entry)) => {
                let at = crate::scheduler::display(entry.created, "UTC");
                let mut text = format!("补领：保存于 {at}，从头重发，部分内容可能重复。");
                if entry.media {
                    text.push_str("附件不会自动重发。");
                }
                if !entry.text.is_empty() {
                    text.push('\n');
                    text.push_str(&entry.text);
                }
                if !deliver(channel, chat, base, &text, vec![], &sequence, shutdown).await {
                    return false;
                }
                if clear(dir, entry).await.is_ok() {
                    return true;
                }
                tracing::warn!("failed to clear recovered reply");
                "outbox.json 清理失败，这条可能会再次补领。"
            }
        }
    };
    deliver(channel, chat, base, response, vec![], &sequence, shutdown).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ChannelKind;

    fn key(peer: &str) -> Key {
        Key {
            agent: "a".into(),
            chat: ChatKey {
                channel: ChannelKind::Weixin,
                chat_type: ChatType::Dm,
                chat_id: "../destination".into(),
            },
            peer: peer.into(),
        }
    }

    #[tokio::test]
    async fn outbox_bounded_expiring_and_compare_before_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let owner = key("owner");
        save(path, owner.clone(), "same", false).await.unwrap();
        let old = lookup(path, owner.clone()).await.unwrap().unwrap();
        save(path, owner.clone(), "same", false).await.unwrap();
        clear(path, old).await.unwrap();
        let new = lookup(path, owner.clone()).await.unwrap().unwrap();
        let mut other = owner.clone();
        other.chat.channel = ChannelKind::Qqbot;
        assert!(lookup(path, other).await.unwrap().is_none());
        let mut other = owner.clone();
        other.agent = "b".into();
        assert!(lookup(path, other).await.unwrap().is_none());
        assert!(!new.live(new.created + TTL));
        let long = "猫".repeat(MAX_TEXT);
        for i in 0..CAPACITY {
            save(path, key(&i.to_string()), &long, false).await.unwrap();
        }
        assert!(lookup(path, owner).await.unwrap().is_none());
        let entry = lookup(path, key("0")).await.unwrap().unwrap();
        assert!(entry.text.len() <= MAX_TEXT && entry.text.contains("截断"));
        assert_eq!(std::fs::read_dir(path).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn outbox_preserves_corrupt_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("outbox.json");
        for content in ["", "{", "[{}]", "null"] {
            std::fs::write(&path, content).unwrap();
            assert!(save(dir.path(), key("x"), "new", false).await.is_err());
            assert_eq!(std::fs::read_to_string(&path).unwrap(), content);
        }
    }
}
