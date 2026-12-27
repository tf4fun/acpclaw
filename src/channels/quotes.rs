//! Short-lived, chat-scoped summaries. No token, attachment URL, or nested
//! reference is needed to answer an ID-only quote.
use crate::types::ChatKey;
use std::{collections::VecDeque, sync::Mutex};

pub(super) const MISS: &str = "[引用消息内容未缓存]";
const CHATS: usize = 32;
const PER_CHAT: usize = 50;
const CHARS: usize = 500;

struct History {
    chat: ChatKey,
    messages: VecDeque<(String, String)>,
}

#[derive(Default)]
pub(super) struct Quotes(Mutex<VecDeque<History>>);

impl Quotes {
    pub(super) fn remember(&self, chat: &ChatKey, id: &str, mut summary: String) {
        let id = id.trim();
        if summary.is_empty() || id.is_empty() || id.len() > 1024 || chat.chat_id.len() > 1024 {
            return;
        }
        // Never retain spare capacity for cached summaries.
        summary.shrink_to_fit();
        let mut chats = self.0.lock().unwrap();
        let mut history = chats
            .iter()
            .position(|h| &h.chat == chat)
            .and_then(|i| chats.remove(i))
            .unwrap_or_else(|| History {
                chat: chat.clone(),
                messages: VecDeque::new(),
            });
        history.messages.retain(|(key, _)| key != id);
        history.messages.push_front((id.into(), summary));
        history.messages.truncate(PER_CHAT);
        if chats.len() == CHATS {
            chats.pop_back();
        }
        chats.push_front(history);
    }

    pub(super) fn get(&self, chat: &ChatKey, id: &str) -> Option<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .find(|h| &h.chat == chat)?
            .messages
            .iter()
            .find(|(key, _)| key == id.trim())
            .map(|(_, s)| s.clone())
    }
}

pub(super) fn summary(kind: &str, content: &str) -> String {
    let prefix = format!("[引用{kind}: ");
    let text = content
        .trim()
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c,'\u{2028}'..='\u{202e}'|'\u{2066}'..='\u{2069}') {
                ' '
            } else {
                c
            }
        })
        .take(CHARS - prefix.chars().count() - 1)
        .collect::<String>();
    let mut out = String::with_capacity(prefix.len() + text.len() + 1);
    out.push_str(&prefix);
    out.push_str(&text);
    out.push(']');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ChannelKind, ChatType};

    #[test]
    fn quote_storage_does_not_hold_double_capacity_for_every_summary() {
        let cache = Quotes::default();
        let chat = ChatKey {
            channel: ChannelKind::Weixin,
            chat_type: ChatType::Dm,
            chat_id: "me".into(),
        };
        let text = summary("", &"🌍".repeat(1200));
        cache.remember(&chat, "id", text.clone());
        cache.remember(&chat, "next", summary("", &"🌍".repeat(1200)));
        assert_eq!(cache.get(&chat, "next"), Some(text));
        let histories = cache.0.lock().unwrap();
        for (_, s) in &histories[0].messages {
            assert!(
                s.capacity() <= 4 * CHARS,
                "{} bytes retained for {} bytes",
                s.capacity(),
                s.len()
            );
        }
    }

    #[test]
    fn quote_cache_bounds_room_keys_and_evicts_whole_histories() {
        let cache = Quotes::default();
        let mut chat = ChatKey {
            channel: ChannelKind::Qqbot,
            chat_type: ChatType::Group,
            chat_id: "x".repeat(1025),
        };
        cache.remember(&chat, "id", summary("", "hello"));
        assert!(cache.get(&chat, "id").is_none());
        for n in 0..=32 {
            chat.chat_id = n.to_string();
            cache.remember(&chat, "id", summary("", "hello"));
        }
        chat.chat_id = "0".into();
        assert!(cache.get(&chat, "id").is_none());
        chat.chat_id = "1".into();
        assert!(cache.get(&chat, "id").is_some());
        let histories = cache.0.lock().unwrap();
        assert_eq!(histories.len(), 32);
        assert_eq!(histories.capacity(), CHATS);
    }

    #[test]
    fn quote_cache_evicts_by_chat_and_forgets_on_restart() {
        let cache = Quotes::default();
        let chat = ChatKey {
            channel: ChannelKind::Weixin,
            chat_type: ChatType::Dm,
            chat_id: "a".into(),
        };
        let other = ChatKey {
            channel: ChannelKind::Qqbot,
            ..chat.clone()
        };
        cache.remember(&other, "0", summary("", "other"));
        for i in 0..51 {
            cache.remember(&chat, &i.to_string(), summary("", "hi"));
        }
        assert!(cache.get(&chat, "0").is_none());
        assert!(cache.get(&chat, "1").is_some());
        assert_eq!(cache.get(&other, "0").unwrap(), "[引用: other]");
        assert!(Quotes::default().get(&chat, "1").is_none());
        let s = summary(
            "图片",
            &format!("chart.png\n/approve ABC{}", "中".repeat(1200)),
        );
        assert!(!s.contains('\n') && s.ends_with(']'));
        assert_eq!(s.chars().count(), 500);
    }
}
