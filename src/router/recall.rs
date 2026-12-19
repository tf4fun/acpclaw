use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path};
use std::time::UNIX_EPOCH;

use rustix::fs::{CWD, Dir, Mode, OFlags, openat};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::types::{ChannelKind, ChatType, InboundMessage};

pub(super) fn request<'a>(
    config: &Config,
    message: &'a InboundMessage,
) -> Option<Result<&'a str, &'static str>> {
    if !message.attachments.is_empty() {
        return None;
    }
    let args = message.text.trim().strip_prefix("/recall")?;
    if !args.is_empty() && !args.starts_with(char::is_whitespace) {
        return None;
    }
    Some(validate(config, message, args))
}

fn validate<'a>(
    config: &Config,
    message: &InboundMessage,
    args: &'a str,
) -> Result<&'a str, &'static str> {
    if message.chat.chat_type != ChatType::Dm {
        return Err("请私聊使用 /recall。");
    }
    if !single_owner(config, message) {
        return Err("旧记录没有发送者标记，仅限单主人配置（一个启用通道且白名单仅本人）。");
    }
    let query = args.trim();
    if query.is_empty()
        || query.chars().take(65).count() > 64
        || query.contains(char::is_control)
        || args.contains(['\n', '\r', '\u{2028}', '\u{2029}'])
    {
        return Err("用法：/recall <关键词>（单行，最多 64 个字符）");
    }
    Ok(query)
}

fn single_owner(config: &Config, message: &InboundMessage) -> bool {
    let wx = &config.channels.weixin;
    let qq = &config.channels.qqbot;
    let owners = match (message.chat.channel, wx.enabled, qq.enabled) {
        (ChannelKind::Weixin, true, false) => &wx.allow_from,
        (ChannelKind::Qqbot, false, true) => &qq.allow_from,
        _ => return false,
    };
    matches!(owners.as_deref(), Some([id]) if id == &message.peer_id && !id.trim().is_empty())
}

pub(super) fn start(
    config: &Config,
    agent: &str,
    query: &str,
) -> Result<tokio::task::JoinHandle<String>, &'static str> {
    static SLOTS: Semaphore = Semaphore::const_new(2);
    let permit = SLOTS
        .try_acquire()
        .map_err(|_| "本地检索繁忙，请稍后重试。")?;
    let agent = config
        .agents
        .iter()
        .find(|a| a.name == agent)
        .ok_or("工作区不可用。")?;
    let home = agent.home_dir.clone();
    let query = query.to_owned();
    Ok(tokio::task::spawn_blocking(move || {
        let _permit = permit;
        search(&home, &query)
    }))
}

fn flags() -> OFlags {
    OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY
}

// Pin each directory before looking up the next component. Never re-open a checked path.
fn workspace(home: &Path) -> Option<File> {
    let directory = flags() | OFlags::DIRECTORY;
    let root = if home.is_absolute() { "/" } else { "." };
    let mut dir = openat(CWD, root, directory, Mode::empty()).ok()?;
    for component in home.components() {
        match component {
            Component::RootDir | Component::CurDir => continue,
            Component::Normal(name) => dir = openat(&dir, name, directory, Mode::empty()).ok()?,
            _ => return None,
        }
    }
    Some(dir.into())
}

fn search(home: &Path, query: &str) -> String {
    let mut hits = Vec::new();
    let needle = query.to_ascii_lowercase();
    if let Some(root) = workspace(home) {
        for folder in ["memory", "conversations"] {
            let Ok(dir) = openat(&root, folder, flags() | OFlags::DIRECTORY, Mode::empty()) else {
                continue;
            };
            let Ok(entries) = Dir::read_from(&dir) else {
                continue;
            };
            let mut names = Vec::new();
            if folder == "memory" {
                names.push("index.md".to_owned());
            }
            for entry in entries.take(256).flatten() {
                let Ok(name) = entry.file_name().to_str() else {
                    continue;
                };
                if name.ends_with(".md")
                    && name.len() <= 100
                    && !name.contains(char::is_control)
                    && !name.to_ascii_lowercase().contains("media:")
                    && !name.starts_with('.')
                {
                    names.push(name.to_owned());
                }
            }
            names.sort_unstable_by(|a, b| b.cmp(a));
            names.dedup();
            if folder == "memory" {
                names.sort_by_key(|name| name != "index.md");
            }
            let limit = if folder == "memory" { 2 } else { 4 };
            for name in names.into_iter().take(16) {
                let Ok(fd) = openat(&dir, name.as_str(), flags(), Mode::empty()) else {
                    continue;
                };
                if let Some(hit) = snippet(fd.into(), &needle) {
                    hits.push(format!("{folder}/{name}{hit}"));
                    if hits.len() == limit {
                        break;
                    }
                }
            }
        }
    }
    if hits.is_empty() {
        "本次扫描未找到匹配记录。".into()
    } else {
        hits.join("\n")
    }
}

fn snippet(file: File, needle: &str) -> Option<String> {
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(64 * 1024).read_to_end(&mut bytes).ok()?;
    let text = match std::str::from_utf8(&bytes) {
        Ok(text) => text,
        Err(e) if e.error_len().is_none() && bytes.len() == 64 * 1024 => {
            std::str::from_utf8(&bytes[..e.valid_up_to()]).ok()?
        }
        Err(_) => return None,
    };
    let lower = text.to_ascii_lowercase();
    for (line, folded) in text.lines().zip(lower.lines()) {
        let Some(at) = folded.find(needle) else {
            continue;
        };
        if folded.contains("media:") || line.contains(char::is_control) {
            continue;
        }
        let start = line[..at]
            .char_indices()
            .rev()
            .nth(31)
            .map_or(0, |(i, _)| i);
        let excerpt: String = line[start..].chars().take(128).collect();
        let seconds = meta
            .modified()
            .ok()?
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_secs();
        let (y, m, d) = crate::scheduler::utc_date(seconds / 86400);
        return Some(format!("（修改 {y:04}-{m:02}-{d:02}）: {excerpt}"));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[cfg(unix)]
    #[test]
    fn reads_only_bounded_regular_files_under_the_home() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        fs::create_dir(&home).unwrap();
        assert!(search(&home, "../secret").contains("未找到"));
        assert_eq!(fs::read_dir(&home).unwrap().count(), 0);
        let outside = dir.path().join("outside");
        fs::create_dir(&outside).unwrap();
        let file = outside.join("index.md");
        fs::write(&file, "secret").unwrap();
        symlink(&outside, home.join("memory")).unwrap();
        let history = home.join("conversations");
        fs::create_dir(&history).unwrap();
        symlink(&file, history.join("2026-01-01.md")).unwrap();
        fs::hard_link(&file, history.join("2026-01-02.md")).unwrap();
        fs::write(
            history.join("2026-01-03.md"),
            format!("{}secret", "x".repeat(128 * 1024)),
        )
        .unwrap();
        fs::write(history.join("notes.txt"), "secret").unwrap();
        fs::write(history.join("bad.md"), b"\xffsecret").unwrap();
        assert!(search(&home, "secret").contains("未找到"));
        assert_eq!(fs::read(history.join("bad.md")).unwrap(), b"\xffsecret");
        symlink(&outside, dir.path().join("alias")).unwrap();
        fs::create_dir(outside.join("memory")).unwrap();
        fs::write(outside.join("memory/index.md"), "secret").unwrap();
        assert!(search(&dir.path().join("alias"), "secret").contains("未找到"));
    }

    #[test]
    fn matches_literal_phrases_and_chinese_with_bounded_source_snippets() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        fs::create_dir(home.join("conversations")).unwrap();
        fs::create_dir(home.join("memory")).unwrap();
        fs::write(home.join("memory/index.md"), "Blue Sky 蓝天").unwrap();
        fs::write(home.join("memory/旅行.md"), "MEDIA:/secret/蓝天\n去看蓝天").unwrap();
        fs::write(
            home.join("conversations/2026-01-03.md"),
            format!("{}蓝天\n{}", "长".repeat(900), "蓝天\n".repeat(100)),
        )
        .unwrap();
        let reply = search(home, "蓝天");
        assert!(reply.contains("memory/index.md") && reply.contains("memory/旅行.md"));
        assert!(reply.contains("conversations/2026-01-03.md") && reply.contains("长蓝天"));
        assert!(!reply.contains("MEDIA:") && !reply.contains("/secret"));
        assert!(reply.chars().count() < 1000);
        assert!(search(home, "blue SKY").contains("Blue Sky"));
        assert!(search(home, ".*").contains("未找到"));
    }
}
