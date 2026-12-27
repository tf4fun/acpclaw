use std::fs::File;
use std::os::unix::fs::FileExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::UNIX_EPOCH;
use std::time::{Duration, Instant};

use rustix::fs::{Dir, Mode, OFlags, openat};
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
    matches!(owners.as_deref(), Some([id]) if id != "*" && id == &message.peer_id && !id.trim().is_empty())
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

const BLOCK: usize = 64 * 1024;

struct Budget {
    left: usize,
    until: Instant,
    incomplete: bool,
}

impl Budget {
    fn exhausted(&self) -> bool {
        self.left == 0 || Instant::now() >= self.until
    }
}

fn search(home: &Path, query: &str) -> String {
    search_with_limits(home, query, 128 * 1024 * 1024, Duration::from_secs(5))
}

fn search_with_limits(home: &Path, query: &str, bytes: usize, duration: Duration) -> String {
    let mut budget = Budget {
        incomplete: false,
        left: bytes,
        until: Instant::now() + duration,
    };
    let mut hits = Vec::new();
    let mut links = Vec::new();
    let needle = query.to_ascii_lowercase();
    let mut cutoff = None;
    let mut boundary = "本次检索开始".to_owned();
    if let Ok(root) = crate::media::workspace(home) {
        'folders: for folder in ["memory", "conversations"] {
            let dir = match openat(&root, folder, flags() | OFlags::DIRECTORY, Mode::empty()) {
                Ok(dir) => dir,
                Err(rustix::io::Errno::NOENT) => continue,
                Err(_) if home.join(folder).is_symlink() => {
                    links.push(folder);
                    continue;
                }
                Err(_) => {
                    budget.incomplete = true;
                    continue;
                }
            };
            let Ok(entries) = Dir::read_from(&dir) else {
                budget.incomplete = true;
                continue;
            };
            // Daily files are named YYYY-MM-DD.md, so descending names give
            // newest first. Bound even the filename index for huge directories.
            let mut names = Vec::new();
            let mut index_bytes = 0;
            for entry in entries {
                let Ok(entry) = entry else {
                    budget.incomplete = true;
                    continue;
                };
                if budget.exhausted() || index_bytes >= 16 * 1024 * 1024 {
                    cutoff = Some(boundary.clone());
                    break 'folders;
                }
                let Ok(name) = entry.file_name().to_str() else {
                    continue;
                };
                if name.ends_with(".md") && !name.starts_with('.') && !unsafe_line(name) {
                    index_bytes += name.len() + size_of::<String>();
                    names.push(name.to_owned());
                }
            }
            names.sort_unstable_by(|a, b| b.cmp(a));
            if folder == "memory"
                && let Some(i) = names.iter().position(|s| s == "index.md")
            {
                names[..=i].rotate_right(1);
            }
            let limit = if folder == "memory" { 2 } else { 4 };
            for name in names {
                if budget.exhausted() {
                    cutoff = Some(boundary);
                    break 'folders;
                }
                let Ok(fd) = openat(&dir, name.as_str(), flags(), Mode::empty()) else {
                    budget.incomplete = true;
                    continue;
                };
                boundary = format!("{folder}/{name}");
                if let Some(hit) = snippet(fd.into(), &needle, &mut budget) {
                    hits.push(format!("{boundary}{hit}"));
                    if hits.len() == limit {
                        break;
                    }
                } else if budget.exhausted() {
                    cutoff = Some(boundary);
                    break 'folders;
                }
            }
        }
    } else {
        budget.incomplete = true;
    }
    if hits.is_empty() {
        hits.push("本次扫描未找到匹配记录。".into());
    }
    if !links.is_empty() {
        hits.push(format!("已跳过符号链接目录 {}。", links.join("、")));
    }
    if budget.incomplete {
        hits.push("部分记录损坏或无法读取，搜索结果可能不完整。".into());
    }
    if let Some(cutoff) = cutoff {
        hits.push(format!("已达检索上限，只搜索了 {cutoff} 之后的记录。"));
    }
    hits.join("\n")
}

fn unsafe_line(value: &str) -> bool {
    value
        .chars()
        .any(|c| c.is_control() || matches!(c,'\u{2028}'..='\u{202e}'|'\u{2066}'..='\u{2069}'))
        || value.to_ascii_lowercase().contains("media:")
}

fn excerpt(line: &str, at: usize) -> String {
    let start = line[..at]
        .char_indices()
        .rev()
        .nth(31)
        .map_or(0, |(i, _)| i);
    line[start..].chars().take(128).collect()
}

// Only a small overlap is needed to match across a block boundary. Hold a
// tentative hit until we have checked the entire line for MEDIA and controls.
#[derive(Default)]
struct PartialLine {
    suffix: String,
    hit: Option<String>,
    blocked: bool,
}

impl PartialLine {
    fn prepend(&mut self, prefix: &str, needle: &str) {
        if self.blocked {
            return;
        }
        let joined = format!("{prefix}{}", self.suffix);
        if unsafe_line(&joined) {
            self.blocked = true;
            self.hit = None;
            return;
        }
        if self.hit.is_none()
            && let Some(at) = joined.to_ascii_lowercase().rfind(needle)
        {
            self.hit = Some(excerpt(&joined, at));
        }
        self.suffix = joined.chars().take(256).collect();
    }
}

fn snippet(file: File, needle: &str, budget: &mut Budget) -> Option<String> {
    let meta = file
        .metadata()
        .inspect_err(|_| budget.incomplete = true)
        .ok()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return None;
    }
    let mut end = meta.len();
    let mut bytes = vec![
        0;
        BLOCK
            .min(budget.left)
            .min(usize::try_from(end).unwrap_or(usize::MAX))
    ];
    let mut pending = PartialLine::default();
    let hit = 'scan: loop {
        if end == 0 {
            break pending.hit?;
        }
        if budget.exhausted() {
            return None;
        }
        let size = bytes
            .len()
            .min(budget.left)
            .min(usize::try_from(end).unwrap_or(usize::MAX));
        let start = end - size as u64;
        file.read_exact_at(&mut bytes[..size], start)
            .inspect_err(|_| budget.incomplete = true)
            .ok()?;
        budget.left -= size;
        // A multibyte character straddling our boundary belongs to the
        // preceding block. Re-read at most three bytes with its leading byte.
        let skip = if start > 0 {
            bytes[..size]
                .iter()
                .take(3)
                .take_while(|b| **b & 0xc0 == 0x80)
                .count()
        } else {
            0
        };
        if skip >= size {
            return None;
        }
        let block = &bytes[skip..size];
        let mut repaired = String::new();
        let text = match std::str::from_utf8(block) {
            Ok(text) => text,
            Err(_) => {
                // Keep complete lines on either side of a torn UTF-8
                // write. NUL also blocks a damaged cross-block line.
                budget.incomplete = true;
                for line in block.split_inclusive(|b| *b == b'\n') {
                    match std::str::from_utf8(line) {
                        Ok(s) => repaired.push_str(s),
                        Err(_) => {
                            repaired.push('\0');
                            if line.ends_with(b"\n") {
                                repaired.push('\n');
                            }
                        }
                    }
                }
                repaired.as_str()
            }
        };
        end = start + skip as u64;
        let Some((body, last)) = text.rsplit_once('\n') else {
            pending.prepend(text, needle);
            continue;
        };
        pending.prepend(last, needle);
        if let Some(hit) = pending.hit.take() {
            break hit;
        }
        pending = PartialLine::default();
        if let Some((first, complete)) = body.split_once('\n') {
            let lower = complete.to_ascii_lowercase();
            if lower.contains(needle) {
                for (line, folded) in complete.rsplit('\n').zip(lower.rsplit('\n')) {
                    if let Some(at) = folded.rfind(needle)
                        && !unsafe_line(line)
                    {
                        break 'scan excerpt(line, at);
                    }
                }
            }
            pending.prepend(first, needle);
        } else {
            pending.prepend(body, needle);
        }
    };
    let seconds = meta
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_secs();
    let (y, m, d) = crate::scheduler::utc_date(seconds / 86400);
    Some(format!("（修改 {y:04}-{m:02}-{d:02}）: {hit}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn recall_old_history_reverse_streaming_split_utf8_and_budget() {
        let dir = tempfile::tempdir().unwrap();
        let history = dir.path().join("conversations");
        fs::create_dir(&history).unwrap();
        for n in 0..300 {
            fs::write(history.join(format!("2025-{n:03}.md")), "notes").unwrap();
        }
        let text = format!(
            "## 2024-01-02 00:00:00 UTC | qqbot\nuser: 早餐旧的\nassistant: 以前\n\n{}\nuser: 跨边界早餐新的\n{}\n",
            "x".repeat(80 * 1024),
            "x".repeat(64 * 1024 - 10)
        );
        fs::write(history.join("2024-01-02.md"), text).unwrap();
        let result = search(dir.path(), "早餐");
        assert!(
            result.contains("早餐新的") && !result.contains("早餐旧的"),
            "{result}"
        );
        assert!(search(dir.path(), "跨边界早餐").contains("跨边界早餐"));
        assert!(search(dir.path(), "以前").contains("assistant: 以前"));
        let limited =
            search_with_limits(dir.path(), "以前", 4096, std::time::Duration::from_secs(30));
        assert!(
            limited.contains("只搜索了") && limited.contains("之后的记录"),
            "{limited}"
        );
        let timeout = search_with_limits(dir.path(), "以前", usize::MAX, std::time::Duration::ZERO);
        assert!(timeout.contains("只搜索了"));
        fs::write(
            history.join("zz.md"),
            format!("MEDIA:{}不可见", "a".repeat(180 * 1024)),
        )
        .unwrap();
        assert!(!search(dir.path(), "不可见").contains("不可见"));
    }

    #[test]
    fn damaged_history_keeps_intact_lines_searchable_and_explains_partial_results() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("conversations");
        fs::create_dir(&path).unwrap();
        fs::write(
            path.join("2026-01-01.md"),
            b"older match\n\xffbad match\nnewer match\n",
        )
        .unwrap();
        let result = search(dir.path(), "match");
        assert!(
            result.contains("newer match") && result.contains("部分记录"),
            "{result}"
        );
        assert!(!search(dir.path(), "bad").contains("bad match"));
        assert!(search(dir.path(), "older").contains("older match"));
    }

    #[test]
    fn recall_synthetic_fifty_mib() {
        let tmp = tempfile::tempdir().unwrap();
        let history = tmp.path().join("conversations");
        fs::create_dir(&history).unwrap();
        let mut contents =
            "user: 昨天有桔子，今天整理记录。\nassistant: 好的，明天再来。\n".repeat(16000);
        while contents.len() < 1024 * 1024 {
            contents.push_str("测试数据\n");
        }
        let end = (1024 * 1024 - 3..=1024 * 1024)
            .rev()
            .find(|i| contents.is_char_boundary(*i))
            .unwrap();
        for n in 1..=50 {
            fs::write(history.join(format!("day-{n:03}.md")), &contents[..end]).unwrap();
        }
        fs::write(history.join("day-000.md"), "user: 唯一线索").unwrap();
        let start = std::time::Instant::now();
        let reply = search(tmp.path(), "线索");
        eprintln!("50 MiB reverse scan {:?}", start.elapsed());
        assert!(reply.contains("唯一线索"), "{reply}");
    }

    #[test]
    fn recall_through_execute_only_parent() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("private/home");
        fs::create_dir_all(home.join("memory")).unwrap();
        fs::write(home.join("memory/index.md"), "searchable").unwrap();
        let dir = home.parent().unwrap();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o100)).unwrap();
        let result = search(&home, "searchable");
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        assert!(result.contains("searchable"));
    }

    #[cfg(unix)]
    #[test]
    fn recall_identifies_skipped_linked_directories_without_following_them() {
        let dir = tempfile::tempdir().unwrap();
        let vault = tempfile::tempdir().unwrap();
        fs::write(vault.path().join("index.md"), "not searchable").unwrap();
        for folder in ["memory", "conversations"] {
            std::os::unix::fs::symlink(vault.path(), dir.path().join(folder)).unwrap();
        }
        let result = search(dir.path(), "searchable");
        assert!(
            result.contains("未找到")
                && result.contains("跳过")
                && result.contains("符号链接")
                && result.contains("memory")
                && result.contains("conversations"),
            "{result}"
        );
        assert!(!result.contains("not searchable"));
    }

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
        let result = search(&home, "secret");
        assert!(result.contains("2026-01-03.md"));
        for hidden in [
            "index.md",
            "2026-01-01.md",
            "2026-01-02.md",
            "notes.txt",
            "bad.md",
        ] {
            assert!(!result.contains(hidden), "{result}");
        }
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
        assert!(reply.contains("conversations/2026-01-03.md") && reply.contains("蓝天"));
        assert!(!reply.contains("MEDIA:") && !reply.contains("/secret"));
        assert!(reply.chars().count() < 1000);
        assert!(search(home, "blue SKY").contains("Blue Sky"));
        assert!(search(home, ".*").contains("未找到"));
    }
}
